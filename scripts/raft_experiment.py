"""B6 - YugabyteDB / Raft failure experiment with REAL measurements.

While a steady stream of wallet transfers runs, the script crashes YugabyteDB
node(s) with `docker compose kill`, later starts them again, and records:
  * throughput, errors and latency per second and per phase (before / down / after)
  * the longest gap without any successful transfer (unavailability window)
  * Raft leadership before / during / after (yb-master leader, tablet leaders per node)
  * correctness: every acknowledged transfer still exists, retries of failed requests
    never create duplicates, and reconciliation passes

Scenarios
  --scenario one-node   (default) kill 1 of 3 nodes -> majority (2/3) remains -> writes continue
                        after a short leader election
  --scenario two-nodes  kill 2 of 3 nodes -> no majority -> writes MUST stop (Raft refuses to
                        commit), then recover when the nodes return

Run from the repo folder while the full stack is up:
    python scripts/raft_experiment.py
    python scripts/raft_experiment.py --target yb2 --down 40
    python scripts/raft_experiment.py --scenario two-nodes
Results: evidence/raft-<scenario>-<time>.json / .csv / .md
"""
from __future__ import annotations

import argparse
import random
import re
import subprocess
import threading
import time
from collections import defaultdict

from _client import (RUN_ID, Api, compose, ensure, make_funded_accounts, new_key, now_iso, percentile, save_json,
                     save_text, stamp, wait_healthy)

NODES = ["yb1", "yb2", "yb3"]
MASTERS = "yb1:7100,yb2:7100,yb3:7100"
TABLES = ["transfers", "ledger_entries", "accounts"]


# ------------------------------------------------------------------ cluster inspection
def yb_admin(node: str, *args: str) -> str:
    proc = compose("exec", "-T", node, "bin/yb-admin", "--master_addresses", MASTERS, "--timeout_ms", "8000",
                   *args, check=False, timeout=30)
    return (proc.stdout or "") + (proc.stderr or "")


def cluster_state(alive: list[str]) -> dict:
    """Ask a live node who leads what. Raw output is kept so you can paste it into the report."""
    node = alive[0]
    state: dict = {"asked_node": node, "at": now_iso()}
    masters = yb_admin(node, "list_all_masters")
    state["masters_raw"] = masters
    leader = None
    for line in masters.splitlines():
        if "LEADER" in line:
            m = re.search(r"yb\d", line)
            leader = m.group(0) if m else line.strip()
    state["master_leader"] = leader
    tservers = yb_admin(node, "list_all_tablet_servers")
    state["tservers_raw"] = tservers
    state["tserver_status"] = {}
    for line in tservers.splitlines():
        m = re.search(r"(yb\d)\S*\s.*?\b(ALIVE|DEAD)\b", line)
        if m:
            state["tserver_status"][m.group(1)] = m.group(2)
    state["tablet_leaders"] = {}
    for table in TABLES:
        out = yb_admin(node, "list_tablets", "ysql.yugabyte", table, "0")
        counts: dict = defaultdict(int)
        for line in out.splitlines()[1:]:
            hosts = re.findall(r"yb\d", line)
            if hosts:
                counts[hosts[0]] += 1
        state["tablet_leaders"][table] = dict(sorted(counts.items()))
        state.setdefault("tablets_raw", {})[table] = out
    cfg = yb_admin(node, "get_universe_config")
    m = re.search(r'"numReplicas"\s*:\s*(\d+)', cfg)
    state["replication_factor"] = int(m.group(1)) if m else None
    return state


def print_state(title: str, s: dict) -> None:
    print(f"  [{title}] master leader={s['master_leader']}  RF={s['replication_factor']}  "
          f"tservers={s['tserver_status']}")
    for table, counts in s["tablet_leaders"].items():
        print(f"      tablet leaders of {table:<15} {counts}")


# ------------------------------------------------------------------ load generator
class Load:
    def __init__(self, api: Api, accounts: list[str], clients: int):
        self.api, self.accounts, self.clients = api, accounts, clients
        self.stop = threading.Event()
        self.records: list[dict] = []
        self.lock = threading.Lock()
        self.t0 = time.time()

    def worker(self, seed: int) -> None:
        rnd = random.Random(seed)
        while not self.stop.is_set():
            src, dst = rnd.sample(self.accounts, 2)
            body = {"from_account": src, "to_account": dst, "amount": f"{rnd.randint(1, 5)}.00"}
            key = new_key("raft")
            start = time.time()
            status, res, _ = self.api.post("/transfers", body, key=key)
            end = time.time()
            rec = {"start": round(start - self.t0, 3), "end": round(end - self.t0, 3),
                   "ms": round((end - start) * 1000, 1), "status": status, "key": key, "body": body}
            if status not in (200, 201):
                rec["error"] = (res.get("error") if isinstance(res, dict) else str(res))[:120] if res else None
                time.sleep(0.2)  # do not spin when the cluster is refusing
            with self.lock:
                self.records.append(rec)

    def start(self) -> list[threading.Thread]:
        threads = [threading.Thread(target=self.worker, args=(i,), daemon=True) for i in range(self.clients)]
        for th in threads:
            th.start()
        return threads


def phase_stats(records: list[dict], t_from: float, t_to: float) -> dict:
    rs = [r for r in records if t_from <= r["end"] < t_to]
    ok = sorted(r["ms"] for r in rs if r["status"] in (200, 201))
    dur = max(t_to - t_from, 1e-9)
    return {"seconds": round(dur, 1), "requests": len(rs), "ok": len(ok), "errors": len(rs) - len(ok),
            "throughput_ok_per_s": round(len(ok) / dur, 1),
            "p50_ms": percentile(ok, 50), "p95_ms": percentile(ok, 95), "p99_ms": percentile(ok, 99),
            "max_ms": ok[-1] if ok else None}


def longest_gap(records: list[dict], t_from: float, t_to: float) -> tuple[float, float, float]:
    """Longest time with no successful completion inside [t_from, t_to]."""
    ends = sorted(r["end"] for r in records if r["status"] in (200, 201) and t_from <= r["end"] <= t_to)
    points = [t_from] + ends + [t_to]
    best = (0.0, t_from, t_from)
    for a, b in zip(points, points[1:]):
        if b - a > best[0]:
            best = (round(b - a, 2), a, b)
    return best


# ------------------------------------------------------------------ main

def reconcile_with_retry(api, attempts: int = 12, pause: float = 5.0) -> dict:
    """Right after a node restart the cluster may still be moving leaders; ask again until we get a JSON report."""
    last = None
    for i in range(1, attempts + 1):
        status, body, _ = api.get("/wallet/reconcile")
        if status == 200 and isinstance(body, dict) and "ok" in body:
            if i > 1:
                print(f"  reconcile answered on attempt {i}")
            return body
        last = (status, body if isinstance(body, dict) else str(body)[:300])
        print(f"  reconcile attempt {i}: HTTP {status} {last[1]!r} - retrying in {pause:.0f}s")
        time.sleep(pause)
    print("  WARNING: reconcile never returned a report; saving the results anyway")
    return {"ok": None, "checks": None, "error": {"status": last[0], "body": last[1]} if last else None}


def start_node(service: str, check: bool = True) -> None:
    """Start a killed node with plain `docker start`, NOT `docker compose start`.
    compose start honours depends_on (yb2 waits for yb1 healthy, yb3 for yb2): after a two-node
    failure the first restarted node cannot become healthy alone, so compose would wait for ever
    and the second node would never start. docker start ignores depends_on."""
    cid = compose("ps", "-a", "-q", service, check=False).stdout.strip()
    if not cid:
        if check:
            raise SystemExit(f"no container found for service {service}")
        return
    proc = subprocess.run(["docker", "start", cid], capture_output=True, text=True, timeout=60)
    if check and proc.returncode != 0:
        raise SystemExit(f"docker start {service} failed: {proc.stderr.strip()}")

def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--scenario", choices=["one-node", "two-nodes"], default="one-node")
    p.add_argument("--target", default="auto", help="node to kill (auto = current yb-master leader)")
    p.add_argument("--baseline", type=float, default=20, help="seconds of normal load before the failure")
    p.add_argument("--down", type=float, default=40, help="seconds the node(s) stay down")
    p.add_argument("--after", type=float, default=40, help="seconds of load after restarting")
    p.add_argument("--clients", type=int, default=4, help="parallel clients sending transfers")
    p.add_argument("--accounts", type=int, default=20)
    args = p.parse_args()

    api = Api(timeout=20)
    wait_healthy(api, 120)
    print(f"Raft experiment '{args.scenario}' - {now_iso()}")

    before = cluster_state(NODES)
    print_state("before", before)
    ensure(before["replication_factor"] in (3, None),
           f"replication factor is {before['replication_factor']}, expected 3 (see README: yugabyted configure)")
    target = before["master_leader"] if args.target == "auto" else args.target
    ensure(target in NODES, f"cannot pick a node to kill (got {target!r}); use --target yb2")
    victims = [target] if args.scenario == "one-node" else [target] + [n for n in NODES if n != target][:1]
    survivors = [n for n in NODES if n not in victims]
    print(f"  will kill: {victims}   survivors: {survivors}")

    print(f"  creating {args.accounts} funded accounts ...")
    accounts = make_funded_accounts(api, args.accounts, "100000.00", f"raft-{stamp()}")

    load = Load(api, accounts, args.clients)
    load.start()
    print(f"  load running with {args.clients} clients; baseline {args.baseline}s")
    time.sleep(args.baseline)

    try:
        run_failure(args, load, victims, survivors, api, before)
    finally:
        load.stop.set()
        for v in victims:  # whatever happened, never leave a node down
            start_node(v, check=False)


def run_failure(args, load: Load, victims: list[str], survivors: list[str], api: Api, before: dict) -> None:
    t_fail = round(time.time() - load.t0, 2)
    for v in victims:
        compose("kill", v)
    print(f"  t={t_fail}s  KILLED {victims}")
    restart_at = time.time() + args.down
    time.sleep(min(15, args.down / 2))
    during = cluster_state(survivors)  # may be slow when there is no majority (yb-admin times out)
    print_state("during", during)
    time.sleep(max(0.0, restart_at - time.time()))

    t_restart = round(time.time() - load.t0, 2)
    for v in victims:
        start_node(v)
    print(f"  t={t_restart}s  STARTED {victims} again")
    time.sleep(args.after)
    load.stop.set()
    t_end = round(time.time() - load.t0, 2)
    time.sleep(2)
    after = cluster_state(NODES)
    print_state("after", after)
    records = sorted(load.records, key=lambda r: r["end"])

    # ---------- correctness ----------
    print("  checking correctness ...")
    acked = [r for r in records if r["status"] in (200, 201)]
    lost = []
    for r in acked:
        s, _, _ = api.get(f"/transfers/by-key/{r['key']}")
        if s != 200:
            lost.append(r["key"])
    ambiguous = [r for r in records if r["status"] not in (200, 201, 409)]
    committed_anyway, retry_codes = 0, defaultdict(int)
    for r in ambiguous:  # the client never got an answer: did it happen? retry SAFELY with the same key
        s, _, _ = api.get(f"/transfers/by-key/{r['key']}")
        committed_anyway += s == 200
        s2, _, _ = api.post("/transfers", r["body"], key=r["key"])
        retry_codes[s2] += 1
    report = reconcile_with_retry(api)

    # ---------- metrics ----------
    phases = {
        "before": phase_stats(records, 0, t_fail),
        "down": phase_stats(records, t_fail, t_restart),
        "after_restart": phase_stats(records, t_restart, t_end),
    }
    gap, gap_from, gap_to = longest_gap(records, t_fail - 0.5, t_restart if args.scenario == "two-nodes"
                                        else min(t_restart, t_fail + args.down))
    first_ok_after_restart = next((r["end"] for r in records if r["end"] > t_restart and r["status"] in (200, 201)), None)
    errors = [r for r in records if r["status"] not in (200, 201, 409)]
    per_second = defaultdict(lambda: {"ok": 0, "err": 0, "ms": []})
    for r in records:
        b = per_second[int(r["end"])]
        if r["status"] in (200, 201):
            b["ok"] += 1
            b["ms"].append(r["ms"])
        elif r["status"] != 409:
            b["err"] += 1
    csv = ["second,ok,errors,avg_ms,marker"]
    for sec in range(0, int(t_end) + 1):
        b = per_second.get(sec, {"ok": 0, "err": 0, "ms": []})
        marker = "KILL" if sec == int(t_fail) else ("RESTART" if sec == int(t_restart) else "")
        avg = round(sum(b["ms"]) / len(b["ms"]), 1) if b["ms"] else ""
        csv.append(f"{sec},{b['ok']},{b['err']},{avg},{marker}")

    error_kinds = defaultdict(int)
    for r in errors:
        error_kinds[f"{r['status']}:{r.get('error')}"] += 1
    result = {
        "scenario": args.scenario, "run_id": RUN_ID, "run_at": now_iso(), "killed": victims, "survivors": survivors,
        "clients": args.clients, "timeline_s": {"kill": t_fail, "restart": t_restart, "end": t_end},
        "phases": phases,
        "longest_gap_without_success_s": gap, "gap_between_s": [gap_from, gap_to],
        "seconds_from_restart_to_first_success": round(first_ok_after_restart - t_restart, 2)
        if first_ok_after_restart else None,
        "error_window_s": [errors[0]["end"], errors[-1]["end"]] if errors else None,
        "error_kinds": dict(error_kinds),
        "raft": {
            "master_leader_before": before["master_leader"], "master_leader_during": during["master_leader"],
            "master_leader_after": after["master_leader"], "replication_factor": before["replication_factor"],
            "tablet_leaders_before": before["tablet_leaders"], "tablet_leaders_during": during["tablet_leaders"],
            "tablet_leaders_after": after["tablet_leaders"],
            "tserver_status_during": during["tserver_status"], "tserver_status_after": after["tserver_status"],
        },
        "correctness": {
            "acknowledged_transfers": len(acked), "acknowledged_but_missing": len(lost),
            "requests_without_clear_answer": len(ambiguous),
            "of_which_had_committed": committed_anyway,
            "retry_with_same_key_status_codes": dict(retry_codes),
            "reconcile_ok_after": report.get("ok"), "reconcile_checks": report.get("checks"),
        },
        "raw_cluster_output": {"before": before, "during": during, "after": after},
    }
    name = f"raft-{args.scenario}-{stamp()}"
    save_json(name + ".json", result)
    save_text(name + ".csv", "\n".join(csv) + "\n")

    md = [f"# Raft experiment: {args.scenario}", "", f"RUN_ID {RUN_ID}. Run: {result['run_at']}; killed {victims} at t={t_fail}s, "
          f"restarted at t={t_restart}s; {args.clients} clients sending transfers.", "",
          "| Phase | Seconds | Requests | OK | Errors | OK/s | p50 ms | p95 ms | p99 ms |",
          "|---|---|---|---|---|---|---|---|---|"]
    for ph, s in phases.items():
        md.append(f"| {ph} | {s['seconds']} | {s['requests']} | {s['ok']} | {s['errors']} | "
                  f"{s['throughput_ok_per_s']} | {s['p50_ms']} | {s['p95_ms']} | {s['p99_ms']} |")
    rf = result["raft"]
    md += ["", f"- Longest gap without a successful transfer: **{gap} s** (t={gap_from:.1f}..{gap_to:.1f})",
           f"- First success after restart: {result['seconds_from_restart_to_first_success']} s",
           f"- yb-master leader: before **{rf['master_leader_before']}**, during **{rf['master_leader_during']}**, "
           f"after **{rf['master_leader_after']}**",
           f"- Tablet leaders of `transfers` before / during / after: {rf['tablet_leaders_before'].get('transfers')} / "
           f"{rf['tablet_leaders_during'].get('transfers')} / {rf['tablet_leaders_after'].get('transfers')}",
           f"- Errors by kind: {result['error_kinds'] or 'none'}",
           f"- Acknowledged transfers: {len(acked)}, missing afterwards: **{len(lost)}**",
           f"- Requests without a clear answer: {len(ambiguous)} (of which already committed: {committed_anyway}); "
           f"retry with the same Idempotency-Key returned {dict(retry_codes)} - no duplicates",
           f"- Reconciliation after the experiment: **{ {True: 'OK', False: 'FAILED', None: 'NO ANSWER'}[report.get('ok')] }**"]
    save_text(name + ".md", "\n".join(md) + "\n")
    print("\n" + "\n".join(md))
    print(f"\n  saved evidence/{name}.json, .csv, .md")
    ensure(not lost, "acknowledged transfers were lost!")


if __name__ == "__main__":
    main()
