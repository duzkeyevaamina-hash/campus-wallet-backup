"""B9 - load test at three levels (the lab's setup: 1, 5 and 10 clients, 50 requests each).

Each level: N parallel clients share REQUESTS transfers of 1.00 KZT, each with its own
Idempotency-Key. A transfer is the full write path: idempotency check, two row locks,
double entry, the pending receipt row, Raft replication to 2 of 3 nodes.

Measured per level: throughput (successful transfers/s), latency p50/p95/p99/max,
errors. Afterwards the script waits for the workers to generate and back up all receipts
and runs reconciliation.

Run from the repo folder while the stack is up:
    python scripts/loadtest.py                          (levels 1,5,10 x 50 requests)
    python scripts/loadtest.py --levels 1,5,10 --requests 200
    python scripts/loadtest.py --duration 30            (time-based instead of a fixed count)
Results: evidence/loadtest-<time>.json, .md and .svg (the graph for the slides)
"""
from __future__ import annotations

import argparse
import random
import threading
import time
from collections import Counter

from _client import (RUN_ID, Api, make_funded_accounts, new_key, now_iso, percentile, save_json, save_text, stamp,
                     wait_healthy, wait_until_quiet)


def run_level(api: Api, accounts: list[str], clients: int, requests: int | None, duration: float | None) -> dict:
    lat_ok: list[float] = []
    codes: Counter = Counter()
    lock = threading.Lock()
    remaining = [requests or 0]
    deadline = [0.0]

    def take() -> bool:
        with lock:
            if requests is not None:
                if remaining[0] <= 0:
                    return False
                remaining[0] -= 1
                return True
            return time.perf_counter() < deadline[0]

    def client(seed: int) -> None:
        rnd = random.Random(seed)
        while take():
            src, dst = rnd.sample(accounts, 2)
            body = {"from_account": src, "to_account": dst, "amount": "1.00"}
            t = time.perf_counter()
            status, _, _ = api.post("/transfers", body, key=new_key(f"load-{RUN_ID}"))
            ms = (time.perf_counter() - t) * 1000
            with lock:
                codes[status] += 1
                if status in (200, 201):
                    lat_ok.append(ms)

    t0 = time.perf_counter()
    deadline[0] = t0 + (duration or 0)
    threads = [threading.Thread(target=client, args=(i,), daemon=True) for i in range(clients)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    elapsed = time.perf_counter() - t0

    lat_ok.sort()
    total = sum(codes.values())
    ok = codes[200] + codes[201]
    errors = total - ok
    return {
        "clients": clients, "seconds": round(elapsed, 2), "requests": total, "ok": ok,
        "throughput_ok_per_s": round(ok / elapsed, 1) if elapsed else 0.0,
        "p50_ms": round(percentile(lat_ok, 50), 1), "p95_ms": round(percentile(lat_ok, 95), 1),
        "p99_ms": round(percentile(lat_ok, 99), 1), "max_ms": round(lat_ok[-1], 1) if lat_ok else None,
        "errors": errors, "error_rate_pct": round(100 * errors / total, 2) if total else 0.0,
        "status_codes": {str(k): v for k, v in sorted(codes.items())},
    }


def svg_graph(results: list[dict], title: str) -> str:
    """Two bar panels: throughput and p95 latency per client level (plain SVG, no libraries)."""
    w, h, top, base = 760, 380, 70, 320
    panels = [("Successful transfers per second", "throughput_ok_per_s", "#0E7466", 40),
              ("p95 latency, ms", "p95_ms", "#A9471B", 410)]
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}" '
           f'font-family="Arial, sans-serif">', f'<rect width="{w}" height="{h}" fill="#FCFBF8"/>',
           f'<text x="40" y="30" font-size="18" font-weight="bold" fill="#1C2226">{title}</text>']
    for label, field, colour, x0 in panels:
        vals = [r[field] or 0 for r in results]
        peak = max(vals) or 1
        out.append(f'<text x="{x0}" y="58" font-size="14" fill="#59626A">{label}</text>')
        out.append(f'<line x1="{x0}" y1="{base}" x2="{x0 + 310}" y2="{base}" stroke="#8C9590"/>')
        bw, gap = 70, 30
        for i, (r, v) in enumerate(zip(results, vals)):
            x = x0 + 20 + i * (bw + gap)
            bh = (base - top - 20) * v / peak
            out.append(f'<rect x="{x}" y="{base - bh:.1f}" width="{bw}" height="{bh:.1f}" fill="{colour}"/>')
            out.append(f'<text x="{x + bw / 2}" y="{base - bh - 6:.1f}" font-size="13" text-anchor="middle" '
                       f'fill="#1C2226">{v}</text>')
            out.append(f'<text x="{x + bw / 2}" y="{base + 20}" font-size="13" text-anchor="middle" '
                       f'fill="#59626A">{r["clients"]} client{"s" if r["clients"] != 1 else ""}</text>')
    out.append(f'<text x="40" y="{h - 12}" font-size="12" fill="#59626A">Source: evidence/loadtest-*.json, '
               f'RUN_ID {RUN_ID}</text></svg>')
    return "\n".join(out)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--levels", default="1,5,10", help="comma-separated numbers of parallel clients")
    p.add_argument("--requests", type=int, default=50, help="transfers per level (ignored with --duration)")
    p.add_argument("--duration", type=float, default=None, help="seconds per level instead of a request count")
    p.add_argument("--accounts", type=int, default=20)
    p.add_argument("--pause", type=float, default=5, help="seconds between levels")
    args = p.parse_args()
    levels = [int(x) for x in args.levels.split(",") if x.strip()]
    requests = None if args.duration else args.requests

    api = Api(timeout=60)
    wait_healthy(api, 120)
    _, cluster, _ = api.get("/cluster")
    print(f"Load test {now_iso()} RUN_ID={RUN_ID} on {cluster.get('database')} with {cluster.get('node_count')} node(s)")
    print(f"  creating {args.accounts} funded accounts ...")
    accounts = make_funded_accounts(api, args.accounts, "100000.00", f"load-{stamp()}")
    wait_until_quiet(api)  # start from an idle system: no receipts or backups still running

    results = []
    for i, clients in enumerate(levels, 1):
        what = f"{requests} requests" if requests else f"{args.duration}s"
        print(f"  level {i}: {clients} client(s), {what} ...", flush=True)
        r = run_level(api, accounts, clients, requests, args.duration)
        results.append(r)
        print(f"    {r['throughput_ok_per_s']} ok/s   p50={r['p50_ms']}ms p95={r['p95_ms']}ms p99={r['p99_ms']}ms"
              f"   errors={r['errors']} ({r['error_rate_pct']}%)")
        if i < len(levels):
            time.sleep(args.pause)

    print("  waiting for the workers to generate and back up every receipt (max 180 s) ...")
    drain = wait_until_quiet(api, 180)
    _, report, _ = api.get("/wallet/reconcile")

    out = {"run_at": now_iso(), "run_id": RUN_ID, "cluster": cluster,
           "mode": f"{requests} requests per level" if requests else f"{args.duration}s per level",
           "amount_per_transfer": "1.00", "levels": results,
           "receipts_and_backups_drained_s": drain, "backup_jobs_after": report.get("backup_jobs"),
           "receipts_after": report.get("receipts"), "reconcile_ok_after": report.get("ok"),
           "reconcile_checks": report.get("checks"), "totals_after": report.get("totals")}
    name = f"loadtest-{stamp()}"
    save_json(name + ".json", out)
    save_text(name + ".svg", svg_graph(results, f"Campus Wallet load test ({out['mode']}, 1.00 KZT transfers)"))
    md = ["# Load test", "", f"RUN_ID {RUN_ID}. Run: {out['run_at']}; {cluster.get('node_count')}-node "
          f"{cluster.get('database')}; {out['mode']}; operation = POST /transfers of 1.00 KZT.", "",
          "| Level | Clients | Requests | OK/s | p50 ms | p95 ms | p99 ms | max ms | Errors | Error % |",
          "|---|---|---|---|---|---|---|---|---|---|"]
    for i, r in enumerate(results, 1):
        md.append(f"| {i} | {r['clients']} | {r['requests']} | {r['throughput_ok_per_s']} | {r['p50_ms']} | "
                  f"{r['p95_ms']} | {r['p99_ms']} | {r['max_ms']} | {r['errors']} | {r['error_rate_pct']} |")
    md += ["", f"- Reconciliation after the test: **{'OK' if report.get('ok') else 'FAILED'}**",
           f"- Receipts and backups finished {drain} s after the last level; jobs: {report.get('backup_jobs')}"]
    save_text(name + ".md", "\n".join(md) + "\n")
    print("\n" + "\n".join(md) + f"\n\n  saved evidence/{name}.json, .md and .svg (graph)")


if __name__ == "__main__":
    main()
