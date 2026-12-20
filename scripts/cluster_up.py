"""Start the whole stack again on EXISTING data (after `docker compose down`, a reboot, or a failed `up`).

Plain `docker compose up -d` can hang there: yb2 waits for yb1 to be healthy, but a cluster with three
masters needs 2 of 3 for a Raft majority, so yb1 alone never becomes healthy. This script starts the
three YugabyteDB nodes together, waits until all are healthy, then runs `docker compose up -d`.

First start on empty volumes: plain `docker compose up -d` works (yb1 is then the only master).
Run from the repo folder:    python scripts/cluster_up.py
"""
from _client import cluster_up

if __name__ == "__main__":
    print(f"stack up in {cluster_up()} s")
