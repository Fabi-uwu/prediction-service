#!/usr/bin/env python3
"""Load test: end-to-end predictions/s and latency as workers are added.

Each client process sends POST /v1/predictions?waitMs=10000 in a loop, so a
request's latency covers the whole path: HTTP -> PostgreSQL insert -> Redis
queue -> worker batch inference -> PostgreSQL update -> Redis pub/sub -> HTTP.

Usage: scaling.py [--workers 1,2,4,8] [--clients 64] [--seconds 15]
Env:   E2E_DATABASE_URL, E2E_REDIS_URL (see tests/stack.py)
"""
import argparse
import http.client
import json
import multiprocessing as mp
import random
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "tests"))
from stack import Stack, env_urls  # noqa: E402


def client(port: int, stop_at: float, seed: int) -> tuple[list[float], int]:
    rng = random.Random(seed)
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    latencies, errors = [], 0
    while time.time() < stop_at:
        body = json.dumps({"distance_km": rng.uniform(1, 300), "weight_kg": rng.uniform(0.1, 20),
                           "hour": rng.randrange(24), "day_of_week": rng.randrange(7),
                           "carrier_load": rng.random(), "weather": rng.choice(["clear", "rain", "storm"])})
        t0 = time.perf_counter()
        try:
            conn.request("POST", "/v1/predictions?waitMs=10000", body=body,
                         headers={"Content-Type": "application/json"})
            resp = conn.getresponse()
            data = json.loads(resp.read())
            if resp.status == 200 and data.get("status") == "DONE":
                latencies.append((time.perf_counter() - t0) * 1000)
            else:
                errors += 1
        except (OSError, http.client.HTTPException):
            errors += 1
            conn.close()
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    return latencies, errors


def ready(_: int) -> None:
    return None


def run(stack: Stack, clients: int, seconds: float) -> dict:
    with mp.Pool(clients) as pool:
        # Start every client process before the clock starts: spawning 64
        # interpreters takes seconds and would otherwise eat the measurement window.
        pool.map(ready, range(clients), chunksize=1)
        start = time.time()
        stop_at = start + seconds
        results = pool.starmap(client, [(stack.port, stop_at, i) for i in range(clients)], chunksize=1)
        elapsed = time.time() - start
    lat = sorted(x for r in results for x in r[0])
    errors = sum(r[1] for r in results)
    pct = lambda q: lat[min(len(lat) - 1, int(q * len(lat)))] if lat else float("nan")  # noqa: E731
    return {"ok": len(lat), "errors": errors, "rps": len(lat) / elapsed, "p50": pct(0.5), "p99": pct(0.99)}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", default="1,2,4,8")
    ap.add_argument("--clients", type=int, default=64)
    ap.add_argument("--seconds", type=float, default=15)
    ap.add_argument("--batch-size", type=int, default=32)
    args = ap.parse_args()
    counts = [int(x) for x in args.workers.split(",")]
    if any(c < 1 for c in counts) or args.clients < 1 or args.seconds <= 0:
        ap.error("worker counts and --clients must be >= 1, --seconds > 0")

    jdbc, pg_url, redis_url = env_urls()
    stack = Stack(jdbc, pg_url, redis_url, batch_size=args.batch_size)
    rows = []
    try:
        stack.start_worker("warmup")
        stack.wait_workers_ready()
        run(stack, 8, 3)  # warm up the JVM (JIT), connection pools and the model
        stack.stop_worker("warmup")
        base = None
        for n in counts:
            ids = [f"load-{n}-{i}" for i in range(n)]
            for wid in ids:
                stack.start_worker(wid)
            stack.wait_workers_ready()
            res = run(stack, args.clients, args.seconds)
            for wid in ids:
                stack.stop_worker(wid)
            base = base or res["rps"] / n
            res["workers"] = n
            res["efficiency"] = res["rps"] / (base * n)
            rows.append(res)
            print(f"{n} worker(s): {res['rps']:,.0f} predictions/s  p50 {res['p50']:.1f} ms  "
                  f"p99 {res['p99']:.1f} ms  errors {res['errors']}", flush=True)
    finally:
        stack.close()

    print(f"\n| Workers | Predictions/s | p50 ms | p99 ms | Scaling efficiency |\n|---|---|---|---|---|")
    for r in rows:
        print(f"| {r['workers']} | {r['rps']:,.0f} | {r['p50']:.1f} | {r['p99']:.1f} | {r['efficiency']:.0%} |")
    return 0


if __name__ == "__main__":
    sys.exit(main())
