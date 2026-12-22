#!/usr/bin/env python3
"""End-to-end fault test on the real stack (gateway + 3 workers + PostgreSQL + Redis).

1. Submit 600 jobs.
2. Freeze one worker with SIGSTOP while it holds claimed jobs (a hung or
   partitioned worker: it stops heartbeating but its jobs are not released).
3. Expect the gateway to re-queue its jobs and the other workers to finish all 600.
4. Resume the frozen worker (SIGCONT): its late results must not overwrite or
   duplicate anything.
5. Every stored result must equal a local prediction from the same model.

Env: E2E_DATABASE_URL (postgresql://user:pass@host:port/db), E2E_REDIS_URL.
"""
import os
import signal
import sys
import time
from pathlib import Path

import psycopg
import redis

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "worker"))
from predictor.features import Delivery  # noqa: E402
from predictor.model import Predictor  # noqa: E402
from stack import ROOT, Stack, env_urls  # noqa: E402

JOBS = 600


def features(i: int) -> dict:
    return {"distance_km": 1 + (i * 7) % 400, "weight_kg": 0.5 + (i % 30), "hour": i % 24,
            "day_of_week": i % 7, "carrier_load": (i % 100) / 100, "weather": ["clear", "rain", "storm"][i % 3]}


def wait_for(fn, timeout: float, what: str):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(0.02)
    raise AssertionError(f"timed out: {what}")


def main() -> int:
    jdbc, pg_url, redis_url = env_urls()
    db = psycopg.connect(pg_url, autocommit=True)
    r = redis.Redis.from_url(redis_url, decode_responses=True)
    r.flushdb()
    stack = Stack(jdbc, pg_url, redis_url, heartbeat_ttl_s=3, batch_size=8)
    try:
        db.execute("TRUNCATE predictions")
        ids = {}
        for i in range(JOBS):
            status, body = stack.request("POST", "/v1/predictions", features(i))
            assert status == 202, (status, body)
            ids[body["id"]] = features(i)

        # w1 starts alone so it is guaranteed to claim a batch; freeze it right then.
        victim = stack.start_worker("w1")
        wait_for(lambda: r.llen("processing:w1") > 0, 30, "w1 to hold jobs")
        os.kill(victim.pid, signal.SIGSTOP)
        held = r.lrange("processing:w1", 0, -1)
        print(f"froze worker w1 while it held {len(held)} claimed job(s)")
        stack.start_worker("w2")
        stack.start_worker("w3")

        def finished() -> bool:
            n = db.execute("SELECT count(*) FROM predictions WHERE status IN ('DONE', 'FAILED')").fetchone()[0]
            return n == JOBS

        wait_for(finished, 60, "all jobs to finish without w1")
        print(f"all {JOBS} jobs finished by the remaining workers")
        assert r.llen("processing:w1") == 0, "jobs of the frozen worker were not re-queued"

        snapshot = dict(db.execute("SELECT id::text, result FROM predictions").fetchall())
        os.kill(victim.pid, signal.SIGCONT)  # the zombie wakes up and finishes its stale batch
        time.sleep(3)
        after = dict(db.execute("SELECT id::text, result FROM predictions").fetchall())
        assert after == snapshot, "a resumed stale worker overwrote results"

        failed = db.execute("SELECT count(*) FROM predictions WHERE status = 'FAILED'").fetchone()[0]
        assert failed == 0, f"{failed} jobs failed"
        rescued = db.execute("SELECT worker_id FROM predictions WHERE id = ANY(%s::uuid[])", (held,)).fetchall()
        assert held and all(w != "w1" for (w,) in rescued), f"held jobs not finished by other workers: {rescued}"

        model = Predictor(str(ROOT / "model/artifacts/model.joblib"))
        expected = model.predict([Delivery.from_dict(f) for f in ids.values()])
        for (job_id, _), exp in zip(ids.items(), expected, strict=True):
            assert after[job_id] == exp, f"wrong result for {job_id}: {after[job_id]} != {exp}"
        print(f"results match the model for all {JOBS} jobs; the {len(held)} jobs held by the frozen worker "
              f"were finished by others; none duplicated or lost")
        return 0
    finally:
        stack.close()
        db.close()


if __name__ == "__main__":
    sys.exit(main())
