"""Reliable Redis work queue (the "processing list" pattern).

A job id moves atomically from `jobs` to `processing:<worker>` when claimed
(BLMOVE) and is removed only after its result is committed. If a worker dies,
its ids stay in its processing list; once its heartbeat key expires the gateway
moves them back to `jobs`, so no job is lost.

Key names are shared with the Java gateway (queue/JobQueue.java).
"""
import redis

JOBS = "jobs"
DONE_CHANNEL = "prediction-done"


def processing_key(worker_id: str) -> str:
    return f"processing:{worker_id}"


def heartbeat_key(worker_id: str) -> str:
    return f"heartbeat:{worker_id}"


class JobQueue:
    def __init__(self, client: redis.Redis, worker_id: str):
        self.r = client
        self.worker_id = worker_id
        self.processing = processing_key(worker_id)

    def claim(self, max_jobs: int, block_s: float) -> list[str]:
        """Blocks for the first job, then takes up to max_jobs - 1 more without waiting."""
        first = self.r.blmove(JOBS, self.processing, block_s, "RIGHT", "LEFT")
        if first is None:
            return []
        ids = [first]
        while len(ids) < max_jobs:
            nxt = self.r.lmove(JOBS, self.processing, "RIGHT", "LEFT")
            if nxt is None:
                break
            ids.append(nxt)
        return ids

    def recover_own(self) -> list[str]:
        """Ids left in this worker's processing list by a previous crash of the same id."""
        return self.r.lrange(self.processing, 0, -1)

    def ack(self, ids: list[str]) -> None:
        pipe = self.r.pipeline()
        for job_id in ids:
            pipe.lrem(self.processing, 1, job_id)
        pipe.execute()

    def heartbeat(self, ttl_s: int) -> None:
        self.r.set(heartbeat_key(self.worker_id), "1", ex=ttl_s)

    def publish_done(self, ids: list[str]) -> None:
        pipe = self.r.pipeline()
        for job_id in ids:
            pipe.publish(DONE_CHANNEL, job_id)
        pipe.execute()
