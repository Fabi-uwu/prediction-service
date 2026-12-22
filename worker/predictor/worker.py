"""Worker loop: claim a batch of job ids, score them in one vectorized call,
commit the results, then acknowledge the queue.

Delivery is at-least-once (a job can be handed out again if a worker dies
after committing but before acking); recording is exactly-once because a
result is written only while the row is still RUNNING.
"""
import logging
import signal
import threading

import psycopg
import redis
from threadpoolctl import threadpool_limits

from predictor.config import Config
from predictor.features import Delivery, InvalidFeatures
from predictor.jobqueue import JobQueue
from predictor.model import Predictor
from predictor.store import PredictionStore

log = logging.getLogger("worker")


class Worker:
    def __init__(self, cfg: Config, queue: JobQueue, store: PredictionStore, predictor: Predictor):
        self.cfg = cfg
        self.queue = queue
        self.store = store
        self.predictor = predictor
        self.stopping = threading.Event()
        self.processed = 0

    def process(self, ids: list[str]) -> None:
        jobs = self.store.start(ids, self.cfg.worker_id)
        errors: dict[str, str] = {}
        valid: list[tuple[str, Delivery]] = []
        for job in jobs:
            if job.attempts > self.cfg.max_attempts:
                errors[job.id] = f"gave up after {self.cfg.max_attempts} attempts"
                continue
            try:
                valid.append((job.id, Delivery.from_dict(job.features)))
            except InvalidFeatures as e:
                errors[job.id] = str(e)

        results = dict(zip((i for i, _ in valid), self.predictor.predict([d for _, d in valid]), strict=True))
        if results:
            self.store.complete(results)
        if errors:
            self.store.fail(errors)
        # Ack only after the database commit: a crash before this line means redelivery, not loss.
        self.queue.ack(ids)
        self.queue.publish_done([j.id for j in jobs])
        self.processed += len(jobs)

    def run(self) -> None:
        self.queue.heartbeat(self.cfg.heartbeat_ttl_s)
        # Heartbeat before any work, so a slow recovery is not mistaken for a dead worker.
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()
        leftovers = self.queue.recover_own()
        if leftovers:
            log.info("resuming %d jobs left by a previous run", len(leftovers))
            self.process(leftovers)
        log.info("worker %s ready (batch size %d)", self.cfg.worker_id, self.cfg.batch_size)
        while not self.stopping.is_set():
            ids = self.queue.claim(self.cfg.batch_size, block_s=1.0)
            if ids:
                self.process(ids)
        log.info("worker %s stopped after %d jobs", self.cfg.worker_id, self.processed)

    def _heartbeat_loop(self) -> None:
        interval = self.cfg.heartbeat_ttl_s / 3
        while not self.stopping.wait(interval):
            try:
                self.queue.heartbeat(self.cfg.heartbeat_ttl_s)
            except redis.RedisError:
                log.exception("heartbeat failed")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = Config.from_env()
    predictor = Predictor(cfg.model_path)
    # One worker process per core is the unit of scaling. Letting the model's OpenMP
    # pool spin up a thread per core for every small batch made inference ~40x slower
    # (78 ms vs 2 ms per batch) and made workers fight over the same cores. This must
    # run after the model is loaded: threadpoolctl only limits libraries already loaded.
    limits = threadpool_limits(limits=1)  # noqa: F841 (kept alive for the process lifetime)
    worker = Worker(
        cfg,
        JobQueue(redis.Redis.from_url(cfg.redis_url, decode_responses=True), cfg.worker_id),
        PredictionStore(psycopg.connect(cfg.database_url, autocommit=True)),
        predictor,
    )
    # SIGTERM finishes the current batch and exits cleanly (e.g. on scale-down).
    signal.signal(signal.SIGTERM, lambda *_: worker.stopping.set())
    signal.signal(signal.SIGINT, lambda *_: worker.stopping.set())
    worker.run()


if __name__ == "__main__":
    main()
