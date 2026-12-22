"""Worker against real PostgreSQL + Redis: processing, duplicates, poison jobs,
retries, and recovery after a crash."""
import uuid

from psycopg.types.json import Jsonb

from predictor.config import Config
from predictor.jobqueue import JOBS, JobQueue, processing_key
from predictor.store import PredictionStore
from predictor.worker import Worker

FEATURES = {"distance_km": 30.0, "weight_kg": 1.0, "hour": 9, "day_of_week": 2, "carrier_load": 0.3, "weather": "clear"}


def make_worker(db, redis_client, predictor, worker_id="w1", max_attempts=3) -> Worker:
    cfg = Config(redis_url="", database_url="", model_path="", worker_id=worker_id,
                 batch_size=16, max_attempts=max_attempts, heartbeat_ttl_s=5)
    return Worker(cfg, JobQueue(redis_client, worker_id), PredictionStore(db), predictor)


def enqueue(db, redis_client, features=FEATURES, attempts=0) -> str:
    job_id = str(uuid.uuid4())
    db.execute("INSERT INTO predictions (id, status, features, attempts) VALUES (%s, 'QUEUED', %s, %s)",
               (job_id, Jsonb(features), attempts))
    redis_client.lpush(JOBS, job_id)
    return job_id


def row(db, job_id):
    return db.execute("SELECT status, result, error, attempts FROM predictions WHERE id = %s", (job_id,)).fetchone()


def test_processes_a_batch_and_acks(db, redis_client, predictor):
    ids = [enqueue(db, redis_client) for _ in range(20)]
    w = make_worker(db, redis_client, predictor)

    claimed = w.queue.claim(16, block_s=0.1)
    assert len(claimed) == 16  # micro-batch: one blocking pop, then non-blocking ones
    w.process(claimed)
    w.process(w.queue.claim(16, block_s=0.1))

    for job_id in ids:
        status, result, _, attempts = row(db, job_id)
        assert status == "DONE"
        assert result["model_version"] == predictor.version
        assert attempts == 1
    assert redis_client.llen(processing_key("w1")) == 0
    assert redis_client.llen(JOBS) == 0


def test_duplicate_delivery_of_finished_job_is_a_no_op(db, redis_client, predictor):
    job_id = enqueue(db, redis_client)
    w = make_worker(db, redis_client, predictor)
    w.process(w.queue.claim(1, 0.1))
    first = row(db, job_id)

    redis_client.lpush(JOBS, job_id)  # e.g. the sweeper pushed it again
    w.process(w.queue.claim(1, 0.1))

    assert row(db, job_id) == first  # same result, attempts not bumped
    assert w.processed == 1


def test_invalid_features_fail_only_that_job(db, redis_client, predictor):
    bad = enqueue(db, redis_client, {**FEATURES, "hour": 99})
    good = enqueue(db, redis_client)
    w = make_worker(db, redis_client, predictor)
    w.process(w.queue.claim(16, 0.1))

    assert row(db, bad)[0] == "FAILED"
    assert "hour" in row(db, bad)[2]
    assert row(db, good)[0] == "DONE"


def test_job_is_abandoned_after_max_attempts(db, redis_client, predictor):
    job_id = enqueue(db, redis_client, attempts=3)  # already tried 3 times
    w = make_worker(db, redis_client, predictor, max_attempts=3)
    w.process(w.queue.claim(1, 0.1))

    status, _, error, attempts = row(db, job_id)
    assert status == "FAILED"
    assert attempts == 4
    assert "gave up" in error


def test_garbage_ids_in_queue_are_dropped(db, redis_client, predictor):
    redis_client.lpush(JOBS, "not-a-uuid")
    w = make_worker(db, redis_client, predictor)
    w.process(w.queue.claim(1, 0.1))
    assert redis_client.llen(processing_key("w1")) == 0


def test_restart_resumes_jobs_left_in_own_processing_list(db, redis_client, predictor):
    ids = [enqueue(db, redis_client) for _ in range(3)]
    crashed = make_worker(db, redis_client, predictor, worker_id="w9")
    crashed.queue.claim(16, 0.1)  # claimed, then the process "dies" before processing

    restarted = make_worker(db, redis_client, predictor, worker_id="w9")
    restarted.stopping.set()  # run() handles leftovers, then exits the loop at once
    restarted.run()

    assert all(row(db, i)[0] == "DONE" for i in ids)
    assert redis_client.llen(processing_key("w9")) == 0


def test_completion_is_published(db, redis_client, predictor):
    job_id = enqueue(db, redis_client)
    sub = redis_client.pubsub()
    sub.subscribe("prediction-done")
    sub.get_message(timeout=1)  # subscription confirmation

    w = make_worker(db, redis_client, predictor)
    w.process(w.queue.claim(1, 0.1))

    msg = sub.get_message(timeout=2)
    assert msg and msg["data"] == job_id


def test_store_never_leaves_a_transaction_open(db, redis_client, predictor):
    # A worker frozen mid-transaction would hold row locks and block the others.
    from psycopg.pq import TransactionStatus

    ids = [enqueue(db, redis_client) for _ in range(3)]
    store = PredictionStore(db)
    jobs = store.start(ids, "w1")
    assert db.info.transaction_status == TransactionStatus.IDLE
    store.complete({jobs[0].id: {"late": False}})
    store.fail({jobs[1].id: "bad input"})
    assert db.info.transaction_status == TransactionStatus.IDLE
    assert row(db, jobs[0].id)[0] == "DONE" and row(db, jobs[1].id)[0] == "FAILED"
