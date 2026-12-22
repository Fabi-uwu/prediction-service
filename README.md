# prediction-service — distributed ML inference with no lost jobs

A multi-tier service that scores parcel deliveries for **late-delivery risk**.
A **Spring Boot** gateway accepts requests and stores them in **PostgreSQL**,
a reliable **Redis** queue distributes them, and horizontally scalable
**Python** workers run batched inference with a scikit-learn model. Workers can
crash, hang or be scaled up and down at any time without losing or duplicating
a result.

```
 client ──HTTP──► gateway (Java 21, Spring Boot) ──INSERT──► PostgreSQL (source of truth)
                     │  ▲                                       ▲
               LPUSH │  │ pub/sub "prediction-done"              │ UPDATE ... WHERE status='RUNNING'
                     ▼  │                                       │
                  Redis: jobs ──BLMOVE──► processing:<worker> ──► worker 1..N (Python, scikit-learn)
                     ▲                         │                     │ heartbeat:<worker> (TTL)
                     └── re-queue when a worker's heartbeat expires ◄┘
```

## Results

Measured on one Apple M4 laptop (10 cores) that runs everything: gateway,
PostgreSQL, Redis, the workers and 48 load-generating processes. Each request
is a full round trip (`POST ?waitMs=`): HTTP → insert → queue → batched
inference → update → pub/sub → HTTP response.

| Workers | Predictions/s | p50 | p99 | Scaling efficiency |
|---|---|---|---|---|
| 1 | 778 | 53 ms | 146 ms | 100% |
| 2 | 1,400 | 30 ms | 65 ms | 90% |
| 4 | 1,499 | 28 ms | 77 ms | 48% |
| 8 | 1,193 | 26 ms | 140 ms | 19% |

Workers scale almost linearly from 1 to 2. After that the bottleneck is the
shared machine: at 4 workers each worker uses ~10% CPU while the gateway caps
out near 1.2–1.5k submissions/s. The gateway is stateless, so the next step is
more gateway replicas on more machines, not more workers on this one.

**Model** (`model/artifacts/metrics.json`, written by `model/train.py`; held-out 25%): ROC AUC **0.786** for gradient
boosting vs **0.733** for a logistic-regression baseline. The data is synthetic,
generated from a known function, so the best achievable AUC is known: **0.790**.
The model is within 0.004 of that ceiling.

## How it stays correct

| Failure | What happens |
|---|---|
| Worker crashes or hangs mid-batch | Its job ids stay in `processing:<worker>`. When its heartbeat key expires, the gateway moves them back to `jobs` with atomic `RPOPLPUSH`. |
| A stale worker wakes up later | Results are written `WHERE status = 'RUNNING'`, so a late duplicate can never overwrite a finished job (exactly-once recording, at-least-once delivery). |
| Redis loses the push (outage, restart) | The row is written to PostgreSQL *before* the push. A sweeper re-pushes jobs that are `QUEUED` too long **and** absent from the queue (`LPOS`), so a long backlog is never re-pushed. |
| A job keeps failing (poison message) | `attempts` is counted per claim; after 3 the job is marked `FAILED` with a reason instead of looping forever. |
| Client retries a request | `Idempotency-Key` header: same key + same body returns the original job, same key + different body is `409`. Enforced by a unique index, so it is race-free. |
| Worker freezes in the middle of a database write | Every write is one autocommit statement, never an explicit BEGIN/COMMIT, so a frozen process cannot leave rows locked for the other workers. (The first CI run on Linux caught exactly this: a worker frozen between `UPDATE` and `COMMIT` stalled the rest of the cluster.) |
| Invalid input | Validated at the API (Bean Validation, `400` listing every bad field) and again in the worker, which treats database rows as external input. |

Waiting for a result does not poll the database: the gateway registers a
future, the worker publishes the id on a Redis channel after committing, and
the future completes. A lost notification only costs the waiter its timeout,
after which it reads the database.

## API

```bash
# queue a prediction and wait up to 5 s for the answer
curl -X POST 'localhost:8080/v1/predictions?waitMs=5000' \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: order-1042' \
  -d '{"distance_km":120,"weight_kg":3.5,"hour":18,"day_of_week":5,"carrier_load":0.9,"weather":"storm"}'
```
```json
{"id":"f32273e1-...","status":"DONE","attempts":1,
 "result":{"late":true,"late_probability":0.9467,"model_version":"e6e8cd45ced9"}, ...}
```

`GET /v1/predictions/{id}?waitMs=` reads (or long-polls) a job. Status codes:
`202` queued, `200` finished or idempotent replay, `400` invalid input, `404`, `409`.

## Testing

| Suite | Count | What it covers |
|---|---|---|
| `PredictionControllerTest` (MockMvc) | 11 | Status codes, Location header, per-field validation errors, malformed JSON, bad headers, no internal details in 500s |
| `PredictionServiceTest` (Mockito) | 9 | Insert-before-enqueue, idempotent replay and conflict, Redis down, register-before-push ordering, long-poll timeout |
| `GatewayIntegrationTest` (real PostgreSQL + Redis) | 7 | 16 concurrent requests with one key create one job; dead-worker re-queue leaves live workers alone; sweeper re-pushes lost jobs but not merely slow ones; long-poll wakes on pub/sub |
| `worker/tests` (pytest, real PostgreSQL + Redis) | 22 | Feature validation (parametrized), batch scoring, duplicate delivery is a no-op, poison jobs, max attempts, crash recovery of own processing list, completion events, no open transactions |
| `tests/e2e_test.py` | 1 | Real stack with 3 workers: one is frozen with `SIGSTOP` while holding jobs, the others finish all 600, the frozen one is resumed, and every stored result is checked against the model |

CI runs all of it against PostgreSQL and Redis service containers, and also
builds the Docker images and smoke-tests `docker compose`.

### Performance bugs found with the load test

- **OpenMP oversubscription, 40x.** scikit-learn's thread pool started a thread
  per core for every small batch: 78 ms per batch instead of 2 ms, with workers
  fighting over the same cores. The fix limits native threads to one per worker
  process, and it must run *after* the model loads, because threadpoolctl only
  affects libraries already loaded. A first attempt placed it before and had no effect.
- **Sweeper feedback loop.** Re-pushing every job `QUEUED` for longer than N
  seconds multiplies the work exactly when there is a backlog. It now pushes
  only ids missing from Redis.
- **Measurement errors.** The load test originally counted process start-up
  and model loading as part of the run. It now waits for readiness (worker
  heartbeats) before starting the clock.

## Run it

```bash
docker compose up --build --scale worker=4
```

Or locally (PostgreSQL and Redis running):

```bash
python -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python model/train.py
mvn -f gateway package                       # unit tests; integration tests need IT_DATABASE_URL
DATABASE_URL=jdbc:postgresql://localhost:5432/predictions java -jar gateway/target/prediction-gateway-1.0.0.jar
cd worker && ../.venv/bin/python -m predictor.worker   # start as many as you like
.venv/bin/python loadtest/scaling.py --workers 1,2,4   # needs E2E_DATABASE_URL / E2E_REDIS_URL
```

## Limitations

- The gateway is the throughput ceiling on one machine. It is stateless and can
  be replicated behind a load balancer; that setup is not benchmarked here.
- Results can be one heartbeat TTL late after a worker hangs (3–5 s by default).
- If Redis loses its data *and* the worker holding a job dies at the same time,
  that job stays `RUNNING`; the sweeper only repairs `QUEUED` rows. Re-queueing
  `RUNNING` rows whose worker has no heartbeat would close this gap.
- Concurrent long-polls on the same job share one completion future; if one
  times out first, the others fall back to their own timeout (still correct, just late).
- The model is trained on synthetic data. The pipeline (versioned artifact,
  holdout metrics, baseline comparison) is the point, not the dataset.

## Security notes

This is a portfolio project meant to run locally or in a private network:

- No authentication or rate limiting on the API. Put it behind an API gateway
  or add Spring Security before exposing it.
- `pred`/`pred` are development credentials for Docker Compose and CI only;
  real deployments should inject secrets through the environment.
- What it does do: parameterized SQL everywhere, input validation at the API
  and again in the worker, no internal details in error responses, non-root
  containers, and model artifacts loaded only from the service's own training step.
