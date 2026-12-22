"""PostgreSQL access for the worker. The table is created by the gateway's
Flyway migration (gateway/src/main/resources/db/migration).

Every method is a single autocommit statement, never an explicit transaction.
A worker that freezes between BEGIN and COMMIT would keep its rows locked and
stall every other worker that is handed the same jobs; with one statement the
server commits on its own even if the client stops responding."""
import uuid
from dataclasses import dataclass

import psycopg
from psycopg.types.json import Jsonb


@dataclass(frozen=True)
class ClaimedJob:
    id: str
    features: dict
    attempts: int


class PredictionStore:
    def __init__(self, conn: psycopg.Connection):
        self.conn = conn

    def start(self, ids: list[str], worker_id: str) -> list[ClaimedJob]:
        """Marks jobs RUNNING and counts the attempt. Jobs already finished
        (a duplicate delivery) are not returned, so they are never redone."""
        valid = [i for i in ids if _is_uuid(i)]
        rows = self.conn.execute(
            """UPDATE predictions
                  SET status = 'RUNNING', attempts = attempts + 1, worker_id = %s, updated_at = now()
                WHERE id = ANY(%s::uuid[]) AND status IN ('QUEUED', 'RUNNING')
            RETURNING id, features, attempts""",
            (worker_id, valid),
        ).fetchall()
        return [ClaimedJob(str(r[0]), r[1], r[2]) for r in rows]

    def complete(self, results: dict[str, dict]) -> None:
        self.conn.execute(
            """UPDATE predictions p
                  SET status = 'DONE', result = r.result, completed_at = now(), updated_at = now()
                 FROM unnest(%s::uuid[], %s::jsonb[]) AS r(id, result)
                WHERE p.id = r.id AND p.status = 'RUNNING'""",
            (list(results), [Jsonb(v) for v in results.values()]),
        )

    def fail(self, errors: dict[str, str]) -> None:
        self.conn.execute(
            """UPDATE predictions p
                  SET status = 'FAILED', error = r.error, completed_at = now(), updated_at = now()
                 FROM unnest(%s::uuid[], %s::text[]) AS r(id, error)
                WHERE p.id = r.id AND p.status = 'RUNNING'""",
            (list(errors), [e[:500] for e in errors.values()]),
        )


def _is_uuid(value: str) -> bool:
    try:
        uuid.UUID(value)
        return True
    except ValueError:
        return False

