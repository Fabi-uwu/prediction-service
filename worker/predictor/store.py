"""PostgreSQL access for the worker. The table is created by the gateway's
Flyway migration (gateway/src/main/resources/db/migration)."""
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
        with self.conn.transaction():
            rows = self.conn.execute(
                """UPDATE predictions
                      SET status = 'RUNNING', attempts = attempts + 1, worker_id = %s, updated_at = now()
                    WHERE id = ANY(%s::uuid[]) AND status IN ('QUEUED', 'RUNNING')
                RETURNING id, features, attempts""",
                (worker_id, valid),
            ).fetchall()
        return [ClaimedJob(str(r[0]), r[1], r[2]) for r in rows]

    def complete(self, results: dict[str, dict]) -> None:
        with self.conn.transaction():
            with self.conn.cursor() as cur:
                cur.executemany(
                    """UPDATE predictions
                          SET status = 'DONE', result = %s, completed_at = now(), updated_at = now()
                        WHERE id = %s AND status = 'RUNNING'""",
                    [(Jsonb(res), job_id) for job_id, res in results.items()],
                )

    def fail(self, errors: dict[str, str]) -> None:
        with self.conn.transaction():
            with self.conn.cursor() as cur:
                cur.executemany(
                    """UPDATE predictions
                          SET status = 'FAILED', error = %s, completed_at = now(), updated_at = now()
                        WHERE id = %s AND status = 'RUNNING'""",
                    [(err[:500], job_id) for job_id, err in errors.items()],
                )


def _is_uuid(value: str) -> bool:
    try:
        uuid.UUID(value)
        return True
    except ValueError:
        return False

