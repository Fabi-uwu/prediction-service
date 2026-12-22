"""Fixtures. Integration tests need a real PostgreSQL and Redis:
TEST_DATABASE_URL (postgresql://...) and TEST_REDIS_URL; they are skipped otherwise.
The schema comes from the gateway's Flyway migration so both sides share one definition."""
import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "worker"))
MIGRATION = ROOT / "gateway/src/main/resources/db/migration/V1__create_predictions.sql"
MODEL = ROOT / "model/artifacts/model.joblib"


@pytest.fixture(scope="session")
def predictor():
    from predictor.model import Predictor

    if not MODEL.exists():
        pytest.skip("model not trained; run model/train.py")
    return Predictor(str(MODEL))


@pytest.fixture
def db():
    import psycopg

    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        pytest.skip("TEST_DATABASE_URL not set")
    conn = psycopg.connect(url, autocommit=True)
    conn.execute("DROP TABLE IF EXISTS predictions")
    conn.execute(MIGRATION.read_text())
    yield conn
    conn.close()


@pytest.fixture
def redis_client():
    import redis

    url = os.environ.get("TEST_REDIS_URL")
    if not url:
        pytest.skip("TEST_REDIS_URL not set")
    client = redis.Redis.from_url(url, decode_responses=True)
    client.flushdb()
    yield client
    client.flushdb()
