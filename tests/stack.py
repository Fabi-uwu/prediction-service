"""Starts the real stack (gateway jar + N Python workers) against an existing
PostgreSQL and Redis, for the end-to-end test and the load test."""
import http.client
import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import redis

ROOT = Path(__file__).resolve().parent.parent
JAR = ROOT / "gateway/target/prediction-gateway-1.0.0.jar"
PYTHON = sys.executable


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Stack:
    def __init__(self, jdbc_url: str, pg_url: str, redis_url: str, heartbeat_ttl_s: int = 3, batch_size: int = 32):
        if not JAR.exists():
            raise SystemExit(f"{JAR} missing: run `mvn -f gateway package -DskipTests` first")
        self.port = free_port()
        self.pg_url = pg_url
        self.redis_url = redis_url
        self.heartbeat_ttl_s = heartbeat_ttl_s
        self.batch_size = batch_size
        self.workers: dict[str, subprocess.Popen] = {}
        env = {**os.environ, "PORT": str(self.port), "DATABASE_URL": jdbc_url, "REDIS_URL": redis_url,
               "PREDICTIONS_MAINTENANCE_INTERVAL_MS": "1000"}
        self.gateway = subprocess.Popen(["java", "-jar", str(JAR)], env=env,
                                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self._wait_healthy()

    def _wait_healthy(self, timeout: float = 60) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.gateway.poll() is not None:
                raise RuntimeError("gateway exited during startup")
            try:
                status, _ = self.request("GET", "/actuator/health")
                if status == 200:
                    return
            except OSError:
                pass
            time.sleep(0.25)
        raise TimeoutError("gateway did not become healthy")

    def start_worker(self, worker_id: str) -> subprocess.Popen:
        env = {**os.environ, "DATABASE_URL": self.pg_url, "REDIS_URL": self.redis_url, "WORKER_ID": worker_id,
               "MODEL_PATH": str(ROOT / "model/artifacts/model.joblib"), "BATCH_SIZE": str(self.batch_size),
               "HEARTBEAT_TTL_S": str(self.heartbeat_ttl_s)}
        proc = subprocess.Popen([PYTHON, "-m", "predictor.worker"], cwd=ROOT / "worker", env=env,
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.workers[worker_id] = proc
        return proc

    def wait_workers_ready(self, timeout: float = 60) -> None:
        """A worker writes its heartbeat only after loading the model, so this
        waits until every started worker can actually take jobs."""
        r = redis.Redis.from_url(self.redis_url)
        deadline = time.time() + timeout
        while time.time() < deadline:
            if all(r.exists(f"heartbeat:{w}") for w in self.workers):
                return
            if any(p.poll() is not None for p in self.workers.values()):
                raise RuntimeError("a worker exited during startup")
            time.sleep(0.1)
        raise TimeoutError("workers did not become ready")

    def stop_worker(self, worker_id: str) -> None:
        proc = self.workers.pop(worker_id)
        proc.terminate()
        proc.wait(timeout=10)

    def request(self, method: str, path: str, body: dict | None = None, conn=None) -> tuple[int, dict]:
        own = conn is None
        conn = conn or http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)
        try:
            payload = json.dumps(body) if body is not None else None
            conn.request(method, path, body=payload, headers={"Content-Type": "application/json"})
            resp = conn.getresponse()
            data = resp.read()
            return resp.status, (json.loads(data) if data else {})
        finally:
            if own:
                conn.close()

    def close(self) -> None:
        for proc in [*self.workers.values(), self.gateway]:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
        self.workers.clear()


def env_urls() -> tuple[str, str, str]:
    """(jdbc url, postgres url, redis url) from E2E_* environment variables."""
    pg = os.environ.get("E2E_DATABASE_URL", "postgresql://pred:pred@127.0.0.1:5432/predictions")
    redis_url = os.environ.get("E2E_REDIS_URL", "redis://127.0.0.1:6379/0")
    rest = pg.split("://", 1)[1]
    creds, hostpart = rest.split("@", 1)
    user, password = creds.split(":", 1)
    jdbc = f"jdbc:postgresql://{hostpart}?user={user}&password={password}"
    return jdbc, pg, redis_url
