import os
import socket
from dataclasses import dataclass


@dataclass(frozen=True)
class Config:
    redis_url: str
    database_url: str
    model_path: str
    worker_id: str
    batch_size: int
    max_attempts: int
    heartbeat_ttl_s: int

    @staticmethod
    def from_env() -> "Config":
        cfg = Config(
            redis_url=os.environ.get("REDIS_URL", "redis://localhost:6379/0"),
            database_url=os.environ.get("DATABASE_URL", "postgresql://pred:pred@localhost:5432/predictions"),
            model_path=os.environ.get("MODEL_PATH", "model/artifacts/model.joblib"),
            worker_id=os.environ.get("WORKER_ID", f"{socket.gethostname()}-{os.getpid()}"),
            batch_size=int(os.environ.get("BATCH_SIZE", "32")),
            max_attempts=int(os.environ.get("MAX_ATTEMPTS", "3")),
            heartbeat_ttl_s=int(os.environ.get("HEARTBEAT_TTL_S", "5")),
        )
        if cfg.batch_size < 1 or cfg.max_attempts < 1 or cfg.heartbeat_ttl_s < 2:
            raise ValueError("BATCH_SIZE and MAX_ATTEMPTS must be >= 1, HEARTBEAT_TTL_S >= 2")
        if ":" in cfg.worker_id or not cfg.worker_id:
            raise ValueError("WORKER_ID must be non-empty and contain no ':'")
        return cfg
