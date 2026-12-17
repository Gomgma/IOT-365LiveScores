from dataclasses import dataclass
import os


@dataclass(frozen=True)
class Settings:
    """Application configuration loaded from environment variables with defaults."""

    host: str = os.getenv("APP_HOST", "0.0.0.0")
    port: int = int(os.getenv("APP_PORT", "8000"))

    postgres_dsn: str = os.getenv(
        "POSTGRES_DSN",
        "postgresql://livescores:livescores@localhost:5432/livescores",
    )
    redis_url: str = os.getenv("REDIS_URL", "redis://localhost:6379/0")

    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    kafka_topic: str = os.getenv("KAFKA_TOPIC", "match_updates")
    kafka_partitions: int = int(os.getenv("KAFKA_PARTITIONS", "12"))
    kafka_consumer_group: str = os.getenv("KAFKA_CONSUMER_GROUP", "score-consumer")

    db_flush_interval_sec: float = float(os.getenv("DB_FLUSH_INTERVAL_SEC", "1.0"))
    finished_ttl_sec: int = int(os.getenv("FINISHED_TTL_SEC", "86400"))
    max_batch_size: int = 5000


settings = Settings()
