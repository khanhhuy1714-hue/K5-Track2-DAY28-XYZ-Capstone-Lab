"""Runtime configuration for the lakehouse pipeline service."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    pipeline_token: str
    # Storage: either s3://<bucket> (MinIO) or a local directory path (for tests)
    lake_base_uri: str
    minio_endpoint: str
    minio_access_key: str
    minio_secret_key: str
    minio_region: str
    lake_bucket: str

    # Kafka
    kafka_bootstrap_servers: str
    kafka_topics: tuple[str, ...]
    kafka_poll_timeout_ms: int
    kafka_max_batch_rows: int

    # Postgres (serving.account_features via least-privilege `ingest` role)
    pg_dsn: str
    pg_host: str
    pg_port: int
    pg_database: str
    pg_user: str
    pg_password: str

    # LiteLLM embeddings
    litellm_url: str
    litellm_api_key: str
    embed_model: str
    embed_dim: int
    embed_batch_size: int

    # Qdrant
    qdrant_url: str
    qdrant_api_key: str
    qdrant_collection: str

    # Local source files & contracts
    docs_source_path: Path
    silver_contract_path: Path
    docs_contract_path: Path

    @property
    def is_s3(self) -> bool:
        return self.lake_base_uri.startswith("s3://")

    @classmethod
    def from_env(cls) -> "Settings":
        lake_bucket = os.getenv("LAKE_BUCKET", "lake")
        lake_base_uri = os.getenv("LAKE_BASE_URI", f"s3://{lake_bucket}")
        topics_raw = os.getenv(
            "KAFKA_TOPICS",
            "vin.crm.accounts,vin.erp.orders,vin.erp.credit_requests",
        )
        topics = tuple(t.strip() for t in topics_raw.split(",") if t.strip())

        default_contracts_dir = Path(os.getenv("CONTRACTS_DIR", "/app/contracts"))
        if not default_contracts_dir.exists():
            # Fallback to repo root when running locally outside Docker
            repo_root = Path(__file__).resolve().parents[3]
            default_contracts_dir = repo_root / "contracts"

        litellm_key = os.getenv("LITELLM_PIPELINE_KEY", "")
        if not litellm_key:
            key_file = Path(os.getenv("LITELLM_API_KEY_FILE", "/keys/embed/key"))
            if key_file.is_file():
                litellm_key = key_file.read_text(encoding="utf-8").strip()
        if not litellm_key:
            litellm_key = os.getenv("LITELLM_MASTER_KEY", "")

        return cls(
            pipeline_token=os.getenv("PIPELINE_TOKEN", ""),
            lake_base_uri=lake_base_uri.rstrip("/"),
            minio_endpoint=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
            minio_access_key=os.getenv("MINIO_ACCESS_KEY", os.getenv("MINIO_ROOT_USER", "day28")),
            minio_secret_key=os.getenv("MINIO_SECRET_KEY", os.getenv("MINIO_ROOT_PASSWORD", "")),
            minio_region=os.getenv("MINIO_REGION", "us-east-1"),
            lake_bucket=lake_bucket,
            kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            kafka_topics=topics,
            kafka_poll_timeout_ms=int(os.getenv("KAFKA_POLL_TIMEOUT_MS", "2000")),
            kafka_max_batch_rows=int(os.getenv("KAFKA_MAX_BATCH_ROWS", "10000")),
            pg_dsn=os.getenv("INGEST_PG_DSN", ""),
            pg_host=os.getenv("PGHOST", "postgres"),
            pg_port=int(os.getenv("PGPORT", "5432")),
            pg_database=os.getenv("PGDATABASE", "capstone"),
            pg_user=os.getenv("INGEST_DB_USER", "ingest"),
            pg_password=os.getenv("INGEST_DB_PASSWORD", os.getenv("PG_ADMIN_PASSWORD", "")),
            litellm_url=os.getenv("LITELLM_URL", "http://litellm:4000").rstrip("/"),
            litellm_api_key=litellm_key,
            embed_model=os.getenv("EMBED_MODEL", "embed"),
            embed_dim=int(os.getenv("EMBED_DIM", "384")),
            embed_batch_size=int(os.getenv("EMBED_BATCH_SIZE", "16")),
            qdrant_url=os.getenv("QDRANT_URL", "http://qdrant:6333").rstrip("/"),
            qdrant_api_key=os.getenv("QDRANT_API_KEY", ""),
            qdrant_collection=os.getenv("QDRANT_COLLECTION", "docs"),
            docs_source_path=Path(os.getenv("DOCS_SOURCE_PATH", "/data/generated/documents.json")),
            silver_contract_path=Path(
                os.getenv("SILVER_CONTRACT_PATH", str(default_contracts_dir / "silver_contract.yaml"))
            ),
            docs_contract_path=Path(
                os.getenv("DOCS_CONTRACT_PATH", str(default_contracts_dir / "documents_contract.yaml"))
            ),
        )
