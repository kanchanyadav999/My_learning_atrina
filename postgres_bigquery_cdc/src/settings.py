"""Central settings, read once from environment variables (.env supported)."""
import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()


def _req(key: str) -> str:
    val = os.environ.get(key, "").strip()
    if not val:
        raise RuntimeError(f"Missing required environment variable: {key}")
    return val


def _pg_password() -> str:
    """PG_PASSWORD directly, or fetched from Secret Manager via PG_PASSWORD_SECRET."""
    if os.environ.get("PG_PASSWORD", "").strip():
        return os.environ["PG_PASSWORD"]
    secret = _req("PG_PASSWORD_SECRET")
    from google.cloud import secretmanager
    client = secretmanager.SecretManagerServiceClient()
    return client.access_secret_version(name=secret).payload.data.decode("utf-8")


@dataclass(frozen=True)
class Settings:
    pg_host: str
    pg_port: int
    pg_db: str
    pg_user: str
    pg_password: str
    pg_sslmode: str
    slot_name: str
    tables_config: str
    batch_max_events: int
    batch_max_seconds: float
    merge_every_seconds: float
    bq_project: str
    bq_dataset: str
    bq_location: str

    @property
    def staging_table(self) -> str:
        return f"{self.bq_project}.{self.bq_dataset}._cdc_events"

    @property
    def checkpoint_table(self) -> str:
        return f"{self.bq_project}.{self.bq_dataset}._cdc_checkpoints"


def load_settings() -> Settings:
    return Settings(
        pg_host=_req("PG_HOST"),
        pg_port=int(os.environ.get("PG_PORT", "5432")),
        pg_db=_req("PG_DB"),
        pg_user=_req("PG_USER"),
        pg_password=_pg_password(),
        pg_sslmode=os.environ.get("PG_SSLMODE", "require"),
        slot_name=os.environ.get("SLOT_NAME", "bq_cdc_slot"),
        tables_config=os.environ.get("TABLES_CONFIG", "config/tables.yaml"),
        batch_max_events=int(os.environ.get("BATCH_MAX_EVENTS", "500")),
        batch_max_seconds=float(os.environ.get("BATCH_MAX_SECONDS", "10")),
        merge_every_seconds=float(os.environ.get("MERGE_EVERY_SECONDS", "30")),
        bq_project=_req("BQ_PROJECT"),
        bq_dataset=os.environ.get("BQ_DATASET", "cdc_demo"),
        bq_location=os.environ.get("BQ_LOCATION", "asia-south1"),
    )
