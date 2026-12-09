"""BigQuery setup + writing change events into the append-only staging table."""
import logging
import time
from datetime import datetime, timezone

from google.api_core import exceptions as gexc
from google.cloud import bigquery

from src.settings import Settings

logger = logging.getLogger(__name__)

STAGING_SCHEMA = [
    bigquery.SchemaField("schema_name", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("table_name", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("op", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("lsn", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("seq", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("pk_json", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("row_json", "STRING"),
    bigquery.SchemaField("source", "STRING"),
    bigquery.SchemaField("ingested_at", "TIMESTAMP", mode="REQUIRED"),
]

RETRYABLE = (gexc.ServiceUnavailable, gexc.InternalServerError, gexc.TooManyRequests,
             gexc.BadGateway, gexc.GatewayTimeout, ConnectionError, TimeoutError)


def with_retry(fn, what: str, attempts: int = 8):
    """Exponential backoff for temporary BigQuery failures (2s, 4s ... capped at 60s)."""
    for i in range(1, attempts + 1):
        try:
            return fn()
        except RETRYABLE as e:
            if i == attempts:
                raise
            wait = min(60, 2 ** i)
            logger.warning(f"{what} failed ({e.__class__.__name__}: {e}) — retry {i}/{attempts - 1} in {wait}s")
            time.sleep(wait)


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class BigQueryWriter:
    def __init__(self, s: Settings):
        self.s = s
        self.client = bigquery.Client(project=s.bq_project, location=s.bq_location)

    def setup(self) -> None:
        """Create dataset, staging table and checkpoint table (idempotent)."""
        ds = bigquery.Dataset(f"{self.s.bq_project}.{self.s.bq_dataset}")
        ds.location = self.s.bq_location
        self.client.create_dataset(ds, exists_ok=True)

        staging = bigquery.Table(self.s.staging_table, schema=STAGING_SCHEMA)
        staging.time_partitioning = bigquery.TimePartitioning(field="ingested_at", expiration_ms=7 * 86400 * 1000)
        staging.clustering_fields = ["schema_name", "table_name"]
        self.client.create_table(staging, exists_ok=True)

        self.client.query(f"""
            CREATE TABLE IF NOT EXISTS `{self.s.checkpoint_table}` (
                table_key STRING NOT NULL,
                merged_lsn INT64 NOT NULL,
                updated_at TIMESTAMP
            )""").result()

    def stream_events(self, events: list) -> int:
        """Low-latency path for CDC batches (streaming insert). Raises if any row fails."""
        if not events:
            return 0
        ts = now_iso()
        rows = [e.to_staging_row(ts) for e in events]
        for i in range(0, len(rows), 500):
            chunk = rows[i:i + 500]
            ids = [f"{r['lsn']}-{r['seq']}" for r in chunk]          # best-effort dedupe on retry
            errors = with_retry(
                lambda: self.client.insert_rows_json(self.s.staging_table, chunk, row_ids=ids),
                "BigQuery streaming insert",
            )
            if errors:
                raise RuntimeError(f"BigQuery rejected rows: {errors[:3]}")
        return len(rows)

    def load_events(self, events: list) -> int:
        """Bulk path for the initial snapshot (load job: free, no streaming quota)."""
        if not events:
            return 0
        ts = now_iso()
        rows = [e.to_staging_row(ts) for e in events]
        cfg = bigquery.LoadJobConfig(schema=STAGING_SCHEMA,
                                     write_disposition=bigquery.WriteDisposition.WRITE_APPEND)
        with_retry(lambda: self.client.load_table_from_json(rows, self.s.staging_table, job_config=cfg).result(),
                   "BigQuery load job")
        return len(rows)
