"""Per-table merge checkpoints in BigQuery.

Two different positions exist — keep them apart:
  * Postgres slot confirmed_flush_lsn : how far WAL has been safely written to BigQuery STAGING.
                                        Advanced by the consumer only after staging insert succeeds.
                                        This is the restart point after a crash.
  * merged_lsn (this table)           : how far each TARGET table has been MERGEd from staging.
"""
from google.cloud import bigquery


class CheckpointStore:
    def __init__(self, client: bigquery.Client, table: str):
        self.client = client
        self.table = table

    def get(self, table_key: str) -> int:
        rows = list(self.client.query(
            f"SELECT merged_lsn FROM `{self.table}` WHERE table_key = @k",
            job_config=bigquery.QueryJobConfig(query_parameters=[
                bigquery.ScalarQueryParameter("k", "STRING", table_key)]),
        ).result())
        return rows[0].merged_lsn if rows else -1

    def set(self, table_key: str, lsn: int) -> None:
        self.client.query(
            f"""
            MERGE `{self.table}` c
            USING (SELECT @k AS table_key, @l AS merged_lsn) s
            ON c.table_key = s.table_key
            WHEN MATCHED THEN UPDATE SET merged_lsn = s.merged_lsn, updated_at = CURRENT_TIMESTAMP()
            WHEN NOT MATCHED THEN INSERT (table_key, merged_lsn, updated_at)
                                  VALUES (s.table_key, s.merged_lsn, CURRENT_TIMESTAMP())
            """,
            job_config=bigquery.QueryJobConfig(query_parameters=[
                bigquery.ScalarQueryParameter("k", "STRING", table_key),
                bigquery.ScalarQueryParameter("l", "INT64", lsn)]),
        ).result()

    def clear(self) -> None:
        self.client.query(f"DELETE FROM `{self.table}` WHERE TRUE").result()
