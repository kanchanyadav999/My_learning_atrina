"""Applies staged change events to the BigQuery target tables with MERGE.

Correctness rules enforced in SQL:
  * only events newer than the table's merged_lsn checkpoint are considered
  * per primary key, only the latest event (highest lsn, then seq) is applied
  * a target row is only changed if the event's lsn >= the row's current _cdc_lsn
    -> duplicates and older events can never overwrite newer data (idempotent)
  * D deletes the row; I/U/S upsert it
  * columns missing from an UPDATE (unchanged TOAST values) keep their current value
"""
import logging

from google.cloud import bigquery

from src.bigquery.types import bq_column_name
from src.checkpoint.store import CheckpointStore
from src.metadata.discovery import TableMeta
from src.settings import Settings

logger = logging.getLogger(__name__)

CLUSTERABLE = {"INT64", "STRING", "DATE", "DATETIME", "TIMESTAMP", "BOOL", "BIGNUMERIC"}
META_COLS = [("_cdc_lsn", "INT64"), ("_cdc_op", "STRING"), ("_cdc_updated_at", "TIMESTAMP")]


class SchemaConflict(Exception):
    pass


def _json_path(col: str) -> str:
    return '$."' + col.replace('"', '\\"') + '"'


def _cast(src: str, col: str, bq_type: str) -> str:
    return f"CAST(JSON_VALUE({src}, '{_json_path(col)}') AS {bq_type})"


class Merger:
    def __init__(self, s: Settings, client: bigquery.Client, checkpoints: CheckpointStore):
        self.s = s
        self.client = client
        self.checkpoints = checkpoints

    def target_id(self, meta: TableMeta) -> str:
        return f"{self.s.bq_project}.{self.s.bq_dataset}.{meta.target_table}"

    # ---------- schema management (DDL kept separate from DML) ----------
    def ensure_target(self, meta: TableMeta) -> None:
        tid = self.target_id(meta)
        wanted = [(bq_column_name(c), meta.bq_type(c)) for c in meta.columns] + META_COLS

        try:
            table = self.client.get_table(tid)
        except Exception:
            schema = [bigquery.SchemaField(n, t) for n, t in wanted]
            table = bigquery.Table(tid, schema=schema)
            cluster = [bq_column_name(c) for c in meta.pk if meta.bq_type(c) in CLUSTERABLE][:4]
            if cluster:
                table.clustering_fields = cluster
            self.client.create_table(table, exists_ok=True)
            logger.info(f"Created target table {tid}")
            return

        existing = {f.name: f.field_type for f in table.schema}
        type_alias = {"INTEGER": "INT64", "FLOAT": "FLOAT64", "BOOLEAN": "BOOL"}
        new_fields = []
        for name, bq_type in wanted:
            if name not in existing:
                new_fields.append(bigquery.SchemaField(name, bq_type))
            elif type_alias.get(existing[name], existing[name]) != bq_type:
                raise SchemaConflict(
                    f"{meta.key}.{name}: BigQuery type {existing[name]} != source-mapped type {bq_type}. "
                    f"Type changes need a manual migration — merging paused for this table.")
        if new_fields:
            table.schema = list(table.schema) + new_fields
            self.client.update_table(table, ["schema"])
            logger.info(f"Schema evolution: added {[f.name for f in new_fields]} to {tid}")

    # ---------- data ----------
    def merge_table(self, meta: TableMeta) -> int:
        """Merge all not-yet-merged staged events for one table. Returns the new merged_lsn (or -1)."""
        self.ensure_target(meta)
        merged = self.checkpoints.get(meta.key)

        upto_rows = list(self.client.query(
            f"""SELECT MAX(lsn) AS upto FROM `{self.s.staging_table}`
                WHERE schema_name = @s AND table_name = @t AND lsn > @m""",
            job_config=self._params(meta, merged)).result())
        upto = upto_rows[0].upto
        if upto is None:
            return merged

        cols = list(meta.columns)
        on = " AND ".join(f"t.`{bq_column_name(k)}` = {_cast('s.pk_json', k, meta.bq_type(k))}" for k in meta.pk)
        update_set = ", ".join(
            f"`{bq_column_name(c)}` = CASE WHEN JSON_QUERY(s.row_json, '{_json_path(c)}') IS NULL "
            f"THEN t.`{bq_column_name(c)}` ELSE {_cast('s.row_json', c, meta.bq_type(c))} END"
            for c in cols if c not in meta.pk
        )
        meta_set = "_cdc_lsn = s.lsn, _cdc_op = s.op, _cdc_updated_at = CURRENT_TIMESTAMP()"
        update_set = f"{update_set}, {meta_set}" if update_set else meta_set
        insert_cols = ", ".join(f"`{bq_column_name(c)}`" for c in cols) + ", _cdc_lsn, _cdc_op, _cdc_updated_at"
        insert_vals = ", ".join(_cast("s.row_json", c, meta.bq_type(c)) for c in cols) + \
            ", s.lsn, s.op, CURRENT_TIMESTAMP()"

        sql = f"""
        MERGE `{self.target_id(meta)}` t
        USING (
          SELECT op, lsn, seq, pk_json, row_json
          FROM `{self.s.staging_table}`
          WHERE schema_name = @s AND table_name = @t AND lsn > @m AND lsn <= @u
          QUALIFY ROW_NUMBER() OVER (PARTITION BY pk_json ORDER BY lsn DESC, seq DESC) = 1
        ) s
        ON {on}
        WHEN MATCHED AND s.op = 'D' AND s.lsn >= IFNULL(t._cdc_lsn, -1) THEN DELETE
        WHEN MATCHED AND s.op != 'D' AND s.lsn >= IFNULL(t._cdc_lsn, -1) THEN UPDATE SET {update_set}
        WHEN NOT MATCHED AND s.op != 'D' THEN INSERT ({insert_cols}) VALUES ({insert_vals})
        """
        job = self.client.query(sql, job_config=self._params(meta, merged, upto))
        job.result()
        self.checkpoints.set(meta.key, upto)
        logger.info(f"MERGE {meta.key}: {job.num_dml_affected_rows or 0} row(s) affected, merged_lsn={upto}")
        return upto

    @staticmethod
    def _params(meta: TableMeta, merged: int, upto: int | None = None):
        params = [bigquery.ScalarQueryParameter("s", "STRING", meta.schema),
                  bigquery.ScalarQueryParameter("t", "STRING", meta.table),
                  bigquery.ScalarQueryParameter("m", "INT64", merged)]
        if upto is not None:
            params.append(bigquery.ScalarQueryParameter("u", "INT64", upto))
        return bigquery.QueryJobConfig(query_parameters=params)
