"""Discovers tables, columns and primary keys from the Postgres catalog.

No table names are hardcoded in Python: config/tables.yaml decides which tables
are included, everything else (columns, types, keys) is read from Postgres.
"""
import fnmatch
import logging
from dataclasses import dataclass, field

import yaml

from src.bigquery.types import bq_column_name, pg_to_bq

logger = logging.getLogger(__name__)

COLUMNS_SQL = """
SELECT c.table_schema, c.table_name, c.column_name, c.data_type
FROM information_schema.columns c
JOIN information_schema.tables t
  ON t.table_schema = c.table_schema AND t.table_name = c.table_name
WHERE t.table_type = 'BASE TABLE'
  AND c.table_schema NOT IN ('pg_catalog', 'information_schema')
ORDER BY c.table_schema, c.table_name, c.ordinal_position
"""

PK_SQL = """
SELECT n.nspname, cl.relname, a.attname, array_position(i.indkey::int2[], a.attnum) AS pos
FROM pg_index i
JOIN pg_class cl     ON cl.oid = i.indrelid
JOIN pg_namespace n  ON n.oid = cl.relnamespace
JOIN pg_attribute a  ON a.attrelid = cl.oid AND a.attnum = ANY(i.indkey)
WHERE i.indisprimary
ORDER BY 1, 2, 4
"""


@dataclass
class TableMeta:
    schema: str
    table: str
    columns: dict = field(default_factory=dict)   # pg column name -> pg data_type (ordered)
    pk: list = field(default_factory=list)        # pg column names, in key order

    @property
    def key(self) -> str:
        return f"{self.schema}.{self.table}"

    @property
    def target_table(self) -> str:
        return f"{self.schema}__{self.table}"

    def bq_type(self, col: str) -> str:
        return pg_to_bq(self.columns[col])

    def bq_name(self, col: str) -> str:
        return bq_column_name(col)


def load_rules(path: str) -> tuple[list, list]:
    with open(path) as f:
        cfg = yaml.safe_load(f) or {}
    return cfg.get("include", []) or [], cfg.get("exclude", []) or []


def _selected(key: str, include: list, exclude: list) -> bool:
    return any(fnmatch.fnmatch(key, p) for p in include) and \
        not any(fnmatch.fnmatch(key, p) for p in exclude)


def discover(conn, rules_path: str) -> dict:
    """Returns {"schema.table": TableMeta} for every included table that has a primary key."""
    include, exclude = load_rules(rules_path)
    metas: dict = {}

    with conn.cursor() as cur:
        cur.execute(COLUMNS_SQL)
        for schema, table, col, dtype in cur.fetchall():
            key = f"{schema}.{table}"
            if not _selected(key, include, exclude):
                continue
            metas.setdefault(key, TableMeta(schema, table)).columns[col] = dtype

        cur.execute(PK_SQL)
        for schema, table, col, _ in cur.fetchall():
            key = f"{schema}.{table}"
            if key in metas:
                metas[key].pk.append(col)

    no_pk = [k for k, m in metas.items() if not m.pk]
    for k in no_pk:
        logger.warning(f"SKIPPED (no primary key): {k} — add a PK to replicate it")
        metas.pop(k)

    if not metas:
        raise RuntimeError("No tables selected. Check config/tables.yaml and primary keys.")
    logger.info(f"Replicating {len(metas)} table(s): {sorted(metas)}")
    return metas
