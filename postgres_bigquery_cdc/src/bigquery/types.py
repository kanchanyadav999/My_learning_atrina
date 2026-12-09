"""PostgreSQL -> BigQuery type mapping and value normalisation.

Every value is normalised to a STRING (or None) before it goes into the staging table.
The MERGE then CASTs it to the target column's BigQuery type. One format for both
snapshot rows (psycopg2 Python objects) and WAL rows (wal2json JSON values).
"""
import json
import re
from datetime import date, datetime, timezone
from decimal import Decimal

PG_TO_BQ = {
    "smallint": "INT64", "integer": "INT64", "bigint": "INT64",
    "numeric": "BIGNUMERIC", "decimal": "BIGNUMERIC",
    "real": "FLOAT64", "double precision": "FLOAT64",
    "boolean": "BOOL",
    "date": "DATE",
    "timestamp without time zone": "DATETIME",
    "timestamp with time zone": "TIMESTAMP",
    # everything else (text, varchar, uuid, json, jsonb, arrays, bytea, time, enums...) -> STRING
}


def pg_to_bq(pg_data_type: str) -> str:
    return PG_TO_BQ.get(pg_data_type.lower(), "STRING")


def bq_column_name(pg_name: str) -> str:
    """BigQuery column names: letters, digits, underscores; can't start with a digit."""
    name = re.sub(r"[^A-Za-z0-9_]", "_", pg_name)
    return f"_{name}" if name[:1].isdigit() else name


_OFFSET_SHORT = re.compile(r"([+-]\d{2})$")          # '+00'  -> '+00:00'
_OFFSET_NOCOLON = re.compile(r"([+-]\d{2})(\d{2})$")  # '+0530' -> '+05:30'


def _parse_pg_timestamptz(value: str) -> str:
    s = value.strip().replace(" ", "T", 1)
    s = _OFFSET_NOCOLON.sub(r"\1:\2", s)
    s = _OFFSET_SHORT.sub(r"\1:00", s)
    return datetime.fromisoformat(s).astimezone(timezone.utc).isoformat()


def normalize(value, bq_type: str):
    """Python / wal2json value -> canonical string for staging (None stays None)."""
    if value is None:
        return None

    if bq_type == "TIMESTAMP":
        if isinstance(value, datetime):
            dt = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
            return dt.astimezone(timezone.utc).isoformat()
        return _parse_pg_timestamptz(str(value))

    if bq_type == "DATETIME":
        if isinstance(value, datetime):
            return value.replace(tzinfo=None).isoformat(sep=" ")
        return str(value).strip()

    if bq_type == "DATE":
        if isinstance(value, (date, datetime)):
            return value.isoformat()[:10]
        return str(value).strip()[:10]

    if bq_type == "BOOL":
        if isinstance(value, bool):
            return "true" if value else "false"
        return "true" if str(value).lower() in ("t", "true", "1", "y", "yes") else "false"

    if bq_type in ("INT64", "BIGNUMERIC", "FLOAT64"):
        if isinstance(value, Decimal):
            return format(value, "f")
        return str(value)

    # STRING family
    if isinstance(value, (dict, list)):
        return json.dumps(value, default=str, separators=(",", ":"))
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "\\x" + bytes(value).hex()
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return str(value)
