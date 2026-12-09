"""Turns wal2json (format-version 2) messages into ChangeEvents.

One wal2json v2 message = one row change, or a transaction marker:
  B = begin, C = commit, I = insert, U = update, D = delete, T = truncate, M = message
"""
import itertools
import json
import logging
import time
from dataclasses import dataclass

from src.bigquery.types import normalize

logger = logging.getLogger(__name__)

# Monotonic tie-breaker for events sharing an LSN. Starts at wall-clock ns so a restarted
# process always produces larger numbers than the previous run.
_SEQ = itertools.count(time.time_ns())


def next_seq() -> int:
    return next(_SEQ)


@dataclass
class ChangeEvent:
    schema: str
    table: str
    op: str            # I, U, D, S (snapshot)
    lsn: int
    seq: int
    pk: dict           # {pk_col: normalised str}
    row: dict | None   # {col: normalised str | None}; None for deletes
    source: str = "wal"

    @property
    def key(self) -> str:
        return f"{self.schema}.{self.table}"

    def to_staging_row(self, ingested_at: str) -> dict:
        return {
            "schema_name": self.schema,
            "table_name": self.table,
            "op": self.op,
            "lsn": self.lsn,
            "seq": self.seq,
            "pk_json": json.dumps(self.pk, sort_keys=True, separators=(",", ":")),
            "row_json": None if self.row is None else json.dumps(self.row, separators=(",", ":")),
            "source": self.source,
            "ingested_at": ingested_at,
        }


def _cols_to_dict(cols: list, meta) -> dict:
    out = {}
    for c in cols or []:
        name = c["name"]
        bq_type = meta.bq_type(name) if name in meta.columns else "STRING"
        out[name] = normalize(c.get("value"), bq_type)
    return out


def _pk_from(values: dict, meta) -> dict:
    missing = [k for k in meta.pk if k not in values]
    if missing:
        raise ValueError(f"{meta.key}: primary key column(s) {missing} missing from WAL record")
    return {k: values[k] for k in meta.pk}


def decode(payload: str, lsn: int, metas: dict) -> tuple[str, list]:
    """
    Returns (action, events). action is the wal2json action letter;
    events is a list of ChangeEvent (empty for B/C/T/M or untracked tables).
    Also returns new-column names via the event rows so the merger can evolve schemas.
    """
    msg = json.loads(payload)
    action = msg.get("action")

    if action in ("B", "C", "M"):
        return action, []

    key = f"{msg.get('schema')}.{msg.get('table')}"
    meta = metas.get(key)
    if meta is None:
        return action, []          # table not tracked

    if action == "T":
        logger.warning(f"TRUNCATE on {key} at LSN {lsn} — not replicated; "
                       f"truncate/reload the BigQuery table manually if needed")
        return action, []

    if action == "I":
        row = _cols_to_dict(msg.get("columns"), meta)
        return action, [ChangeEvent(meta.schema, meta.table, "I", lsn, next_seq(), _pk_from(row, meta), row)]

    if action == "U":
        row = _cols_to_dict(msg.get("columns"), meta)
        new_pk = _pk_from(row, meta)
        events = []
        identity = msg.get("identity")
        if identity:                                   # old key present (key changed or REPLICA IDENTITY FULL)
            old_pk = _pk_from(_cols_to_dict(identity, meta), meta)
            if old_pk != new_pk:                       # primary key changed -> delete the old row
                events.append(ChangeEvent(meta.schema, meta.table, "D", lsn, next_seq(), old_pk, None))
        events.append(ChangeEvent(meta.schema, meta.table, "U", lsn, next_seq(), new_pk, row))
        return action, events

    if action == "D":
        old = _cols_to_dict(msg.get("identity"), meta)
        return action, [ChangeEvent(meta.schema, meta.table, "D", lsn, next_seq(), _pk_from(old, meta), None)]

    logger.warning(f"Unknown wal2json action {action!r} at LSN {lsn}: {payload[:200]}")
    return action, []
