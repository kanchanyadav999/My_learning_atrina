"""Consistent initial load + hand-over to streaming, with no gap and no lost changes.

1. CREATE_REPLICATION_SLOT ... EXPORT_SNAPSHOT
     -> Postgres returns consistent_point (an LSN) and a snapshot name.
        The slot will stream every change committed AFTER consistent_point.
2. A second connection reads every table using exactly that snapshot
   (SET TRANSACTION SNAPSHOT), so the copy shows the database exactly as of consistent_point.
3. Snapshot rows are staged with op='S' and lsn=consistent_point.
4. Streaming starts from the slot. Any change made during or after the copy arrives with an
   LSN > consistent_point, so in the MERGE it always wins over the snapshot row.
=> No change between "copy" and "start streaming" can be lost or applied out of order.
"""
import logging

from psycopg2 import sql

from src.cdc.decoder import ChangeEvent, next_seq
from src.bigquery.types import normalize
from src.postgres.connection import connect_regular, connect_replication, lsn_to_int

logger = logging.getLogger(__name__)
CHUNK = 20_000


def create_slot_and_snapshot(s, writer, merger, metas: dict) -> int:
    repl = connect_replication(s)
    rcur = repl.cursor()
    try:
        rcur.execute(f'CREATE_REPLICATION_SLOT "{s.slot_name}" LOGICAL wal2json EXPORT_SNAPSHOT')
    except Exception as e:
        repl.close()
        raise RuntimeError(f"Could not create slot '{s.slot_name}': {e}. "
                           f"If it already exists, run `python main.py reset` first.") from e

    slot_name, consistent_point, snapshot_name, _plugin = rcur.fetchone()
    start_lsn = lsn_to_int(consistent_point)
    logger.info(f"Slot {slot_name} created at {consistent_point}; exported snapshot {snapshot_name}")

    snap = connect_regular(s, autocommit=False)
    try:
        snap.set_session(isolation_level="REPEATABLE READ", readonly=True)
        with snap.cursor() as c:
            c.execute("SET TRANSACTION SNAPSHOT %s", (snapshot_name,))

        for key, meta in metas.items():
            cols = list(meta.columns)
            query = sql.SQL("SELECT {} FROM {}.{}").format(
                sql.SQL(", ").join(sql.Identifier(c) for c in cols),
                sql.Identifier(meta.schema), sql.Identifier(meta.table))
            total = 0
            with snap.cursor(name=f"snap_{meta.schema}_{meta.table}") as cur:
                cur.itersize = CHUNK
                cur.execute(query)
                while True:
                    rows = cur.fetchmany(CHUNK)
                    if not rows:
                        break
                    events = []
                    for r in rows:
                        row = {c: normalize(v, meta.bq_type(c)) for c, v in zip(cols, r)}
                        pk = {k: row[k] for k in meta.pk}
                        events.append(ChangeEvent(meta.schema, meta.table, "S", start_lsn,
                                                  next_seq(), pk, row, source="snapshot"))
                    total += writer.load_events(events)
            logger.info(f"Snapshot {key}: {total:,} rows staged")
        snap.commit()
    finally:
        snap.close()
        repl.close()          # snapshot no longer needed; the slot itself persists

    for meta in metas.values():
        merger.merge_table(meta)
    logger.info(f"Initial load complete. Streaming will start after LSN {consistent_point}")
    return start_lsn
