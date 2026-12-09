"""Replication-slot health + processing counters."""
import logging

logger = logging.getLogger(__name__)

SLOT_SQL = """
SELECT slot_name, active, confirmed_flush_lsn::text, restart_lsn::text,
       pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint AS lag_bytes,
       pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint         AS retained_wal_bytes
FROM pg_replication_slots
WHERE slot_name = %s
"""


def slot_status(conn, slot_name: str) -> dict | None:
    with conn.cursor() as cur:
        cur.execute(SLOT_SQL, (slot_name,))
        row = cur.fetchone()
    if not row:
        return None
    keys = ["slot_name", "active", "confirmed_flush_lsn", "restart_lsn", "lag_bytes", "retained_wal_bytes"]
    return dict(zip(keys, row))


class Stats:
    def __init__(self):
        self.captured = 0
        self.staged = 0
        self.failed_batches = 0
        self.last_acked_lsn = None

    def log(self, slot: dict | None = None) -> None:
        msg = (f"STATS captured={self.captured} staged={self.staged} "
               f"failed_batches={self.failed_batches} last_acked_lsn={self.last_acked_lsn}")
        if slot:
            msg += (f" | slot_lag={slot['lag_bytes'] / 1_048_576:.1f}MB "
                    f"retained_wal={slot['retained_wal_bytes'] / 1_048_576:.1f}MB active={slot['active']}")
        logger.info(msg)
