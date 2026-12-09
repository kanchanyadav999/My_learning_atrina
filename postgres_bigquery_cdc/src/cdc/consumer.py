"""Long-running logical-replication consumer.

Guarantees:
  * Events are buffered per transaction and only released at COMMIT -> rolled-back
    transactions never reach BigQuery (wal2json only emits committed transactions anyway).
  * The Postgres slot position is confirmed (send_feedback) ONLY after the batch is
    durably written to the BigQuery staging table. Crash before that -> Postgres resends.
  * Delivery is at-least-once; the MERGE (latest LSN wins) makes re-delivery harmless.
"""
import logging
import time
from select import select

from src.cdc.decoder import decode
from src.bigquery.merger import SchemaConflict
from src.metadata.discovery import discover
from src.monitoring.stats import Stats, slot_status
from src.postgres.connection import connect_regular, connect_replication, int_to_lsn

logger = logging.getLogger(__name__)


class CdcConsumer:
    def __init__(self, s, writer, merger, metas: dict):
        self.s = s
        self.writer = writer
        self.merger = merger
        self.metas = metas
        self.stats = Stats()
        self.dirty_tables: set = set()       # tables with staged-but-unmerged events

    def _options(self) -> dict:
        return {
            "format-version": "2",
            "include-xids": "1",
            "include-timestamp": "1",
            "include-types": "1",
            "numeric-data-types-as-string": "1",
            "add-tables": ",".join(sorted(self.metas)),
        }

    # ------------------------------------------------------------------
    def run_forever(self) -> None:
        backoff = 5
        while True:
            try:
                self._stream()
            except KeyboardInterrupt:
                logger.info("Stopped by user")
                raise
            except Exception:
                self.stats.failed_batches += 1
                logger.exception(f"Consumer error — reconnecting in {backoff}s (unconfirmed events will be resent)")
                time.sleep(backoff)
                backoff = min(backoff * 2, 300)
            else:
                backoff = 5

    # ------------------------------------------------------------------
    def _stream(self) -> None:
        conn = connect_replication(self.s)
        cur = conn.cursor()
        cur.start_replication(slot_name=self.s.slot_name, decode=True, options=self._options())
        logger.info(f"Streaming from slot {self.s.slot_name} for {sorted(self.metas)}")

        ready: list = []          # events from committed transactions, not yet staged
        txn: list = []            # events of the transaction currently being received
        commit_lsn = None         # end LSN of the last committed transaction received
        new_columns = False
        last_flush = last_merge = last_slot_check = time.monotonic()

        try:
            while True:
                msg = cur.read_message()
                now = time.monotonic()

                if msg is not None:
                    action, events = decode(msg.payload, msg.data_start, self.metas)
                    if action == "B":
                        txn = []
                    elif action == "C":
                        ready.extend(txn)
                        txn = []
                        commit_lsn = msg.data_start
                    else:
                        for e in events:
                            meta = self.metas[e.key]
                            if e.row and any(c not in meta.columns for c in e.row):
                                new_columns = True
                        txn.extend(events)
                        self.stats.captured += len(events)

                # ---- flush committed events to staging, then confirm the LSN ----
                due = len(ready) >= self.s.batch_max_events or now - last_flush >= self.s.batch_max_seconds
                if commit_lsn is not None and due:
                    staged = self.writer.stream_events(ready)          # raises on failure -> no ack
                    self.stats.staged += staged
                    self.dirty_tables.update(e.key for e in ready)
                    cur.send_feedback(flush_lsn=commit_lsn)            # safe: data is in BigQuery
                    self.stats.last_acked_lsn = int_to_lsn(commit_lsn)
                    if staged:
                        logger.info(f"Staged {staged} event(s); confirmed LSN {self.stats.last_acked_lsn}")
                    ready, commit_lsn, last_flush = [], None, now

                # ---- apply staged events to targets ----
                if self.dirty_tables and now - last_merge >= self.s.merge_every_seconds:
                    if new_columns:
                        self._refresh_metadata()
                        new_columns = False
                    self._merge_dirty()
                    last_merge = now

                # ---- health ----
                if now - last_slot_check >= 60:
                    self._log_health()
                    last_slot_check = now

                if msg is None:
                    cur.send_feedback()                                # keepalive
                    select([cur], [], [], 1.0)
        finally:
            conn.close()

    # ------------------------------------------------------------------
    def _merge_dirty(self) -> None:
        for key in sorted(self.dirty_tables):
            meta = self.metas.get(key)
            if meta is None:
                self.dirty_tables.discard(key)
                continue
            try:
                self.merger.merge_table(meta)
                self.dirty_tables.discard(key)
            except SchemaConflict as e:
                logger.error(str(e))                    # stays dirty; events kept in staging
            except Exception:
                logger.exception(f"MERGE failed for {key} — will retry next cycle")

    def _refresh_metadata(self) -> None:
        conn = connect_regular(self.s)
        try:
            fresh = discover(conn, self.s.tables_config)
        finally:
            conn.close()
        for key in self.metas:
            if key in fresh:
                self.metas[key] = fresh[key]
        logger.info("Metadata refreshed after new column(s) detected")

    def _log_health(self) -> None:
        try:
            conn = connect_regular(self.s)
            try:
                self.stats.log(slot_status(conn, self.s.slot_name))
            finally:
                conn.close()
        except Exception as e:
            logger.warning(f"Health check failed: {e}")
            self.stats.log()
