"""
PostgreSQL -> BigQuery log-based CDC

    python main.py init       # create slot + consistent initial snapshot + first MERGE
    python main.py run        # stream changes forever (Ctrl+C to stop; resumes safely)
    python main.py status     # slot lag, retained WAL, per-table merge checkpoints
    python main.py reset      # drop slot + clear staging/checkpoints (add --drop-targets to drop tables)
"""
import argparse
import logging
import sys

from google.cloud import bigquery

from src.bigquery.merger import Merger
from src.bigquery.writer import BigQueryWriter
from src.cdc.consumer import CdcConsumer
from src.checkpoint.store import CheckpointStore
from src.metadata.discovery import discover
from src.monitoring.stats import slot_status
from src.postgres.connection import connect_regular
from src.settings import load_settings
from src.snapshot.initial_load import create_slot_and_snapshot

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
logger = logging.getLogger("cdc")


def build():
    s = load_settings()
    writer = BigQueryWriter(s)
    writer.setup()
    checkpoints = CheckpointStore(writer.client, s.checkpoint_table)
    merger = Merger(s, writer.client, checkpoints)
    conn = connect_regular(s)
    try:
        metas = discover(conn, s.tables_config)
    finally:
        conn.close()
    return s, writer, checkpoints, merger, metas


def cmd_init(_args):
    s, writer, _cp, merger, metas = build()
    create_slot_and_snapshot(s, writer, merger, metas)


def cmd_run(_args):
    s, writer, _cp, merger, metas = build()
    conn = connect_regular(s)
    try:
        if slot_status(conn, s.slot_name) is None:
            sys.exit(f"Slot '{s.slot_name}' does not exist. Run `python main.py init` first.")
    finally:
        conn.close()
    CdcConsumer(s, writer, merger, metas).run_forever()


def cmd_status(_args):
    s, writer, checkpoints, _m, metas = build()
    conn = connect_regular(s)
    try:
        st = slot_status(conn, s.slot_name)
    finally:
        conn.close()
    if st:
        print(f"Slot {st['slot_name']}: active={st['active']} confirmed_flush={st['confirmed_flush_lsn']} "
              f"lag={st['lag_bytes'] / 1_048_576:.2f}MB retained_wal={st['retained_wal_bytes'] / 1_048_576:.2f}MB")
    else:
        print(f"Slot {s.slot_name}: NOT FOUND")
    for key in sorted(metas):
        print(f"  {key:40s} merged_lsn={checkpoints.get(key)}")


def cmd_reset(args):
    s, writer, checkpoints, merger, metas = build()
    conn = connect_regular(s)
    try:
        if slot_status(conn, s.slot_name):
            with conn.cursor() as cur:
                cur.execute("SELECT pg_drop_replication_slot(%s)", (s.slot_name,))
            print(f"Dropped slot {s.slot_name}")
    finally:
        conn.close()
    checkpoints.clear()
    writer.client.delete_table(s.staging_table, not_found_ok=True)
    if args.drop_targets:
        for meta in metas.values():
            writer.client.delete_table(merger.target_id(meta), not_found_ok=True)
            print(f"Dropped {merger.target_id(meta)}")
    writer.setup()
    print("Reset complete. Run `python main.py init` to start again.")


def main():
    p = argparse.ArgumentParser(description="PostgreSQL -> BigQuery log-based CDC")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init").set_defaults(fn=cmd_init)
    sub.add_parser("run").set_defaults(fn=cmd_run)
    sub.add_parser("status").set_defaults(fn=cmd_status)
    r = sub.add_parser("reset")
    r.add_argument("--drop-targets", action="store_true")
    r.set_defaults(fn=cmd_reset)
    args = p.parse_args()
    args.fn(args)


if __name__ == "__main__":
    main()
