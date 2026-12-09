"""Offline tests (no Postgres/BigQuery needed):  python -m pytest -q   or   python tests/test_decoder.py"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.bigquery.types import normalize, pg_to_bq  # noqa: E402
from src.cdc.decoder import decode                  # noqa: E402
from src.metadata.discovery import TableMeta        # noqa: E402

META = {"public.customers": TableMeta(
    "public", "customers",
    columns={"customer_id": "integer", "name": "text", "balance": "numeric",
             "is_active": "boolean", "updated_at": "timestamp with time zone"},
    pk=["customer_id"])}


def col(n, t, v):
    return {"name": n, "type": t, "value": v}


def test_insert():
    payload = json.dumps({"action": "I", "schema": "public", "table": "customers", "columns": [
        col("customer_id", "integer", 7), col("name", "text", "Myra"), col("balance", "numeric", "100.50"),
        col("is_active", "boolean", True), col("updated_at", "timestamp with time zone", "2026-12-09 06:30:00.12+00")]})
    action, ev = decode(payload, 1000, META)
    assert action == "I" and len(ev) == 1
    e = ev[0]
    assert e.op == "I" and e.pk == {"customer_id": "7"}
    assert e.row["balance"] == "100.50" and e.row["is_active"] == "true"
    assert e.row["updated_at"] == "2026-12-09T06:30:00.120000+00:00"


def test_update_with_pk_change_emits_delete_then_update():
    payload = json.dumps({"action": "U", "schema": "public", "table": "customers",
                          "columns": [col("customer_id", "integer", 1001), col("name", "text", "A")],
                          "identity": [col("customer_id", "integer", 1)]})
    _, ev = decode(payload, 2000, META)
    assert [e.op for e in ev] == ["D", "U"]
    assert ev[0].pk == {"customer_id": "1"} and ev[1].pk == {"customer_id": "1001"}
    assert ev[0].seq < ev[1].seq


def test_delete():
    payload = json.dumps({"action": "D", "schema": "public", "table": "customers",
                          "identity": [col("customer_id", "integer", 5)]})
    _, ev = decode(payload, 3000, META)
    assert ev[0].op == "D" and ev[0].row is None and ev[0].pk == {"customer_id": "5"}


def test_untracked_table_and_markers():
    assert decode(json.dumps({"action": "B"}), 1, META) == ("B", [])
    assert decode(json.dumps({"action": "I", "schema": "public", "table": "other", "columns": []}), 1, META)[1] == []


def test_types():
    assert pg_to_bq("timestamp with time zone") == "TIMESTAMP"
    assert pg_to_bq("jsonb") == "STRING"
    assert normalize("2026-12-09 12:00:00+05:30", "TIMESTAMP") == "2026-12-09T06:30:00+00:00"
    assert normalize({"a": 1}, "STRING") == '{"a":1}'
    assert normalize(memoryview(b"\x01\xff"), "STRING") == "\\x01ff"


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("PASS", name)
