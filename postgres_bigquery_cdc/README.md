# PostgreSQL → BigQuery — Log-based CDC in Python

> **Demo on your laptop first:** follow `local/README_LOCAL.md` (Postgres in Docker, no AWS changes).
> The steps below are for the real AWS RDS database.

Captures every INSERT / UPDATE / DELETE from Postgres's write-ahead log (WAL) and keeps
BigQuery tables in sync. No `updated_at` column needed, works for any table with a primary key.

```
AWS RDS Postgres ─► WAL ─► replication slot (wal2json) ─► Python consumer
                                                             │ batches committed txns
                                                             ▼
                                      BigQuery  cdc_demo._cdc_events        (append-only staging)
                                                             │ MERGE every 30s, latest LSN wins
                                                             ▼
                                      BigQuery  cdc_demo.<schema>__<table>  (query & join these)
                           slot confirmed ◄──────────────────┘ only after BigQuery has the batch
```

---------------------------------------------------------------------------------------------
## Step 0 — Network (where can the consumer run?)

The consumer needs to reach **Postgres on port 5432** and **BigQuery over HTTPS**. Code is identical either way:

| Postgres location | Run the consumer on | Allow |
|---|---|---|
| Public endpoint (demo DB) | Your laptop or any VM | Your public IP in the RDS security group (5432) |
| Private / inside VPC (live DB) | A GCE VM that reaches it via VPN / interconnect / NAT | The VM's static NAT IP in the RDS security group |

Replication uses the normal port 5432 — nothing new is opened. Always keep `PG_SSLMODE=require`.

---------------------------------------------------------------------------------------------
## Step 1 — Postgres (AWS RDS)

1. **AWS Console → RDS → Parameter groups → (your group)**
   - `rds.logical_replication = 1`
   - `max_slot_wal_keep_size = 10240` (MB — safety cap on WAL kept for a stuck consumer)
   - Attach the group to the instance → **Reboot**.
2. Run `sql/01_postgres_setup.sql` as the admin user:
   ```bash
   psql "host=<rds-endpoint> dbname=<db> user=<admin> sslmode=require" -f sql/01_postgres_setup.sql
   ```
   It checks `wal_level = logical`, creates the demo `customers` table, the least-privilege
   `cdc_user`, and smoke-tests wal2json.

| Error | Fix |
|---|---|
| `wal_level` = `replica` | Parameter group not applied → attach + reboot |
| `could not access file "wal2json"` | wal2json not available on this instance (rare on RDS) |
| `must be superuser or replication role` | `GRANT rds_replication TO cdc_user;` as admin |
| connection timeout | Security group / VPC routing (Step 0) |

---------------------------------------------------------------------------------------------
## Step 2 — Install + configure

```bash
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env            # fill in PG_* and BQ_* values
gcloud auth application-default login     # local BigQuery auth (VM uses its service account)
python tests/test_decoder.py    # offline tests — should print 5 x PASS
```

Choose tables in `config/tables.yaml` (patterns like `public.*`). Tables without a primary key
are skipped and listed in the logs.

Service account needs: **BigQuery Data Editor** + **BigQuery Job User** on the project
(+ **Secret Manager Secret Accessor** if you use `PG_PASSWORD_SECRET`).

---------------------------------------------------------------------------------------------
## Step 3 — Initial load (snapshot) + create the slot

```bash
python main.py init
```
Expected:
```
Replicating 1 table(s): ['public.customers']
Slot bq_cdc_slot created at 0/1A2B3C4D; exported snapshot 00000003-0000001B-1
Snapshot public.customers: 5 rows staged
Created target table analytics-1f.cdc_demo.public__customers
MERGE public.customers: 5 row(s) affected, merged_lsn=...
Initial load complete.
```
**Why this is safe:** the slot is created with an exported snapshot. The copy reads the tables
*exactly as of the slot's start LSN*, and every later change is guaranteed to be in the slot with
a higher LSN — so nothing committed during the copy is lost, and nothing is applied out of order.

---------------------------------------------------------------------------------------------
## Step 4 — Start streaming

```bash
python main.py run
```
Leave it running. Logs show `Staged N event(s); confirmed LSN …` and `MERGE …` lines.

---------------------------------------------------------------------------------------------
## Step 5 — Live demo

Run the scenarios in `sql/02_demo_tests.sql` one by one in Postgres, and after each one check BigQuery:
```sql
SELECT * EXCEPT(_cdc_updated_at) FROM `analytics-1f.cdc_demo.public__customers` ORDER BY customer_id;
```
Covered: insert · update · delete · multi-statement transaction · rollback (nothing replicated) ·
stop consumer → change data → restart (resumes, nothing lost) · counts match / no duplicates ·
temporary BigQuery outage · new column · primary-key change.

Show the raw change log too:
```sql
SELECT op, lsn, pk_json, row_json, source FROM `analytics-1f.cdc_demo._cdc_events` ORDER BY lsn DESC LIMIT 20;
```

**Joins:** the `<schema>__<table>` targets are normal BigQuery tables — join them like any other.
Never point a batch (WRITE_TRUNCATE) pipeline at the same tables.

---------------------------------------------------------------------------------------------
## Step 6 — Production

- **Runtime:** a small always-on **GCE VM** (e2-small) with `deploy/cdc.service` (systemd restarts on crash).
  Cloud Run is a poor fit for a consumer that must run forever.
- **Secrets:** `PG_PASSWORD_SECRET` (Secret Manager) instead of `PG_PASSWORD`; no key files on the VM.
- **Monitoring** (`sql/03_monitoring.sql`, `python main.py status`):
  - **Slot lag / retained WAL growing** → consumer is down or stuck. Alert on it — a dead slot keeps
    WAL forever and can fill RDS storage (the `max_slot_wal_keep_size` cap protects the DB but
    invalidates the slot, which then needs `reset` + `init`).
  - **`active = false`** on the slot for more than a few minutes → consumer not running.
  - **Freshness** of `_cdc_updated_at` per table.
- **Retiring CDC:** run `python main.py reset` so the slot is dropped.

---------------------------------------------------------------------------------------------
## How correctness is guaranteed

| Concern | Mechanism |
|---|---|
| Crash / restart | Slot is confirmed only after BigQuery staging accepts the batch → Postgres resends anything unconfirmed |
| Duplicates (at-least-once) | MERGE keeps one event per key (highest LSN, seq) and only changes a row if `event.lsn >= row._cdc_lsn` → idempotent |
| Out-of-order / older events | Same LSN rule — an older event can never overwrite a newer one |
| Rolled-back transactions | wal2json emits committed transactions only; events are released at COMMIT |
| Multiple updates to one key | Collapsed to the latest within each merge |
| Composite primary keys | Discovered from `pg_index`; MERGE `ON` built from all key columns |
| PK change | Emitted as DELETE(old key) + UPSERT(new key) |
| Unchanged TOAST columns in UPDATEs | Missing columns keep their current BigQuery value |
| BigQuery temporarily down | Exponential retry; slot not confirmed → nothing lost (WAL accumulates meanwhile) |

**Exactly-once is NOT claimed** — delivery is at-least-once, made safe by idempotent MERGE.

## Known limitations (be upfront in the demo)
- **TRUNCATE** is logged, not replicated (reload that table manually).
- **DDL**: new columns are added automatically; **type changes pause merging** for that table
  (events stay in staging) until migrated manually; dropped columns stay in BigQuery as NULL.
- **New tables** need a consumer restart (they're read from `tables.yaml` at start-up).
- Tables **without a primary key** are skipped.
- Very large transactions are buffered in memory until COMMIT.
- Requires `rds.logical_replication = 1` (parameter change + reboot) on the source.

## Custom Python vs Datastream
| | This pipeline | Datastream |
|---|---|---|
| Cost | One small VM (~$10–30/mo) + MERGE query cost | ~$2/GiB of CDC (tiered), processed bytes often 2–5× raw |
| Control | Full (rules, filters, ordering) | Product-defined |
| Ops effort | You own code, monitoring, upgrades | Managed |
| Scale | Moderate volumes; tune batches / split slots for very high volume | Auto-scales |
| Recovery | Slot + checkpoint logic above | Built in |

## Project layout
```
main.py                     init | run | status | reset
config/tables.yaml          include / exclude rules (no table names in code)
src/settings.py             env / Secret Manager config
src/postgres/connection.py  regular + replication connections, LSN helpers
src/metadata/discovery.py   tables, columns, PKs from the Postgres catalog
src/cdc/decoder.py          wal2json v2 -> ChangeEvent
src/cdc/consumer.py         streaming loop, batching, safe acknowledgement, reconnects
src/bigquery/types.py       Postgres -> BigQuery types, value normalisation
src/bigquery/writer.py      dataset/staging setup, streaming + load writes, retries
src/bigquery/merger.py      target tables, schema evolution, MERGE
src/checkpoint/store.py     per-table merged_lsn
src/snapshot/initial_load.py exported-snapshot initial load
src/monitoring/stats.py     slot lag, counters
sql/                        setup, demo scenarios, monitoring
deploy/cdc.service          systemd unit for a GCE VM
tests/test_decoder.py       offline unit tests
```
