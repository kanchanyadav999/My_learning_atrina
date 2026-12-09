-- ---------- Postgres: slot health (alert if lag keeps growing or active = false) ----------
SELECT slot_name, active,
       confirmed_flush_lsn,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS replication_lag,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn))         AS wal_retained
FROM pg_replication_slots;

-- Emergency: a slot nobody consumes will keep WAL forever. Drop it if CDC is retired:
-- SELECT pg_drop_replication_slot('bq_cdc_slot');

-- ---------- BigQuery: table freshness (alert if minutes_since_last_change gets large) ----------
-- SELECT 'public__customers' AS table_name,
--        TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(_cdc_updated_at), MINUTE) AS minutes_since_last_merge
-- FROM `analytics-1f.cdc_demo.public__customers`;

-- ---------- BigQuery: merge checkpoints + staged-but-unmerged backlog ----------
-- SELECT * FROM `analytics-1f.cdc_demo._cdc_checkpoints`;
-- SELECT e.schema_name, e.table_name, COUNT(*) AS unmerged_events
-- FROM `analytics-1f.cdc_demo._cdc_events` e
-- LEFT JOIN `analytics-1f.cdc_demo._cdc_checkpoints` c
--   ON c.table_key = CONCAT(e.schema_name, '.', e.table_name)
-- WHERE e.lsn > IFNULL(c.merged_lsn, -1)
-- GROUP BY 1, 2;
