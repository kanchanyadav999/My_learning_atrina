-- =====================================================================
-- STEP 1 — PostgreSQL (AWS RDS) setup for log-based CDC
-- Run as the RDS master/admin user.
-- PREREQUISITE (AWS console, not SQL):
--   RDS -> Parameter groups -> your group:
--       rds.logical_replication = 1
--       max_slot_wal_keep_size  = 10240     -- MB; caps WAL kept for a stuck slot (safety net)
--   Attach the group to the instance, then REBOOT the instance.
-- =====================================================================

-- 1. Verify (must return 'logical')
SHOW wal_level;

-- 2. Demo table
DROP TABLE IF EXISTS public.customers;
CREATE TABLE public.customers (
    customer_id  SERIAL PRIMARY KEY,
    name         TEXT NOT NULL,
    email        TEXT,
    city         TEXT,
    balance      NUMERIC(12,2) DEFAULT 0,
    is_active    BOOLEAN DEFAULT TRUE,
    signup_date  DATE DEFAULT CURRENT_DATE,
    updated_at   TIMESTAMPTZ DEFAULT now()
);

INSERT INTO public.customers (name, email, city, balance) VALUES
('Aarav Shah',  'aarav@example.com',  'Mumbai', 1200.50),
('Diya Patel',  'diya@example.com',   'Pune',    850.00),
('Kabir Mehta', 'kabir@example.com',  'Delhi',  4300.75),
('Ananya Rao',  'ananya@example.com', 'Bengaluru', 2100.00),
('Vihaan Gupta','vihaan@example.com', 'Hyderabad',  640.25);

-- 3. Least-privilege CDC user (change the password; store it in Secret Manager)
DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'cdc_user') THEN
    CREATE USER cdc_user WITH LOGIN PASSWORD 'ChangeMe_Strong123';
  END IF;
END $$;
GRANT rds_replication TO cdc_user;                         -- replication protocol (RDS)
GRANT USAGE ON SCHEMA public TO cdc_user;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO cdc_user;   -- initial snapshot + metadata
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO cdc_user;

-- 4. Replica identity: DEFAULT (= primary key) is what we need for tables with a PK.
--    Only tables WITHOUT a PK would need REPLICA IDENTITY FULL (the pipeline skips those).
ALTER TABLE public.customers REPLICA IDENTITY DEFAULT;

-- 5. Smoke test wal2json (creates and drops a temporary slot)
SELECT * FROM pg_create_logical_replication_slot('cdc_smoke_test', 'wal2json');
UPDATE public.customers SET city = city WHERE customer_id = 1;
SELECT data FROM pg_logical_slot_get_changes('cdc_smoke_test', NULL, NULL, 'format-version', '2');
SELECT pg_drop_replication_slot('cdc_smoke_test');
-- Expected: JSON lines like {"action":"B"...} {"action":"U","schema":"public","table":"customers",...} {"action":"C"...}

-- 6. Tables without a primary key (these will be skipped — fix or exclude them)
SELECT n.nspname AS schema, c.relname AS table_name
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind = 'r' AND n.nspname NOT IN ('pg_catalog','information_schema')
  AND NOT EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary);
