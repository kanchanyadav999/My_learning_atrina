-- Runs automatically the first time the container starts (database: cdc_demo)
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

-- Least-privilege CDC user (plain Postgres: REPLICATION attribute instead of RDS's rds_replication)
CREATE USER cdc_user WITH LOGIN REPLICATION PASSWORD 'cdc_pass';
GRANT USAGE ON SCHEMA public TO cdc_user;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO cdc_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO cdc_user;
