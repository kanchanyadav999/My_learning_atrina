-- =====================================================================
-- LIVE DEMO SCENARIOS — run in Postgres while `python main.py run` is running.
-- After each step wait ~MERGE_EVERY_SECONDS (default 30s) and run the BigQuery check:
--   SELECT * EXCEPT(_cdc_updated_at) FROM `analytics-1f.cdc_demo.public__customers` ORDER BY customer_id;
-- =====================================================================

-- T2. INSERT a new customer           -> new row 6 appears in BigQuery, _cdc_op = 'I'
INSERT INTO public.customers (name, email, city, balance) VALUES ('Ishaan Iyer','ishaan@example.com','Chennai', 990.00);

-- T3. UPDATE an existing customer      -> row 2 city = 'Mumbai', balance = 1500.00, _cdc_op = 'U'
UPDATE public.customers SET city = 'Mumbai', balance = 1500.00 WHERE customer_id = 2;

-- T4. DELETE a customer                -> row 5 disappears from BigQuery
DELETE FROM public.customers WHERE customer_id = 5;

-- T5. Several changes in ONE transaction -> rows 7, 8 appear; row 7 shows the FINAL balance 300.00
BEGIN;
INSERT INTO public.customers (name, city, balance) VALUES ('Myra Khan','Kolkata', 100.00);
INSERT INTO public.customers (name, city, balance) VALUES ('Arjun Das','Pune', 200.00);
UPDATE public.customers SET balance = 300.00 WHERE name = 'Myra Khan';
COMMIT;

-- T6. ROLLBACK                          -> NOTHING changes in BigQuery (no 'Ghost' row)
BEGIN;
INSERT INTO public.customers (name, city) VALUES ('Ghost Customer', 'Nowhere');
UPDATE public.customers SET balance = 0 WHERE customer_id = 1;
ROLLBACK;

-- T7-T10. CRASH / RESTART
--   a) Stop the consumer (Ctrl+C).
--   b) Run the statements below while it is stopped.
--   c) `python main.py status`  -> lag_bytes > 0 (Postgres is holding these changes for us)
--   d) Start `python main.py run` again -> it resumes from the slot; all 3 changes arrive.
INSERT INTO public.customers (name, city, balance) VALUES ('Offline Insert','Goa', 50.00);
UPDATE public.customers SET balance = balance + 1000 WHERE customer_id = 3;   -- 4300.75 -> 5300.75
DELETE FROM public.customers WHERE customer_id = 4;

-- T11. No loss / no duplicates: these two counts must match
--   Postgres:  SELECT COUNT(*), SUM(balance) FROM public.customers;
--   BigQuery:  SELECT COUNT(*), SUM(balance) FROM `analytics-1f.cdc_demo.public__customers`;
--   BigQuery duplicate check (must return 0 rows):
--   SELECT customer_id, COUNT(*) FROM `analytics-1f.cdc_demo.public__customers` GROUP BY 1 HAVING COUNT(*) > 1;

-- T12. Temporary BigQuery failure
--   Disconnect the consumer machine's internet for ~1 min (or revoke BQ access briefly), make a change:
UPDATE public.customers SET city = 'Nagpur' WHERE customer_id = 1;
--   Logs show "retry 1/7 ..." then success, or a reconnect. The slot is NOT confirmed until
--   BigQuery accepts the batch, so the change still arrives after connectivity returns.

-- T13. Schema change (new column)
ALTER TABLE public.customers ADD COLUMN loyalty_tier TEXT;
UPDATE public.customers SET loyalty_tier = 'GOLD' WHERE customer_id = 1;
--   Logs: "Schema evolution: added ['loyalty_tier']" -> BigQuery column appears, row 1 = 'GOLD'.

-- T14. Primary key change               -> row 1 is removed and re-appears as 1001
UPDATE public.customers SET customer_id = 1001 WHERE customer_id = 1;
