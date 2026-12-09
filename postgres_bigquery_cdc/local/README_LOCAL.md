# Run the CDC demo with a LOCAL Postgres (Docker on your Mac)

Nothing touches the company database. Postgres runs in Docker on your Mac, BigQuery is your GCP project.

## 1. Start local Postgres (with wal2json + logical replication already on)
```bash
cd postgres_bigquery_cdc
docker compose -f local/docker-compose.yml up -d --build
docker logs cdc_postgres --tail 20        # wait for "database system is ready to accept connections"
```

## 2. Check it (password: postgres)
```bash
docker exec -it cdc_postgres psql -U postgres -d cdc_demo -c "SHOW wal_level;"            # -> logical
docker exec -it cdc_postgres psql -U postgres -d cdc_demo -c "SELECT * FROM customers;"   # -> 5 rows
```
Smoke-test wal2json:
```bash
docker exec -it cdc_postgres psql -U postgres -d cdc_demo -c "
SELECT * FROM pg_create_logical_replication_slot('smoke', 'wal2json');
UPDATE customers SET city = city WHERE customer_id = 1;
SELECT data FROM pg_logical_slot_get_changes('smoke', NULL, NULL, 'format-version', '2');
SELECT pg_drop_replication_slot('smoke');"
```
You should see `{"action":"U","schema":"public","table":"customers",...}`.

## 3. Python setup
```bash
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
cp local/.env.local .env
gcloud auth application-default login
python tests/test_decoder.py
```

## 4. Run the pipeline
```bash
python main.py init      # slot + snapshot of the 5 rows -> BigQuery
python main.py run       # leave running
```

## 5. Demo — open a second terminal for SQL
```bash
docker exec -it cdc_postgres psql -U postgres -d cdc_demo
```
Paste the scenarios from `sql/02_demo_tests.sql` one by one, and check BigQuery after each:
```sql
SELECT * EXCEPT(_cdc_updated_at) FROM `analytics-1f.cdc_demo.public__customers` ORDER BY customer_id;
```

## 6. Clean up after the demo
```bash
python main.py reset --drop-targets                     # drops slot + BigQuery demo tables
docker compose -f local/docker-compose.yml down -v      # removes the local database
```

## Troubleshooting
| Problem | Fix |
|---|---|
| `port 5433 already in use` | Change `"5433:5432"` in docker-compose.yml and PG_PORT in .env |
| `no pg_hba.conf entry for replication connection` | The init script didn't run: `docker compose -f local/docker-compose.yml down -v` then `up -d --build` |
| `could not access file "wal2json"` | Rebuild the image: `up -d --build` |
| Init scripts didn't run (no customers table) | They only run on an empty volume — `down -v` then `up -d --build` |
| BigQuery permission denied | `gcloud auth application-default login` with an account that has BigQuery Data Editor + Job User |

## Moving to the real database later
Only `.env` changes (host, user, password, `PG_SSLMODE=require`) + the one-time RDS setup in
`sql/01_postgres_setup.sql`. The Python code is identical.
