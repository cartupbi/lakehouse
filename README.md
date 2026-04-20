# Data Lakehouse Stack

Full open-source data lakehouse on a single Ubuntu server (22 GB RAM).

## Architecture

```
Postgres DB1 (OpenVPN)  ──┐
                           ├── Airbyte ──► MinIO (Bronze/Silver/Gold)
Postgres DB2 (LAN)     ──┘                     │
                                               dbt (via Dagster)
                                                │
                                           ClickHouse (Warehouse)
                                                │
                                        Apache Superset (Dashboards)
```

## Services & Ports

| Service          | URL                        | Default Credentials       |
|------------------|----------------------------|---------------------------|
| Airbyte UI       | http://localhost:8000       | Set on first launch       |
| MinIO Console    | http://localhost:9001       | minioadmin / minioadmin123|
| Dagster UI       | http://localhost:3000       | No auth (internal)        |
| Superset UI      | http://localhost:8088       | admin / admin_secure_123  |
| Grafana          | http://localhost:4000       | admin / grafana_secure_123|
| Prometheus       | http://localhost:9090       | No auth                   |
| ClickHouse HTTP  | http://localhost:8123       | chuser / chpassword_secure|

## Quick Start

```bash
# 1. Clone / copy this folder to your server
# 2. Fill in your source database credentials
cp .env.example .env
nano .env

# 3. Run the startup script (first time only)
chmod +x start.sh
bash start.sh

# 4. After first run, use standard docker compose
docker compose up -d
docker compose down
docker compose logs -f dagster-webserver
```

## Project Structure

```
lakehouse/
├── docker-compose.yml          # All services
├── .env.example                # Environment variable template
├── start.sh                    # First-run setup script
│
├── dagster/                    # Orchestration
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── dagster.yaml            # Postgres-backed run storage
│   ├── workspace.yaml
│   ├── definitions.py          # Dagster entry point
│   ├── resources.py            # MinIO, ClickHouse, Postgres connections
│   ├── assets/
│   │   ├── bronze_assets.py    # Extract Postgres → MinIO bronze (Parquet)
│   │   ├── silver_assets.py    # Clean + join bronze → silver (DuckDB queries)
│   │   ├── gold_assets.py      # Aggregate silver → ClickHouse gold tables
│   │   └── dbt_assets.py       # dbt models as Dagster assets
│   ├── jobs/
│   │   └── pipeline_job.py     # full_pipeline_job + bronze_only_job
│   └── schedules/
│       └── pipeline_schedule.py # Every 5 min + daily full refresh
│
├── dbt/                        # Transformations
│   ├── dbt_project.yml
│   ├── profiles.yml            # prod=ClickHouse, dev=DuckDB
│   └── models/
│       ├── silver/
│       │   ├── stg_orders_enriched.sql
│       │   └── stg_transactions_clean.sql
│       ├── gold/
│       │   ├── daily_revenue.sql
│       │   └── user_ltv.sql
│       └── schema.yml          # Column tests (not_null, unique, etc.)
│
├── clickhouse/
│   └── config.xml              # Memory limits, S3 integration, query log TTL
│
├── superset/
│   └── superset_config.py      # Redis cache, Celery, feature flags, security
│
├── prometheus/
│   └── prometheus.yml          # Scrape configs for node, ClickHouse, MinIO
│
└── grafana/
    └── provisioning/
        ├── datasources/        # Auto-connects Prometheus
        └── dashboards/         # Auto-loads dashboard JSON files
```

## Adding Your Own Tables

1. **Add a new bronze asset** in `dagster/assets/bronze_assets.py`:
   ```python
   @asset(required_resource_keys={"source_db1", "minio"})
   def bronze_db1_my_table(context) -> Output:
       conn   = context.resources.source_db1.get_connection()
       client = context.resources.minio.get_client()
       df     = _extract_table(conn, "my_table")
       ...
   ```

2. **Add a silver model** in `dbt/models/silver/stg_my_table.sql`

3. **Add a gold model** in `dbt/models/gold/my_metric.sql`

4. **Dagster picks it up automatically** on next container restart.

## Connecting Superset to ClickHouse

1. Go to Settings → Database Connections → + Database
2. Choose **ClickHouse Connect**
3. Connection string:
   ```
   clickhousedb://chuser:chpassword_secure_123@clickhouse:8123/warehouse
   ```

## DuckDB Local Dev

Run dbt models locally without touching the server:

```bash
cd dbt
# Install locally
pip install dbt-duckdb

# Run with DuckDB profile
dbt run --target dev --select silver.*
dbt test --target dev
```

## Scaling Up

| Need                        | Action                                              |
|-----------------------------|-----------------------------------------------------|
| More RAM                    | Increase `max_memory_usage` in `clickhouse/config.xml` |
| More Superset workers       | Scale `superset-worker` replicas in compose         |
| Second server               | Move ClickHouse to a dedicated machine              |
| Stream ingestion             | Add Kafka + Kafka Connect alongside Airbyte         |
| Column-level data lineage   | Enable `dbt docs generate` and serve on port 8080  |

## Useful Commands

```bash
# View all running containers
docker compose ps

# Tail Dagster logs
docker compose logs -f dagster-webserver

# Run dbt manually inside Dagster container
docker compose exec dagster-webserver dbt run --project-dir /opt/dagster/dbt

# Query ClickHouse directly
docker compose exec clickhouse clickhouse-client --user chuser --password chpassword_secure_123

# Check MinIO buckets
docker compose exec minio mc ls local/

# Restart a single service
docker compose restart superset

# Stop everything (keeps data volumes)
docker compose down

# Full teardown including data volumes (DESTRUCTIVE)
docker compose down -v
```
