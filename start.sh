#!/bin/bash
# =============================================================
#  start.sh — First-time setup and stack launcher
#  Run once: bash start.sh
#  After first run just use: docker compose up -d
# =============================================================

set -e

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

echo -e "${BLUE}======================================${NC}"
echo -e "${BLUE}  Data Lakehouse — Stack Launcher     ${NC}"
echo -e "${BLUE}======================================${NC}"

# 1. Check .env exists
if [ ! -f .env ]; then
    echo -e "${YELLOW}⚠  No .env found. Copying from .env.example ...${NC}"
    cp .env.example .env
    echo -e "${RED}✗  Please fill in .env with your real values then re-run this script.${NC}"
    exit 1
fi

# 2. Check Docker is running
if ! docker info > /dev/null 2>&1; then
    echo -e "${RED}✗  Docker is not running. Start Docker and try again.${NC}"
    exit 1
fi

echo -e "${GREEN}✓  .env found${NC}"
echo -e "${GREEN}✓  Docker is running${NC}"

# 3. Pull latest images
echo -e "\n${BLUE}Pulling images (this takes a few minutes on first run)...${NC}"
docker compose pull --quiet

# 4. Start infrastructure first (Postgres, Redis)
echo -e "\n${BLUE}Starting infrastructure (Postgres, Redis)...${NC}"
docker compose up -d dagster_postgres superset_postgres airbyte_postgres redis
echo "Waiting 15s for databases to be ready..."
sleep 15

# 5. Start MinIO and create buckets
echo -e "\n${BLUE}Starting MinIO and creating buckets...${NC}"
docker compose up -d minio
sleep 10
docker compose run --rm minio_init

# 6. Start ClickHouse
echo -e "\n${BLUE}Starting ClickHouse...${NC}"
docker compose up -d clickhouse
echo "Waiting 20s for ClickHouse to be ready..."
sleep 20

# 7. Build and start Dagster
echo -e "\n${BLUE}Building and starting Dagster...${NC}"
docker compose build dagster-webserver dagster-daemon
docker compose up -d dagster-webserver dagster-daemon

# 8. Start Superset
echo -e "\n${BLUE}Starting Superset (initialising DB, this takes ~30s)...${NC}"
docker compose up -d superset superset-worker
sleep 35

# 9. Start Airbyte
echo -e "\n${BLUE}Starting Airbyte...${NC}"
docker compose up -d airbyte-server airbyte-worker airbyte-webapp

# 10. Start monitoring
echo -e "\n${BLUE}Starting Prometheus + Grafana...${NC}"
docker compose up -d prometheus grafana node-exporter

echo -e "\n${GREEN}======================================${NC}"
echo -e "${GREEN}  All services started!               ${NC}"
echo -e "${GREEN}======================================${NC}"
echo ""
echo -e "  ${BLUE}Airbyte UI${NC}       → http://localhost:8000"
echo -e "  ${BLUE}MinIO Console${NC}    → http://localhost:9001"
echo -e "  ${BLUE}Dagster UI${NC}       → http://localhost:3000"
echo -e "  ${BLUE}Superset UI${NC}      → http://localhost:8088"
echo -e "  ${BLUE}Grafana${NC}          → http://localhost:4000"
echo -e "  ${BLUE}Prometheus${NC}       → http://localhost:9090"
echo -e "  ${BLUE}ClickHouse HTTP${NC}  → http://localhost:8123"
echo ""
echo -e "${YELLOW}Next steps:${NC}"
echo "  1. Open Airbyte (8000) → connect both Postgres sources → set sync to MinIO"
echo "  2. Open Dagster (3000) → enable the every_5_minutes_schedule"
echo "  3. Open Superset (8088) → add ClickHouse as a database → build dashboards"
echo "  4. Open Grafana (4000)  → import Node Exporter dashboard (ID: 1860)"
echo ""
