FROM python:3.11-slim

WORKDIR /opt/dagster/app

# System deps
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc g++ git curl \
    && rm -rf /var/lib/apt/lists/*

# Python deps — Dagster core + all integrations needed
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# dbt project lives at /opt/dagster/dbt (mounted as volume)
ENV DAGSTER_HOME=/opt/dagster/dagster_home
RUN mkdir -p $DAGSTER_HOME

COPY dagster.yaml $DAGSTER_HOME/dagster.yaml
COPY workspace.yaml .
COPY definitions.py .
COPY resources.py .
COPY assets/ assets/
COPY jobs/ jobs/
COPY schedules/ schedules/
