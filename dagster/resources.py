"""
resources.py — shared resource definitions for the lakehouse pipeline.
All secrets come from environment variables (set in .env and docker-compose).
"""

import os
import boto3
import clickhouse_connect
import psycopg2
from dagster import ConfigurableResource, EnvVar


class MinIOResource(ConfigurableResource):
    """S3-compatible MinIO client for reading/writing lake files."""
    endpoint_url: str = EnvVar("AWS_ENDPOINT_URL")
    access_key: str = EnvVar("AWS_ACCESS_KEY_ID")
    secret_key: str = EnvVar("AWS_SECRET_ACCESS_KEY")

    def get_client(self):
        return boto3.client(
            "s3",
            endpoint_url=self.endpoint_url,
            aws_access_key_id=self.access_key,
            aws_secret_access_key=self.secret_key,
        )

    def get_resource(self):
        return boto3.resource(
            "s3",
            endpoint_url=self.endpoint_url,
            aws_access_key_id=self.access_key,
            aws_secret_access_key=self.secret_key,
        )


class ClickHouseResource(ConfigurableResource):
    """ClickHouse connection for warehouse writes and reads."""
    host: str = EnvVar("CLICKHOUSE_HOST")
    port: int = 8123
    user: str = EnvVar("CLICKHOUSE_USER")
    password: str = EnvVar("CLICKHOUSE_PASSWORD")
    database: str = EnvVar("CLICKHOUSE_DB")

    def get_client(self):
        return clickhouse_connect.get_client(
            host=self.host,
            port=self.port,
            username=self.user,
            password=self.password,
            database=self.database,
        )


class SourceDB1Resource(ConfigurableResource):
    """Read-only connection to source Postgres DB 1 (via OpenVPN)."""
    host: str = EnvVar("SOURCE_DB1_HOST")
    port: int = 5432
    user: str = EnvVar("SOURCE_DB1_USER")
    password: str = EnvVar("SOURCE_DB1_PASSWORD")
    dbname: str = EnvVar("SOURCE_DB1_NAME")

    def get_connection(self):
        return psycopg2.connect(
            host=self.host,
            port=self.port,
            user=self.user,
            password=self.password,
            dbname=self.dbname,
        )


class SourceDB2Resource(ConfigurableResource):
    """Read-only connection to source Postgres DB 2 (same network)."""
    host: str = EnvVar("SOURCE_DB2_HOST")
    port: int = 5432
    user: str = EnvVar("SOURCE_DB2_USER")
    password: str = EnvVar("SOURCE_DB2_PASSWORD")
    dbname: str = EnvVar("SOURCE_DB2_NAME")

    def get_connection(self):
        return psycopg2.connect(
            host=self.host,
            port=self.port,
            user=self.user,
            password=self.password,
            dbname=self.dbname,
        )
