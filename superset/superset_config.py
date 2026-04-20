"""
superset/superset_config.py
Production-grade Superset configuration.
Secrets and URLs are injected via environment variables.
"""

import os

# ── Core ──────────────────────────────────────────────────────────
SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = os.environ["DATABASE_URL"]

# ── Cache (Redis) ─────────────────────────────────────────────────
REDIS_URL = os.environ.get("REDIS_URL", "redis://redis:6379/0")

CACHE_CONFIG = {
    "CACHE_TYPE": "RedisCache",
    "CACHE_DEFAULT_TIMEOUT": 300,
    "CACHE_KEY_PREFIX": "superset_",
    "CACHE_REDIS_URL": REDIS_URL,
}

DATA_CACHE_CONFIG = {
    "CACHE_TYPE": "RedisCache",
    "CACHE_DEFAULT_TIMEOUT": 600,
    "CACHE_KEY_PREFIX": "superset_data_",
    "CACHE_REDIS_URL": REDIS_URL,
}

# ── Celery (async queries) ────────────────────────────────────────
class CeleryConfig:
    broker_url = REDIS_URL
    result_backend = REDIS_URL
    worker_log_level = "INFO"
    worker_prefetch_multiplier = 1
    task_acks_late = True

CELERY_CONFIG = CeleryConfig

# ── Feature flags ────────────────────────────────────────────────
FEATURE_FLAGS = {
    "ENABLE_TEMPLATE_PROCESSING": True,   # Jinja2 in SQL
    "DASHBOARD_NATIVE_FILTERS": True,
    "DASHBOARD_CROSS_FILTERS": True,
    "ALERT_REPORTS": True,
    "DRILL_TO_DETAIL": True,
    "DRILL_BY": True,
}

# ── Security ──────────────────────────────────────────────────────
# Allow embedding dashboards in iframes (needed for public dashboards)
TALISMAN_ENABLED = False
WTF_CSRF_ENABLED = True

# Public role gets read-only access to specific dashboards
PUBLIC_ROLE_LIKE = "Gamma"

# ── Email (optional — for alerts) ────────────────────────────────
SMTP_HOST = os.environ.get("SMTP_HOST", "")
SMTP_PORT = int(os.environ.get("SMTP_PORT", 587))
SMTP_STARTTLS = True
SMTP_SSL = False
SMTP_USER = os.environ.get("SMTP_USER", "")
SMTP_PASSWORD = os.environ.get("SMTP_PASSWORD", "")
SMTP_MAIL_FROM = os.environ.get("SMTP_MAIL_FROM", "")

# ── Misc ──────────────────────────────────────────────────────────
ROW_LIMIT = 50000
VIZ_ROW_LIMIT = 10000
SUPERSET_WEBSERVER_TIMEOUT = 120
SQL_MAX_ROW = 100000
