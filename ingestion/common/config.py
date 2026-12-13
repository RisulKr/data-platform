
import os
from pathlib import Path

from dotenv import load_dotenv

# Locate the repository root .env file.
PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")


def get_env(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)

    if value is None:
        raise ValueError(f"Missing environment variable: {name}")

    return value


WORLD_BANK_BASE_URL = get_env(
    "WORLD_BANK_BASE_URL",
    "https://api.worldbank.org/v2"
)

WORLD_BANK_SOURCE_ID = int(get_env("WORLD_BANK_SOURCE_ID", "2"))
WORLD_BANK_START_YEAR = int(get_env("WORLD_BANK_START_YEAR", "2000"))
WORLD_BANK_END_YEAR = int(get_env("WORLD_BANK_END_YEAR", "2025"))
WORLD_BANK_PER_PAGE = int(get_env("WORLD_BANK_PER_PAGE", "1000"))

CLICKHOUSE_CONFIG = {
    "host": get_env("CLICKHOUSE_HOST", "localhost"),
    "port": int(get_env("CLICKHOUSE_PORT", "8123")),
    "username": get_env("CLICKHOUSE_USER", "minio_dev_admin"),
    "password": get_env("CLICKHOUSE_PASSWORD"),
    "database": get_env("CLICKHOUSE_DATABASE", "raw"),
}

S3_CONFIG = {
    "endpoint_url": get_env("S3_ENDPOINT_URL"),
    "access_key": get_env("S3_ACCESS_KEY"),
    "secret_key": get_env("S3_SECRET_KEY"),
    "bucket": get_env("S3_BUCKET", "global-data-lake"),
    "region": get_env("S3_REGION", "us-east-1"),
}
