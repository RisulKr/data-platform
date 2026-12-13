
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


AI_PROJECT_DIR = Path(__file__).resolve().parents[1]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=AI_PROJECT_DIR / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    openai_api_key: str
    openai_model: str = "gpt-4o-mini"

    clickhouse_database: str = "analytics_dev"
    clickhouse_table: str = "int_world_bank_indicators_gdp"

    ai_max_rows: int = 100


settings = Settings()