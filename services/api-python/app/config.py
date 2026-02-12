from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_name: str = "SurgiFlow API"
    kafka_bootstrap_servers: str = "redpanda:9092"
    enriched_topic: str = "robot.telemetry.enriched.v1"
    database_url: str = "postgresql+psycopg://surgiflow:surgiflow@postgres:5432/surgiflow"
    alert_service_base_url: str = "http://localhost:8082"
    disable_kafka_ingestion: bool = False
    require_api_key: bool = True
    api_key: str = "surgiflow-demo-key"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
