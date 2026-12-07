"""Environment-backed application settings."""
from pathlib import Path

from dotenv import load_dotenv
from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env", override=False)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=PROJECT_ROOT / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    supabase_url: str | None = None
    supabase_anon_key: str | None = None
    supabase_service_role_key: str | None = None
    supabase_db_url: str | None = None
    prefect_api_url: str | None = None
    prefect_api_key: str | None = None
    app_timezone: str = "Asia/Kolkata"
    app_env: str = "local"
    log_level: str = "INFO"
    streamlit_server_port: int = 8501
    streamlit_server_headless: bool = True
    model_name: str = "pm25_linear"


def require_supabase() -> tuple[str, str]:
    settings = Settings()
    if not settings.supabase_url or not settings.supabase_service_role_key:
        raise RuntimeError("Supabase persistence is not configured. Set SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY in .env.")
    return settings.supabase_url, settings.supabase_service_role_key
