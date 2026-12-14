# common/config.py

from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


PROJECT_ROOT = Path(__file__).resolve().parents[1]


class Settings(BaseSettings):

    # Application
    APP_NAME: str = "NEPSE Data Engine"
    APP_ENV: str = "development"
    DEBUG: bool = False

    # Database
    DATABASE_URL: str

    # Connection pool. Each process (web app, floorsheet worker, homepage monitor) owns ONE engine and
    # uses it sequentially, so one pooled connection is enough. Override with the DB_POOL_* env vars.
    DB_POOL_SIZE: int = 1
    DB_MAX_OVERFLOW: int = 0
    DB_POOL_TIMEOUT: int = 15
    DB_POOL_RECYCLE: int = 900
    DB_ECHO: bool = False

    # LLM (OpenAI-compatible chat completions API)
    FREELLM_API_KEY: str = ""
    FREELLM_BASE_URL: str = "https://freellmapi-tsk8.onrender.com/v1"
    FREELLM_MODEL: str = "auto"
    LLM_TIMEOUT: int = 120
    LLM_RETRIES: int = 4

    model_config = SettingsConfigDict(
        env_file=PROJECT_ROOT / ".env",
        env_file_encoding="utf-8",
        case_sensitive=True,
        extra="ignore",
    )


settings = Settings()