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

    # Connection pool
    DB_POOL_SIZE: int = 5
    DB_MAX_OVERFLOW: int = 10
    DB_POOL_TIMEOUT: int = 30
    DB_POOL_RECYCLE: int = 1800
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