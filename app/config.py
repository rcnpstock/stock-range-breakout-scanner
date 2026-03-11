from pydantic_settings import BaseSettings
from typing import Optional


class Settings(BaseSettings):
    # Zerodha KiteConnect
    kite_api_key: str = ""
    kite_api_secret: str = ""
    kite_access_token: Optional[str] = None

    # Redis
    redis_url: str = "redis://localhost:6379/0"

    # Server
    host: str = "0.0.0.0"
    port: int = 8000
    workers: int = 1

    # Telegram
    telegram_bot_token: str = ""
    telegram_chat_id: str = ""

    # Logging
    log_level: str = "info"

    model_config = {
        "env_file": ".env",
        "env_file_encoding": "utf-8",
    }


# singleton settings instance
settings = Settings()
