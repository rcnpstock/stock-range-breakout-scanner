import logging
import json
from datetime import datetime, timezone, timedelta
from kiteconnect import KiteConnect
from typing import Optional

from app.config import settings

logger = logging.getLogger(__name__)

# module-level kite instance
_kite: Optional[KiteConnect] = None
_access_token: Optional[str] = None

# Redis key for persisting access token
_REDIS_TOKEN_KEY = "zerodha:access_token"


def get_kite() -> KiteConnect:
    """Get or create KiteConnect instance."""
    global _kite
    if _kite is None:
        _kite = KiteConnect(api_key=settings.kite_api_key)
    return _kite


def set_credentials(api_key: str, api_secret: str):
    """Update API key and secret at runtime (from frontend form)."""
    global _kite
    settings.kite_api_key = api_key
    settings.kite_api_secret = api_secret
    # recreate kite instance with new api_key
    _kite = KiteConnect(api_key=api_key)
    logger.info("Credentials updated via frontend")


def get_login_url() -> str:
    """Generate Zerodha login URL."""
    kite = get_kite()
    return kite.login_url()


def generate_session(request_token: str) -> dict:
    """Exchange request_token for access_token."""
    global _access_token
    kite = get_kite()
    data = kite.generate_session(
        request_token,
        api_secret=settings.kite_api_secret,
    )
    _access_token = data["access_token"]
    kite.set_access_token(_access_token)
    # also update settings so ticker can use it
    settings.kite_access_token = _access_token
    logger.info("Access token generated successfully")
    # persist to Redis so it survives server restarts
    _save_token_to_redis(_access_token)
    return data


def set_access_token(token: str):
    """Manually set access token (e.g. from env or stored token)."""
    global _access_token
    _access_token = token
    kite = get_kite()
    kite.set_access_token(token)
    settings.kite_access_token = token
    logger.info("Access token set manually")


def get_access_token() -> Optional[str]:
    """Get current access token."""
    return _access_token or settings.kite_access_token


def is_authenticated() -> bool:
    """Check if we have a valid access token."""
    token = get_access_token()
    return token is not None and token != ""


def _get_today_ist() -> str:
    """Get today's date string in IST."""
    ist = datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)
    return ist.strftime("%Y-%m-%d")


def _save_token_to_redis(token: str):
    """Save access token to Redis with today's date (sync, fire-and-forget)."""
    try:
        import asyncio
        from app.cache.redis_client import redis_cache
        data = json.dumps({"token": token, "date": _get_today_ist()})
        # schedule the async save without blocking
        loop = asyncio.get_event_loop()
        if loop.is_running():
            asyncio.ensure_future(_async_save_token(data))
        else:
            loop.run_until_complete(_async_save_token(data))
    except Exception as e:
        logger.error("Failed to save token to Redis: %s", e)


async def _async_save_token(data: str):
    """Async helper to save token to Redis."""
    from app.cache.redis_client import redis_cache
    try:
        if redis_cache._redis:
            await redis_cache._redis.set(_REDIS_TOKEN_KEY, data)
            logger.info("Access token saved to Redis for today")
    except Exception as e:
        logger.error("Redis token save error: %s", e)


async def restore_token_from_redis() -> bool:
    """Restore access token from Redis if it was saved today. Returns True if restored."""
    try:
        from app.cache.redis_client import redis_cache
        if not redis_cache._redis:
            return False

        raw = await redis_cache._redis.get(_REDIS_TOKEN_KEY)
        if not raw:
            return False

        data = json.loads(raw)
        saved_date = data.get("date", "")
        token = data.get("token", "")

        # only restore if token was saved TODAY (Zerodha tokens expire daily)
        if saved_date != _get_today_ist():
            logger.info("Saved token is from %s (not today), ignoring", saved_date)
            return False

        if not token:
            return False

        # restore it
        set_access_token(token)
        logger.info("Access token restored from Redis (saved today %s)", saved_date)
        return True

    except Exception as e:
        logger.error("Failed to restore token from Redis: %s", e)
        return False
