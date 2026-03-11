import asyncio
import logging
import redis.asyncio as aioredis
import orjson
from typing import AsyncGenerator, Optional

from app.config import settings

logger = logging.getLogger(__name__)

# Redis key constants
SNAPSHOT_KEY = "stock:snapshot"
TICKS_CHANNEL = "ticks"
TICKER_STATUS_KEY = "ticker:status"


class RedisCache:
    def __init__(self):
        self._redis: Optional[aioredis.Redis] = None

    async def connect(self):
        """Connect to Redis with limited connection pool. Retries on failure."""
        for attempt in range(5):
            try:
                self._redis = aioredis.from_url(
                    settings.redis_url,
                    decode_responses=False,
                    max_connections=200,
                    socket_connect_timeout=10,
                    socket_timeout=10,
                    retry_on_timeout=True,
                )
                await self._redis.ping()
                logger.info("Connected to Redis at %s", settings.redis_url)
                return
            except Exception as e:
                logger.warning(
                    "Redis connect attempt %d/5 failed: %s", attempt + 1, e
                )
                if self._redis:
                    try:
                        await self._redis.aclose()
                    except Exception:
                        pass
                    self._redis = None
                if attempt < 4:
                    await asyncio.sleep(3 * (attempt + 1))
        # if all retries fail, log error but don't crash the app
        logger.error("Could not connect to Redis after 5 attempts. App will run without cache.")

    async def disconnect(self):
        """Disconnect from Redis and close all connections."""
        if self._redis:
            await self._redis.aclose()
        logger.info("Disconnected from Redis")

    async def is_connected(self) -> bool:
        """Check if Redis is reachable."""
        try:
            if self._redis:
                await self._redis.ping()
                return True
        except Exception:
            pass
        return False

    async def publish_tick(self, symbol: str, data: dict):
        """Publish tick data to Redis pub/sub channel."""
        if not self._redis:
            return
        payload = orjson.dumps({"symbol": symbol, "data": data})
        await self._redis.publish(TICKS_CHANNEL, payload)

    async def update_snapshot(self, symbol: str, data: dict):
        """Update latest tick data in Redis hash."""
        if not self._redis:
            return
        serialized = orjson.dumps(data)
        await self._redis.hset(SNAPSHOT_KEY, symbol, serialized)

    async def get_snapshot(self) -> dict:
        """Get all latest tick data from Redis hash."""
        if not self._redis:
            return {}
        raw = await self._redis.hgetall(SNAPSHOT_KEY)
        result = {}
        for key, value in raw.items():
            symbol = key.decode("utf-8") if isinstance(key, bytes) else key
            result[symbol] = orjson.loads(value)
        return result

    async def get_snapshot_single(self, symbol: str) -> Optional[dict]:
        """Get latest tick for a single symbol."""
        if not self._redis:
            return None
        raw = await self._redis.hget(SNAPSHOT_KEY, symbol)
        if raw:
            return orjson.loads(raw)
        return None

    async def get_tracked_count(self) -> int:
        """Get number of symbols in snapshot."""
        if not self._redis:
            return 0
        return await self._redis.hlen(SNAPSHOT_KEY)

    async def set_ticker_status(self, connected: bool):
        """Store ticker connection status."""
        if not self._redis:
            return
        await self._redis.set(TICKER_STATUS_KEY, b"1" if connected else b"0")

    async def get_ticker_status(self) -> bool:
        """Get ticker connection status."""
        if not self._redis:
            return False
        val = await self._redis.get(TICKER_STATUS_KEY)
        return val == b"1"

    async def get_watchlist(self) -> list:
        """Get stock watchlist from Redis."""
        if not self._redis:
            return []
        try:
            raw = await self._redis.get("stock:watchlist")
            if raw:
                return orjson.loads(raw)
        except Exception as e:
            logger.error("Error reading watchlist from Redis: %s", e)
        return []

    async def set_watchlist(self, symbols: list):
        """Save stock watchlist to Redis."""
        if not self._redis:
            return
        try:
            await self._redis.set("stock:watchlist", orjson.dumps(symbols))
        except Exception as e:
            logger.error("Error saving watchlist to Redis: %s", e)

    async def subscribe_ticks(self) -> AsyncGenerator[dict, None]:
        """Async generator that yields ticks from Redis pub/sub."""
        if not self._redis:
            return
        pubsub = self._redis.pubsub()
        await pubsub.subscribe(TICKS_CHANNEL)
        try:
            while True:
                message = await pubsub.get_message(
                    ignore_subscribe_messages=True,
                    timeout=1.0,
                )
                if message and message["type"] == "message":
                    data = orjson.loads(message["data"])
                    yield data
                else:
                    await asyncio.sleep(0.01)
        except asyncio.CancelledError:
            pass
        finally:
            try:
                await pubsub.unsubscribe(TICKS_CHANNEL)
                await pubsub.aclose()
            except Exception:
                pass


# singleton instance
redis_cache = RedisCache()
