import asyncio
import logging
import threading
from datetime import datetime
from typing import Optional

from kiteconnect import KiteTicker

from app.config import settings
from app.zerodha.auth import get_access_token
from app.zerodha.instruments import get_instrument_tokens, get_symbol_for_token
from app.cache.redis_client import redis_cache

logger = logging.getLogger(__name__)

# ticker state
_ticker: Optional[KiteTicker] = None
_ticker_thread: Optional[threading.Thread] = None
_is_connected = False
_event_loop: Optional[asyncio.AbstractEventLoop] = None


def _build_tick_dict(tick: dict, symbol: str) -> dict:
    """Convert raw KiteTicker tick to our standardized dict format."""
    last_price = tick.get("last_price", 0)
    close = tick.get("ohlc", {}).get("close", 0)
    change = last_price - close if close else 0
    change_pct = (change / close * 100) if close else 0

    ohlc = tick.get("ohlc", {})

    # build depth data if available
    depth = None
    if "depth" in tick:
        raw_depth = tick["depth"]
        depth = {
            "buy": [
                {
                    "price": item.get("price", 0),
                    "quantity": item.get("quantity", 0),
                    "orders": item.get("orders", 0),
                }
                for item in raw_depth.get("buy", [])
            ],
            "sell": [
                {
                    "price": item.get("price", 0),
                    "quantity": item.get("quantity", 0),
                    "orders": item.get("orders", 0),
                }
                for item in raw_depth.get("sell", [])
            ],
        }

    # format timestamps
    last_trade_time = tick.get("last_trade_time")
    if isinstance(last_trade_time, datetime):
        last_trade_time = last_trade_time.isoformat()

    exchange_ts = tick.get("exchange_timestamp")
    if isinstance(exchange_ts, datetime):
        exchange_ts = exchange_ts.isoformat()

    return {
        "instrument_token": tick.get("instrument_token"),
        "tradingsymbol": symbol,
        "last_price": last_price,
        "change": round(change, 2),
        "change_percent": round(change_pct, 2),
        "open": ohlc.get("open", 0),
        "high": ohlc.get("high", 0),
        "low": ohlc.get("low", 0),
        "close": close,
        "volume": tick.get("volume_traded", 0),
        "buy_quantity": tick.get("buy_quantity", 0),
        "sell_quantity": tick.get("sell_quantity", 0),
        "average_price": tick.get("average_traded_price", 0),
        "oi": tick.get("oi", 0),
        "oi_day_high": tick.get("oi_day_high", 0),
        "oi_day_low": tick.get("oi_day_low", 0),
        "last_trade_time": last_trade_time,
        "exchange_timestamp": exchange_ts,
        "depth": depth,
        "timestamp": datetime.now().isoformat(),
    }


async def _do_publish_batch(batch: list):
    """Publish a batch of ticks to Redis sequentially (no connection explosion)."""
    for symbol, tick_data in batch:
        try:
            await redis_cache.publish_tick(symbol, tick_data)
            await redis_cache.update_snapshot(symbol, tick_data)
        except Exception as e:
            logger.error("Redis publish error for %s: %s", symbol, e)


def _on_ticks(ws, ticks):
    """Callback when ticks are received from Zerodha."""
    if not _event_loop or _event_loop.is_closed():
        return
    batch = []
    for tick in ticks:
        token = tick.get("instrument_token")
        symbol = get_symbol_for_token(token)
        tick_data = _build_tick_dict(tick, symbol)
        batch.append((symbol, tick_data))
    # schedule ONE coroutine for the entire batch (not 200 separate ones)
    asyncio.run_coroutine_threadsafe(_do_publish_batch(batch), _event_loop)


def _on_connect(ws, response):
    """Callback when WebSocket connects to Zerodha."""
    global _is_connected
    _is_connected = True
    logger.info("KiteTicker connected")

    # subscribe to all F&O instrument tokens
    tokens = get_instrument_tokens()
    if tokens:
        # KiteTicker allows max 3000 tokens per connection
        ws.subscribe(tokens)
        ws.set_mode(ws.MODE_FULL, tokens)
        logger.info("Subscribed to %d instruments in FULL mode", len(tokens))

    # update status in Redis
    if _event_loop and not _event_loop.is_closed():
        asyncio.run_coroutine_threadsafe(
            redis_cache.set_ticker_status(True),
            _event_loop,
        )


def _on_close(ws, code, reason):
    """Callback when WebSocket closes."""
    global _is_connected
    _is_connected = False
    logger.warning("KiteTicker closed: code=%s reason=%s", code, reason)
    if _event_loop and not _event_loop.is_closed():
        asyncio.run_coroutine_threadsafe(
            redis_cache.set_ticker_status(False),
            _event_loop,
        )


def _on_error(ws, code, reason):
    """Callback on WebSocket error."""
    logger.error("KiteTicker error: code=%s reason=%s", code, reason)


def _on_reconnect(ws, attempts_count):
    """Callback when WebSocket is reconnecting."""
    logger.info("KiteTicker reconnecting... attempt %d", attempts_count)


def _on_noreconnect(ws):
    """Callback when max reconnect attempts exhausted."""
    global _is_connected
    _is_connected = False
    logger.error("KiteTicker max reconnect attempts exhausted")


def start_ticker(loop: asyncio.AbstractEventLoop):
    """
    Start KiteTicker WebSocket in a background thread.
    The loop param is the main asyncio event loop for scheduling Redis publishes.
    """
    global _ticker, _ticker_thread, _event_loop

    _event_loop = loop
    access_token = get_access_token()

    if not access_token:
        logger.error("Cannot start ticker: no access token")
        return

    _ticker = KiteTicker(
        api_key=settings.kite_api_key,
        access_token=access_token,
    )

    _ticker.on_ticks = _on_ticks
    _ticker.on_connect = _on_connect
    _ticker.on_close = _on_close
    _ticker.on_error = _on_error
    _ticker.on_reconnect = _on_reconnect
    _ticker.on_noreconnect = _on_noreconnect

    # run ticker in a daemon thread so it doesn't block the event loop
    # KiteTicker.connect() is blocking (runs its own event loop)
    _ticker_thread = threading.Thread(
        target=_ticker.connect,
        kwargs={"threaded": False},
        daemon=True,
        name="kite-ticker",
    )
    _ticker_thread.start()
    logger.info("KiteTicker thread started")


def stop_ticker():
    """Stop the KiteTicker WebSocket."""
    global _ticker, _is_connected
    if _ticker:
        try:
            _ticker.close()
        except Exception as e:
            logger.warning("Error closing ticker: %s", e)
        _is_connected = False
        logger.info("KiteTicker stopped")


def is_ticker_connected() -> bool:
    """Check if ticker WebSocket is connected."""
    return _is_connected
