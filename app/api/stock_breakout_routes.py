import logging
from typing import List
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from app import telegram
from app.zerodha.stock_tick_store import (
    RANGE_INTERVALS,
    CHART_INTERVALS,
    get_live_prices,
    get_live_signals,
    get_live_data,
    get_watchlist,
    set_watchlist,
    set_symbol_alert,
    get_symbol_alerts,
    set_active_interval,
    get_active_interval,
    get_alert_log,
    clear_alert_log,
    reset_engine,
    get_loading_progress,
    fetch_range_chart_data,
)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/stock-breakout")


class WatchlistUpdate(BaseModel):
    symbols: List[str]


class TelegramConfig(BaseModel):
    bot_token: str
    chat_id: str


class TelegramAlert(BaseModel):
    symbol: str
    signal: str
    range_high: float
    range_low: float
    signal_time: str
    range_interval: str
    current_price: float = 0


# ============================================================================
# live data endpoints (read from memory, 0 API calls)
# ============================================================================

@router.get("/live-prices")
async def get_live_prices_endpoint():
    # reads from stock_tick_store memory, 0 Zerodha API calls
    return get_live_prices()


@router.get("/live-signals")
async def get_live_signals_endpoint(range_interval: str = "15m"):
    # reads from stock_tick_store memory, 0 Zerodha API calls
    if range_interval not in RANGE_INTERVALS:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid range interval. Use one of: {RANGE_INTERVALS}",
        )
    return get_live_signals(range_interval)


@router.get("/live-data")
async def get_live_data_endpoint(range_interval: str = "15m"):
    # combined: prices + signals in one call (0 API calls)
    if range_interval not in RANGE_INTERVALS:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid range interval. Use one of: {RANGE_INTERVALS}",
        )
    return get_live_data(range_interval)


# ============================================================================
# watchlist management
# ============================================================================

@router.get("/watchlist")
async def get_watchlist_endpoint():
    wl = get_watchlist()
    return {"count": len(wl), "symbols": wl}


@router.post("/watchlist")
async def update_watchlist_endpoint(body: WatchlistUpdate):
    # update watchlist (max 250 symbols)
    symbols = [s.upper().strip() for s in body.symbols if s.strip()]
    if len(symbols) == 0:
        raise HTTPException(400, "At least 1 symbol required")
    if len(symbols) > 250:
        raise HTTPException(400, "Maximum 250 symbols allowed")
    await set_watchlist(symbols)
    return {"count": len(symbols), "symbols": symbols}


@router.get("/all-symbols")
async def get_all_symbols():
    # return all ~200 F&O symbols for watchlist picker
    try:
        from app.zerodha.instruments import get_symbol_list
        symbols = get_symbol_list()
        return {"count": len(symbols), "symbols": sorted(symbols)}
    except Exception as e:
        logger.error("Error fetching F&O symbols: %s", e)
        # return default list as fallback
        from app.zerodha.stock_tick_store import DEFAULT_WATCHLIST
        return {"count": len(DEFAULT_WATCHLIST), "symbols": sorted(DEFAULT_WATCHLIST), "fallback": True}


# ============================================================================
# per-symbol alert control
# ============================================================================

@router.get("/symbol-alerts")
async def get_symbol_alerts_endpoint():
    return get_symbol_alerts()


@router.post("/symbol-alert")
async def toggle_symbol_alert(symbol: str, enabled: bool = True):
    symbol = symbol.upper()
    watchlist = get_watchlist()
    if symbol not in watchlist:
        raise HTTPException(404, f"Symbol not in watchlist: {symbol}")
    set_symbol_alert(symbol, enabled)
    return {"symbol": symbol, "alert_enabled": enabled}


# ============================================================================
# alert interval control
# ============================================================================

@router.post("/set-alert-interval")
async def set_alert_interval_endpoint(interval: str = "15m"):
    if interval not in RANGE_INTERVALS:
        raise HTTPException(400, f"Invalid interval. Use one of: {RANGE_INTERVALS}")
    set_active_interval(interval)
    return {"active_interval": interval}


@router.get("/alert-interval")
async def get_alert_interval_endpoint():
    return {"active_interval": get_active_interval()}


# ============================================================================
# alert log
# ============================================================================

@router.get("/alert-log")
async def get_alert_log_endpoint():
    log = get_alert_log()
    return {"count": len(log), "alerts": log}


@router.delete("/alert-log")
async def clear_alert_log_endpoint():
    clear_alert_log()
    return {"status": "cleared"}


@router.get("/loading-progress")
async def loading_progress_endpoint():
    return get_loading_progress()


@router.post("/reset")
async def reset_engine_endpoint():
    """Full reset: clear all breakout states, alert log, re-load ranges + pre-populate.
    Use this to test the system from scratch without restarting the server."""
    await reset_engine()
    return {"status": "reset complete"}


# ============================================================================
# chart data (on-demand, 2 Zerodha API calls)
# ============================================================================

@router.get("/range-chart/{symbol}")
async def get_range_chart(
    symbol: str,
    range_interval: str = "15m",
    chart_interval: str = "1m",
):
    symbol = symbol.upper()
    watchlist = get_watchlist()
    if symbol not in watchlist:
        raise HTTPException(404, f"Symbol not in watchlist: {symbol}")
    if range_interval not in RANGE_INTERVALS:
        raise HTTPException(400, f"Invalid range interval. Use one of: {RANGE_INTERVALS}")
    if chart_interval not in CHART_INTERVALS:
        raise HTTPException(400, f"Invalid chart interval. Use one of: {CHART_INTERVALS}")

    try:
        data = await fetch_range_chart_data(symbol, range_interval, chart_interval)
        return data
    except Exception as e:
        logger.error("Error fetching stock range chart for %s: %s", symbol, e)
        raise HTTPException(status_code=500, detail=str(e))


# ============================================================================
# telegram endpoints (same as crypto, shared telegram module)
# ============================================================================

@router.get("/telegram/status")
async def telegram_status():
    return telegram.get_status()


@router.post("/telegram/config")
async def configure_telegram(config: TelegramConfig):
    if not config.bot_token or not config.chat_id:
        raise HTTPException(400, "Both bot_token and chat_id are required")
    telegram.configure(config.bot_token, config.chat_id)
    telegram.set_enabled(True)
    return {"status": "configured", "enabled": True}


@router.post("/telegram/toggle")
async def toggle_telegram(enabled: bool = True):
    telegram.set_enabled(enabled)
    return {"enabled": telegram.is_enabled(), "configured": telegram.is_configured()}


@router.post("/telegram/send-alert")
async def send_telegram_alert(alert: TelegramAlert):
    if not telegram.is_enabled():
        return {"status": "disabled", "sent": False}

    success = await telegram.send_breakout_alert(
        symbol=alert.symbol,
        signal=alert.signal,
        range_high=alert.range_high,
        range_low=alert.range_low,
        signal_time=alert.signal_time,
        range_interval=alert.range_interval,
        current_price=alert.current_price,
    )
    return {"status": "sent" if success else "failed", "sent": success}


@router.post("/telegram/test")
async def test_telegram():
    if not telegram.is_configured():
        raise HTTPException(400, "Telegram not configured. Set bot_token and chat_id first.")
    success = await telegram.send_message("✅ <b>Test Alert</b>\n\nYour Stock Range Breakout Telegram alerts are working!")
    if success:
        return {"status": "sent", "message": "Test message sent successfully"}
    raise HTTPException(500, "Failed to send test message. Check your bot token and chat ID.")
