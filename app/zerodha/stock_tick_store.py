import asyncio
import logging
import time
from datetime import datetime, timezone, timedelta
from typing import Dict, Optional, List

from app import telegram
from app.cache.redis_client import redis_cache

logger = logging.getLogger(__name__)

# ============================================================================
# constants
# ============================================================================

# range intervals: user-facing key -> Zerodha historical API format
RANGE_INTERVALS = ["5m", "15m", "30m", "1h"]
INTERVAL_TO_ZERODHA = {
    "5m": "5minute",
    "15m": "15minute",
    "30m": "30minute",
    "1h": "60minute",
}
INTERVAL_MINUTES = {
    "5m": 5, "15m": 15, "30m": 30, "1h": 60,
}

# chart intervals for on-demand chart data
CHART_INTERVALS = ["1m", "3m", "5m", "15m", "30m", "1h"]
CHART_INTERVAL_TO_ZERODHA = {
    "1m": "minute",
    "3m": "3minute",
    "5m": "5minute",
    "15m": "15minute",
    "30m": "30minute",
    "1h": "60minute",
}

# default watchlist (30 F&O stocks)
DEFAULT_WATCHLIST = [
    "AXISBANK", "ASIANPAINT", "BAJFINANCE", "ADANIENT", "MCX",
]
MAX_WATCHLIST = 250

# market hours IST: 9:15 AM to 3:30 PM weekdays
MARKET_OPEN_HOUR = 9
MARKET_OPEN_MIN = 15
MARKET_CLOSE_HOUR = 15
MARKET_CLOSE_MIN = 30

# ============================================================================
# in-memory storage
# ============================================================================

# latest price per symbol from Redis ticks
_latest_prices: Dict[str, Dict] = {}

# range cache: "RELIANCE:15m" -> {"high", "low", "open", "close", "range_time", ...}
_range_cache: Dict[str, Dict] = {}

# breakout state: "RELIANCE:15m" -> {"buy_signal", "buy_time", "buy_alerted", "buy_live", "sell_signal", ...}
_breakout_state: Dict[str, Dict] = {}

# tick counter (for stats/monitoring only)
_tick_count = 0

# READINESS GATE: True only after ranges + historical pre-population are fully loaded
# tick subscriber MUST skip ALL breakout detection when this is False
# prevents false alerts during startup/reset when states are being initialized
_engine_ready: bool = False

# loading progress tracking (for frontend progress bar)
_loading_progress: Dict = {"phase": "idle", "current": 0, "total": 0, "percent": 0}

# track current trading date so we can reset ranges + breakout state daily
_current_date: Optional[str] = None

# True once first-candle ranges have been loaded for today - NEVER re-fetch after this
_ranges_loaded_today: bool = False

# per-symbol alert toggle (default: all watchlist symbols enabled)
_alert_symbols: set = set()

# active alert interval: only this interval triggers Telegram alerts
_active_interval: str = "15m"

# alert log: stores all triggered breakout signals (most recent first)
_alert_log: list = []
_MAX_ALERT_LOG = 200

# current watchlist (loaded from Redis on startup)
_watchlist: List[str] = []

# FAST PATH: symbols where both buy AND sell are True for active interval
# these symbols are skipped entirely in the tick subscriber (zero processing)
_fully_done: set = set()

# direct alert queue: breakout detection appends here, no scanning needed
# drained immediately after each tick (typically 0-1 items)
_pending_alerts: list = []

# background task handles
_redis_task: Optional[asyncio.Task] = None
_range_task: Optional[asyncio.Task] = None

# flag to stop loops
_running = False


# ============================================================================
# market hours check
# ============================================================================
def _is_market_hours() -> bool:
    # check if current time is within Indian market hours (IST weekdays 9:15-15:30)
    ist = datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)
    # weekday: 0=Mon, 6=Sun
    if ist.weekday() >= 5:
        return False
    market_open = ist.replace(hour=MARKET_OPEN_HOUR, minute=MARKET_OPEN_MIN, second=0, microsecond=0)
    market_close = ist.replace(hour=MARKET_CLOSE_HOUR, minute=MARKET_CLOSE_MIN, second=0, microsecond=0)
    return market_open <= ist <= market_close


# ============================================================================
# breakout detection - pure in-memory, no API calls
# ============================================================================
def _check_breakouts_for_tick(symbol: str, price: float):
    # READINESS GATE: skip ALL detection until engine is fully initialized
    if not _engine_ready:
        return

    for interval in RANGE_INTERVALS:
        cache_key = f"{symbol}:{interval}"
        rng = _range_cache.get(cache_key)
        if not rng:
            continue

        state = _breakout_state.get(cache_key)
        if not state:
            # track BUY and SELL independently
            _breakout_state[cache_key] = {
                "buy_signal": False,
                "buy_time": None,
                "buy_alerted": False,
                "buy_live": False,
                "sell_signal": False,
                "sell_time": None,
                "sell_alerted": False,
                "sell_live": False,
                "was_inside": False,
            }
            state = _breakout_state[cache_key]

        # both already detected, nothing more to do
        if state["buy_signal"] and state["sell_signal"]:
            continue

        # track whether price has been seen inside the range at least once
        if not state["was_inside"]:
            if rng["low"] < price < rng["high"]:
                state["was_inside"] = True
            else:
                # price already beyond range = historical breakout
                hist = _historical_breakout_times.get(symbol, {})
                if price >= rng["high"] and not state["buy_signal"]:
                    state["buy_signal"] = True
                    state["buy_time"] = hist.get("buy_time", "---")
                    state["buy_alerted"] = True
                    state["buy_live"] = False
                if price <= rng["low"] and not state["sell_signal"]:
                    state["sell_signal"] = True
                    state["sell_time"] = hist.get("sell_time", "---")
                    state["sell_alerted"] = True
                    state["sell_live"] = False
                # mark fully done if both signals detected
                if state["buy_signal"] and state["sell_signal"]:
                    _fully_done.add(symbol)
                continue

        # price was inside range before, check for live breakouts
        ist_now = datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)
        now_ist = ist_now.strftime("%H:%M:%S")
        is_live_alert = interval == _active_interval and _is_market_hours()

        if price >= rng["high"] and not state["buy_signal"]:
            state["buy_signal"] = True
            state["buy_time"] = now_ist
            state["buy_live"] = True
            state["buy_alerted"] = True
            logger.info("STOCK LIVE BUY %s %s price=%.2f >= high=%.2f (live_alert=%s)",
                        symbol, interval, price, rng["high"], is_live_alert)
            if is_live_alert:
                _log_alert(symbol, "buy", now_ist, rng["high"], rng["low"], interval, price)
                # DIRECT QUEUE: append alert immediately, no scanning needed
                if symbol in _alert_symbols:
                    _pending_alerts.append({
                        "symbol": symbol,
                        "signal": "buy",
                        "signal_time": now_ist,
                        "range_high": rng["high"],
                        "range_low": rng["low"],
                        "interval": interval,
                        "current_price": price,
                    })

        if price <= rng["low"] and not state["sell_signal"]:
            state["sell_signal"] = True
            state["sell_time"] = now_ist
            state["sell_live"] = True
            state["sell_alerted"] = True
            logger.info("STOCK LIVE SELL %s %s price=%.2f <= low=%.2f (live_alert=%s)",
                        symbol, interval, price, rng["low"], is_live_alert)
            if is_live_alert:
                _log_alert(symbol, "sell", now_ist, rng["high"], rng["low"], interval, price)
                # DIRECT QUEUE: append alert immediately, no scanning needed
                if symbol in _alert_symbols:
                    _pending_alerts.append({
                        "symbol": symbol,
                        "signal": "sell",
                        "signal_time": now_ist,
                        "range_high": rng["high"],
                        "range_low": rng["low"],
                        "interval": interval,
                        "current_price": price,
                    })

        # mark fully done if both signals now detected
        if state["buy_signal"] and state["sell_signal"]:
            _fully_done.add(symbol)


def _log_alert(symbol: str, signal: str, signal_time: str, range_high: float, range_low: float, interval: str, price: float):
    # add to alert log (most recent first)
    ist = datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)
    entry = {
        "symbol": symbol,
        "name": symbol,
        "signal": signal,
        "signal_time": signal_time,
        "range_high": range_high,
        "range_low": range_low,
        "interval": interval,
        "price": price,
        "date": ist.strftime("%Y-%m-%d"),
        "timestamp": ist.strftime("%Y-%m-%d %H:%M:%S"),
    }
    _alert_log.insert(0, entry)
    # trim to max size
    if len(_alert_log) > _MAX_ALERT_LOG:
        del _alert_log[_MAX_ALERT_LOG:]


def get_alert_log() -> list:
    return _alert_log


def clear_alert_log():
    _alert_log.clear()


async def reset_engine():
    """Full reset: clear all breakout states, alert log, and re-run historical pre-population.
    Used for testing — gives a clean slate without server restart."""
    global _tick_count, _ranges_loaded_today, _current_date, _engine_ready

    # FIRST: disable breakout detection before clearing ANY state
    # this prevents the tick subscriber from detecting false breakouts during reload
    _engine_ready = False
    logger.info("ENGINE RESET: breakout detection DISABLED")

    # clear ALL state
    _breakout_state.clear()
    _range_cache.clear()
    _alert_log.clear()
    _historical_breakout_times.clear()
    _fully_done.clear()
    _pending_alerts.clear()
    _tick_count = 0

    # force re-load of ranges + historical pre-population
    _ranges_loaded_today = False
    _current_date = None

    # re-run full initialization (ranges + historical + pre-populate)
    # _engine_ready will be set to True inside _refresh_ranges_for_active_interval
    # AFTER all ranges are loaded AND historical states are pre-populated
    await _refresh_ranges_for_active_interval()

    logger.info("ENGINE RESET complete: %d range entries, %d pre-populated breakouts, engine_ready=%s",
                len(_range_cache), len([k for k, v in _breakout_state.items() if v.get("buy_signal") or v.get("sell_signal")]), _engine_ready)


async def _drain_pending_alerts():
    # FAST PATH: just drain the small _pending_alerts queue (typically 0-1 items)
    # no scanning of 820 entries, alerts are queued directly by _check_breakouts_for_tick
    if not _pending_alerts:
        return

    # grab all pending and clear the queue instantly
    to_send = _pending_alerts.copy()
    _pending_alerts.clear()

    # FIRE AND FORGET: send Telegram in background so tick loop is NOT blocked
    # this is the key to <100ms latency — tick processing continues immediately
    if telegram.is_enabled():
        asyncio.create_task(_send_telegram_background(to_send))


async def _send_telegram_background(alerts: list):
    # runs in background, does NOT block the tick subscriber loop
    try:
        if len(alerts) == 1:
            p = alerts[0]
            await telegram.send_breakout_alert(
                symbol=p["symbol"],
                signal=p["signal"],
                range_high=p["range_high"],
                range_low=p["range_low"],
                signal_time=p["signal_time"],
                range_interval=p["interval"],
                current_price=p["current_price"],
            )
        else:
            lines = [f"<b>{len(alerts)} BREAKOUT ALERTS</b>\n"]
            for p in alerts:
                icon = "\U0001f7e2" if p["signal"] == "buy" else "\U0001f534"
                direction = "BUY" if p["signal"] == "buy" else "SELL"
                lines.append(
                    f"{icon} <b>{p['symbol']}</b> {direction} "
                    f"@ {p['signal_time']} IST "
                    f"(Range: {p['range_low']}-{p['range_high']})"
                )
            await telegram.send_message("\n".join(lines))
        logger.info("Telegram alert sent: %d breakouts", len(alerts))
    except Exception as e:
        logger.error("Telegram alert error: %s", e)


# ============================================================================
# daily reset - clears breakout state and range cache when a new day starts
# ============================================================================
async def _daily_reset_if_needed():
    global _current_date, _ranges_loaded_today, _engine_ready
    ist = datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)
    today_str = ist.strftime("%Y-%m-%d")

    if _current_date is not None and _current_date != today_str:
        # new trading day: disable detection first, then clear all state
        _engine_ready = False
        logger.info("New trading day detected (%s -> %s), clearing breakout state and range cache",
                    _current_date, today_str)
        _breakout_state.clear()
        _range_cache.clear()
        _historical_breakout_times.clear()
        _fully_done.clear()
        _pending_alerts.clear()
        _current_date = None
        _ranges_loaded_today = False


# ============================================================================
# background Redis subscriber loop - listens for ticks from Zerodha KiteTicker
# ============================================================================
async def _redis_subscriber_loop():
    global _tick_count
    logger.info("Stock tick subscriber started - listening to Redis ticks channel")

    while _running:
        try:
            async for tick_msg in redis_cache.subscribe_ticks():
                if not _running:
                    break

                symbol = tick_msg.get("symbol", "")
                data = tick_msg.get("data", {})

                # filter: only process symbols in our watchlist
                if symbol not in _watchlist:
                    continue

                last_price = data.get("last_price", 0)
                if last_price <= 0:
                    continue

                # store latest price data (always, even for done symbols)
                _latest_prices[symbol] = data
                _tick_count += 1

                # FAST SKIP: both buy+sell already detected, no more work needed
                if symbol in _fully_done:
                    continue

                # check if new trading day started, reset if needed
                await _daily_reset_if_needed()

                # check breakouts instantly on each tick
                _check_breakouts_for_tick(symbol, last_price)

                # drain pending alerts (fire-and-forget Telegram, does NOT block)
                await _drain_pending_alerts()

        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error("Redis subscriber error: %s", e)
            # wait before retrying subscription
            await asyncio.sleep(3)

    logger.info("Stock tick subscriber stopped")


# ============================================================================
# background range refresh loop - fetches Zerodha historical candles
# ============================================================================
async def _range_refresh_loop():
    logger.info("Stock range refresh loop started - updating every 60 seconds")

    while _running:
        try:
            await _refresh_ranges_for_active_interval()
        except Exception as e:
            logger.error("Stock range refresh error: %s", e)

        # wait 60 seconds before next refresh
        await asyncio.sleep(60)

    logger.info("Stock range refresh loop stopped")


async def _refresh_ranges_for_active_interval():
    # fetch the FIRST 15-minute candle of the day (9:15-9:30 IST) as fixed range
    # this range stays the same for the entire trading day
    # NEVER re-fetch once loaded - ranges are fixed for the day
    global _current_date, _ranges_loaded_today

    # if already loaded today, do nothing (bulletproof guard)
    if _ranges_loaded_today:
        return

    # skip if not authenticated (avoids 82s delay on startup with 205 symbols)
    from app.zerodha.auth import is_authenticated
    if not is_authenticated():
        logger.info("Not authenticated, skipping range fetch")
        return

    # IST time
    ist = datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)
    today_str = ist.strftime("%Y-%m-%d")

    # second guard: check date
    if _current_date == today_str and len(_range_cache) > 0:
        _ranges_loaded_today = True
        return

    # first candle not completed until 9:30 IST
    first_candle_end = ist.replace(hour=9, minute=30, second=0, microsecond=0)
    if ist < first_candle_end:
        logger.info("First candle (9:15-9:30) not completed yet, skipping range fetch")
        return

    # define time window to fetch: 9:15 to 9:31 (buffer so Zerodha includes the 9:15 candle)
    from_time = ist.replace(hour=9, minute=15, second=0, microsecond=0)
    to_time = ist.replace(hour=9, minute=31, second=0, microsecond=0)

    zerodha_interval = "15minute"

    # single pass per stock: fetch range + breakout in one go
    # call 1: 15m candle (range), call 2: 1m candles after 9:30 (breakout times)
    # each stock is fully complete before moving to next
    total = len(_watchlist)
    fetched = 0
    global _engine_ready

    breakout_from = ist.replace(hour=9, minute=30, second=0, microsecond=0)
    can_compute_breakouts = ist > breakout_from + timedelta(minutes=1)

    _loading_progress.update({"phase": "ranges", "current": 0, "total": total, "percent": 0})
    for idx, symbol in enumerate(_watchlist):
        if not _running:
            break
        _loading_progress.update({"current": idx + 1, "percent": int((idx + 1) / total * 95)})
        try:
            # call 1: fetch first 15m candle (range high/low)
            candles = await _fetch_zerodha_first_candle(symbol, zerodha_interval, from_time, to_time)
            if not candles or len(candles) < 1:
                await asyncio.sleep(0.4)
                continue

            first_candle = candles[0]
            range_high = first_candle["high"]
            range_low = first_candle["low"]

            # store range for all intervals
            for interval in RANGE_INTERVALS:
                cache_key = f"{symbol}:{interval}"
                _range_cache[cache_key] = {
                    "high": range_high,
                    "low": range_low,
                    "open": first_candle["open"],
                    "close": first_candle["close"],
                    "range_time": "09:15",
                    "range_time_full": first_candle.get("time", ""),
                    "range_size": round(range_high - range_low, 2),
                }

            # call 2: fetch 1m candles after 9:30 to find breakout times
            # only candles AFTER 9:30 count (not the range candle itself)
            buy_time = None
            sell_time = None
            if can_compute_breakouts:
                await asyncio.sleep(0.4)  # rate limit
                token = _get_instrument_token(symbol)
                if token:
                    try:
                        from app.zerodha.auth import get_kite
                        kite = get_kite()
                        loop = asyncio.get_running_loop()
                        data = await loop.run_in_executor(
                            None,
                            lambda tok=token: kite.historical_data(
                                tok,
                                breakout_from.strftime("%Y-%m-%d %H:%M:%S"),
                                ist.strftime("%Y-%m-%d %H:%M:%S"),
                                "minute",
                            )
                        )
                        for d in data:
                            candle_high = float(d.get("high", 0))
                            candle_low = float(d.get("low", 0))
                            dt = d.get("date")
                            if buy_time is None and candle_high >= range_high:
                                buy_time = dt.strftime("%H:%M:%S") if hasattr(dt, "strftime") else str(dt)
                            if sell_time is None and candle_low <= range_low:
                                sell_time = dt.strftime("%H:%M:%S") if hasattr(dt, "strftime") else str(dt)
                            if buy_time and sell_time:
                                break
                    except Exception as e:
                        logger.error("Breakout fetch error for %s: %s", symbol, e)

            # set breakout state with real times
            if buy_time or sell_time:
                for interval in RANGE_INTERVALS:
                    cache_key = f"{symbol}:{interval}"
                    _breakout_state[cache_key] = {
                        "buy_signal": bool(buy_time),
                        "buy_time": buy_time,
                        "buy_alerted": True,
                        "buy_live": False,
                        "sell_signal": bool(sell_time),
                        "sell_time": sell_time,
                        "sell_alerted": True,
                        "sell_live": False,
                        "was_inside": True,
                    }
                if buy_time and sell_time:
                    _fully_done.add(symbol)

            _historical_breakout_times[symbol] = {"buy_time": buy_time, "sell_time": sell_time}
            fetched += 1
            logger.info("Done %s: range=%.2f-%.2f buy=%s sell=%s", symbol, range_low, range_high, buy_time, sell_time)

            await asyncio.sleep(0.4)  # rate limit

        except Exception as e:
            logger.error("Range refresh error %s: %s", symbol, e)
            await asyncio.sleep(0.4)

    # mark today as loaded
    if fetched > 0:
        _current_date = today_str
        _ranges_loaded_today = True
        _engine_ready = True
        _loading_progress.update({"phase": "ready", "current": fetched, "total": fetched, "percent": 100})
        logger.info("ENGINE READY: %d stocks fully loaded (range + breakout per stock)", fetched)

    logger.info("Stock range cache refreshed: %d/%d symbols", fetched, len(_watchlist))


# pre-computed historical breakout times: "SYMBOL" -> {"buy_time": "HH:MM:SS", "sell_time": "HH:MM:SS"}
_historical_breakout_times: Dict[str, Dict] = {}


async def _fill_real_breakout_times(ist: datetime):
    # background task: fetch 1m candles for stocks with "pre-start" breakout times
    # replaces "pre-start" with actual HH:MM:SS breakout time
    from app.zerodha.auth import get_kite, is_authenticated
    if not is_authenticated():
        return

    breakout_from = ist.replace(hour=9, minute=30, second=0, microsecond=0)
    if ist < breakout_from + timedelta(minutes=1):
        return

    kite = get_kite()

    # find symbols with "pre-start" markers
    pre_start_symbols = []
    for symbol in _watchlist:
        cache_key = f"{symbol}:15m"
        state = _breakout_state.get(cache_key)
        if state and (state.get("buy_time") == "pre-start" or state.get("sell_time") == "pre-start"):
            pre_start_symbols.append(symbol)

    if not pre_start_symbols:
        return

    logger.info("Background: fetching real breakout times for %d stocks", len(pre_start_symbols))

    for symbol in pre_start_symbols:
        if not _running:
            break

        cache_key = f"{symbol}:15m"
        rng = _range_cache.get(cache_key)
        if not rng:
            continue

        range_high = rng["high"]
        range_low = rng["low"]
        token = _get_instrument_token(symbol)
        if not token:
            continue

        try:
            loop = asyncio.get_running_loop()
            data = await loop.run_in_executor(
                None,
                lambda tok=token: kite.historical_data(
                    tok,
                    breakout_from.strftime("%Y-%m-%d %H:%M:%S"),
                    ist.strftime("%Y-%m-%d %H:%M:%S"),
                    "minute",
                )
            )

            buy_time = None
            sell_time = None
            for d in data:
                candle_high = float(d.get("high", 0))
                candle_low = float(d.get("low", 0))
                dt = d.get("date")
                if buy_time is None and candle_high >= range_high:
                    buy_time = dt.strftime("%H:%M:%S") if hasattr(dt, "strftime") else str(dt)
                if sell_time is None and candle_low <= range_low:
                    sell_time = dt.strftime("%H:%M:%S") if hasattr(dt, "strftime") else str(dt)
                if buy_time and sell_time:
                    break

            # update breakout state with real times for ALL intervals
            for interval in RANGE_INTERVALS:
                ck = f"{symbol}:{interval}"
                state = _breakout_state.get(ck)
                if state:
                    if buy_time and state.get("buy_time") == "pre-start":
                        state["buy_time"] = buy_time
                    if sell_time and state.get("sell_time") == "pre-start":
                        state["sell_time"] = sell_time

            _historical_breakout_times[symbol] = {"buy_time": buy_time, "sell_time": sell_time}
            logger.info("Real breakout time for %s: buy=%s sell=%s", symbol, buy_time, sell_time)

            await asyncio.sleep(0.4)  # rate limit

        except Exception as e:
            logger.error("Error fetching real breakout time for %s: %s", symbol, e)
            await asyncio.sleep(0.4)

    logger.info("Background: real breakout times updated for %d stocks", len(pre_start_symbols))


async def _compute_historical_breakout_times(ist: datetime):
    # fetch 1-minute candles from 9:30 to now for each symbol
    # find the ACTUAL first breakout time from chart data
    # store in _historical_breakout_times so _check_breakouts_for_tick can use it
    global _historical_breakout_times

    from app.zerodha.auth import is_authenticated
    if not is_authenticated():
        return

    _historical_breakout_times.clear()

    from_time = ist.replace(hour=9, minute=30, second=0, microsecond=0)
    to_time = ist

    # only compute if market has been open for a while (after 9:31)
    if ist < from_time + timedelta(minutes=1):
        return

    total = len(_watchlist)
    _loading_progress.update({"phase": "historical", "current": 0, "total": total, "percent": 50})
    for idx, symbol in enumerate(_watchlist):
        if not _running:
            break
        _loading_progress.update({"current": idx + 1, "percent": 50 + int((idx + 1) / total * 45)})

        # get range for this symbol
        cache_key = f"{symbol}:15m"
        rng = _range_cache.get(cache_key)
        if not rng:
            continue

        range_high = rng["high"]
        range_low = rng["low"]

        try:
            # fetch 1-minute candles from 9:30 to now
            token = _get_instrument_token(symbol)
            if not token:
                continue

            from app.zerodha.auth import get_kite
            kite = get_kite()
            loop = asyncio.get_running_loop()
            data = await loop.run_in_executor(
                None,
                lambda tok=token: kite.historical_data(
                    tok,
                    from_time.strftime("%Y-%m-%d %H:%M:%S"),
                    to_time.strftime("%Y-%m-%d %H:%M:%S"),
                    "minute",
                )
            )

            buy_time = None
            sell_time = None

            for d in data:
                candle_high = float(d.get("high", 0))
                candle_low = float(d.get("low", 0))
                dt = d.get("date")

                if buy_time is None and candle_high >= range_high:
                    if hasattr(dt, "strftime"):
                        buy_time = dt.strftime("%H:%M:%S")
                    else:
                        buy_time = str(dt)

                if sell_time is None and candle_low <= range_low:
                    if hasattr(dt, "strftime"):
                        sell_time = dt.strftime("%H:%M:%S")
                    else:
                        sell_time = str(dt)

                if buy_time and sell_time:
                    break

            _historical_breakout_times[symbol] = {
                "buy_time": buy_time,
                "sell_time": sell_time,
            }

            if buy_time or sell_time:
                logger.info("Historical breakout times for %s: buy=%s sell=%s", symbol, buy_time, sell_time)

            # rate limit
            await asyncio.sleep(0.4)

        except Exception as e:
            logger.error("Error computing historical breakout time for %s: %s", symbol, e)
            await asyncio.sleep(0.4)

    logger.info("Historical breakout times computed for %d symbols", len(_historical_breakout_times))

    # PRE-POPULATE breakout states from historical data
    # this prevents fake "live" alerts when price already broke out earlier today
    # and has since returned inside the range
    pre_count = 0
    for symbol in _watchlist:
        hist = _historical_breakout_times.get(symbol, {})
        buy_time = hist.get("buy_time")
        sell_time = hist.get("sell_time")

        if not buy_time and not sell_time:
            continue

        # pre-set breakout state for ALL intervals (same range for all)
        # track BUY and SELL independently
        for interval in RANGE_INTERVALS:
            cache_key = f"{symbol}:{interval}"
            _breakout_state[cache_key] = {
                "buy_signal": bool(buy_time),
                "buy_time": buy_time,
                "buy_alerted": True,
                "buy_live": False,
                "sell_signal": bool(sell_time),
                "sell_time": sell_time,
                "sell_alerted": True,
                "sell_live": False,
                "was_inside": True,
            }

        # if both buy and sell already happened, mark as fully done
        if buy_time and sell_time:
            _fully_done.add(symbol)

        pre_count += 1

    logger.info("Pre-populated %d symbols (%d fully done) with historical breakout states", pre_count, len(_fully_done))


async def _fetch_zerodha_first_candle(symbol: str, zerodha_interval: str, from_time: datetime, to_time: datetime) -> list:
    # fetch the first 15min candle of the day from Zerodha API
    from app.zerodha.auth import get_kite, is_authenticated

    if not is_authenticated():
        return []

    kite = get_kite()

    # find instrument token for this symbol
    token = _get_instrument_token(symbol)
    if not token:
        return []

    try:
        loop = asyncio.get_running_loop()
        data = await loop.run_in_executor(
            None,
            lambda: kite.historical_data(
                token,
                from_time.strftime("%Y-%m-%d %H:%M:%S"),
                to_time.strftime("%Y-%m-%d %H:%M:%S"),
                zerodha_interval,
            )
        )

        candles = []
        for d in data:
            # Zerodha returns datetime objects
            dt = d.get("date")
            if hasattr(dt, "isoformat"):
                time_str = dt.isoformat()
            else:
                time_str = str(dt)

            candles.append({
                "time": time_str,
                "open": float(d.get("open", 0)),
                "high": float(d.get("high", 0)),
                "low": float(d.get("low", 0)),
                "close": float(d.get("close", 0)),
                "volume": int(d.get("volume", 0)),
            })

        return candles

    except Exception as e:
        logger.error("Zerodha first candle API error for %s: %s", symbol, e)
        return []


async def _fetch_zerodha_historical(symbol: str, zerodha_interval: str, ist_now: datetime, limit_candles: int = 3) -> list:
    # fetch historical candle data from Zerodha API
    # runs in thread pool since kiteconnect is synchronous
    from app.zerodha.auth import get_kite, is_authenticated

    if not is_authenticated():
        return []

    kite = get_kite()

    # calculate from/to dates
    # for 3 candles of e.g. 15minute, we need about 45 minutes + buffer
    interval_mins_map = {
        "minute": 1, "3minute": 3, "5minute": 5,
        "15minute": 15, "30minute": 30, "60minute": 60,
    }
    mins = interval_mins_map.get(zerodha_interval, 15)
    buffer_mins = mins * (limit_candles + 2)

    to_date = ist_now
    from_date = ist_now - timedelta(minutes=buffer_mins)

    # find instrument token for this symbol
    token = _get_instrument_token(symbol)
    if not token:
        return []

    try:
        loop = asyncio.get_running_loop()
        data = await loop.run_in_executor(
            None,
            lambda: kite.historical_data(
                token,
                from_date.strftime("%Y-%m-%d %H:%M:%S"),
                to_date.strftime("%Y-%m-%d %H:%M:%S"),
                zerodha_interval,
            )
        )

        candles = []
        for d in data:
            # Zerodha returns datetime objects
            dt = d.get("date")
            if hasattr(dt, "isoformat"):
                time_str = dt.isoformat()
            else:
                time_str = str(dt)

            candles.append({
                "time": time_str,
                "open": float(d.get("open", 0)),
                "high": float(d.get("high", 0)),
                "low": float(d.get("low", 0)),
                "close": float(d.get("close", 0)),
                "volume": int(d.get("volume", 0)),
            })

        return candles

    except Exception as e:
        logger.error("Zerodha historical API error for %s: %s", symbol, e)
        return []


# instrument token cache
_instrument_token_cache: Dict[str, int] = {}


def _get_instrument_token(symbol: str) -> Optional[int]:
    # get instrument token for a symbol (cached)
    if symbol in _instrument_token_cache:
        return _instrument_token_cache[symbol]

    # try to find from instruments module
    try:
        from app.zerodha.instruments import get_fo_instruments
        instruments = get_fo_instruments()
        for inst in instruments:
            sym = inst.get("tradingsymbol", "").split("-")[0]
            _instrument_token_cache[sym] = inst["instrument_token"]

        return _instrument_token_cache.get(symbol)
    except Exception as e:
        logger.error("Error getting instrument token for %s: %s", symbol, e)
        return None


# ============================================================================
# public read functions (called by API endpoints, 0 API calls)
# ============================================================================
def get_live_prices() -> Dict:
    # return latest price data for all watchlist symbols from memory
    result = {}
    for sym in _watchlist:
        if sym in _latest_prices:
            result[sym] = _latest_prices[sym]
        else:
            # no ticks yet, return placeholder
            result[sym] = {
                "tradingsymbol": sym,
                "last_price": 0,
                "change": 0,
                "change_percent": 0,
                "open": 0,
                "high": 0,
                "low": 0,
                "close": 0,
                "volume": 0,
            }

    return {
        "count": len(result),
        "prices": result,
        "tick_count": _tick_count,
        "source": "memory",
        "market_open": _is_market_hours(),
    }


def get_live_signals(range_interval: str = "15m") -> Dict:
    # return breakout signals for all watchlist symbols from memory
    signals = {}
    for sym in _watchlist:
        cache_key = f"{sym}:{range_interval}"
        rng = _range_cache.get(cache_key)
        state = _breakout_state.get(cache_key)

        # get current price from ticks
        current_price = 0.0
        price_data = _latest_prices.get(sym)
        if price_data:
            current_price = price_data.get("last_price", 0.0)

        if rng:
            # derive combined signal for backward compat
            buy_sig = state.get("buy_signal", False) if state else False
            sell_sig = state.get("sell_signal", False) if state else False
            if buy_sig and sell_sig:
                signal = "both"
            elif buy_sig:
                signal = "buy"
            elif sell_sig:
                signal = "sell"
            else:
                signal = "none"

            signals[sym] = {
                "symbol": sym,
                "name": sym,
                "range_interval": range_interval,
                "range_time": rng.get("range_time", "--"),
                "range_high": rng["high"],
                "range_low": rng["low"],
                "range_open": rng["open"],
                "range_close": rng["close"],
                "range_size": rng.get("range_size", 0),
                "signal": signal,
                "buy_signal": buy_sig,
                "buy_time": state.get("buy_time") if state else None,
                "buy_live": state.get("buy_live", False) if state else False,
                "sell_signal": sell_sig,
                "sell_time": state.get("sell_time") if state else None,
                "sell_live": state.get("sell_live", False) if state else False,
                "breakout_up_time": state.get("buy_time") if state and buy_sig else None,
                "breakout_down_time": state.get("sell_time") if state and sell_sig else None,
                "live": (state.get("buy_live", False) or state.get("sell_live", False)) if state else False,
                "current_price": current_price,
            }
        else:
            signals[sym] = {
                "symbol": sym,
                "name": sym,
                "range_interval": range_interval,
                "range_time": "--",
                "range_high": 0,
                "range_low": 0,
                "range_open": 0,
                "range_close": 0,
                "range_size": 0,
                "signal": "none",
                "buy_signal": False,
                "buy_time": None,
                "buy_live": False,
                "sell_signal": False,
                "sell_time": None,
                "sell_live": False,
                "breakout_up_time": None,
                "breakout_down_time": None,
                "live": False,
                "current_price": current_price,
            }

    return {
        "count": len(signals),
        "range_interval": range_interval,
        "signals": signals,
        "tick_count": _tick_count,
        "source": "memory",
        "market_open": _is_market_hours(),
        "engine_ready": _engine_ready,
    }


def get_live_data(range_interval: str = "15m") -> Dict:
    # combined: return prices + signals in one call (0 API calls, all from memory)
    price_data = get_live_prices()
    signal_data = get_live_signals(range_interval)
    return {
        "prices": price_data.get("prices", {}),
        "signals": signal_data.get("signals", {}),
        "market_open": _is_market_hours(),
        "engine_ready": _engine_ready,
        "tick_count": _tick_count,
    }


# ============================================================================
# watchlist management
# ============================================================================
def get_watchlist() -> List[str]:
    return list(_watchlist)


async def set_watchlist(symbols: List[str]):
    global _watchlist, _alert_symbols
    # enforce max watchlist size
    symbols = symbols[:MAX_WATCHLIST]
    _watchlist = symbols
    # enable alerts for all watchlist symbols by default
    _alert_symbols = set(symbols)
    # persist to Redis
    await redis_cache.set_watchlist(symbols)
    logger.info("Watchlist updated: %d symbols", len(symbols))


# ============================================================================
# per-symbol alert control
# ============================================================================
def set_symbol_alert(symbol: str, enabled: bool):
    global _alert_symbols
    if enabled:
        _alert_symbols.add(symbol)
    else:
        _alert_symbols.discard(symbol)
    logger.info("Stock symbol alert %s: %s", symbol, "ON" if enabled else "OFF")


def get_symbol_alerts() -> Dict[str, bool]:
    return {sym: (sym in _alert_symbols) for sym in _watchlist}


def set_active_interval(interval: str):
    global _active_interval
    if interval in RANGE_INTERVALS:
        _active_interval = interval
        logger.info("Stock active alert interval set to: %s", interval)


def get_active_interval() -> str:
    return _active_interval


def get_loading_progress() -> Dict:
    return {
        "engine_ready": _engine_ready,
        "phase": _loading_progress.get("phase", "idle"),
        "current": _loading_progress.get("current", 0),
        "total": _loading_progress.get("total", 0),
        "percent": _loading_progress.get("percent", 0),
    }


# ============================================================================
# chart data (on-demand, makes 2 Zerodha API calls)
# ============================================================================
async def fetch_range_chart_data(
    symbol: str,
    range_interval: str = "15m",
    chart_interval: str = "1m",
    num_ranges: int = 24,
) -> Dict:
    # fetch first 15m candle of the day (9:15-9:30 IST) as FIXED range
    # then fetch chart candles for the full trading day
    # only ONE range for the entire day, only ONE breakout signal
    from app.zerodha.auth import is_authenticated

    if not is_authenticated():
        return {"symbol": symbol, "ranges": [], "chart_candles": [], "error": "Not authenticated"}

    ist = datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)

    zerodha_chart = CHART_INTERVAL_TO_ZERODHA.get(chart_interval, "minute")

    # step 1: fetch the first 15m candle of the day (9:15-9:30 IST, with buffer)
    from_time = ist.replace(hour=9, minute=15, second=0, microsecond=0)
    to_time = ist.replace(hour=9, minute=31, second=0, microsecond=0)
    first_candle_list = await _fetch_zerodha_first_candle(symbol, "15minute", from_time, to_time)

    # rate limit between calls
    await asyncio.sleep(0.4)

    # step 2: fetch chart candles for 2 trading days (previous day + today)
    # go back 3 calendar days to handle weekends (Monday needs Friday data)
    chart_from = (ist - timedelta(days=3)).replace(hour=9, minute=15, second=0, microsecond=0)
    chart_to = ist
    # calculate how many candles we need for 2 trading days
    chart_mins_map = {"minute": 1, "3minute": 3, "5minute": 5, "15minute": 15, "30minute": 30, "60minute": 60}
    c_mins = chart_mins_map.get(zerodha_chart, 1)
    total_trading_mins = int((chart_to - chart_from).total_seconds() / 60) + 10
    chart_limit = max(total_trading_mins // c_mins + 5, 50)
    chart_candles = await _fetch_zerodha_historical(symbol, zerodha_chart, ist, limit_candles=chart_limit)

    if not first_candle_list or len(first_candle_list) < 1:
        return {"symbol": symbol, "ranges": [], "chart_candles": chart_candles or []}

    if not chart_candles:
        return {"symbol": symbol, "ranges": [], "chart_candles": []}

    # first candle = 9:15-9:30 IST = the ONLY range for today
    first_candle = first_candle_list[0]
    range_high = first_candle["high"]
    range_low = first_candle["low"]
    range_start_time = first_candle["time"]

    try:
        range_open_dt = datetime.fromisoformat(range_start_time)
    except Exception:
        range_open_dt = from_time
    range_close_dt = range_open_dt + timedelta(minutes=15)

    # fetch previous day close using daily candle from Zerodha
    # go back 5 calendar days to handle weekends/holidays
    prev_close = 0.0
    try:
        from app.zerodha.auth import get_kite, is_authenticated
        if is_authenticated():
            kite = get_kite()
            token = _get_instrument_token(symbol)
            if token:
                await asyncio.sleep(0.4)  # rate limit
                loop = asyncio.get_running_loop()
                daily_from = (ist - timedelta(days=5)).strftime("%Y-%m-%d")
                daily_to = (ist - timedelta(days=1)).strftime("%Y-%m-%d")
                daily_data = await loop.run_in_executor(
                    None,
                    lambda: kite.historical_data(token, daily_from, daily_to, "day")
                )
                if daily_data:
                    # last daily candle = previous trading day
                    prev_close = float(daily_data[-1].get("close", 0))
    except Exception as e:
        logger.error("Error fetching daily data for prev close of %s: %s", symbol, e)

    # calculate gap: range high/low vs previous day close (always positive)
    buy_gap = abs(range_high - prev_close) if prev_close else 0.0
    sell_gap = abs(range_low - prev_close) if prev_close else 0.0

    # step 3: find first breakout after 9:30 (only one BUY and one SELL for the whole day)
    breakout_up_time = None
    breakout_down_time = None

    for cc in chart_candles:
        try:
            cc_time = datetime.fromisoformat(cc["time"])
        except Exception:
            continue

        # only check candles after range closes (9:30)
        if cc_time < range_close_dt:
            continue

        if breakout_up_time is None and cc["high"] >= range_high:
            breakout_up_time = cc["time"]
        if breakout_down_time is None and cc["low"] <= range_low:
            breakout_down_time = cc["time"]

        if breakout_up_time and breakout_down_time:
            break

    # determine combined signal
    if breakout_up_time and breakout_down_time:
        signal = "both"
    elif breakout_up_time:
        signal = "buy"
    elif breakout_down_time:
        signal = "sell"
    else:
        signal = "none"

    # return a single range entry (fixed for the whole day)
    ranges = [{
        "range_start": range_start_time,
        "range_end": range_close_dt.isoformat(),
        "high": range_high,
        "low": range_low,
        "open": first_candle["open"],
        "close": first_candle["close"],
        "signal": signal,
        "buy_signal": bool(breakout_up_time),
        "sell_signal": bool(breakout_down_time),
        "breakout_up_time": breakout_up_time,
        "breakout_down_time": breakout_down_time,
        "prev_close": round(prev_close, 2),
        "buy_gap": round(buy_gap, 2),
        "sell_gap": round(sell_gap, 2),
    }]

    return {
        "symbol": symbol,
        "range_interval": range_interval,
        "chart_interval": chart_interval,
        "ranges": ranges,
        "chart_candles": chart_candles,
    }


# ============================================================================
# engine start / stop
# ============================================================================
async def start_stock_breakout_engine():
    global _running, _redis_task, _range_task, _watchlist, _alert_symbols

    # load watchlist from Redis (or use default)
    saved_watchlist = await redis_cache.get_watchlist()
    if saved_watchlist:
        _watchlist = saved_watchlist
    else:
        _watchlist = list(DEFAULT_WATCHLIST)
        await redis_cache.set_watchlist(_watchlist)

    # enable alerts for all watchlist symbols by default
    _alert_symbols = set(_watchlist)

    _running = True

    # do initial range cache load
    logger.info("Loading initial stock range cache for %d symbols...", len(_watchlist))
    await _refresh_ranges_for_active_interval()

    # start background loops
    _redis_task = asyncio.create_task(_redis_subscriber_loop())
    _range_task = asyncio.create_task(_range_refresh_loop())

    logger.info("Stock breakout engine started - %d watchlist symbols, %d range entries",
                len(_watchlist), len(_range_cache))


async def stop_stock_breakout_engine():
    global _running, _redis_task, _range_task

    _running = False
    logger.info("Stopping stock breakout engine...")

    # cancel tasks
    if _redis_task and not _redis_task.done():
        _redis_task.cancel()
        try:
            await _redis_task
        except asyncio.CancelledError:
            pass

    if _range_task and not _range_task.done():
        _range_task.cancel()
        try:
            await _range_task
        except asyncio.CancelledError:
            pass

    logger.info("Stock breakout engine stopped")
