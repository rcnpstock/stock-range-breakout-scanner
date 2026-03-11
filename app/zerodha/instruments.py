import logging
from typing import List, Dict

from app.zerodha.auth import get_kite

logger = logging.getLogger(__name__)

# cached instrument list
_fo_instruments: List[Dict] = []
# map instrument_token -> tradingsymbol for quick lookup
_token_to_symbol: Dict[int, str] = {}


def fetch_fo_instruments() -> List[Dict]:
    """
    Fetch all instruments from Zerodha and filter for NSE F&O stocks.
    Returns list of instrument dicts with keys: instrument_token, tradingsymbol, name, etc.
    """
    global _fo_instruments, _token_to_symbol

    kite = get_kite()

    # Step 1: get all NFO instruments to find F&O enabled stock tickers
    # NFO "name" field = underlying ticker (e.g. "RELIANCE", "TCS")
    nfo_instruments = kite.instruments("NFO")
    fo_tickers = set()
    for inst in nfo_instruments:
        if inst.get("instrument_type") in ("FUT", "CE", "PE"):
            fo_tickers.add(inst["name"])

    logger.info("Found %d unique F&O underlying tickers from NFO", len(fo_tickers))

    # Step 2: get all NSE instruments
    # NSE "tradingsymbol" = ticker (e.g. "RELIANCE")
    # NSE "name" = company name (e.g. "RELIANCE INDUSTRIES")
    all_nse = kite.instruments("NSE")

    # Step 3: match NSE tradingsymbol against NFO tickers
    # pick the best instrument per ticker (prefer clean equity, no suffix)
    ticker_map = {}
    for inst in all_nse:
        symbol = inst.get("tradingsymbol", "")

        # check if this tradingsymbol or a base part of it is in F&O list
        # some NSE instruments have suffixes like RELIANCE-BE, RELIANCE-BL
        base_symbol = symbol.split("-")[0] if "-" in symbol else symbol

        if base_symbol not in fo_tickers:
            continue

        # prefer the clean symbol (no hyphen) over suffixed ones
        if base_symbol in ticker_map:
            existing = ticker_map[base_symbol]
            existing_sym = existing.get("tradingsymbol", "")
            # prefer symbol without hyphen
            if "-" not in symbol and "-" in existing_sym:
                ticker_map[base_symbol] = inst
            # if both clean, prefer exact match to fo_ticker
            elif symbol == base_symbol and existing_sym != base_symbol:
                ticker_map[base_symbol] = inst
        else:
            ticker_map[base_symbol] = inst

    fo_equities = list(ticker_map.values())

    _fo_instruments = fo_equities
    _token_to_symbol = {
        inst["instrument_token"]: inst.get("tradingsymbol", "").split("-")[0]
        for inst in _fo_instruments
    }

    logger.info("Fetched %d F&O equity instruments for tracking", len(_fo_instruments))
    return _fo_instruments


def get_fo_instruments() -> List[Dict]:
    """Get cached F&O instruments list."""
    if not _fo_instruments:
        return fetch_fo_instruments()
    return _fo_instruments


def get_instrument_tokens() -> List[int]:
    """Get list of instrument tokens for WebSocket subscription."""
    instruments = get_fo_instruments()
    return [inst["instrument_token"] for inst in instruments]


def get_symbol_for_token(token: int) -> str:
    """Look up tradingsymbol for an instrument_token."""
    if not _token_to_symbol:
        get_fo_instruments()
    return _token_to_symbol.get(token, str(token))


def get_symbol_list() -> List[str]:
    """Get list of all tracked trading symbols."""
    instruments = get_fo_instruments()
    return [inst.get("tradingsymbol", "").split("-")[0] for inst in instruments]


def fetch_initial_quotes() -> Dict[str, dict]:
    """
    Fetch latest quotes for all F&O stocks via Kite HTTP API.
    Returns dict of symbol -> tick_data.
    Works even when market is closed (returns last traded price).
    """
    from datetime import datetime

    kite = get_kite()
    instruments = get_fo_instruments()

    if not instruments:
        return {}

    # build list of "NSE:SYMBOL" for kite.quote()
    nse_symbols = []
    for inst in instruments:
        symbol = inst.get("tradingsymbol", "").split("-")[0]
        nse_symbols.append("NSE:" + symbol)

    # kite.quote() supports up to 500 instruments per call
    all_quotes = {}
    batch_size = 200
    for i in range(0, len(nse_symbols), batch_size):
        batch = nse_symbols[i:i + batch_size]
        try:
            quotes = kite.quote(batch)
            all_quotes.update(quotes)
        except Exception as e:
            logger.error("Error fetching quotes batch %d: %s", i, e)

    # convert to our tick format
    result = {}
    for key, q in all_quotes.items():
        # key is like "NSE:RELIANCE"
        symbol = key.replace("NSE:", "")
        ohlc = q.get("ohlc", {})
        last_price = q.get("last_price", 0)
        close = ohlc.get("close", 0)
        change = last_price - close if close else 0
        change_pct = (change / close * 100) if close else 0

        # format timestamps
        last_trade_time = q.get("last_trade_time")
        if isinstance(last_trade_time, datetime):
            last_trade_time = last_trade_time.isoformat()

        exchange_ts = q.get("exchange_timestamp")
        if isinstance(exchange_ts, datetime):
            exchange_ts = exchange_ts.isoformat()

        result[symbol] = {
            "instrument_token": q.get("instrument_token", 0),
            "tradingsymbol": symbol,
            "last_price": last_price,
            "change": round(change, 2),
            "change_percent": round(change_pct, 2),
            "open": ohlc.get("open", 0),
            "high": ohlc.get("high", 0),
            "low": ohlc.get("low", 0),
            "close": close,
            "volume": q.get("volume_traded", 0) or q.get("volume", 0),
            "buy_quantity": q.get("buy_quantity", 0),
            "sell_quantity": q.get("sell_quantity", 0),
            "average_price": q.get("average_price", 0),
            "oi": q.get("oi", 0),
            "oi_day_high": q.get("oi_day_high", 0),
            "oi_day_low": q.get("oi_day_low", 0),
            "last_trade_time": last_trade_time,
            "exchange_timestamp": exchange_ts,
            "depth": None,
            "timestamp": datetime.now().isoformat(),
        }

    logger.info("Fetched initial quotes for %d stocks via HTTP API", len(result))
    return result
