import httpx
import logging

logger = logging.getLogger(__name__)

# module-level state
_bot_token = ""
_chat_id = ""
_enabled = False


def configure(bot_token: str, chat_id: str):
    """Set Telegram bot token and chat ID."""
    global _bot_token, _chat_id
    _bot_token = bot_token.strip()
    _chat_id = chat_id.strip()
    logger.info("Telegram configured: chat_id=%s", _chat_id)


def is_configured() -> bool:
    return bool(_bot_token and _chat_id)


def set_enabled(enabled: bool):
    global _enabled
    _enabled = enabled
    logger.info("Telegram alerts %s", "enabled" if enabled else "disabled")


def is_enabled() -> bool:
    return _enabled and is_configured()


def get_status() -> dict:
    return {
        "configured": is_configured(),
        "enabled": _enabled,
        "chat_id": _chat_id if _chat_id else None,
    }


async def send_message(text: str) -> bool:
    """Send a message via Telegram Bot API."""
    if not is_configured():
        logger.warning("Telegram not configured, skipping message")
        return False

    url = f"https://api.telegram.org/bot{_bot_token}/sendMessage"
    payload = {
        "chat_id": _chat_id,
        "text": text,
        "parse_mode": "HTML",
    }

    try:
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.post(url, json=payload)
            if resp.status_code == 200:
                logger.info("Telegram message sent to %s", _chat_id)
                return True
            else:
                logger.error("Telegram send failed: %s %s", resp.status_code, resp.text)
                return False
    except Exception as e:
        logger.error("Telegram send error: %s", e)
        return False


async def send_breakout_alert(
    symbol: str,
    signal: str,
    range_high: float,
    range_low: float,
    signal_time: str,
    range_interval: str,
    current_price: float = 0,
) -> bool:
    """Format and send a breakout alert to Telegram."""
    if signal == "buy":
        icon = "🟢"
        direction = "BUY BREAKOUT"
        broke_price = range_high
    else:
        icon = "🔴"
        direction = "SELL BREAKOUT"
        broke_price = range_low

    text = (
        f"{icon} <b>{direction}</b>\n"
        f"\n"
        f"Symbol: <b>{symbol}</b>\n"
        f"Broke: <b>{broke_price}</b>\n"
        f"Range: {range_low} — {range_high}\n"
        f"Time: {signal_time} IST\n"
        f"TF: {range_interval}\n"
    )

    if current_price:
        text += f"Price Now: {current_price}\n"

    return await send_message(text)
