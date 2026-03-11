import asyncio
import concurrent.futures
import time
import logging
from fastapi import APIRouter, HTTPException
from fastapi.responses import RedirectResponse
from pydantic import BaseModel

from app.zerodha.auth import (
    get_login_url,
    generate_session,
    is_authenticated,
    set_credentials,
)
from app.zerodha.instruments import get_symbol_list, fetch_initial_quotes
from app.zerodha.ticker import start_ticker, is_ticker_connected
from app.cache.redis_client import redis_cache
from app.models.tick import HealthResponse, SnapshotResponse, StockListResponse


class CredentialsRequest(BaseModel):
    api_key: str
    api_secret: str

logger = logging.getLogger(__name__)

router = APIRouter()

# track server start time
_start_time = time.time()

# thread pool for running sync Kite API calls without blocking event loop
_executor = concurrent.futures.ThreadPoolExecutor(max_workers=3)


async def _load_quotes_background():
    """Fetch quotes in a thread and store in Redis. Runs as background task."""
    try:
        loop = asyncio.get_running_loop()
        # run the sync kite API call in a thread pool
        quotes = await loop.run_in_executor(_executor, fetch_initial_quotes)
        for symbol, data in quotes.items():
            await redis_cache.update_snapshot(symbol, data)
        logger.info("Background: pre-loaded %d stock quotes into Redis", len(quotes))
    except Exception as e:
        logger.error("Background quote fetch failed: %s", e)


@router.get("/health", response_model=HealthResponse)
async def health_check():
    """Server health and connection status."""
    redis_ok = await redis_cache.is_connected()
    tracked = await redis_cache.get_tracked_count()
    return HealthResponse(
        status="ok",
        ticker_connected=is_ticker_connected(),
        redis_connected=redis_ok,
        stocks_tracked=tracked,
        uptime_seconds=round(time.time() - _start_time, 1),
    )


@router.post("/auth/set-credentials")
async def set_api_credentials(creds: CredentialsRequest):
    """Save API key and secret from frontend, return login URL."""
    if not creds.api_key or not creds.api_secret:
        raise HTTPException(status_code=400, detail="Both api_key and api_secret are required")
    set_credentials(creds.api_key, creds.api_secret)
    login_url = get_login_url()
    return {
        "status": "success",
        "message": "Credentials saved",
        "login_url": login_url,
    }


@router.get("/auth/login")
async def auth_login():
    """Redirect to Zerodha login page."""
    url = get_login_url()
    return RedirectResponse(url=url)


@router.get("/auth/callback")
async def auth_callback(request_token: str = "", status: str = ""):
    """
    Zerodha redirects here after login.
    Exchange request_token for access_token, then redirect to scanner.
    """
    if status != "success" or not request_token:
        raise HTTPException(
            status_code=400,
            detail="Login failed or no request_token received",
        )

    try:
        generate_session(request_token)

        # start ticker for live streaming
        if not is_ticker_connected():
            logger.info("Auth successful, starting ticker...")
            loop = asyncio.get_running_loop()
            start_ticker(loop)

        # fetch initial quotes in background (non-blocking)
        asyncio.create_task(_load_quotes_background())

        # redirect to range breakout scanner
        return RedirectResponse(url="/range-breakout")
    except Exception as e:
        logger.error("Auth callback error: %s", e)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/auth/status")
async def auth_status():
    """Check current authentication status."""
    return {
        "authenticated": is_authenticated(),
        "ticker_connected": is_ticker_connected(),
    }


@router.get("/api/stocks", response_model=StockListResponse)
async def list_stocks():
    """List all tracked F&O stock symbols."""
    try:
        # run sync kite call in thread pool
        loop = asyncio.get_running_loop()
        symbols = await loop.run_in_executor(_executor, get_symbol_list)
        return StockListResponse(count=len(symbols), symbols=sorted(symbols))
    except Exception as e:
        logger.error("Error fetching stock list: %s", e)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/api/snapshot", response_model=SnapshotResponse)
async def get_snapshot():
    """Get latest tick data for all stocks."""
    data = await redis_cache.get_snapshot()
    return SnapshotResponse(count=len(data), stocks=data)


@router.get("/api/snapshot/{symbol}")
async def get_snapshot_single(symbol: str):
    """Get latest tick data for a single stock."""
    # try uppercase
    data = await redis_cache.get_snapshot_single(symbol.upper())
    if not data:
        # try as-is
        data = await redis_cache.get_snapshot_single(symbol)
    if not data:
        raise HTTPException(status_code=404, detail=f"No data for {symbol}")
    return data
