import asyncio
import logging
from pathlib import Path
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from app.config import settings
from app.cache.redis_client import redis_cache
from app.zerodha.auth import is_authenticated, set_access_token, restore_token_from_redis
from app.zerodha.ticker import start_ticker, stop_ticker
from app.api.routes import router as api_router
from app.api.stock_breakout_routes import router as stock_breakout_router
from app import telegram
from app.zerodha.stock_tick_store import start_stock_breakout_engine, stop_stock_breakout_engine

STATIC_DIR = Path(__file__).parent / "static"

# configure logging
logging.basicConfig(
    level=getattr(logging, settings.log_level.upper()),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Startup and shutdown logic."""
    # startup
    logger.info("Starting Stock Range Breakout Scanner...")

    # connect to Redis
    await redis_cache.connect()

    # auto-configure Telegram from env
    if settings.telegram_bot_token and settings.telegram_chat_id:
        telegram.configure(settings.telegram_bot_token, settings.telegram_chat_id)
        telegram.set_enabled(True)
        logger.info("Telegram auto-configured from .env (chat_id=%s)", settings.telegram_chat_id)

    # start stock breakout engine (Redis tick subscriber + range detection)
    await start_stock_breakout_engine()

    # try to restore access token: first from env, then from Redis (survives restarts)
    token_found = False
    if settings.kite_access_token:
        set_access_token(settings.kite_access_token)
        logger.info("Found access token in config, starting ticker...")
        token_found = True
    else:
        # try Redis - token saved from today's login persists across restarts
        restored = await restore_token_from_redis()
        if restored:
            logger.info("Restored access token from Redis, starting ticker...")
            token_found = True

    if token_found:
        loop = asyncio.get_running_loop()
        start_ticker(loop)
    else:
        logger.info(
            "No access token found. Visit /auth/login to authenticate."
        )

    yield

    # shutdown
    logger.info("Shutting down Stock Range Breakout Scanner...")
    await stop_stock_breakout_engine()
    stop_ticker()
    await redis_cache.disconnect()


app = FastAPI(
    title="Stock Range Breakout Scanner",
    description="Real-time F&O stock range breakout detection via Zerodha KiteConnect",
    version="1.0.0",
    lifespan=lifespan,
)

# include routers
app.include_router(api_router)
app.include_router(stock_breakout_router)

# serve static files
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/")
async def root():
    """Serve the setup/login page."""
    return FileResponse(str(STATIC_DIR / "index.html"))


@app.get("/range-breakout")
async def range_breakout_page():
    """Serve the stock range breakout scanner page."""
    return FileResponse(str(STATIC_DIR / "range_breakout.html"))
