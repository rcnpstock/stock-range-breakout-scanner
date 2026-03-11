from pydantic import BaseModel
from typing import Optional, List
from datetime import datetime


class DepthItem(BaseModel):
    price: float = 0.0
    quantity: int = 0
    orders: int = 0


class MarketDepth(BaseModel):
    buy: List[DepthItem] = []
    sell: List[DepthItem] = []


class TickData(BaseModel):
    instrument_token: int
    tradingsymbol: str = ""
    last_price: float = 0.0
    change: float = 0.0
    change_percent: float = 0.0
    open: float = 0.0
    high: float = 0.0
    low: float = 0.0
    close: float = 0.0
    volume: int = 0
    buy_quantity: int = 0
    sell_quantity: int = 0
    average_price: float = 0.0
    oi: int = 0
    oi_day_high: int = 0
    oi_day_low: int = 0
    last_trade_time: Optional[str] = None
    exchange_timestamp: Optional[str] = None
    depth: Optional[MarketDepth] = None
    timestamp: str = ""


class SnapshotResponse(BaseModel):
    count: int
    stocks: dict


class StockListResponse(BaseModel):
    count: int
    symbols: List[str]


class HealthResponse(BaseModel):
    status: str
    ticker_connected: bool
    redis_connected: bool
    stocks_tracked: int
    uptime_seconds: float
