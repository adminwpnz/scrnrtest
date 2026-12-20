from pydantic import BaseModel, Field
from typing import Literal

Exchange = Literal["binance", "bybit", "okx"]
Market = Literal["spot", "futures"]

class Instrument(BaseModel):
    exchange: Exchange
    market: Market
    symbol: str
    base: str
    quote: str
    status: str = "TRADING"
    instrument_type: str = "unknown"
    last_price: float = 0.0
    price_change_pct: float = 0.0
    quote_volume: float = 0.0

class AppSettings(BaseModel):
    exchanges: dict[str, bool] = Field(default_factory=lambda: {"binance": True, "bybit": True, "okx": True})
    markets: dict[str, bool] = Field(default_factory=lambda: {"spot": True, "futures": True})
    exclude_tokenized_stocks: bool = True
    exclude_tradfi: bool = True
    excluded_symbols: list[str] = Field(default_factory=list)
    tokenized_keywords: list[str] = Field(default_factory=lambda: ["STOCK","EQUITY","ETF","TOKENIZED","TSLA","AAPL","NVDA","GOOGL","MSFT","AMZN","META","MSTR","COIN"])
    tradfi_keywords: list[str] = Field(default_factory=lambda: ["XAU","XAG","GOLD","SILVER","OIL","BRENT","WTI","SPX","NDX","NASDAQ","US30","DXY","EURUSD","GBPUSD"])
