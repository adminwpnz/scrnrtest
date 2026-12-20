import httpx
from app.models import Instrument

FAPI = "https://" + "fapi.binance" + ".com/fapi/v1"
SAPI = "https://" + "api.binance" + ".com/api/v3"


async def fetch() -> list[Instrument]:
    items: list[Instrument] = []
    async with httpx.AsyncClient(timeout=15.0) as client:
        # 1. Binance Futures (USDT-M)
        f_info = await client.get(FAPI + "/exchangeInfo")
        f_tickers = await client.get(FAPI + "/ticker/24hr")
        f_info.raise_for_status()
        f_stats = {t["symbol"]: t for t in f_tickers.json()} if f_tickers.status_code == 200 else {}

        for s in f_info.json().get("symbols", []):
            if s.get("status") != "TRADING" or s.get("quoteAsset") != "USDT":
                continue
            sym = s["symbol"]
            st = f_stats.get(sym, {})
            items.append(Instrument(
                exchange="binance",
                market="futures",
                symbol=sym,
                base=s["baseAsset"],
                quote="USDT",
                instrument_type=s.get("contractType", "PERPETUAL"),
                last_price=float(st.get("lastPrice", 0)),
                price_change_pct=float(st.get("priceChangePercent", 0)),
                quote_volume=float(st.get("quoteVolume", 0)),
            ))

        # 2. Binance Spot (USDT)
        s_info = await client.get(SAPI + "/exchangeInfo")
        s_tickers = await client.get(SAPI + "/ticker/24hr")
        s_info.raise_for_status()
        s_stats = {t["symbol"]: t for t in s_tickers.json()} if s_tickers.status_code == 200 else {}

        for s in s_info.json().get("symbols", []):
            if s.get("status") != "TRADING" or s.get("quoteAsset") != "USDT" or not s.get("isSpotTradingAllowed", True):
                continue
            sym = s["symbol"]
            st = s_stats.get(sym, {})
            items.append(Instrument(
                exchange="binance",
                market="spot",
                symbol=sym,
                base=s["baseAsset"],
                quote="USDT",
                instrument_type="SPOT",
                last_price=float(st.get("lastPrice", 0)),
                price_change_pct=float(st.get("priceChangePercent", 0)),
                quote_volume=float(st.get("quoteVolume", 0)),
            ))

    return items
