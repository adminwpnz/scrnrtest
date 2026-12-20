import httpx
from app.models import Instrument

BYBIT_API = "https://" + "api.bybit" + ".com/v5/market"

async def fetch() -> list[Instrument]:
    items: list[Instrument] = []
    async with httpx.AsyncClient(timeout=15.0) as client:
        for cat, mkt in [("linear", "futures"), ("spot", "spot")]:
            r_info = await client.get(f"{BYBIT_API}/instruments-info", params={"category": cat, "limit": 1000})
            r_tick = await client.get(f"{BYBIT_API}/tickers", params={"category": cat})
            if r_info.status_code != 200:
                continue
            stats = {t["symbol"]: t for t in r_tick.json().get("result", {}).get("list", [])} if r_tick.status_code == 200 else {}

            for s in r_info.json().get("result", {}).get("list", []):
                if s.get("status") != "Trading" or s.get("quoteCoin") != "USDT":
                    continue
                if cat == "linear" and s.get("contractType") != "LinearPerpetual":
                    continue
                sym = s["symbol"]
                st = stats.get(sym, {})
                items.append(Instrument(
                    exchange="bybit",
                    market=mkt,
                    symbol=sym,
                    base=s["baseCoin"],
                    quote="USDT",
                    instrument_type="PERPETUAL" if mkt == "futures" else "SPOT",
                    last_price=float(st.get("lastPrice", 0) or 0),
                    price_change_pct=float(st.get("price24hPcnt", 0) or 0) * 100,
                    quote_volume=float(st.get("turnover24h", 0) or 0),
                ))
    return items
