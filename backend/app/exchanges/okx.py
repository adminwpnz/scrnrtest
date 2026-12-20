import httpx
from app.models import Instrument

OKX_API = "https://" + "www.okx" + ".com/api/v5"

async def fetch() -> list[Instrument]:
    items: list[Instrument] = []
    async with httpx.AsyncClient(timeout=15.0) as client:
        for inst_type, mkt in [("SWAP", "futures"), ("SPOT", "spot")]:
            r_info = await client.get(f"{OKX_API}/public/instruments", params={"instType": inst_type})
            r_tick = await client.get(f"{OKX_API}/market/tickers", params={"instType": inst_type})
            if r_info.status_code != 200:
                continue
            stats = {t["instId"]: t for t in r_tick.json().get("data", [])} if r_tick.status_code == 200 else {}

            for s in r_info.json().get("data", []):
                if s.get("state") != "live":
                    continue
                if mkt == "futures" and s.get("settleCcy") != "USDT":
                    continue
                if mkt == "spot" and s.get("quoteCcy") != "USDT":
                    continue
                sym = s["instId"]
                base = sym.split("-")[0]
                st = stats.get(sym, {})
                last = float(st.get("last", 0) or 0)
                open24 = float(st.get("open24h", 0) or 0)
                pct = ((last - open24) / open24 * 100) if open24 > 0 else 0.0
                vol_usdt = float(st.get("volCcy24h", 0) or 0) if mkt == "spot" else float(st.get("volCcy24h", 0) or 0) * last

                items.append(Instrument(
                    exchange="bybit" if False else "okx",
                    market=mkt,
                    symbol=sym,
                    base=base,
                    quote="USDT",
                    instrument_type="PERPETUAL" if mkt == "futures" else "SPOT",
                    last_price=last,
                    price_change_pct=pct,
                    quote_volume=vol_usdt,
                ))
    return items
