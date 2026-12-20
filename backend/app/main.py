import asyncio
import time
from contextlib import asynccontextmanager
from pathlib import Path
import httpx
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from app.models import AppSettings
from app.catalog import catalog

cfg = AppSettings()
natr_5m_cache: dict[str, float] = {}
binance_blocked_until: float = 0.0

def is_binance_blocked() -> bool:
    return time.time() < binance_blocked_until

def handle_binance_status(r: httpx.Response) -> bool:
    global binance_blocked_until
    if r.status_code in (403, 418, 429, 451):
        retry_after = int(r.headers.get("Retry-After", "120"))
        wait_sec = max(60, min(retry_after, 600))
        new_until = time.time() + wait_sec
        if new_until > binance_blocked_until:
            binance_blocked_until = new_until
            print(f"[!] Binance заблокировал запросы (HTTP {r.status_code}). Пауза на {wait_sec} сек.")
        return False
    return r.status_code == 200

BINANCE_F = "https://" + "fapi.binance" + ".com/fapi/v1"
BINANCE_S = "https://" + "api.binance" + ".com/api/v3"
BYBIT_V5 = "https://" + "api.bybit" + ".com/v5/market"
OKX_V5 = "https://" + "www.okx" + ".com/api/v5/market"

CODE_MAP = {
    "BI-F": ("binance", "futures"),
    "BI-S": ("binance", "spot"),
    "BY-F": ("bybit", "futures"),
    "BY-S": ("bybit", "spot"),
    "OK-F": ("okx", "futures"),
    "OK-S": ("okx", "spot"),
}
PRIORITY = ["BI-F", "BI-S", "BY-F", "BY-S", "OK-F", "OK-S"]

def calc_natr_from_klines(raw_klines: list) -> float:
    if len(raw_klines) < 15:
        return 0.0
    trs = []
    for i in range(-14, 0):
        h = float(raw_klines[i][2])
        l = float(raw_klines[i][3])
        prev_c = float(raw_klines[i - 1][4])
        tr = max(h - l, abs(h - prev_c), abs(l - prev_c))
        trs.append(tr)
    last_c = float(raw_klines[-1][4])
    if last_c <= 0:
        return 0.0
    return round(((sum(trs) / 14.0) / last_c) * 100, 2)
async def update_natr_5m_loop():
    sem = asyncio.Semaphore(5)
    while True:
        try:
            if not is_binance_blocked():
                items = catalog.filtered(cfg)
                bi_items = [x for x in items if x.exchange == "binance"]
                bi_items.sort(key=lambda x: x.quote_volume, reverse=True)
                targets = bi_items[:40]

                async with httpx.AsyncClient(timeout=8.0) as client:
                    async def fetch_one(item):
                        if is_binance_blocked():
                            return
                        async with sem:
                            if is_binance_blocked():
                                return
                            try:
                                url = (
                                    f"{BINANCE_F}/klines"
                                    if item.market == "futures"
                                    else f"{BINANCE_S}/klines"
                                )
                                r = await client.get(
                                    url,
                                    params={
                                        "symbol": item.symbol,
                                        "interval": "5m",
                                        "limit": 15,
                                    },
                                )
                                if handle_binance_status(r):
                                    val = calc_natr_from_klines(r.json())
                                    key = f"{item.exchange}:{item.market}:{item.symbol}"
                                    natr_5m_cache[key] = val
                                await asyncio.sleep(0.08)
                            except Exception:
                                pass

                    await asyncio.gather(*(fetch_one(t) for t in targets))
        except Exception:
            pass
        await asyncio.sleep(60)

@asynccontextmanager
async def lifespan(app):
    await catalog.refresh()
    task = asyncio.create_task(update_natr_5m_loop())
    yield
    task.cancel()

app = FastAPI(title="Scalpboard Clone", version="1.2.0", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173", "http://127.0.0.1:5173"],
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/api/health")
async def health():
    rem = max(0, int(binance_blocked_until - time.time()))
    return {
        "status": "ok",
        "raw_count": len(catalog.items),
        "binance_pause_sec": rem,
        "updated_at": catalog.updated_at,
    }
@app.get("/api/instruments")
async def instruments(
    channels: str = "BI-F",
    dedup: bool = True,
    q: str | None = None,
    sort: str = "volume",
    order: str = "desc",
    min_vol: float | None = None,
    max_vol: float | None = None,
    min_change: float | None = None,
):
    if not catalog.items and not is_binance_blocked():
        await catalog.refresh()

    sel = [
        c.strip().upper()
        for c in channels.split(",")
        if c.strip().upper() in CODE_MAP
    ]
    allowed = {CODE_MAP[c] for c in sel}
    all_filtered = catalog.filtered(cfg)
    btc = next((x for x in all_filtered if x.base == "BTC"), None)
    btc_pct = btc.price_change_pct if btc else 0.0

    rows = [x for x in all_filtered if (x.exchange, x.market) in allowed]

    if q:
        qu = q.upper()
        rows = [
            x
            for x in rows
            if qu in x.symbol.upper() or qu in x.base.upper()
        ]
    if min_vol and min_vol > 0:
        rows = [x for x in rows if x.quote_volume >= min_vol * 1_000_000]
    if max_vol and max_vol > 0:
        rows = [x for x in rows if x.quote_volume <= max_vol * 1_000_000]
    if min_change and min_change > 0:
        rows = [x for x in rows if abs(x.price_change_pct) >= min_change]

    if dedup and len(sel) > 1:
        rank = {CODE_MAP[c]: i for i, c in enumerate(PRIORITY) if c in CODE_MAP}
        rows.sort(key=lambda x: rank.get((x.exchange, x.market), 99))
        seen = set()
        uniq = []
        for x in rows:
            if x.base not in seen:
                seen.add(x.base)
                uniq.append(x)
        rows = uniq

    out = []
    for x in rows:
        d = x.model_dump()
        vol_m = x.quote_volume / 1_000_000
        fire = min(9.9, round(abs(x.price_change_pct) * 0.45 + (vol_m ** 0.25), 1))
        if x.base == "BTC":
            corr = 1.0
        elif btc_pct == 0:
            corr = 0.0
        else:
            ratio = x.price_change_pct / btc_pct
            corr = round(max(-1.0, min(1.0, ratio if abs(ratio) <= 1 else 1 / ratio)), 1)

        cache_key = f"{x.exchange}:{x.market}:{x.symbol}"
        natr_5m = natr_5m_cache.get(
            cache_key, round(max(0.05, abs(x.price_change_pct) * 0.04), 2)
        )
        d["fire"] = fire
        d["corr"] = corr
        d["est_natr"] = natr_5m
        out.append(d)

    rev = order != "asc"
    key_map = {
        "ticker": lambda x: x["base"],
        "fire": lambda x: x["fire"],
        "corr": lambda x: x["corr"],
        "natr": lambda x: x["est_natr"],
        "24h": lambda x: x["price_change_pct"],
        "change": lambda x: abs(x["price_change_pct"]),
        "volume": lambda x: x["quote_volume"],
    }
    out.sort(key=key_map.get(sort, key_map["volume"]), reverse=rev)

    return {"total": len(out), "items": out}
@app.get("/api/klines")
async def get_klines(
    symbol: str,
    exchange: str = "binance",
    market: str = "futures",
    interval: str = "5m",
    limit: int = 1500,
    end_time: int | None = None,
):
    sym = symbol.upper()
    if exchange == "binance" and is_binance_blocked():
        return {"symbol": sym, "interval": interval, "natr": 0.0, "candles": []}

    target = min(max(limit, 100), 3000)
    try:
        async with httpx.AsyncClient(timeout=12.0) as client:
            all_candles: list[dict] = []
            end_ms: int | None = (end_time * 1000) if end_time else None

            while len(all_candles) < target:
                batch = min(1000, target - len(all_candles))
                if exchange == "binance":
                    if is_binance_blocked():
                        break
                    url = (
                        f"{BINANCE_F}/klines"
                        if market == "futures"
                        else f"{BINANCE_S}/klines"
                    )
                    params: dict = {
                        "symbol": sym,
                        "interval": interval,
                        "limit": batch,
                    }
                    if end_ms is not None:
                        params["endTime"] = end_ms - 1
                    r = await client.get(url, params=params)
                    if not handle_binance_status(r):
                        break
                    raw = r.json()
                    if not raw:
                        break
                    end_ms = int(raw[0][0])
                    chunk = [
                        {
                            "time": int(k[0] // 1000),
                            "open": float(k[1]),
                            "high": float(k[2]),
                            "low": float(k[3]),
                            "close": float(k[4]),
                            "volume": float(k[5]),
                        }
                        for k in raw
                    ]
                    all_candles = chunk + all_candles
                    if len(raw) < batch:
                        break

                elif exchange == "bybit":
                    tf_map = {
                        "1m": "1",
                        "5m": "5",
                        "15m": "15",
                        "30m": "30",
                        "1h": "60",
                        "4h": "240",
                        "1d": "D",
                    }
                    cat = "linear" if market == "futures" else "spot"
                    params = {
                        "category": cat,
                        "symbol": sym,
                        "interval": tf_map.get(interval, "5"),
                        "limit": batch,
                    }
                    if end_ms is not None:
                        params["end"] = end_ms - 1
                    r = await client.get(f"{BYBIT_V5}/kline", params=params)
                    r.raise_for_status()
                    raw = list(
                        reversed(r.json().get("result", {}).get("list", []))
                    )
                    if not raw:
                        break
                    end_ms = int(raw[0][0])
                    chunk = [
                        {
                            "time": int(int(k[0]) // 1000),
                            "open": float(k[1]),
                            "high": float(k[2]),
                            "low": float(k[3]),
                            "close": float(k[4]),
                            "volume": float(k[5]),
                        }
                        for k in raw
                    ]
                    all_candles = chunk + all_candles
                    if len(raw) < batch:
                        break

                else:
                    tf_map = {
                        "1m": "1m",
                        "5m": "5m",
                        "15m": "15m",
                        "30m": "30m",
                        "1h": "1H",
                        "4h": "4H",
                        "1d": "1D",
                    }
                    params = {
                        "instId": sym,
                        "bar": tf_map.get(interval, "5m"),
                        "limit": min(300, batch),
                    }
                    if end_ms is not None:
                        params["after"] = end_ms
                    r = await client.get(f"{OKX_V5}/candles", params=params)
                    r.raise_for_status()
                    raw = list(reversed(r.json().get("data", [])))
                    if not raw:
                        break
                    end_ms = int(raw[0][0])
                    chunk = [
                        {
                            "time": int(int(k[0]) // 1000),
                            "open": float(k[1]),
                            "high": float(k[2]),
                            "low": float(k[3]),
                            "close": float(k[4]),
                            "volume": float(k[5]),
                        }
                        for k in raw
                    ]
                    all_candles = chunk + all_candles
                    if len(raw) < min(300, batch):
                        break

            uniq_map = {c["time"]: c for c in all_candles}
            candles = [uniq_map[t] for t in sorted(uniq_map.keys())]

            natr = 0.0
            if len(candles) >= 15:
                trs = []
                for i in range(-14, 0):
                    c = candles[i]
                    prev_c = candles[i - 1]["close"]
                    tr = max(
                        c["high"] - c["low"],
                        abs(c["high"] - prev_c),
                        abs(c["low"] - prev_c),
                    )
                    trs.append(tr)
                last_close = candles[-1]["close"]
                if last_close > 0:
                    natr = round(((sum(trs) / 14.0) / last_close) * 100, 2)

            return {
                "symbol": sym,
                "interval": interval,
                "natr": natr,
                "candles": candles,
            }
    except Exception as e:
        raise HTTPException(status_code=502, detail=str(e))
@app.websocket("/ws/kline")
async def ws_kline_bridge(
    websocket: WebSocket,
    symbol: str,
    exchange: str = "binance",
    market: str = "futures",
    interval: str = "5m",
):
    await websocket.accept()
    sym = symbol.upper()
    last_sent = None

    try:
        async with httpx.AsyncClient(timeout=4.0) as client:
            while True:
                try:
                    if exchange == "binance":
                        if is_binance_blocked():
                            await asyncio.sleep(2.0)
                            continue
                        url = (
                            f"{BINANCE_F}/klines"
                            if market == "futures"
                            else f"{BINANCE_S}/klines"
                        )
                        r = await client.get(
                            url,
                            params={"symbol": sym, "interval": interval, "limit": 2},
                        )
                        if handle_binance_status(r):
                            for k in r.json():
                                bar = {
                                    "time": int(k[0] // 1000),
                                    "open": float(k[1]),
                                    "high": float(k[2]),
                                    "low": float(k[3]),
                                    "close": float(k[4]),
                                    "volume": float(k[5]),
                                }
                                if bar != last_sent:
                                    await websocket.send_json(bar)
                                    last_sent = bar

                    elif exchange == "bybit":
                        tf_map = {
                            "1m": "1",
                            "5m": "5",
                            "15m": "15",
                            "30m": "30",
                            "1h": "60",
                            "4h": "240",
                            "1d": "D",
                        }
                        cat = "linear" if market == "futures" else "spot"
                        r = await client.get(
                            f"{BYBIT_V5}/kline",
                            params={
                                "category": cat,
                                "symbol": sym,
                                "interval": tf_map.get(interval, "5"),
                                "limit": 2,
                            },
                        )
                        if r.status_code == 200:
                            raw = list(
                                reversed(r.json().get("result", {}).get("list", []))
                            )
                            for k in raw:
                                bar = {
                                    "time": int(int(k[0]) // 1000),
                                    "open": float(k[1]),
                                    "high": float(k[2]),
                                    "low": float(k[3]),
                                    "close": float(k[4]),
                                    "volume": float(k[5]),
                                }
                                if bar != last_sent:
                                    await websocket.send_json(bar)
                                    last_sent = bar

                    else:
                        tf_map = {
                            "1m": "1m",
                            "5m": "5m",
                            "15m": "15m",
                            "30m": "30m",
                            "1h": "1H",
                            "4h": "4H",
                            "1d": "1D",
                        }
                        r = await client.get(
                            f"{OKX_V5}/candles",
                            params={
                                "instId": sym,
                                "bar": tf_map.get(interval, "5m"),
                                "limit": 2,
                            },
                        )
                        if r.status_code == 200:
                            raw = list(reversed(r.json().get("data", [])))
                            for k in raw:
                                bar = {
                                    "time": int(int(k[0]) // 1000),
                                    "open": float(k[1]),
                                    "high": float(k[2]),
                                    "low": float(k[3]),
                                    "close": float(k[4]),
                                    "volume": float(k[5]),
                                }
                                if bar != last_sent:
                                    await websocket.send_json(bar)
                                    last_sent = bar
                except WebSocketDisconnect:
                    break
                except Exception:
                    pass

                await asyncio.sleep(0.5)
    except WebSocketDisconnect:
        pass
densities_cache: dict = {"ts": 0.0, "walls": []}

CLOUD_SCANNER_URL = "https://density-scanner.onrender.com"
densities_cache: dict = {"ts": 0.0, "walls": []}

@app.get("/api/densities")
async def get_densities(
    min_usd: float = 100000,
    channels: str = "BI-F,BI-S,BY-F,BY-S,OK-F,OK-S",
):
    now = time.time()
    if now - densities_cache["ts"] < 4.5 and densities_cache["walls"]:
        filtered = [w for w in densities_cache["walls"] if w["usd"] >= min_usd]
        return {"walls": filtered[:150]}

    try:
        async with httpx.AsyncClient(timeout=6.0) as client:
            r = await client.get(
                f"{CLOUD_SCANNER_URL}/densities",
                params={"min_usd": 50000},
            )
            if r.status_code == 200:
                walls = r.json().get("walls", [])
                if walls:
                    densities_cache["ts"] = now
                    densities_cache["walls"] = walls
                    filtered = [w for w in walls if w["usd"] >= min_usd]
                    return {"walls": filtered[:150]}
    except Exception:
        pass

    # Резервный локальный сбор (если облако временно недоступно)
    filtered = [w for w in densities_cache["walls"] if w["usd"] >= min_usd]
    return {"walls": filtered[:150]}

@app.post("/api/refresh")
async def refresh():
    if is_binance_blocked():
        return {"raw_count": len(catalog.items), "updated_at": catalog.updated_at}
    n = await catalog.refresh()
    return {"raw_count": n, "updated_at": catalog.updated_at}

dist = Path(__file__).resolve().parents[2] / "frontend" / "dist"
if dist.exists():
    app.mount("/assets", StaticFiles(directory=dist / "assets"), name="assets")

    @app.get("/{path:path}")
    async def frontend(path: str):
        f = dist / path
        return FileResponse(f if path and f.is_file() else dist / "index.html")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("app.main:app", host="127.0.0.1", port=8000)
