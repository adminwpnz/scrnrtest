import asyncio
from datetime import datetime, timezone
from app.models import AppSettings
from app.exchanges import binance, bybit, okx
FETCHERS={"binance":binance.fetch,"bybit":bybit.fetch,"okx":okx.fetch}
class Catalog:
    def __init__(self):
        self.items=[]; self.errors={}; self.updated_at=None
    async def refresh(self):
        async def run(name,fn):
            try: return name,await fn(),None
            except Exception as e: return name,[],str(e)
        results=await asyncio.gather(*(run(n,f) for n,f in FETCHERS.items()))
        self.items=[]; self.errors={}
        for name,items,error in results:
            self.items.extend(items)
            if error: self.errors[name]=error
        self.updated_at=datetime.now(timezone.utc).isoformat()
        return len(self.items)
    def filtered(self,cfg:AppSettings):
        excluded={s.upper() for s in cfg.excluded_symbols}
        token=[s.upper() for s in cfg.tokenized_keywords]
        tradfi=[s.upper() for s in cfg.tradfi_keywords]
        result=[]
        for x in self.items:
            if not cfg.exchanges.get(x.exchange,False) or not cfg.markets.get(x.market,False): continue
            sym=x.symbol.upper(); base=x.base.upper()
            if sym in excluded or base in excluded: continue
            if cfg.exclude_tokenized_stocks and any(k in sym or k==base for k in token): continue
            if cfg.exclude_tradfi and any(k in sym or k==base for k in tradfi): continue
            result.append(x)
        return result
catalog=Catalog()
