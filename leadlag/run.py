"""Run both original Lead-Lag B paper ledgers in one process, no private client."""
import asyncio,os,sys,time,json
from pathlib import Path
from aiohttp import web
sys.path.insert(0,str(Path(__file__).parent/'upstream'))
import lead_lag_service as btc
import eth_lead_lag_service as eth
from order_shadow import audit
async def main():
    if os.getenv("TRADING_ENABLED","false").lower()!="false":raise RuntimeError("paper only")
    root=Path(os.environ["HFT_LEADLAG_STATE"]);root.mkdir(parents=True,exist_ok=True,mode=0o700)
    runners=[];services=[]
    try:
        for mod,asset in [(btc,"btc"),(eth,"eth")]:
            s=mod.Service(root/(asset+"-lead-lag"))
            services.append((asset,s))
            app=web.Application();app["service"]=s;app.cleanup_ctx.append(mod.life)
            app.router.add_get("/health",s.health);app.router.add_get("/history",s.history)
            runner=web.AppRunner(app,access_log=None);await runner.setup();runners.append(runner)
            await web.TCPSite(runner,"127.0.0.1",18774 if asset=="btc" else 18775).start()
        while True:
            for asset,s in services:audit(root,asset,s)
            await asyncio.sleep(1)
    finally:
        for r in reversed(runners):await r.cleanup()
if __name__=="__main__":asyncio.run(main())
