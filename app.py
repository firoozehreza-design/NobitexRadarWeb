import asyncio, json, math, os, sqlite3, time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Optional
import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

BASE = "https://apiv2.nobitex.ir"
DB_PATH = os.getenv("RADAR_DB", "radar.db")
SCAN_INTERVAL = max(60, int(os.getenv("SCAN_INTERVAL_SECONDS", "600")))
UDF_MIN_INTERVAL = float(os.getenv("UDF_MIN_INTERVAL_SECONDS", "1.05"))
COINGECKO = "https://api.coingecko.com/api/v3"
COIN_IDS = {
    "btc":"bitcoin","eth":"ethereum","usdt":"tether","bnb":"binancecoin","sol":"solana",
    "xrp":"ripple","ada":"cardano","doge":"dogecoin","trx":"tron","ton":"the-open-network",
    "dot":"polkadot","link":"chainlink","ltc":"litecoin","bch":"bitcoin-cash","uni":"uniswap",
    "shib":"shiba-inu","avax":"avalanche-2","matic":"matic-network","pol":"matic-network",
    "atom":"cosmos","etc":"ethereum-classic","xlm":"stellar","dai":"dai","near":"near",
    "apt":"aptos","arb":"arbitrum","op":"optimism","fil":"filecoin","inj":"injective-protocol",
    "sui":"sui","pepe":"pepe","wif":"dogwifcoin","aave":"aave","icp":"internet-computer",
    "ftm":"fantom","ondo":"ondo-finance","render":"render-token","fet":"artificial-superintelligence-alliance"
}

def db():
    db_dir = os.path.dirname(os.path.abspath(DB_PATH))
    os.makedirs(db_dir, exist_ok=True)

    con = sqlite3.connect(DB_PATH)
    con.execute("""CREATE TABLE IF NOT EXISTS scans(
      id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER NOT NULL, symbol TEXT NOT NULL,
      base TEXT, quote TEXT, price REAL, score REAL, expected_pct REAL, risk_pct REAL,
      entry_low REAL, entry_high REAL, stop REAL, target1 REAL, target2 REAL,
      confidence TEXT, reasons TEXT, technical REAL, fundamental REAL, liquidity REAL
    )""")
    con.execute("CREATE INDEX IF NOT EXISTS idx_scans_ts ON scans(ts)")
    con.commit()
    return con

def market_symbols(market_key):
    """Convert Nobitex stats keys (e.g. btc-rls) to UDF/display symbols."""
    parts = str(market_key).strip().lower().split("-")
    if len(parts) != 2 or not all(parts):
        raise ValueError(f"فرمت نماد بازار نامعتبر است: {market_key}")
    base, quote = parts
    quote = {"rls": "irt"}.get(quote, quote)
    return f"{base.upper()}{quote.upper()}", f"{base.upper()}-{quote.upper()}"


def fnum(v, default=0.0):
    try: return float(v)
    except (TypeError, ValueError): return default

async def get_json(client, url, params=None):
    try:
        r = await client.get(url, params=params, timeout=18)
        r.raise_for_status()
        return r.json()
    except Exception:
        return None

def ema(values, period):
    if len(values) < period: return None
    k = 2/(period+1)
    out = sum(values[:period])/period
    for v in values[period:]: out = v*k + out*(1-k)
    return out

def rsi(values, period=14):
    if len(values) <= period: return 50.0
    diffs = [values[i]-values[i-1] for i in range(1,len(values))]
    gains = sum(max(x,0) for x in diffs[-period:])/period
    losses = sum(max(-x,0) for x in diffs[-period:])/period
    if losses == 0: return 100.0
    rs = gains/losses
    return 100 - 100/(1+rs)

def calc_macd(values):
    e12, e26 = ema(values,12), ema(values,26)
    if e12 is None or e26 is None or not values[-1]: return 0
    return (e12-e26)/values[-1]*100

def analyse(symbol, stat, candles, fundamentals):
    closes = candles["c"]; highs=candles["h"]; lows=candles["l"]; vols=candles["v"]
    if len(closes) < 60: return None
    price = closes[-1]
    if price <= 0: return None
    e20, e50, e200 = ema(closes,20), ema(closes,50), ema(closes, min(200,len(closes)))
    r = rsi(closes)
    macd = calc_macd(closes)
    ret6 = (price/closes[-7]-1)*100 if closes[-7] else 0
    ret24 = (price/closes[-25]-1)*100 if len(closes)>=25 and closes[-25] else ret6
    avgvol = sum(vols[-20:])/max(1,len(vols[-20:]))
    volratio = vols[-1]/avgvol if avgvol else 1
    tr=[]
    for i in range(max(1,len(closes)-14),len(closes)):
        tr.append(max(highs[i]-lows[i],abs(highs[i]-closes[i-1]),abs(lows[i]-closes[i-1])))
    atr = sum(tr)/len(tr) if tr else price*0.02
    atr_pct = atr/price*100
    trend = 50
    if e20 and e50 and e200:
        trend += 12 if price>e20 else -8
        trend += 10 if e20>e50 else -7
        trend += 8 if e50>e200 else -6
    momentum = 50 + max(-20,min(20,ret6*3)) + max(-12,min(12,macd*4))
    rsi_score = 100 if 48 <= r <= 67 else (65 if 40 <= r < 48 or 67 < r <= 74 else 25)
    volume_score = min(100, 45 + max(0,volratio-1)*25) if volratio >= 1 else max(15,45-(1-volratio)*40)
    liq = fnum(stat.get("volumeDst"))
    # normalize liquidity score using log-scale; units vary by quote currency
    liquidity_score = max(0,min(100, (math.log10(max(liq,1))-3)*14))
    fund = fundamentals.get(symbol.split("-")[0].lower())
    fundamental_score = fund.get("score",50) if fund else 50
    # downside penalty: elevated ATR and weak liquidity reduce the risk-adjusted score
    risk_penalty = min(25, max(0,atr_pct-2.0)*3) + max(0,35-liquidity_score)*0.25
    raw = trend*.28 + momentum*.22 + rsi_score*.12 + volume_score*.13 + liquidity_score*.15 + fundamental_score*.10
    score = max(0,min(100,raw-risk_penalty))
    # ATR-based trade plan; signal only when risk/reward is at least 1.5
    entry_low = price - atr*.35
    entry_high = price + atr*.10
    stop = entry_low - atr*1.25
    risk_pct = max(0.1,(entry_high-stop)/price*100)
    target1 = entry_high + (entry_high-stop)*1.5
    target2 = entry_high + (entry_high-stop)*2.3
    expected_pct = (target1/entry_high-1)*100
    reasons=[]
    if price > (e20 or price): reasons.append("قیمت بالاتر از EMA20")
    if e20 and e50 and e20>e50: reasons.append("چیدمان صعودی EMA20/50")
    if macd>0: reasons.append("مومنتوم MACD مثبت")
    if 48<=r<=67: reasons.append("RSI در محدوده مناسب")
    if volratio>=1.5: reasons.append(f"حجم {volratio:.1f} برابر میانگین")
    if ret6>1: reasons.append("بازده مثبت در ۶ کندل اخیر")
    if fund: reasons.append("داده بنیادی بازار جهانی در دسترس")
    if not reasons: reasons.append("نشانه صعودی قوی کافی دیده نشد")
    # Penalize overbought / sharp vertical moves
    if r>76: score=max(0,score-12); reasons.append("هشدار: RSI بیش‌خرید")
    if ret6>12: score=max(0,score-10); reasons.append("هشدار: احتمال ورود دیرهنگام پس از جهش")
    confidence = "بالا" if score>=82 else ("متوسط" if score>=68 else "پایین")
    return dict(symbol=symbol,price=price,score=round(score,1),expected_pct=round(expected_pct,2),
      risk_pct=round(risk_pct,2),entry_low=entry_low,entry_high=entry_high,stop=stop,
      target1=target1,target2=target2,confidence=confidence,reasons=reasons,
      technical=round((trend+momentum+rsi_score+volume_score)/4,1),
      fundamental=round(fundamental_score,1),liquidity=round(liquidity_score,1),
      rsi=round(r,1),macd=round(macd,3),atr_pct=round(atr_pct,2),change24=round(ret24,2),
      volume_ratio=round(volratio,2))

async def scan_once():
    started=int(time.time())
    async with httpx.AsyncClient(headers={"User-Agent":"NobitexRadar/1.0"}) as client:
        stats_data=await get_json(client, BASE+"/market/stats")
        if not stats_data or stats_data.get("status")!="ok":
            raise RuntimeError("دریافت آمار بازار نوبیتکس ناموفق بود")
        stats=stats_data.get("stats",{})
        # CoinGecko is optional; missing data is explicitly neutral, never fabricated.
        fundamentals={}
        ids=list(dict.fromkeys(COIN_IDS.values()))
        cg=await get_json(client, COINGECKO+"/coins/markets", {"vs_currency":"usd","ids":",".join(ids),"per_page":250,"page":1,"sparkline":"false"})
        if isinstance(cg,list):
            byid={x.get("id"):x for x in cg}
            for ticker,cid in COIN_IDS.items():
                x=byid.get(cid)
                if x:
                    # coarse fundamental/market-health proxy, not project due diligence
                    ch=fnum(x.get("price_change_percentage_24h"))
                    cap=fnum(x.get("market_cap"))
                    vol=fnum(x.get("total_volume"))
                    score=max(10,min(95,50+ch*1.1+(math.log10(max(vol,1))-7)*3+(math.log10(max(cap,1))-8)*2))
                    fundamentals[ticker]={"score":score,"market_cap":cap,"volume":vol,"change24":ch}
        sem=asyncio.Semaphore(6)
        rate_lock=asyncio.Lock()
        next_udf_request=[0.0]
        failures=[]
        async def pace_udf():
            # Nobitex documents a 60 req/min limit for public OHLC; stay below it.
            async with rate_lock:
                delay=max(0.0,next_udf_request[0]-time.monotonic())
                if delay:
                    await asyncio.sleep(delay)
                next_udf_request[0]=time.monotonic()+UDF_MIN_INTERVAL

        active_markets=[(s,v) for s,v in stats.items() if isinstance(v,dict) and not v.get("isClosed",False)]
        async def one(market_key, stat):
            try:
                api_symbol, display_symbol = market_symbols(market_key)
            except ValueError as exc:
                failures.append({"market":str(market_key),"error":str(exc)})
                return None
            async with sem:
                await pace_udf()
                now=int(time.time())
                try:
                    response=await client.get(BASE+"/market/udf/history",params={
                        "symbol":api_symbol,"resolution":"5","to":now,"countback":240
                    },timeout=25)
                    response.raise_for_status()
                    data=response.json()
                except Exception as exc:
                    failures.append({"market":display_symbol,"error":f"خطای HTTP: {type(exc).__name__}: {exc}"})
                    return None
                if not isinstance(data,dict) or data.get("s")!="ok":
                    err=data.get("errmsg",data.get("s","پاسخ نامعتبر")) if isinstance(data,dict) else "پاسخ غیر JSON"
                    failures.append({"market":display_symbol,"error":str(err)})
                    return None
                candles={k:[fnum(v) for v in data.get(src,[])] for k,src in
                         [("c","c"),("h","h"),("l","l"),("v","v")]}
                n=min((len(v) for v in candles.values()),default=0)
                if n<60:
                    failures.append({"market":display_symbol,"error":f"کندل کافی نیست ({n}/60)"})
                    return None
                candles={k:v[-n:] for k,v in candles.items()}
                result=analyse(display_symbol,stat,candles,fundamentals)
                if result is None:
                    failures.append({"market":display_symbol,"error":"داده برای تحلیل کافی یا معتبر نیست"})
                return result
        results=await asyncio.gather(*(one(s,v) for s,v in active_markets),return_exceptions=True)
        for (market,_),result in zip(active_markets,results):
            if isinstance(result,BaseException):
                failures.append({"market":str(market),"error":f"خطای پیش‌بینی‌نشده: {type(result).__name__}: {result}"})
        signals=[x for x in results if isinstance(x,dict)]
        signals.sort(key=lambda x:x["score"],reverse=True)
        con=db()
        con.execute("DELETE FROM scans WHERE ts < ?",(started-7*86400,))
        for x in signals:
            base,quote=x["symbol"].split("-",1) if "-" in x["symbol"] else (x["symbol"],"")
            con.execute("""INSERT INTO scans(ts,symbol,base,quote,price,score,expected_pct,risk_pct,
              entry_low,entry_high,stop,target1,target2,confidence,reasons,technical,fundamental,liquidity)
              VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
              (started,x["symbol"],base,quote,x["price"],x["score"],x["expected_pct"],x["risk_pct"],
               x["entry_low"],x["entry_high"],x["stop"],x["target1"],x["target2"],x["confidence"],
               json.dumps(x["reasons"],ensure_ascii=False),x["technical"],x["fundamental"],x["liquidity"]))
        con.commit(); con.close()
        return {"timestamp":started,"markets_seen":len(stats),"analysed":len(signals),
                "failed":len(failures),"failure_samples":failures[:12],
                "signals":[x for x in signals if x["score"]>=60][:100]}

state={"last_scan":None,"last_error":None,"running":False,"markets_seen":0,"analysed":0,"failed":0,"failure_samples":[]}
async def loop_scanner():
    while True:
        try:
            state["running"]=True
            result=await scan_once()
            state.update(last_scan=result["timestamp"],last_error=None,markets_seen=result["markets_seen"],analysed=result["analysed"],failed=result["failed"],failure_samples=result["failure_samples"])
        except Exception as e:
            state["last_error"]=str(e)
        finally:
            state["running"]=False
        await asyncio.sleep(SCAN_INTERVAL)

@asynccontextmanager
async def lifespan(app):
    db()
    task=asyncio.create_task(loop_scanner())
    yield
    task.cancel()

app=FastAPI(title="Nobitex Radar Pro",version="1.0.1",lifespan=lifespan)
app.mount("/static",StaticFiles(directory="static"),name="static")

@app.get("/")
async def home(): return FileResponse("static/index.html")

@app.get("/api/status")
async def status():
    return {**state,"interval_seconds":SCAN_INTERVAL,"database":DB_PATH}

@app.post("/api/scan")
async def manual_scan():
    if state["running"]: raise HTTPException(409,"اسکن در حال اجراست")
    try:
        state["running"]=True
        result=await scan_once()
        state.update(last_scan=result["timestamp"],last_error=None,markets_seen=result["markets_seen"],analysed=result["analysed"],failed=result["failed"],failure_samples=result["failure_samples"])
        return result
    except Exception as e:
        state["last_error"]=str(e); raise HTTPException(502,str(e))
    finally: state["running"]=False

@app.get("/api/signals")
async def signals(min_score:float=0, quote:Optional[str]=None, limit:int=100):
    con=db(); row=con.execute("SELECT MAX(ts) FROM scans").fetchone(); ts=row[0]
    if not ts: con.close(); return {"timestamp":None,"signals":[]}
    q="SELECT symbol,base,quote,price,score,expected_pct,risk_pct,entry_low,entry_high,stop,target1,target2,confidence,reasons,technical,fundamental,liquidity FROM scans WHERE ts=? AND score>=?"
    args=[ts,min_score]
    if quote:
        q+=" AND UPPER(quote)=UPPER(?)"; args.append(quote)
    q+=" ORDER BY score DESC LIMIT ?"; args.append(max(1,min(500,limit)))
    rows=con.execute(q,args).fetchall(); con.close()
    keys=["symbol","base","quote","price","score","expected_pct","risk_pct","entry_low","entry_high","stop","target1","target2","confidence","reasons","technical","fundamental","liquidity"]
    out=[]
    for row in rows:
        d=dict(zip(keys,row)); d["reasons"]=json.loads(d["reasons"] or "[]"); out.append(d)
    return {"timestamp":ts,"signals":out}

@app.get("/api/history/{symbol}")
async def history(symbol:str):
    con=db()
    rows=con.execute("SELECT ts,price,score,expected_pct,risk_pct FROM scans WHERE symbol=? ORDER BY ts DESC LIMIT 100",(symbol.upper(),)).fetchall()
    con.close()
    return {"symbol":symbol.upper(),"history":[{"timestamp":r[0],"price":r[1],"score":r[2],"expected_pct":r[3],"risk_pct":r[4]} for r in rows]}

@app.get("/api/health")
async def health(): return {"ok":True,"version":"1.0.1"}
