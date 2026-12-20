
import asyncio
import json
import math
import os
import sqlite3
import time
 
import httpx
from contextlib import asynccontextmanager
from typing import Optional
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

BASE = "https://apiv2.nobitex.ir"
CG = "https://api.coingecko.com/api/v3"
DB_PATH = os.getenv("RADAR_DB", "radar.db")
SCAN_INTERVAL = max(60, int(os.getenv("SCAN_INTERVAL_SECONDS", "600")))

COINS = {
    "btc":"bitcoin", "eth":"ethereum", "bnb":"binancecoin",
    "sol":"solana", "xrp":"ripple", "ada":"cardano",
    "doge":"dogecoin", "trx":"tron", "ton":"the-open-network",
    "dot":"polkadot", "link":"chainlink", "ltc":"litecoin",
    "bch":"bitcoin-cash", "uni":"uniswap", "shib":"shiba-inu",
    "avax":"avalanche-2", "pol":"matic-network", "atom":"cosmos",
    "etc":"ethereum-classic", "xlm":"stellar", "near":"near",
    "apt":"aptos", "arb":"arbitrum", "op":"optimism",
    "fil":"filecoin", "inj":"injective-protocol", "sui":"sui",
    "pepe":"pepe", "wif":"dogwifcoin", "aave":"aave",
    "icp":"internet-computer", "ondo":"ondo-finance",
    "render":"render-token", "fet":"artificial-superintelligence-alliance"
}


def db():
    os.makedirs(os.path.dirname(os.path.abspath(DB_PATH)), exist_ok=True)
    con = sqlite3.connect(DB_PATH)

    con.execute("""
    CREATE TABLE IF NOT EXISTS scans(
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      ts INTEGER NOT NULL,
      symbol TEXT NOT NULL,
      base TEXT,
      quote TEXT,
      price REAL,
      score REAL,
      expected_pct REAL,
      risk_pct REAL,
      entry_low REAL,
      entry_high REAL,
      stop REAL,
      target1 REAL,
      target2 REAL,
      confidence TEXT,
      reasons TEXT,
      technical REAL,
      fundamental REAL,
      liquidity REAL,
      depth_score REAL DEFAULT 50,
      orderbook_depth REAL DEFAULT 0,
      interest_score REAL DEFAULT 50
    )
    """)

    columns = {x[1] for x in con.execute(
        "PRAGMA table_info(scans)").fetchall()}

    for name, kind in [
        ("depth_score", "REAL DEFAULT 50"),
        ("orderbook_depth", "REAL DEFAULT 0"),
        ("interest_score", "REAL DEFAULT 50")
    ]:
        if name not in columns:
            con.execute(f"ALTER TABLE scans ADD COLUMN {name} {kind}")

    con.execute("CREATE INDEX IF NOT EXISTS idx_scans_ts ON scans(ts)")
    con.commit()
    return con


def num(x, default=0):
    try:
        return float(x)
    except (TypeError, ValueError):
        return default


def ema(values, period):
    if len(values) < period:
        return None
    k = 2 / (period + 1)
    result = sum(values[:period]) / period
    for x in values[period:]:
        result = x * k + result * (1-k)
    return result


def rsi(values, period=14):
    if len(values) <= period:
        return 50
    diffs = [values[i]-values[i-1] for i in range(1,len(values))]
    gains = sum(max(x,0) for x in diffs[-period:]) / period
    losses = sum(max(-x,0) for x in diffs[-period:]) / period
    if losses == 0:
        return 100
    return 100 - 100/(1+gains/losses)


async def get_json(client, url, params=None):
    try:
        r = await client.get(url, params=params, timeout=20)
        r.raise_for_status()
        return r.json()
    except Exception:
        return None


async def orderbook(client, symbol):
    try:
        async with asyncio.timeout(15):
            data = await get_json(
                client, BASE + "/v3/orderbook/" + symbol
            )

        if not isinstance(data, dict) or data.get("status") != "ok":
            return {"score":50, "depth":0}

        bids = data.get("bids", [])
        asks = data.get("asks", [])

        bids = [(num(x[0]), num(x[1])) for x in bids
                if isinstance(x, (list,tuple)) and len(x)>=2]
        asks = [(num(x[0]), num(x[1])) for x in asks
                if isinstance(x, (list,tuple)) and len(x)>=2]

        if not bids or not asks:
            return {"score":50, "depth":0}

        bid = max(x[0] for x in bids if x[0]>0)
        ask = min(x[0] for x in asks if x[0]>0)
        mid = (bid+ask)/2

        if mid <= 0 or ask < bid:
            return {"score":50, "depth":0}

        buy_depth = sum(p*q for p,q in bids if p >= mid*.99)
        sell_depth = sum(p*q for p,q in asks if p <= mid*1.01)

        total = buy_depth + sell_depth
        imbalance = (
            (buy_depth-sell_depth)/total if total else 0
        )

        score = max(0,min(100,
            50 + math.log10(max(total,1))*12 + imbalance*15
        ))

        return {
            "score":round(score,1),
            "depth":round(total,2),
            "buy_depth":round(buy_depth,2),
            "sell_depth":round(sell_depth,2)
        }

    except Exception:
        return {"score":50,"depth":0}


def analyse(symbol, stat, candles, fund):
    closes = candles["c"]
    highs = candles["h"]
    lows = candles["l"]
    volumes = candles["v"]

    if len(closes)<60 or closes[-1]<=0:
        return None

    price = closes[-1]
    e20 = ema(closes,20)
    e50 = ema(closes,50)
    e200 = ema(closes,min(200,len(closes)))

    r = rsi(closes)
    ret6 = (price/closes[-7]-1)*100 if closes[-7] else 0
    ret24 = (price/closes[-25]-1)*100 if closes[-25] else ret6

    avgvol = sum(volumes[-20:])/max(1,len(volumes[-20:]))
    volratio = volumes[-1]/avgvol if avgvol else 1

    true_ranges = []
    for i in range(max(1,len(closes)-14),len(closes)):
        true_ranges.append(max(
            highs[i]-lows[i],
            abs(highs[i]-closes[i-1]),
            abs(lows[i]-closes[i-1])
        ))

    atr = sum(true_ranges)/len(true_ranges) if true_ranges else price*.02
    atr_pct = atr/price*100

    trend = 50
    if e20 and e50 and e200:
        trend += 12 if price>e20 else -8
        trend += 10 if e20>e50 else -7
        trend += 8 if e50>e200 else -6

    macd = 0
    a,b = ema(closes,12),ema(closes,26)
    if a and b:
        macd = (a-b)/price*100

    momentum = 50 + max(-20,min(20,ret6*3))
    momentum += max(-12,min(12,macd*4))

    rsi_score = (
        100 if 48<=r<=67 else
        65 if 40<=r<48 or 67<r<=74 else 25
    )

    volume_score = min(100,45+max(0,volratio-1)*25)
    volume_score = volume_score if volratio>=1 else max(
        15,45-(1-volratio)*40
    )

    liquidity = num(stat.get("volumeDst"))
    liquidity_score = max(0,min(100,
        (math.log10(max(liquidity,1))-3)*14
    ))

    book = stat.get("_book",{})
    depth_score = num(book.get("score"),50)
    depth = num(book.get("depth"),0)

    fundamental_score = num(fund.get("score"),50)
    day_change = num(stat.get("dayChange"), 0)

    volume_interest = max(-20, min(25, (volratio-1)*15))
    price_interest = max(-18, min(18, day_change*0.6))
    liquidity_interest = max(-7.5, min(7.5, (liquidity_score-50)*0.15))

    interest_score = max(0, min(100,
    50 + volume_interest + price_interest + liquidity_interest
))

    risk_penalty = (
        min(25,max(0,atr_pct-2)*3)
        + max(0,35-liquidity_score)*.20
        + max(0,35-depth_score)*.20
    )

    score = (
        trend*.25 +
        momentum*.19 +
        rsi_score*.10 +
        volume_score*.10 +
        liquidity_score*.12 +
        depth_score*.12 +
        interest_score*.07 +
        fundamental_score*.05
        - risk_penalty
    )

    score = max(0,min(100,score))

    entry_low = price-atr*.35
    entry_high = price+atr*.10
    stop = entry_low-atr*1.25

    risk_pct = max(.1,(entry_high-stop)/price*100)
    target1 = entry_high+(entry_high-stop)*1.5
    target2 = entry_high+(entry_high-stop)*2.3
    expected_pct = (target1/entry_high-1)*100

    reasons = []

    if price>e20:
        reasons.append("قیمت بالاتر از EMA20")
    if e20 and e50 and e20>e50:
        reasons.append("روند صعودی EMA20/50")
    if macd>0:
        reasons.append("MACD مثبت")
    if 48<=r<=67:
        reasons.append("RSI مناسب")
    if volratio>=1.5:
        reasons.append("افزایش حجم معاملات")
    if depth_score>=65:
        reasons.append("عمق مناسب سفارشات بازار")
    if interest_score>=65:
        reasons.append("توجه معاملاتی بالاتر از میانگین")

    if r>76:
        score=max(0,score-12)
        reasons.append("هشدار بیش خرید")
    if ret6>12:
        score=max(0,score-10)
        reasons.append("هشدار جهش شدید قیمت")

    if not reasons:
        reasons.append("نشانه صعودی قوی کافی نیست")

    confidence = "بالا" if score>=82 else (
        "متوسط" if score>=68 else "پایین"
    )

    return {
        "symbol":symbol,
        "price":price,
        "score":round(score,1),
        "expected_pct":round(expected_pct,2),
        "risk_pct":round(risk_pct,2),
        "entry_low":entry_low,
        "entry_high":entry_high,
        "stop":stop,
        "target1":target1,
        "target2":target2,
        "confidence":confidence,
        "reasons":reasons,
        "technical":round((trend+momentum+rsi_score+volume_score)/4,1),
        "fundamental":round(fundamental_score,1),
        "liquidity":round(liquidity_score,1),
        "depth_score":round(depth_score,1),
        "orderbook_depth":depth,
        "interest_score":round(interest_score,1),
        "rsi":round(r,1),
        "change24":round(ret24,2),
        "volume_ratio":round(volratio,2)
    }


async def scan_once():
    started = int(time.time())

    async with httpx.AsyncClient(
        headers={"User-Agent":"NobitexRadar/2.0"}
    ) as client:

        response = await get_json(client,BASE+"/market/stats")

        if not response or response.get("status")!="ok":
            raise RuntimeError("خطا در دریافت بازار نوبیتکس")

        stats = response.get("stats",{})

        fundamentals = {}
        ids = list(dict.fromkeys(COINS.values()))

        cg = await get_json(
            client,CG+"/coins/markets",
            {
                "vs_currency":"usd",
                "ids":",".join(ids),
                "per_page":250,
                "page":1,
                "sparkline":"false"
            }
        )

        if isinstance(cg,list):
            byid = {x.get("id"):x for x in cg}

            for ticker,cid in COINS.items():
                x = byid.get(cid)
                if not x:
                    continue

                change = num(x.get("price_change_percentage_24h"))
                cap = num(x.get("market_cap"))
                volume = num(x.get("total_volume"))

                fundamental = max(10,min(95,
                    50 + change*1.1
                    + (math.log10(max(volume,1))-7)*3
                    + (math.log10(max(cap,1))-8)*2
                ))

                turnover = volume/cap*100 if cap>0 else 0

                # Proxy for user attention, not direct user sentiment.
                interest = max(0,min(100,
                    45 + min(30,turnover*8)
                    + max(-15,min(15,change*.45))
                    + (5 if num(
                        x.get("market_cap_change_percentage_24h")
                    )>0 else 0)
                ))

                fundamentals[ticker] = {
                    "score":fundamental,
                    "interest_score":interest
                }

        active = [
            (key,value) for key,value in stats.items()
            if isinstance(value,dict)
            and not value.get("isClosed",False)
        ]

        ranked = sorted(
            active,
            key=lambda x:num(x[1].get("volumeDst")),
            reverse=True
        )[:80]

        semaphore = asyncio.Semaphore(5)

        async def get_book(key):
            parts = key.lower().split("-")
            if len(parts)!=2:
                return key,{"score":50,"depth":0}

            api_quote = "IRT" if parts[1] == "rls" else parts[1].upper()
            symbol = parts[0].upper()+api_quote

            async with semaphore:
                result = await orderbook(client,symbol)

            return key,result

        books = await asyncio.gather(
            *(get_book(k) for k,v in ranked),
            return_exceptions=True
        )

        book_map = {}
        for item in books:
            if isinstance(item,tuple):
                book_map[item[0]]=item[1]

        for key,value in active:
            value["_book"]=book_map.get(
                key,{"score":50,"depth":0}
            )

        udf_sem = asyncio.Semaphore(4)
        failures = []

        async def analyse_market(key,stat):
            parts = key.lower().split("-")
            if len(parts)!=2:
                return None

            base,quote = parts
            display = base.upper()+"-"+(
                "IRT" if quote=="rls" else quote.upper()
            )
            api_quote = "IRT" if quote == "rls" else quote.upper()
            api_symbol = base.upper()+api_quote

            async with udf_sem:
                now=int(time.time())
                try:
                    r=await client.get(
                        BASE+"/market/udf/history",
                        params={
                            "symbol":api_symbol,
                            "resolution":"5",
                            "to":now,
                            "countback":240
                        },
                        timeout=25
                    )
                    r.raise_for_status()
                    data=r.json()
                except Exception as e:
                    failures.append({
                        "market":display,
                        "error":str(e)[:150]
                    })
                    return None

            if not isinstance(data,dict) or data.get("s")!="ok":
                return None

            candles={
                k:[num(x) for x in data.get(k,[])]
                for k in ["c","h","l","v"]
            }

            n=min(map(len,candles.values()))
            if n<60:
                return None

            candles={k:v[-n:] for k,v in candles.items()}

            result=analyse(
                display,stat,candles,
                fundamentals.get(base,{})
            )

            return result

        results=await asyncio.gather(
            *(analyse_market(k,v) for k,v in active),
            return_exceptions=True
        )

        signals=[
            x for x in results
            if isinstance(x,dict)
        ]

        signals.sort(
            key=lambda x:x["score"],
            reverse=True
        )

        con=db()
        con.execute(
            "DELETE FROM scans WHERE ts<?",
            (started-7*86400,)
        )

        for x in signals:
            base,quote=x["symbol"].split("-",1)

            con.execute("""
            INSERT INTO scans(
              ts,symbol,base,quote,price,score,
              expected_pct,risk_pct,entry_low,entry_high,
              stop,target1,target2,confidence,reasons,
              technical,fundamental,liquidity,
              depth_score,orderbook_depth,interest_score
            )
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,(
                started,x["symbol"],base,quote,x["price"],
                x["score"],x["expected_pct"],x["risk_pct"],
                x["entry_low"],x["entry_high"],x["stop"],
                x["target1"],x["target2"],x["confidence"],
                json.dumps(x["reasons"],ensure_ascii=False),
                x["technical"],x["fundamental"],x["liquidity"],
                x["depth_score"],x["orderbook_depth"],
                x["interest_score"]
            ))

        con.commit()
        con.close()

        return {
            "timestamp":started,
            "markets_seen":len(stats),
            "analysed":len(signals),
            "failed":len(failures),
            "failure_samples":failures[:12],
            "signals":[x for x in signals if x["score"]>=60][:100]
        }


state={
    "last_scan":None,
    "last_error":None,
    "running":False,
    "markets_seen":0,
    "analysed":0,
    "failed":0,
    "failure_samples":[]
}


async def scanner():
    while True:
        try:
            state["running"]=True
            result=await scan_once()
            state.update(
                last_scan=result["timestamp"],
                last_error=None,
                markets_seen=result["markets_seen"],
                analysed=result["analysed"],
                failed=result["failed"],
                failure_samples=result["failure_samples"]
            )
        except Exception as e:
            state["last_error"]=str(e)
        finally:
            state["running"]=False

        await asyncio.sleep(SCAN_INTERVAL)


@asynccontextmanager
async def lifespan(app):
    db()
    task=asyncio.create_task(scanner())
    yield
    task.cancel()


app=FastAPI(
    title="Nobitex Radar Pro",
    version="2.0.0",
    lifespan=lifespan
)

app.mount(
    "/static",
    StaticFiles(directory="static"),
    name="static"
)


@app.get("/")
async def home():
    return FileResponse("static/index.html")


@app.get("/api/health")
async def health():
    return {"ok":True,"version":"2.0.0"}


@app.get("/api/status")
async def status():
    return {
        **state,
        "interval_seconds":SCAN_INTERVAL,
        "database":DB_PATH
    }


@app.post("/api/scan")
async def manual_scan():
    if state["running"]:
        raise HTTPException(409,"اسکن در حال اجراست")

    try:
        state["running"]=True
        result=await scan_once()
        state.update(
            last_scan=result["timestamp"],
            last_error=None,
            markets_seen=result["markets_seen"],
            analysed=result["analysed"],
            failed=result["failed"],
            failure_samples=result["failure_samples"]
        )
        return result
    except Exception as e:
        state["last_error"]=str(e)
        raise HTTPException(502,str(e))
    finally:
        state["running"]=False


@app.get("/api/signals")
async def signals(
    min_score:float=0,
    quote:Optional[str]=None,
    limit:int=100
):
    con=db()
    row=con.execute("SELECT MAX(ts) FROM scans").fetchone()
    ts=row[0]

    if not ts:
        con.close()
        return {"timestamp":None,"signals":[]}

    q="""
    SELECT symbol,base,quote,price,score,
    expected_pct,risk_pct,entry_low,entry_high,
    stop,target1,target2,confidence,reasons,
    technical,fundamental,liquidity,
    depth_score,orderbook_depth,interest_score
    FROM scans WHERE ts=? AND score>=?
    """
    args=[ts,min_score]

    if quote:
        q+=" AND UPPER(quote)=UPPER(?)"
        args.append(quote)

    q+=" ORDER BY score DESC LIMIT ?"
    args.append(max(1,min(500,limit)))

    rows=con.execute(q,args).fetchall()
    con.close()

    keys=[
        "symbol","base","quote","price","score",
        "expected_pct","risk_pct","entry_low","entry_high",
        "stop","target1","target2","confidence","reasons",
        "technical","fundamental","liquidity",
        "depth_score","orderbook_depth","interest_score"
    ]

    output=[]
    for row in rows:
        item=dict(zip(keys,row))
        item["reasons"]=json.loads(item["reasons"] or "[]")
        output.append(item)

    return {"timestamp":ts,"signals":output}


@app.get("/api/history/{symbol}")
async def history(symbol:str):
    con=db()
    rows=con.execute("""
    SELECT ts,price,score,expected_pct,risk_pct
    FROM scans WHERE symbol=?
    ORDER BY ts DESC LIMIT 100
    """,(symbol.upper(),)).fetchall()
    con.close()

    return {
        "symbol":symbol.upper(),
        "history":[
            {
                "timestamp":x[0],
                "price":x[1],
                "score":x[2],
                "expected_pct":x[3],
                "risk_pct":x[4]
            }
            for x in rows
        ]
    }
