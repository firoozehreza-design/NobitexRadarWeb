
import asyncio
import json
import math
import os
import sqlite3
import time
from contextlib import asynccontextmanager
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

BASE = "https://apiv2.nobitex.ir"
CG = "https://api.coingecko.com/api/v3"
DB_PATH = os.getenv("RADAR_DB", "radar.db")
SCAN_INTERVAL = max(60, int(os.getenv("SCAN_INTERVAL_SECONDS", "600")))

COINS = {
    "btc": "bitcoin", "eth": "ethereum", "bnb": "binancecoin",
    "sol": "solana", "xrp": "ripple", "ada": "cardano",
    "doge": "dogecoin", "trx": "tron", "ton": "the-open-network",
    "dot": "polkadot", "link": "chainlink", "ltc": "litecoin",
    "bch": "bitcoin-cash", "uni": "uniswap", "shib": "shiba-inu",
    "avax": "avalanche-2", "pol": "matic-network", "atom": "cosmos",
    "etc": "ethereum-classic", "xlm": "stellar", "near": "near",
    "apt": "aptos", "arb": "arbitrum", "op": "optimism",
    "fil": "filecoin", "inj": "injective-protocol", "sui": "sui",
    "pepe": "pepe", "wif": "dogwifcoin", "aave": "aave",
    "icp": "internet-computer", "ondo": "ondo-finance",
    "render": "render-token", "fet": "artificial-superintelligence-alliance"
}


def db():
    os.makedirs(os.path.dirname(os.path.abspath(DB_PATH)), exist_ok=True)
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA busy_timeout=30000")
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
      depth_score REAL DEFAULT 0,
      orderbook_depth REAL DEFAULT 0,
      interest_score REAL DEFAULT 50,
      rsi REAL,
      change24 REAL,
      change30m REAL,
      volume_ratio REAL
    )
    """)
    columns = {x[1] for x in con.execute("PRAGMA table_info(scans)").fetchall()}
    for name, kind in [
        ("depth_score", "REAL DEFAULT 0"),
        ("orderbook_depth", "REAL DEFAULT 0"),
        ("interest_score", "REAL DEFAULT 50"),
        ("rsi", "REAL"),
        ("change24", "REAL"),
        ("change30m", "REAL"),
        ("volume_ratio", "REAL")
    ]:
        if name not in columns:
            con.execute(f"ALTER TABLE scans ADD COLUMN {name} {kind}")
    con.execute("CREATE INDEX IF NOT EXISTS idx_scans_ts ON scans(ts)")
    con.execute("CREATE INDEX IF NOT EXISTS idx_scans_symbol_ts ON scans(symbol,ts)")
    con.commit()
    return con


def num(x, default=0.0):
    try:
        value = float(x)
        return value if math.isfinite(value) else default
    except (TypeError, ValueError, OverflowError):
        return default


def clamp(value, low, high):
    return max(low, min(high, value))


def ema(values, period):
    if len(values) < period or period <= 0:
        return None
    k = 2.0 / (period + 1.0)
    result = sum(values[:period]) / period
    for value in values[period:]:
        result = value * k + result * (1.0 - k)
    return result


def rsi(values, period=14):
    """Wilder RSI; returns neutral 50 when the series has no movement."""
    if len(values) <= period:
        return 50.0
    changes = [values[i] - values[i - 1] for i in range(1, len(values))]
    gains = [max(change, 0.0) for change in changes]
    losses = [max(-change, 0.0) for change in changes]
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    for i in range(period, len(changes)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period
    if avg_gain == 0 and avg_loss == 0:
        return 50.0
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return 100.0 - 100.0 / (1.0 + rs)


async def get_json(client, url, params=None):
    try:
        response = await client.get(url, params=params, timeout=20)
        response.raise_for_status()
        return response.json()
    except (httpx.HTTPError, ValueError):
        return None


def market_parts(key):
    parts = str(key).lower().split("-")
    if len(parts) != 2 or not all(parts):
        return None
    return parts[0], parts[1]


def quote_group(quote):
    # Nobitex's rls quote is Rial; USDT and other quote assets stay separate.
    return "rls" if str(quote).lower() in ("rls", "irt") else str(quote).lower()


def api_symbol(key):
    parts = market_parts(key)
    if not parts:
        return None
    base, quote = parts
    suffix = "IRT" if quote_group(quote) == "rls" else quote.upper()
    return base.upper() + suffix


def percentile_score_map(items, value_getter, floor=20.0):
    """Rank values only against markets sharing the same quote currency."""
    groups = {}
    for key, quote, item in items:
        value = num(value_getter(item), 0.0)
        if value > 0:
            groups.setdefault(quote_group(quote), []).append((key, value))

    output = {}
    for group_items in groups.values():
        ordered = sorted(group_items, key=lambda pair: pair[1])
        count = len(ordered)
        i = 0
        while i < count:
            j = i + 1
            while j < count and ordered[j][1] == ordered[i][1]:
                j += 1
            average_rank = (i + j - 1) / 2.0
            pct = 0.5 if count == 1 else average_rank / (count - 1)
            score = floor + (100.0 - floor) * pct
            for k in range(i, j):
                output[ordered[k][0]] = round(score, 1)
            i = j
    return output


def parse_orderbook(data):
    if not isinstance(data, dict):
        return {"score": 0.0, "depth": 0.0, "available": False}
    bids_raw = data.get("bids") or []
    asks_raw = data.get("asks") or []
    bids = [(num(x[0]), num(x[1])) for x in bids_raw
            if isinstance(x, (list, tuple)) and len(x) >= 2
            and num(x[0]) > 0 and num(x[1]) > 0]
    asks = [(num(x[0]), num(x[1])) for x in asks_raw
            if isinstance(x, (list, tuple)) and len(x) >= 2
            and num(x[0]) > 0 and num(x[1]) > 0]
    if not bids or not asks:
        return {"score": 0.0, "depth": 0.0, "available": False}

    best_bid = max(price for price, _ in bids)
    best_ask = min(price for price, _ in asks)
    mid = (best_bid + best_ask) / 2.0
    if mid <= 0 or best_ask < best_bid:
        return {"score": 0.0, "depth": 0.0, "available": False}

    buy_depth = sum(price * amount for price, amount in bids if price >= mid * 0.99)
    sell_depth = sum(price * amount for price, amount in asks if price <= mid * 1.01)
    total = buy_depth + sell_depth
    if total <= 0:
        return {"score": 0.0, "depth": 0.0, "available": False}
    imbalance = (buy_depth - sell_depth) / total
    raw_score = clamp(50.0 + math.log10(max(total, 1.0)) * 8.0 + imbalance * 10.0, 0, 100)
    return {
        "score": round(raw_score, 1),
        "depth": round(total, 2),
        "buy_depth": round(buy_depth, 2),
        "sell_depth": round(sell_depth, 2),
        "imbalance": round(imbalance, 4),
        "available": True
    }


def analyse(symbol, stat, candles, fund):
    closes = candles["c"]
    highs = candles["h"]
    lows = candles["l"]
    volumes = candles["v"]
    if len(closes) < 60 or closes[-1] <= 0:
        return None

    price = closes[-1]
    e20 = ema(closes, 20)
    e50 = ema(closes, 50)
    e200 = ema(closes, min(200, len(closes)))
    r = rsi(closes)

    # 5-minute candles: six intervals represent 30 minutes, not six hours.
    ret30m = (price / closes[-7] - 1.0) * 100.0 if closes[-7] > 0 else 0.0
    day_change = num(stat.get("dayChange"), 0.0)
    ret24 = day_change

    recent_volumes = volumes[-20:]
    avgvol = sum(recent_volumes) / max(1, len(recent_volumes))
    volratio = volumes[-1] / avgvol if avgvol > 0 else 1.0

    true_ranges = []
    for i in range(max(1, len(closes) - 14), len(closes)):
        true_ranges.append(max(
            highs[i] - lows[i],
            abs(highs[i] - closes[i - 1]),
            abs(lows[i] - closes[i - 1])
        ))
    atr = sum(true_ranges) / len(true_ranges) if true_ranges else price * 0.02
    atr = max(atr, price * 0.001)
    atr_pct = atr / price * 100.0

    trend = 50.0
    if e20 is not None and e50 is not None and e200 is not None:
        trend += 12 if price > e20 else -8
        trend += 10 if e20 > e50 else -7
        trend += 8 if e50 > e200 else -6
    trend = clamp(trend, 0, 100)

    macd_pct = 0.0
    ema12, ema26 = ema(closes, 12), ema(closes, 26)
    if ema12 is not None and ema26 is not None:
        macd_pct = (ema12 - ema26) / price * 100.0

    momentum = 50.0 + clamp(ret30m * 3.0, -20, 20)
    momentum += clamp(macd_pct * 4.0, -12, 12)
    momentum = clamp(momentum, 0, 100)

    rsi_score = (
        100 if 48 <= r <= 67 else
        65 if 40 <= r < 48 or 67 < r <= 74 else 25
    )

    volume_score = clamp(45.0 + max(0.0, volratio - 1.0) * 25.0, 0, 100)
    if volratio < 1.0:
        volume_score = max(15.0, 45.0 - (1.0 - volratio) * 40.0)

    liquidity_score = num(stat.get("_liquidity_score"), 0.0)
    book = stat.get("_book", {})
    depth = num(book.get("depth"), 0.0)
    depth_score = num(book.get("score"), 0.0) if book.get("available") and depth > 0 else 0.0

    fundamental_score = num(fund.get("score"), 50.0)
    local_interest = clamp(
        50.0
        + clamp((volratio - 1.0) * 15.0, -20, 25)
        + clamp(day_change * 0.6, -18, 18)
        + clamp((liquidity_score - 50.0) * 0.15, -7.5, 7.5),
        0, 100
    )
    cg_interest = fund.get("interest_score")
    if cg_interest is not None:
        interest_score = 0.65 * local_interest + 0.35 * clamp(num(cg_interest, 50), 0, 100)
    else:
        interest_score = local_interest
    interest_score = clamp(interest_score, 0, 100)

    risk_penalty = (
        min(25.0, max(0.0, atr_pct - 2.0) * 3.0)
        + max(0.0, 35.0 - liquidity_score) * 0.20
        + max(0.0, 35.0 - depth_score) * 0.20
    )

    score = (
        trend * 0.20
        + momentum * 0.15
        + rsi_score * 0.08
        + volume_score * 0.12
        + liquidity_score * 0.12
        + depth_score * 0.15
        + interest_score * 0.13
        + fundamental_score * 0.05
        - risk_penalty
    )
    score = clamp(score, 0, 100)

    entry_low = max(price * 0.5, price - atr * 0.35)
    entry_high = price + atr * 0.10
    stop = max(price * 0.01, entry_low - atr * 1.25)
    unit_risk = max(entry_high - stop, price * 0.001)
    risk_pct = unit_risk / price * 100.0
    target1 = entry_high + unit_risk * 1.5
    target2 = entry_high + unit_risk * 2.3
    expected_pct = (target1 / entry_high - 1.0) * 100.0 if entry_high > 0 else 0.0

    reasons = []
    if e20 is not None and price > e20:
        reasons.append("قیمت بالاتر از EMA20")
    if e20 is not None and e50 is not None and e20 > e50:
        reasons.append("روند صعودی EMA20/50")
    if macd_pct > 0:
        reasons.append("MACD مثبت")
    if 48 <= r <= 67:
        reasons.append("RSI مناسب")
    if volratio >= 1.5:
        reasons.append("افزایش حجم معاملات")
    if depth_score >= 65:
        reasons.append("عمق مناسب سفارشات بازار")
    if interest_score >= 65:
        reasons.append("توجه معاملاتی بالاتر از میانگین")
    if r > 76:
        score = max(0.0, score - 12.0)
        reasons.append("هشدار بیش خرید")
    if ret30m > 12:
        score = max(0.0, score - 10.0)
        reasons.append("هشدار جهش شدید قیمت در ۳۰ دقیقه")
    if not reasons:
        reasons.append("نشانه صعودی قوی کافی نیست")

    confidence = "بالا" if score >= 82 else ("متوسط" if score >= 68 else "پایین")
    return {
        "symbol": symbol,
        "price": price,
        "score": round(score, 1),
        "expected_pct": round(expected_pct, 2),
        "risk_pct": round(risk_pct, 2),
        "entry_low": round(entry_low, 8),
        "entry_high": round(entry_high, 8),
        "stop": round(stop, 8),
        "target1": round(target1, 8),
        "target2": round(target2, 8),
        "confidence": confidence,
        "reasons": reasons,
        "technical": round((trend + momentum + rsi_score + volume_score) / 4.0, 1),
        "fundamental": round(fundamental_score, 1),
        "liquidity": round(liquidity_score, 1),
        "depth_score": round(depth_score, 1),
        "orderbook_depth": round(depth, 2),
        "interest_score": round(interest_score, 1),
        "rsi": round(r, 1),
        "change24": round(ret24, 2),
        "change30m": round(ret30m, 2),
        "volume_ratio": round(volratio, 2)
    }


async def scan_once():
    started = int(time.time())
    failures = []
    async with httpx.AsyncClient(
        headers={"User-Agent": "NobitexRadar/3.0"},
        limits=httpx.Limits(max_connections=20, max_keepalive_connections=10)
    ) as client:
        response = await get_json(client, BASE + "/market/stats")
        if not isinstance(response, dict) or response.get("status") != "ok":
            raise RuntimeError("خطا در دریافت بازار نوبیتکس")
        stats = response.get("stats") or {}
        if not isinstance(stats, dict):
            raise RuntimeError("ساختار پاسخ آمار بازار نوبیتکس معتبر نیست")

        active = []
        for key, value in stats.items():
            parts = market_parts(key)
            if not parts or not isinstance(value, dict) or value.get("isClosed", False):
                continue
            active.append((key, value))
        if not active:
            raise RuntimeError("هیچ بازار فعالی از نوبیتکس دریافت نشد")

        liquidity_items = [(key, parts[1], value)
                           for key, value in active
                           if (parts := market_parts(key))]
        liquidity_scores = percentile_score_map(
            liquidity_items, lambda item: item.get("volumeDst"), floor=20.0
        )
        for key, value in active:
            value["_liquidity_score"] = liquidity_scores.get(key, 0.0)

        fundamentals = {}
        ids = list(dict.fromkeys(COINS.values()))
        cg = await get_json(client, CG + "/coins/markets", {
            "vs_currency": "usd", "ids": ",".join(ids),
            "per_page": 250, "page": 1, "sparkline": "false"
        })
        if isinstance(cg, list):
            byid = {item.get("id"): item for item in cg if isinstance(item, dict)}
            for ticker, coin_id in COINS.items():
                item = byid.get(coin_id)
                if not item:
                    continue
                change = num(item.get("price_change_percentage_24h"), 0.0)
                cap = num(item.get("market_cap"), 0.0)
                volume = num(item.get("total_volume"), 0.0)
                fundamental = clamp(
                    50.0 + change * 1.1
                    + (math.log10(max(volume, 1.0)) - 7.0) * 3.0
                    + (math.log10(max(cap, 1.0)) - 8.0) * 2.0,
                    10.0, 95.0
                )
                turnover = volume / cap * 100.0 if cap > 0 else 0.0
                external_interest = clamp(
                    45.0 + min(30.0, turnover * 8.0)
                    + clamp(change * 0.45, -15.0, 15.0)
                    + (5.0 if num(item.get("market_cap_change_percentage_24h")) > 0 else 0.0),
                    0.0, 100.0
                )
                fundamentals[ticker] = {
                    "score": fundamental,
                    "interest_score": external_interest
                }

        all_books = await get_json(client, BASE + "/v3/orderbook/all")
        if not isinstance(all_books, dict):
            all_books = {}
            failures.append({"market": "ORDERBOOK_ALL", "error": "دریافت اردربوک یکپارچه ناموفق بود"})

        book_map = {}
        for key, _ in active:
            symbol = api_symbol(key)
            if symbol and isinstance(all_books.get(symbol), dict):
                book_map[key] = parse_orderbook(all_books[symbol])
            else:
                book_map[key] = {"score": 0.0, "depth": 0.0, "available": False}

        depth_items = []
        for key, value in active:
            parts = market_parts(key)
            book = book_map.get(key, {})
            if parts and book.get("available") and num(book.get("depth")) > 0:
                depth_items.append((key, parts[1], book))
        depth_scores = percentile_score_map(
            depth_items, lambda item: item.get("depth"), floor=20.0
        )
        for key, _value in active:
            book = book_map.get(key, {"depth": 0.0, "available": False})
            book["score"] = depth_scores.get(key, 0.0) if book.get("available") else 0.0
            if book.get("available"):
                book["score"] = round(clamp(
                    book["score"] + num(book.get("imbalance")) * 5.0, 0.0, 100.0
                ), 1)
            else:
                book["score"] = 0.0
        for key, value in active:
            value["_book"] = book_map.get(
                key, {"score": 0.0, "depth": 0.0, "available": False}
            )

        udf_sem = asyncio.Semaphore(4)

        async def analyse_market(key, stat):
            symbol = api_symbol(key)
            parts = market_parts(key)
            if not symbol or not parts:
                return None
            display = parts[0].upper() + "-" + ("IRT" if quote_group(parts[1]) == "rls" else parts[1].upper())
            async with udf_sem:
                try:
                    response = await client.get(
                        BASE + "/market/udf/history",
                        params={"symbol": symbol, "resolution": "5",
                                "to": int(time.time()), "countback": 240},
                        timeout=25
                    )
                    response.raise_for_status()
                    data = response.json()
                except (httpx.HTTPError, ValueError) as exc:
                    failures.append({"market": display, "error": str(exc)[:180]})
                    return None

            if not isinstance(data, dict) or data.get("s") != "ok":
                failures.append({"market": display, "error": str(data.get("errmsg", data.get("s", "داده کندل موجود نیست")))[:180] if isinstance(data, dict) else "پاسخ نامعتبر کندل"})
                return None

            raw = {name: data.get(source, []) for name, source in
                   (("c", "c"), ("h", "h"), ("l", "l"), ("v", "v"))}
            if not all(isinstance(values, list) for values in raw.values()):
                failures.append({"market": display, "error": "ساختار آرایه کندل نامعتبر است"})
                return None
            n = min(len(values) for values in raw.values())
            if n < 60:
                failures.append({"market": display, "error": f"تعداد کندل کافی نیست: {n}"})
                return None
            candles = {name: [num(x, float("nan")) for x in values[-n:]]
                       for name, values in raw.items()}
            clean = []
            for c, h, low, vol in zip(candles["c"], candles["h"], candles["l"], candles["v"]):
                if all(math.isfinite(x) for x in (c, h, low, vol)) and c > 0 and h > 0 and low > 0 and vol >= 0:
                    clean.append((c, h, low, vol))
            if len(clean) < 60:
                failures.append({"market": display, "error": "کمتر از ۶۰ کندل معتبر پس از پاک‌سازی داده‌ها"})
                return None
            candles = {
                "c": [x[0] for x in clean],
                "h": [x[1] for x in clean],
                "l": [x[2] for x in clean],
                "v": [x[3] for x in clean]
            }
            result = analyse(display, stat, candles, fundamentals.get(parts[0], {}))
            return result

        results = await asyncio.gather(
            *(analyse_market(key, value) for key, value in active),
            return_exceptions=True
        )
        signals = []
        for (key, _), result in zip(active, results):
            if isinstance(result, dict):
                signals.append(result)
            elif isinstance(result, Exception):
                parts = market_parts(key)
                display = (parts[0].upper() + "-" + parts[1].upper()) if parts else str(key)
                failures.append({"market": display, "error": str(result)[:180]})

        signals.sort(key=lambda item: item["score"], reverse=True)
        con = db()
        try:
            con.execute("DELETE FROM scans WHERE ts<?", (started - 7 * 86400,))
            for item in signals:
                base, quote = item["symbol"].split("-", 1)
                con.execute("""
                INSERT INTO scans(
                  ts,symbol,base,quote,price,score,expected_pct,risk_pct,
                  entry_low,entry_high,stop,target1,target2,confidence,reasons,
                  technical,fundamental,liquidity,depth_score,orderbook_depth,interest_score,
                  rsi,change24,change30m,volume_ratio
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """, (
                    started, item["symbol"], base, quote, item["price"], item["score"],
                    item["expected_pct"], item["risk_pct"], item["entry_low"], item["entry_high"],
                    item["stop"], item["target1"], item["target2"], item["confidence"],
                    json.dumps(item["reasons"], ensure_ascii=False), item["technical"],
                    item["fundamental"], item["liquidity"], item["depth_score"],
                    item["orderbook_depth"], item["interest_score"], item["rsi"],
                    item["change24"], item["change30m"], item["volume_ratio"]
                ))
            con.commit()
        finally:
            con.close()

        return {
            "timestamp": started,
            "markets_seen": len(active),
            "analysed": len(signals),
            "failed": len(failures),
            "failure_samples": failures[:12],
            "signals": [item for item in signals if item["score"] >= 60][:100]
        }


state = {
    "last_scan": None,
    "last_error": None,
    "running": False,
    "markets_seen": 0,
    "analysed": 0,
    "failed": 0,
    "failure_samples": []
}
scan_lock = asyncio.Lock()


async def run_and_update_state():
    state["running"] = True
    try:
        result = await scan_once()
        state.update(
            last_scan=result["timestamp"], last_error=None,
            markets_seen=result["markets_seen"], analysed=result["analysed"],
            failed=result["failed"], failure_samples=result["failure_samples"]
        )
        return result
    except Exception as exc:
        state["last_error"] = str(exc)
        raise
    finally:
        state["running"] = False


async def scanner():
    while True:
        try:
            async with scan_lock:
                await run_and_update_state()
        except asyncio.CancelledError:
            raise
        except Exception:
            pass
        await asyncio.sleep(SCAN_INTERVAL)


@asynccontextmanager
async def lifespan(app):
    con = db()
    con.close()
    task = asyncio.create_task(scanner())
    try:
        yield
    finally:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass


app = FastAPI(title="Nobitex Radar Pro", version="3.0.0", lifespan=lifespan)
app.mount("/static", StaticFiles(directory="static"), name="static")


@app.get("/")
async def home():
    return FileResponse("static/index.html")


@app.get("/api/health")
async def health():
    return {"ok": True, "version": "3.0.0"}


@app.get("/api/status")
async def status():
    return {**state, "interval_seconds": SCAN_INTERVAL, "database": DB_PATH}


@app.post("/api/scan")
async def manual_scan():
    if scan_lock.locked():
        raise HTTPException(409, "اسکن در حال اجراست")
    await scan_lock.acquire()
    try:
        return await run_and_update_state()
    except Exception as exc:
        raise HTTPException(502, str(exc))
    finally:
        scan_lock.release()


@app.get("/api/signals")
async def signals(min_score: float = 0, quote: Optional[str] = None, limit: int = 100):
    con = db()
    try:
        row = con.execute("SELECT MAX(ts) FROM scans").fetchone()
        ts = row[0]
        if not ts:
            return {"timestamp": None, "signals": []}
        query = """
        SELECT symbol,base,quote,price,score,expected_pct,risk_pct,entry_low,entry_high,
        stop,target1,target2,confidence,reasons,technical,fundamental,liquidity,
        depth_score,orderbook_depth,interest_score,rsi,change24,change30m,volume_ratio
        FROM scans WHERE ts=? AND score>=?
        """
        args = [ts, min_score]
        if quote:
            query += " AND UPPER(quote)=UPPER(?)"
            args.append(quote)
        query += " ORDER BY score DESC LIMIT ?"
        args.append(max(1, min(500, limit)))
        rows = con.execute(query, args).fetchall()
    finally:
        con.close()

    keys = [
        "symbol", "base", "quote", "price", "score", "expected_pct", "risk_pct",
        "entry_low", "entry_high", "stop", "target1", "target2", "confidence",
        "reasons", "technical", "fundamental", "liquidity", "depth_score",
        "orderbook_depth", "interest_score", "rsi", "change24", "change30m", "volume_ratio"
    ]
    output = []
    for row in rows:
        item = dict(zip(keys, row))
        try:
            item["reasons"] = json.loads(item["reasons"] or "[]")
        except (TypeError, ValueError):
            item["reasons"] = []
        output.append(item)
    return {"timestamp": ts, "signals": output}


@app.get("/api/history/{symbol}")
async def history(symbol: str):
    con = db()
    try:
        rows = con.execute("""
        SELECT ts,price,score,expected_pct,risk_pct
        FROM scans WHERE symbol=? ORDER BY ts DESC LIMIT 100
        """, (symbol.upper(),)).fetchall()
    finally:
        con.close()
    return {
        "symbol": symbol.upper(),
        "history": [
            {"timestamp": row[0], "price": row[1], "score": row[2],
             "expected_pct": row[3], "risk_pct": row[4]}
            for row in rows
        ]
    }
