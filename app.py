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
SCAN_INTERVAL = max(600, int(os.getenv("SCAN_INTERVAL_SECONDS", "600")))

MAX_CANDIDATES = 20
VERSION = "4.1.5"
fundamental_diagnostic = {
    "status": "not_checked",
    "http_status": None,
    "message": None,
    "coins_received": 0
}
OHLC_GAP = 1.1

COINS = {
    "btc": "bitcoin",
    "eth": "ethereum",
    "bnb": "binancecoin",
    "sol": "solana",
    "xrp": "ripple",
    "ada": "cardano",
    "doge": "dogecoin",
    "trx": "tron",
    "ton": "the-open-network",
    "dot": "polkadot",
    "link": "chainlink",
    "ltc": "litecoin",
    "bch": "bitcoin-cash",
    "uni": "uniswap",
    "shib": "shiba-inu",
    "avax": "avalanche-2",
    "pol": "matic-network",
    "atom": "cosmos",
    "etc": "ethereum-classic",
    "xlm": "stellar",
    "near": "near",
    "apt": "aptos",
    "arb": "arbitrum",
    "op": "optimism",
    "fil": "filecoin",
    "inj": "injective-protocol",
    "sui": "sui",
    "pepe": "pepe",
    "wif": "dogwifcoin",
    "aave": "aave",
    "icp": "internet-computer",
    "ondo": "ondo-finance",
    "render": "render-token",
    "fet": "artificial-superintelligence-alliance",
    "strk": "starknet",
    "not": "notcoin",
    "magic": "magic",
    "xaut": "tether-gold"
}

STABLES = {
    "usdt", "usdc", "dai", "busd", "tusd", "usde",
    "fdusd", "usdp", "eurc"
}

ohlc_lock = asyncio.Lock()
next_ohlc_time = 0.0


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
      change6h REAL,
      spread_pct REAL DEFAULT 0,
      volume_ratio REAL,
      trend_1h REAL DEFAULT 50,
      trend_4h REAL DEFAULT 50,
      trend_1d REAL DEFAULT 50,
      structure_score REAL DEFAULT 50,
      risk_control REAL DEFAULT 50,
      daily_change REAL DEFAULT 0
    )
    """)

    columns = {
        x[1] for x in
        con.execute("PRAGMA table_info(scans)").fetchall()
    }

    migrations = {
        "depth_score": "REAL DEFAULT 0",
        "orderbook_depth": "REAL DEFAULT 0",
        "interest_score": "REAL DEFAULT 50",
        "rsi": "REAL",
        "change24": "REAL",
        "change30m": "REAL",
        "change6h": "REAL",
        "spread_pct": "REAL DEFAULT 0",
        "volume_ratio": "REAL",
        "trend_1h": "REAL DEFAULT 50",
        "trend_4h": "REAL DEFAULT 50",
        "trend_1d": "REAL DEFAULT 50",
        "structure_score": "REAL DEFAULT 50",
        "risk_control": "REAL DEFAULT 50",
        "daily_change": "REAL DEFAULT 0"
    }

    for name, kind in migrations.items():
        if name not in columns:
            con.execute(
                f"ALTER TABLE scans ADD COLUMN {name} {kind}"
            )

    con.execute("CREATE INDEX IF NOT EXISTS idx_scans_ts ON scans(ts)")
    con.execute(
        "CREATE INDEX IF NOT EXISTS idx_scans_symbol_ts ON scans(symbol,ts)"
    )
    con.commit()
    return con


def num(x, default=0.0):
    try:
        v = float(x)
        return v if math.isfinite(v) else default
    except (TypeError, ValueError, OverflowError):
        return default


def clamp(x, low, high):
    return max(low, min(high, x))


def ema(values, period):
    if len(values) < period or period <= 0:
        return None

    k = 2.0 / (period + 1.0)
    result = sum(values[:period]) / period

    for value in values[period:]:
        result = value * k + result * (1.0 - k)

    return result


def rsi(values, period=14):
    if len(values) <= period:
        return 50.0

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    gains = [max(x, 0.0) for x in changes]
    losses = [max(-x, 0.0) for x in changes]

    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period

    for i in range(period, len(changes)):
        avg_gain = (
            avg_gain * (period - 1) + gains[i]
        ) / period
        avg_loss = (
            avg_loss * (period - 1) + losses[i]
        ) / period

    if avg_gain == 0 and avg_loss == 0:
        return 50.0
    if avg_loss == 0:
        return 100.0

    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))


def market_parts(key):
    parts = str(key).lower().split("-")
    if len(parts) != 2 or not all(parts):
        return None
    return parts[0], parts[1]


def quote_group(quote):
    if str(quote).lower() in ("rls", "irt"):
        return "rls"
    return str(quote).lower()


def api_symbol(key):
    parts = market_parts(key)
    if not parts:
        return None

    base, quote = parts
    suffix = (
        "IRT" if quote_group(quote) == "rls"
        else quote.upper()
    )
    return base.upper() + suffix


def percentile_score_map(items, value_getter, floor=20.0):
    groups = {}

    for key, quote, item in items:
        value = num(value_getter(item))
        if value > 0:
            groups.setdefault(
                quote_group(quote), []
            ).append((key, value))

    output = {}

    for group in groups.values():
        ordered = sorted(group, key=lambda x: x[1])
        count = len(ordered)
        i = 0

        while i < count:
            j = i + 1

            while (
                j < count
                and ordered[j][1] == ordered[i][1]
            ):
                j += 1

            rank = (i + j - 1) / 2.0
            pct = 0.5 if count == 1 else rank / (count - 1)
            score = floor + (100.0 - floor) * pct

            for k in range(i, j):
                output[ordered[k][0]] = round(score, 1)

            i = j

    return output


def absolute_depth_score(depth, quote):
    depth = max(0.0, num(depth))
    q = quote_group(quote)
    threshold = 100_000_000_000.0 if q == "rls" else 50_000.0

    if depth <= 0:
        return 0.0

    return clamp(
        100.0 * math.sqrt(depth / threshold),
        0.0,
        100.0
    )


def absolute_liquidity_score(volume, quote):
    """Conservative absolute-volume score; thresholds are heuristics."""
    volume = max(0.0, num(volume))
    q = quote_group(quote)
    threshold = 50_000_000_000.0 if q == "rls" else 500_000.0

    if volume <= 0:
        return 0.0

    return clamp(
        100.0 * math.sqrt(volume / threshold),
        0.0,
        100.0
    )


async def get_json(client, url, params=None):
    try:
        response = await client.get(
            url, params=params, timeout=20
        )
        response.raise_for_status()
        return response.json()
    except (httpx.HTTPError, ValueError):
        return None


def parse_orderbook(data):
    if not isinstance(data, dict):
        return {
            "score": 0.0,
            "depth": 0.0,
            "available": False
        }

    bids = [
        (num(x[0]), num(x[1]))
        for x in data.get("bids", [])
        if isinstance(x, (list, tuple))
        and len(x) >= 2
        and num(x[0]) > 0
        and num(x[1]) > 0
    ]

    asks = [
        (num(x[0]), num(x[1]))
        for x in data.get("asks", [])
        if isinstance(x, (list, tuple))
        and len(x) >= 2
        and num(x[0]) > 0
        and num(x[1]) > 0
    ]

    if not bids or not asks:
        return {
            "score": 0.0,
            "depth": 0.0,
            "available": False
        }

    best_bid = max(x[0] for x in bids)
    best_ask = min(x[0] for x in asks)

    mid = (best_bid + best_ask) / 2.0

    if mid <= 0 or best_ask < best_bid:
        return {
            "score": 0.0,
            "depth": 0.0,
            "spread_pct": 100.0,
            "available": False
        }

    buy_depth = sum(
        p * q for p, q in bids
        if p >= mid * 0.99
    )

    sell_depth = sum(
        p * q for p, q in asks
        if p <= mid * 1.01
    )

    total = buy_depth + sell_depth

    if total <= 0:
        return {
            "score": 0.0,
            "depth": 0.0,
            "available": False
        }

    imbalance = (buy_depth - sell_depth) / total
    spread_pct = (best_ask - best_bid) / mid * 100.0

    return {
        "score": 50.0,
        "depth": round(total, 2),
        "spread_pct": round(spread_pct, 4),
        "imbalance": round(imbalance, 4),
        "available": True
    }


async def get_candles(client, symbol, resolution, countback=220):
    global next_ohlc_time

    params = {
        "symbol": symbol,
        "resolution": str(resolution),
        "to": int(time.time()),
        "countback": countback
    }

    async with ohlc_lock:
        wait = max(
            0.0,
            next_ohlc_time - time.monotonic()
        )

        if wait > 0:
            await asyncio.sleep(wait)

        next_ohlc_time = time.monotonic() + OHLC_GAP

        try:
            response = await client.get(
                BASE + "/market/udf/history",
                params=params,
                timeout=25
            )
            response.raise_for_status()
            data = response.json()
        except (httpx.HTTPError, ValueError) as exc:
            return None, str(exc)[:180]

    if not isinstance(data, dict) or data.get("s") != "ok":
        return None, "داده کندل موجود نیست"

    required = ("c", "h", "l", "v")

    if not all(
        isinstance(data.get(k), list)
        for k in required
    ):
        return None, "ساختار کندل نامعتبر است"

    n = min(len(data[k]) for k in required)

    if n < 61:
        return None, f"تعداد کندل کافی نیست: {n}"

    rows = []

    for i in range(n):
        c = num(data["c"][i], float("nan"))
        h = num(data["h"][i], float("nan"))
        low = num(data["l"][i], float("nan"))
        v = num(data["v"][i], float("nan"))

        if (
            all(math.isfinite(x) for x in (c, h, low, v))
            and c > 0
            and h > 0
            and low > 0
            and h >= low
            and v >= 0
        ):
            rows.append((c, h, low, v))

    # حذف آخرین کندل که ممکن است هنوز در حال تشکیل باشد.
    if len(rows) < 61:
        return None, "برای حذف کندل جاری، کندل بسته‌شده کافی نیست"

    rows = rows[:-1]

    return {
        "c": [x[0] for x in rows],
        "h": [x[1] for x in rows],
        "l": [x[2] for x in rows],
        "v": [x[3] for x in rows]
    }, None


def timeframe_metrics(candles):
    c = candles["c"]
    h = candles["h"]
    lows = candles["l"]
    v = candles["v"]

    price = c[-1]

    e20 = ema(c, 20)
    e50 = ema(c, 50)
    e200 = ema(c, 200)

    if e20 is None or e50 is None or e200 is None:
        return None

    trend = 50.0
    trend += 18 if price > e20 else -12
    trend += 17 if e20 > e50 else -12
    trend += 15 if e50 > e200 else -12
    trend = clamp(trend, 0, 100)

    ret6 = (
        (price / c[-7] - 1) * 100
        if c[-7] > 0 else 0
    )

    ret24 = (
        (price / c[-25] - 1) * 100
        if len(c) >= 25 and c[-25] > 0
        else 0
    )

    previous_volumes = v[-21:-1]
    recent_vol = (
        sum(previous_volumes) / len(previous_volumes)
        if previous_volumes else 0.0
    )
    volume_ratio = v[-1] / recent_vol if recent_vol > 0 else 1.0

    ranges = []

    for i in range(max(1, len(c) - 14), len(c)):
        ranges.append(max(
            h[i] - lows[i],
            abs(h[i] - c[i - 1]),
            abs(lows[i] - c[i - 1])
        ))

    atr = (
        sum(ranges) / len(ranges)
        if ranges else price * 0.02
    )

    atr = max(atr, price * 0.001)
    atr_pct = atr / price * 100.0

    return {
        "price": price,
        "ema20": e20,
        "ema50": e50,
        "ema200": e200,
        "trend": trend,
        "rsi": rsi(c),
        "ret6": ret6,
        "ret24": ret24,
        "volume_ratio": volume_ratio,
        "atr": atr,
        "atr_pct": atr_pct,
        "highs": h,
        "lows": lows,
        "closes": c
    }


def analyse_multiday(
    symbol,
    stat,
    one_hour,
    four_hour,
    daily,
    book,
    liquidity_score,
    fundamental
):
    h1 = timeframe_metrics(one_hour)
    h4 = timeframe_metrics(four_hour)
    d1 = timeframe_metrics(daily)

    if not h1 or not h4 or not d1:
        return None

    price = h1["price"]

    if price <= 0 or h4["price"] <= 0 or d1["price"] <= 0:
        return None

    difference = abs(price / h4["price"] - 1) * 100

    if difference > 5:
        return None

    recent_highs = h4["highs"][-30:-1]
    recent_lows = h4["lows"][-30:-1]

    if not recent_highs or not recent_lows:
        return None

    resistance = max(recent_highs)
    support = min(recent_lows)

    if resistance <= support or support <= 0:
        return None

    support_distance = (price - support) / price * 100
    resistance_distance = (resistance - price) / price * 100

    structure = 50.0

    if price > h4["ema20"]:
        structure += 15
    if h4["ema20"] > h4["ema50"]:
        structure += 12
    if price > support:
        structure += 8
    if resistance_distance > 1:
        structure += 5

    if support_distance > 12:
        structure -= 12

    if resistance_distance < 1:
        structure -= 12

    structure = clamp(structure, 0, 100)

    momentum = 50 + clamp(h1["ret6"] * 3, -20, 20)

    if h1["ret6"] > 8:
        momentum -= 15

    if h1["rsi"] > 76:
        momentum -= 15
    elif 48 <= h1["rsi"] <= 68:
        momentum += 10
    elif h1["rsi"] < 35:
        momentum -= 10

    momentum = clamp(momentum, 0, 100)

    volume_score = clamp(
        45 + (h1["volume_ratio"] - 1) * 22,
        15,
        100
    )

    depth = num(book.get("depth"))
    spread_pct = num(book.get("spread_pct"), 100.0)
    depth_score = num(book.get("score"))

    interest_local = clamp(
        50
        + clamp((h1["volume_ratio"] - 1) * 15, -20, 25)
        + clamp(h1["ret24"] * 0.5, -15, 15)
        + clamp((liquidity_score - 50) * 0.15, -7, 7),
        0,
        100
    )

    external_interest = fundamental.get("interest_score")

    if external_interest is not None:
        interest = (
            interest_local * 0.65
            + clamp(num(external_interest), 0, 100) * 0.35
        )
    else:
        interest = interest_local

    atr_pct = h4["atr_pct"]
    volume_ratio = h1["volume_ratio"]

    # جریمه ریسک ناشی از اسپرد و حجم پایین
    spread_penalty = max(0.0, spread_pct - 0.15) * 30.0
    volume_penalty = max(0.0, 0.80 - volume_ratio) * 22.0

    risk_control = clamp(
        100
        - max(0, atr_pct - 2) * 8
        - max(0, 45 - liquidity_score) * 0.55
        - max(0, 45 - depth_score) * 0.65
        - spread_penalty
        - volume_penalty,
        0,
        100
    )

    daily_change = num(stat.get("dayChange"))

    daily_penalty = 0.0

    if daily_change < -12:
        daily_penalty = min(18, abs(daily_change + 12) * 1.5)

    score = (
        h4["trend"] * 0.28
        + d1["trend"] * 0.18
        + structure * 0.14
        + momentum * 0.09
        + volume_score * 0.09
        + liquidity_score * 0.05
        + depth_score * 0.05
        + interest * 0.05
        + risk_control * 0.07
        - daily_penalty
    )

    score = clamp(score, 0, 100)
    score_cap_reasons = []

    # Weak trend alignment is penalized before liquidity can dominate the rank.
    trend_penalty = (
        max(0.0, 50.0 - h4["trend"]) * 0.35
        + max(0.0, 50.0 - d1["trend"]) * 0.25
        + max(0.0, 40.0 - h1["trend"]) * 0.20
    )
    score = clamp(score - trend_penalty, 0, 100)

    if h4["trend"] < 40 and score > 42:
        score = 42
        score_cap_reasons.append("سقف امتیاز به‌علت روند نزولی قوی ۴ ساعته")
    elif h4["trend"] < 50 and score > 48:
        score = 48
        score_cap_reasons.append("سقف امتیاز به‌علت تأیید نشدن روند ۴ ساعته")

    if d1["trend"] < 40 and score > 44:
        score = 44
        score_cap_reasons.append("سقف امتیاز به‌علت روند نزولی روزانه")
    elif d1["trend"] < 50 and score > 50:
        score = 50
        score_cap_reasons.append("سقف امتیاز به‌علت تأیید نشدن روند روزانه")

    if h1["trend"] < 30 and score > 44:
        score = 44
        score_cap_reasons.append("سقف امتیاز به‌علت ضعف روند یک‌ساعته")

    if risk_control < 25 and score > 35:
        score = 35
        score_cap_reasons.append("سقف امتیاز به‌علت ریسک بسیار بالا")
    elif risk_control < 50 and score > 50:
        score = 50
        score_cap_reasons.append("سقف امتیاز به‌علت ریسک بالا")

    if spread_pct >= 1.0 and score > 40:
        score = 40
        score_cap_reasons.append("سقف امتیاز به‌علت اسپرد بسیار بالا")
    elif spread_pct >= 0.60 and score > 48:
        score = 48
        score_cap_reasons.append("سقف امتیاز به‌علت اسپرد بالا")
    elif spread_pct >= 0.40 and score > 58:
        score = 58
        score_cap_reasons.append("سقف امتیاز به‌علت اسپرد نسبتاً بالا")

    if volume_ratio < 0.20 and score > 45:
        score = 45
        score_cap_reasons.append("سقف امتیاز به‌علت حجم بسیار پایین")
    elif volume_ratio < 0.40 and score > 52:
        score = 52
        score_cap_reasons.append("سقف امتیاز به‌علت حجم پایین")
    elif volume_ratio < 0.60 and score > 60:
        score = 60
        score_cap_reasons.append("سقف امتیاز به‌علت حجم کمتر از حد مطلوب")

    atr = h4["atr"]

    entry_low = max(price - atr * 0.30, price * 0.5)
    entry_high = price + atr * 0.10

    stop = max(
        price * 0.01,
        entry_low - atr * 1.5
    )

    unit_risk = max(
        entry_high - stop,
        price * 0.001
    )

    target1 = entry_high + unit_risk * 1.5
    target2 = entry_high + unit_risk * 2.3

    risk_pct = unit_risk / price * 100
    expected_pct = (
        (target1 / entry_high - 1) * 100
    )

    reasons = [
        "درصد هدف، فاصله محاسباتی تا هدف اول است و پیش‌بینی/احتمال سود نیست"
    ]

    if h4["trend"] >= 65:
        reasons.append("روند چهار ساعته صعودی")

    if d1["trend"] >= 60:
        reasons.append("روند روزانه مثبت")

    if structure >= 65:
        reasons.append("ساختار تکنیکال مناسب")

    if h1["volume_ratio"] >= 1.5:
        reasons.append("افزایش حجم معاملات")

    if depth_score >= 65:
        reasons.append("عمق مناسب سفارشات")

    if liquidity_score >= 65:
        reasons.append("نقدشوندگی مناسب")

    if interest >= 65:
        reasons.append("توجه معاملاتی مناسب")

    if daily_penalty > 0:
        reasons.append("هشدار افت شدید روزانه")

    if h1["rsi"] > 76:
        reasons.append("هشدار بیش خرید")

    if spread_pct >= 0.40:
        reasons.append("هشدار اسپرد بالا")

    if volume_ratio < 0.60:
        reasons.append("هشدار حجم معاملات پایین")

    if fundamental.get("interest_score") is None:
        reasons.append(
            "توجه معاملاتی تخمینی است؛ داده مستقل کاربران موجود نیست"
        )

    reasons.extend(score_cap_reasons)

    if h4["trend"] < 55:
        reasons.append("هشدار: روند ۴ ساعته هنوز تأیید صعودی ندارد")
    if d1["trend"] < 55:
        reasons.append("هشدار: روند روزانه هنوز تأیید صعودی ندارد")
    if h1["trend"] < 40:
        reasons.append("هشدار: روند یک‌ساعته ضعیف است")
    if spread_pct >= 0.40:
        reasons.append("ورود به‌علت اسپرد بالا مناسب نیست")

    entry_ready = bool(
        h4["trend"] >= 60
        and d1["trend"] >= 55
        and h1["trend"] >= 40
        and 40 <= h1["rsi"] <= 72
        and volume_ratio >= 0.80
        and spread_pct < 0.40
        and risk_control >= 55
        and depth_score >= 35
    )

    if entry_ready:
        entry_status = "آماده بررسی ورود"
    elif h4["trend"] >= 50 and d1["trend"] >= 45:
        entry_status = "در انتظار تأیید روند"
    else:
        entry_status = "فعلاً نامناسب برای ورود"

    if not reasons:
        reasons.append("نشانه صعودی کافی مشاهده نشد")

    if entry_ready and score >= 78 and risk_control >= 70:
        confidence = "بالا"
    elif entry_ready and score >= 62 and risk_control >= 55:
        confidence = "متوسط"
    else:
        confidence = "پایین"

    return {
        "symbol": symbol,
        "price": round(price, 8),
        "score": round(score, 1),
        "attractiveness_score": round(score, 1),
        "entry_ready": entry_ready,
        "entry_status": entry_status,
        "expected_pct": round(expected_pct, 2),
        "target1_distance_pct": round(expected_pct, 2),
        "risk_pct": round(risk_pct, 2),
        "entry_low": round(entry_low, 8),
        "entry_high": round(entry_high, 8),
        "stop": round(stop, 8),
        "target1": round(target1, 8),
        "target2": round(target2, 8),
        "confidence": confidence,
        "reasons": reasons,
        "technical": round(
            (h1["trend"] + h4["trend"] + d1["trend"]) / 3,
            1
        ),
        "fundamental": (
            round(num(fundamental.get("score")), 1)
            if fundamental.get("score") is not None
            else None
        ),
        "liquidity": round(liquidity_score, 1),
        "depth_score": round(depth_score, 1),
        "orderbook_depth": round(depth, 2),
        "interest_score": round(interest, 1),
        "interest_source": (
            "coingecko_market_data"
            if fundamental.get("interest_score") is not None
            else "estimated_trading_activity"
        ),
        "rsi": round(h1["rsi"], 1),
        "change24": round(daily_change, 2),
        "change30m": None,
        "change6h": round(h1["ret6"], 2),
        "spread_pct": round(spread_pct, 4),
        "volume_ratio": round(h1["volume_ratio"], 2),
        "trend_1h": round(h1["trend"], 1),
        "trend_4h": round(h4["trend"], 1),
        "trend_1d": round(d1["trend"], 1),
        "structure_score": round(structure, 1),
        "risk_control": round(risk_control, 1),
        "daily_change": round(daily_change, 2)
    }


async def get_fundamentals(client):
    global fundamental_diagnostic

    result = {}
    ids = list(dict.fromkeys(COINS.values()))

    try:
        response = await client.get(
            CG + "/coins/markets",
            params={
                "vs_currency": "usd",
                "ids": ",".join(ids),
                "per_page": 250,
                "page": 1,
                "sparkline": "false"
            },
            timeout=20
        )
        status_code = response.status_code

        if status_code != 200:
            body = (response.text or "")[:240].replace("\n", " ")
            fundamental_diagnostic = {
                "status": "http_error",
                "http_status": status_code,
                "message": body or "پاسخ غیرموفق از CoinGecko",
                "coins_received": 0
            }
            return result

        data = response.json()
        if not isinstance(data, list):
            fundamental_diagnostic = {
                "status": "invalid_response",
                "http_status": status_code,
                "message": "ساختار پاسخ CoinGecko نامعتبر است",
                "coins_received": 0
            }
            return result

    except httpx.TimeoutException:
        fundamental_diagnostic = {
            "status": "timeout",
            "http_status": None,
            "message": "مهلت پاسخ CoinGecko تمام شد",
            "coins_received": 0
        }
        return result
    except (httpx.HTTPError, ValueError) as exc:
        fundamental_diagnostic = {
            "status": "request_error",
            "http_status": None,
            "message": str(exc)[:240],
            "coins_received": 0
        }
        return result

    by_id = {
        x.get("id"): x
        for x in data
        if isinstance(x, dict)
    }

    for ticker, coin_id in COINS.items():
        item = by_id.get(coin_id)
        if not item:
            continue

        change = num(item.get("price_change_percentage_24h"))
        cap = num(item.get("market_cap"))
        volume = num(item.get("total_volume"))

        score = clamp(
            50
            + change * 1.1
            + (math.log10(max(volume, 1)) - 7) * 3
            + (math.log10(max(cap, 1)) - 8) * 2,
            10,
            95
        )

        turnover = volume / cap * 100 if cap > 0 else 0
        interest = clamp(
            45
            + min(30, turnover * 8)
            + clamp(change * 0.45, -15, 15)
            + (
                5 if num(
                    item.get("market_cap_change_percentage_24h")
                ) > 0 else 0
            ),
            0,
            100
        )

        result[ticker] = {
            "score": score,
            "interest_score": interest
        }

    fundamental_diagnostic = {
        "status": "ok" if result else "no_matching_coins",
        "http_status": 200,
        "message": (
            None if result
            else "پاسخ دریافت شد اما نماد قابل تطبیق پیدا نشد"
        ),
        "coins_received": len(result)
    }
    return result


async def scan_once():
    started = int(time.time())
    failures = []

    async with httpx.AsyncClient(
        headers={"User-Agent": "NobitexRadar/4.1.4"},
        limits=httpx.Limits(
            max_connections=10,
            max_keepalive_connections=5
        )
    ) as client:

        response = await get_json(
            client,
            BASE + "/market/stats"
        )

        if not isinstance(response, dict):
            raise RuntimeError("دریافت آمار بازار ناموفق بود")

        if response.get("status") != "ok":
            raise RuntimeError("پاسخ آمار نوبیتکس معتبر نیست")

        stats = response.get("stats") or {}

        active = []

        for key, value in stats.items():
            parts = market_parts(key)

            if not parts:
                continue

            if not isinstance(value, dict):
                continue

            if value.get("isClosed", False):
                continue

            if parts[0] in STABLES:
                continue

            active.append((key, value))

        if not active:
            raise RuntimeError("بازار فعالی پیدا نشد")

        liquidity_items = [
            (key, market_parts(key)[1], value)
            for key, value in active
        ]

        liquidity_relative = percentile_score_map(
            liquidity_items,
            lambda x: x.get("volumeDst"),
            floor=20
        )
        liquidity_scores = {}
        for key, value in active:
            quote = market_parts(key)[1]
            relative = liquidity_relative.get(key, 0.0)
            absolute = absolute_liquidity_score(
                value.get("volumeDst"), quote
            )
            liquidity_scores[key] = round(
                clamp(relative * 0.55 + absolute * 0.45, 0, 100),
                1
            )

        books_data = await get_json(
            client,
            BASE + "/v3/orderbook/all"
        )

        if not isinstance(books_data, dict):
            books_data = {}
            failures.append({
                "market": "ORDERBOOK",
                "error": "دریافت عمق بازار ناموفق بود"
            })

        books = {}

        for key, value in active:
            symbol = api_symbol(key)
            raw = books_data.get(symbol) if symbol else None
            books[key] = parse_orderbook(raw)

        depth_items = []

        for key, value in active:
            parts = market_parts(key)
            book = books.get(key, {})

            if (
                parts
                and book.get("available")
                and num(book.get("depth")) > 0
            ):
                depth_items.append(
                    (key, parts[1], book)
                )

        depth_scores = percentile_score_map(
            depth_items,
            lambda x: x.get("depth"),
            floor=20
        )

        for key, book in books.items():
            if book.get("available"):
                quote = market_parts(key)[1]
                relative = depth_scores.get(key, 20.0)
                absolute = absolute_depth_score(book.get("depth"), quote)
                imbalance = num(book.get("imbalance"))

                book["relative_depth_score"] = round(relative, 1)
                book["absolute_depth_score"] = round(absolute, 1)
                book["score"] = round(
                    clamp(
                        relative * 0.55
                        + absolute * 0.45
                        + imbalance * 5,
                        0,
                        100
                    ),
                    1
                )
            else:
                book["score"] = 0.0
                book["relative_depth_score"] = 0.0
                book["absolute_depth_score"] = 0.0

        candidates = []

        for key, stat in active:
            liquidity = liquidity_scores.get(key, 0)
            depth_score = books.get(key, {}).get("score", 0)

            pre_score = (
                liquidity * 0.55
                + depth_score * 0.45
            )

            candidates.append(
                (pre_score, key, stat)
            )

        candidates.sort(
            key=lambda x: x[0],
            reverse=True
        )

        candidates = candidates[:MAX_CANDIDATES]

        fundamentals = await get_fundamentals(client)

        signals = []

        for _, key, stat in candidates:
            parts = market_parts(key)

            if not parts:
                continue

            symbol = api_symbol(key)

            display = (
                parts[0].upper()
                + "-"
                + (
                    "IRT"
                    if quote_group(parts[1]) == "rls"
                    else parts[1].upper()
                )
            )

            one_hour, err1 = await get_candles(
                client, symbol, "60", 220
            )

            if err1:
                failures.append({
                    "market": display + "-1H",
                    "error": err1
                })
                continue

            four_hour, err4 = await get_candles(
                client, symbol, "240", 220
            )

            if err4:
                failures.append({
                    "market": display + "-4H",
                    "error": err4
                })
                continue

            daily, errd = await get_candles(
                client, symbol, "D", 220
            )

            if errd:
                failures.append({
                    "market": display + "-1D",
                    "error": errd
                })
                continue

            # بازده واقعی ۳۰ دقیقه‌ای
            # خطای این درخواست، تحلیل اصلی را متوقف نمی‌کند.
            candles_30m, err30 = await get_candles(
                client, symbol, "30", 70
            )

            change30m = None

            if candles_30m and len(candles_30m["c"]) >= 2:
                previous_30m = candles_30m["c"][-2]
                latest_30m = candles_30m["c"][-1]

                if previous_30m > 0:
                    change30m = round(
                        (latest_30m / previous_30m - 1) * 100,
                        2
                    )
            elif err30:
                failures.append({
                    "market": display + "-30M",
                    "error": err30
                })

            result = analyse_multiday(
                display,
                stat,
                one_hour,
                four_hour,
                daily,
                books.get(key, {}),
                liquidity_scores.get(key, 0),
                fundamentals.get(parts[0], {})
            )

            if result:
                result["change30m"] = change30m
                signals.append(result)

        signals.sort(
            key=lambda x: x["score"],
            reverse=True
        )

        # هر دارایی فقط یک‌بار نمایش داده شود؛ بهترین بازار معاملاتی حفظ می‌شود.
        best_by_base = {}
        for item in signals:
            base = str(item.get("symbol", "")).split("-", 1)[0].upper()
            if not base:
                continue
            current = best_by_base.get(base)
            if current is None or num(item.get("score")) > num(current.get("score")):
                best_by_base[base] = item
        signals = sorted(
            best_by_base.values(),
            key=lambda x: x["score"],
            reverse=True
        )

        con = db()

        try:
            con.execute(
                "DELETE FROM scans WHERE ts<?",
                (started - 7 * 86400,)
            )

            for item in signals:
                base, quote = item["symbol"].split("-", 1)

                con.execute("""
                INSERT INTO scans(
                    ts,symbol,base,quote,price,score,
                    expected_pct,risk_pct,entry_low,entry_high,
                    stop,target1,target2,confidence,reasons,
                    technical,fundamental,liquidity,depth_score,
                    orderbook_depth,interest_score,rsi,change24,
                    change30m,change6h,spread_pct,volume_ratio,
                    trend_1h,trend_4h,trend_1d,structure_score,
                    risk_control,daily_change
                )
                VALUES(
                    ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?
                )
                """, (
                    started,
                    item["symbol"],
                    base,
                    quote,
                    item["price"],
                    item["score"],
                    item["expected_pct"],
                    item["risk_pct"],
                    item["entry_low"],
                    item["entry_high"],
                    item["stop"],
                    item["target1"],
                    item["target2"],
                    item["confidence"],
                    json.dumps(
                        item["reasons"],
                        ensure_ascii=False
                    ),
                    item["technical"],
                    item["fundamental"],
                    item["liquidity"],
                    item["depth_score"],
                    item["orderbook_depth"],
                    item["interest_score"],
                    item["rsi"],
                    item["change24"],
                    item["change30m"],
                    item["change6h"],
                    item["spread_pct"],
                    item["volume_ratio"],
                    item["trend_1h"],
                    item["trend_4h"],
                    item["trend_1d"],
                    item["structure_score"],
                    item["risk_control"],
                    item["daily_change"]
                ))

            con.commit()

        finally:
            con.close()

        return {
            "timestamp": started,
            "markets_seen": len(active),
            "candidates": len(candidates),
            "analysed": len(signals),
            "failed": len(failures),
            "failure_samples": failures[:15],
            "signals": signals[:10]
        }


state = {
    "last_scan": None,
    "last_error": None,
    "running": False,
    "markets_seen": 0,
    "candidates": 0,
    "analysed": 0,
    "failed": 0,
    "failure_samples": [],
    "fundamental_status": dict(fundamental_diagnostic)
}

scan_lock = asyncio.Lock()


async def run_and_update_state():
    state["running"] = True

    try:
        result = await scan_once()

        state.update({
            "last_scan": result["timestamp"],
            "last_error": None,
            "markets_seen": result["markets_seen"],
            "candidates": result["candidates"],
            "analysed": result["analysed"],
            "failed": result["failed"],
            "failure_samples": result["failure_samples"],
            "fundamental_status": dict(fundamental_diagnostic)
        })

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


app = FastAPI(
    title="Nobitex Radar Pro",
    version=VERSION,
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
    return {
        "ok": True,
        "version": VERSION
    }


@app.get("/api/status")
async def status():
    return {
        **state,
        "interval_seconds": SCAN_INTERVAL,
        "database": DB_PATH,
        "max_candidates": MAX_CANDIDATES
    }


@app.post("/api/scan")
async def manual_scan():
    if scan_lock.locked():
        raise HTTPException(
            409,
            "اسکن در حال اجراست"
        )

    await scan_lock.acquire()

    try:
        return await run_and_update_state()

    except Exception as exc:
        raise HTTPException(
            502,
            str(exc)
        )

    finally:
        scan_lock.release()


@app.get("/api/signals")
async def signals(
    min_score: float = 0,
    quote: Optional[str] = None,
    limit: int = 20
):
    con = db()

    try:
        row = con.execute(
            "SELECT MAX(ts) FROM scans"
        ).fetchone()

        ts = row[0]

        if not ts:
            return {
                "timestamp": None,
                "signals": []
            }

        query = """
        SELECT
            symbol,base,quote,price,score,
            expected_pct,risk_pct,entry_low,entry_high,
            stop,target1,target2,confidence,reasons,
            technical,fundamental,liquidity,depth_score,
            orderbook_depth,interest_score,rsi,change24,
            change30m,change6h,spread_pct,volume_ratio,
            trend_1h,trend_4h,trend_1d,structure_score,
            risk_control,daily_change
        FROM scans
        WHERE ts=? AND score>=?
        """

        args = [ts, min_score]

        if quote:
            query += " AND UPPER(quote)=UPPER(?)"
            args.append(quote)

        count_query = """
        SELECT COUNT(*) FROM scans
        WHERE ts=? AND score>=?
        """
        count_args = [ts, min_score]

        if quote:
            count_query += " AND UPPER(quote)=UPPER(?)"
            count_args.append(quote)

        total_available = con.execute(
            count_query,
            count_args
        ).fetchone()[0]

        # حداکثر ۲۰ نامزد هر اسکن؛ مقدار پیش‌فرض همه تحلیل‌های موجود را نشان می‌دهد.
        safe_limit = max(1, min(MAX_CANDIDATES, int(limit)))
        query += " ORDER BY score DESC LIMIT ?"
        args.append(safe_limit)

        rows = con.execute(
            query,
            args
        ).fetchall()

    finally:
        con.close()

    keys = [
        "symbol", "base", "quote", "price", "score",
        "expected_pct", "risk_pct", "entry_low", "entry_high",
        "stop", "target1", "target2", "confidence", "reasons",
        "technical", "fundamental", "liquidity", "depth_score",
        "orderbook_depth", "interest_score", "rsi", "change24",
        "change30m", "change6h", "spread_pct", "volume_ratio",
        "trend_1h", "trend_4h", "trend_1d", "structure_score",
        "risk_control", "daily_change"
    ]

    output = []

    for row in rows:
        item = dict(zip(keys, row))

        try:
            item["reasons"] = json.loads(
                item["reasons"] or "[]"
            )
        except (TypeError, ValueError):
            item["reasons"] = []

        item["interest_source"] = (
            "coingecko_market_data"
            if item.get("fundamental") is not None
            else "estimated_trading_activity"
        )
        h1_trend = num(item.get("trend_1h"))
        h4_trend = num(item.get("trend_4h"))
        d1_trend = num(item.get("trend_1d"))
        item["attractiveness_score"] = item.get("score")
        item["target1_distance_pct"] = item.get("expected_pct")
        # تأیید ورود محافظه‌کارانه‌تر؛ امتیاز بالا به‌تنهایی کافی نیست.
        item["entry_ready"] = bool(
            h4_trend >= 65
            and d1_trend >= 60
            and h1_trend >= 50
            and 45 <= num(item.get("rsi")) <= 68
            and num(item.get("volume_ratio")) >= 1.15
            and num(item.get("spread_pct"), 100.0) < 0.25
            and num(item.get("risk_control")) >= 65
            and num(item.get("depth_score")) >= 45
            and num(item.get("change24")) >= -1.0
        )
        if item["entry_ready"]:
            item["entry_status"] = "آماده بررسی ورود"
        elif h4_trend >= 50 and d1_trend >= 45:
            item["entry_status"] = "در انتظار تأیید روند"
        else:
            item["entry_status"] = "فعلاً نامناسب برای ورود"

        output.append(item)

    ready_count = sum(1 for item in output if item.get("entry_ready"))
    return {
        "timestamp": ts,
        "total_available": total_available,
        "returned": len(output),
        "limit": safe_limit,
        "entry_ready_count": ready_count,
        "entry_not_ready_count": len(output) - ready_count,
        "signals": output
    }


@app.get("/api/history/{symbol}")
async def history(symbol: str):
    con = db()

    try:
        rows = con.execute("""
        SELECT ts,price,score,expected_pct,risk_pct
        FROM scans
        WHERE symbol=?
        ORDER BY ts DESC
        LIMIT 100
        """, (symbol.upper(),)).fetchall()

    finally:
        con.close()

    return {
        "symbol": symbol.upper(),
        "history": [
            {
                "timestamp": row[0],
                "price": row[1],
                "score": row[2],
                "expected_pct": row[3],
                "risk_pct": row[4]
            }
            for row in rows
        ]
    }
