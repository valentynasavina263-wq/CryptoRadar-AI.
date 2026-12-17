
import os
import json
import time
import sqlite3
import logging
import asyncio
import threading
import xml.etree.ElementTree as ET

from datetime import datetime, timezone, timedelta
from email.utils import parsedate_to_datetime

import requests

from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    ApplicationBuilder,
    CommandHandler,
    CallbackQueryHandler,
    ContextTypes,
)

# ============================================================
# SETTINGS
# ============================================================

TOKEN = os.environ.get("BOT_TOKEN", "").strip()
PORT = int(os.environ.get("PORT", "10000"))
BASE_URL = os.environ.get("RENDER_EXTERNAL_URL", "").rstrip("/")
DB_PATH = os.environ.get("DB_PATH", "cryptoradar.db")
CG_API_KEY = os.environ.get("COINGECKO_API_KEY", "").strip()

UPDATE_INTERVAL = 15 * 60
CG_CACHE_SECONDS = 300
CG_MIN_INTERVAL = 4.5
REQUEST_TIMEOUT = 12

HORIZONS = {
    "1 час": 3600,
    "4 часа": 4 * 3600,
    "24 часа": 24 * 3600,
}

COINS = {
    "Bitcoin (BTC)": ("BTCUSDT", "bitcoin", "btc-bitcoin"),
    "Ethereum (ETH)": ("ETHUSDT", "ethereum", "eth-ethereum"),
    "BNB": ("BNBUSDT", "binancecoin", "bnb-binance-coin"),
    "Solana (SOL)": ("SOLUSDT", "solana", "sol-solana"),
    "XRP": ("XRPUSDT", "ripple", "xrp-xrp"),
    "Dogecoin (DOGE)": ("DOGEUSDT", "dogecoin", "doge-dogecoin"),
    "Cardano (ADA)": ("ADAUSDT", "cardano", "ada-cardano"),
    "TRON (TRX)": ("TRXUSDT", "tron", "trx-tron"),
    "Avalanche (AVAX)": ("AVAXUSDT", "avalanche-2", "avax-avalanche"),
    "Toncoin (TON)": ("TONUSDT", "the-open-network", "ton-toncoin"),
}

RSS_FEEDS = [
    ("CoinDesk", "https://www.coindesk.com/arc/outboundfeeds/rss/"),
    ("Cointelegraph", "https://cointelegraph.com/rss"),
    ("BBC Business", "https://feeds.bbci.co.uk/news/business/rss.xml"),
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("CryptoRadarAI")

HTTP = requests.Session()
HTTP.headers.update({"User-Agent": "CryptoRadarAI/5.0"})

_cache = {}
_cache_lock = threading.Lock()
_cg_lock = threading.Lock()
_last_cg_request = 0.0


# ============================================================
# HTTP, CACHE AND API HELPERS
# ============================================================

def get_json(url, params=None, headers=None):
    try:
        response = HTTP.get(
            url,
            params=params,
            headers=headers,
            timeout=REQUEST_TIMEOUT,
        )
        response.raise_for_status()
        return response.json()
    except Exception as exc:
        log.warning("API unavailable %s: %s", url, exc)
        return None


def cached_get(key, loader, ttl=CG_CACHE_SECONDS):
    now = time.time()

    with _cache_lock:
        item = _cache.get(key)
        if item and now - item[0] < ttl:
            return item[1]

    value = loader()

    with _cache_lock:
        # Cache failures briefly too, to avoid repeatedly hitting blocked APIs.
        _cache[key] = (
            time.time(),
            value,
        )

    return value


def coingecko_get(url, params=None):
    global _last_cg_request

    with _cg_lock:
        elapsed = time.time() - _last_cg_request
        if elapsed < CG_MIN_INTERVAL:
            time.sleep(CG_MIN_INTERVAL - elapsed)

        _last_cg_request = time.time()

        headers = {}
        if CG_API_KEY:
            headers["x-cg-demo-api-key"] = CG_API_KEY

        return get_json(url, params or {}, headers)


def safe_float(value):
    try:
        number = float(value)
        if number != number or number in (float("inf"), float("-inf")):
            return None
        return number
    except (TypeError, ValueError):
        return None


# ============================================================
# DATABASE
# ============================================================

def connect_db():
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA busy_timeout=30000")
    con.execute("PRAGMA journal_mode=WAL")
    return con


def init_db():
    with connect_db() as con:
        con.execute("""
            CREATE TABLE IF NOT EXISTS forecasts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                coin TEXT NOT NULL,
                horizon TEXT NOT NULL,
                created REAL NOT NULL,
                target_time REAL NOT NULL,
                price REAL NOT NULL,
                probabilities TEXT NOT NULL,
                score REAL NOT NULL,
                features TEXT NOT NULL,
                checked INTEGER DEFAULT 0,
                actual_price REAL,
                actual_change REAL,
                actual_direction TEXT,
                predicted_direction TEXT,
                correct INTEGER
            )
        """)

        con.execute("""
            CREATE TABLE IF NOT EXISTS weights (
                feature TEXT PRIMARY KEY,
                value REAL NOT NULL
            )
        """)

        con.execute("""
            CREATE TABLE IF NOT EXISTS snapshots (
                coin TEXT PRIMARY KEY,
                updated REAL NOT NULL,
                data TEXT NOT NULL
            )
        """)

        for feature in (
            "technical",
            "volume",
            "derivatives",
            "news",
            "sentiment",
        ):
            con.execute(
                "INSERT OR IGNORE INTO weights(feature,value) VALUES (?,?)",
                (feature, 1.0),
            )


def read_weights():
    with connect_db() as con:
        rows = con.execute(
            "SELECT feature,value FROM weights"
        ).fetchall()

    return {
        row["feature"]: float(row["value"])
        for row in rows
    }


def save_forecast(coin, horizon, price, probabilities, score, features):
    now = time.time()

    with connect_db() as con:
        con.execute("""
            INSERT INTO forecasts (
                coin, horizon, created, target_time,
                price, probabilities, score, features
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            coin,
            horizon,
            now,
            now + HORIZONS[horizon],
            price,
            json.dumps(probabilities),
            score,
            json.dumps(features),
        ))


# ============================================================
# CURRENT PRICE SOURCES
# ============================================================

def coingecko_data(coin_id):
    def load():
        data = coingecko_get(
            "https://api.coingecko.com/api/v3/coins/markets",
            {
                "vs_currency": "usd",
                "ids": coin_id,
                "price_change_percentage": "24h",
            },
        )

        try:
            item = data[0]
            price = safe_float(item.get("current_price"))

            if not price or price <= 0:
                return None

            return {
                "price": price,
                "change24": safe_float(
                    item.get("price_change_percentage_24h")
                ),
                "market_cap": safe_float(item.get("market_cap")),
                "volume24": safe_float(item.get("total_volume")),
            }
        except (TypeError, KeyError, IndexError):
            return None

    return cached_get("market:" + coin_id, load, 180)


def binance_price(symbol):
    data = get_json(
        "https://api.binance.com/api/v3/ticker/price",
        {"symbol": symbol},
    )

    if not isinstance(data, dict):
        return None

    price = safe_float(data.get("price"))
    return price if price and price > 0 else None


def bybit_data(symbol):
    ticker = get_json(
        "https://api.bybit.com/v5/market/tickers",
        {"category": "linear", "symbol": symbol},
    )

    oi = get_json(
        "https://api.bybit.com/v5/market/open-interest",
        {
            "category": "linear",
            "symbol": symbol,
            "intervalTime": "1h",
            "limit": 2,
        },
    )

    try:
        if not isinstance(ticker, dict):
            return {}

        items = ticker.get("result", {}).get("list", [])
        if not items:
            return {}

        item = items[0]
        oi_rows = (
            oi.get("result", {}).get("list", [])
            if isinstance(oi, dict) else []
        )

        return {
            "price": safe_float(item.get("lastPrice")),
            "funding": safe_float(item.get("fundingRate")),
            "open_interest": (
                safe_float(oi_rows[0].get("openInterest"))
                if oi_rows else None
            ),
        }
    except (KeyError, TypeError, IndexError):
        return {}


def coinpaprika_price(coinpaprika_id):
    data = get_json(
        f"https://api.coinpaprika.com/v1/tickers/{coinpaprika_id}"
    )

    try:
        price = safe_float(data["quotes"]["USD"]["price"])
        change = safe_float(
            data["quotes"]["USD"].get("percent_change_24h")
        )

        if not price or price <= 0:
            return None

        return {
            "price": price,
            "change24": change,
            "market_cap": safe_float(
                data["quotes"]["USD"].get("market_cap")
            ),
            "volume24": safe_float(
                data["quotes"]["USD"].get("volume_24h")
            ),
        }
    except (TypeError, KeyError):
        return None


def get_current_price(coin_name, market=None, bybit=None):
    if market and market.get("price"):
        return market["price"], "CoinGecko"

    symbol, coin_id, paprika_id = COINS[coin_name]

    price = binance_price(symbol)
    if price:
        return price, "Binance"

    if bybit is None:
        bybit = bybit_data(symbol)

    price = safe_float(bybit.get("price"))
    if price:
        return price, "Bybit"

    paprika = coinpaprika_price(paprika_id)
    if paprika:
        return paprika["price"], "CoinPaprika"

    return None, None


# ============================================================
# HISTORICAL MARKET DATA
# ============================================================

def normalize_candles(rows):
    result = []

    for row in rows or []:
        try:
            candle = {
                "open": safe_float(row["open"]),
                "high": safe_float(row["high"]),
                "low": safe_float(row["low"]),
                "close": safe_float(row["close"]),
                "volume": safe_float(row.get("volume")) or 0.0,
            }

            if candle["close"] and candle["close"] > 0:
                result.append(candle)

        except (TypeError, KeyError):
            continue

    return result


def binance_candles(symbol, interval="1h", limit=100):
    data = get_json(
        "https://api.binance.com/api/v3/klines",
        {
            "symbol": symbol,
            "interval": interval,
            "limit": limit,
        },
    )

    if not isinstance(data, list):
        return []

    rows = []

    for item in data:
        try:
            rows.append({
                "open": float(item[1]),
                "high": float(item[2]),
                "low": float(item[3]),
                "close": float(item[4]),
                "volume": float(item[5]),
            })
        except (TypeError, ValueError, IndexError):
            continue

    return normalize_candles(rows)


def bybit_candles(symbol, interval="60", limit=100):
    data = get_json(
        "https://api.bybit.com/v5/market/kline",
        {
            "category": "linear",
            "symbol": symbol,
            "interval": interval,
            "limit": limit,
        },
    )

    try:
        rows = data["result"]["list"] if data else []
    except (TypeError, KeyError):
        return []

    # Bybit returns newest candles first.
    rows = list(reversed(rows))
    result = []

    for item in rows:
        try:
            result.append({
                "open": float(item[1]),
                "high": float(item[2]),
                "low": float(item[3]),
                "close": float(item[4]),
                "volume": float(item[5]),
            })
        except (TypeError, ValueError, IndexError):
            continue

    return normalize_candles(result)


def make_candles(prices, interval_seconds):
    buckets = {}

    for point in prices or []:
        try:
            timestamp = int(point[0] / 1000)
            price = float(point[1])

            if price <= 0:
                continue

            bucket = timestamp // interval_seconds * interval_seconds

            if bucket not in buckets:
                buckets[bucket] = {
                    "open": price,
                    "high": price,
                    "low": price,
                    "close": price,
                    "volume": 0.0,
                }
            else:
                candle = buckets[bucket]
                candle["high"] = max(candle["high"], price)
                candle["low"] = min(candle["low"], price)
                candle["close"] = price

        except (TypeError, ValueError, IndexError):
            continue

    return [
        buckets[key]
        for key in sorted(buckets)
    ]


def coingecko_candles(coin_id):
    def load():
        data = coingecko_get(
            f"https://api.coingecko.com/api/v3/coins/{coin_id}/market_chart",
            {
                "vs_currency": "usd",
                "days": 7,
            },
        )

        if not isinstance(data, dict):
            return None

        prices = data.get("prices", [])

        if len(prices) < 25:
            return None

        hourly = make_candles(prices, 3600)
        four_hour = make_candles(prices, 14400)

        if len(hourly) < 25:
            return None

        return {
            "hourly": hourly,
            "four_hour": four_hour,
        }

    return cached_get("chart:" + coin_id, load, 600)


def aggregate_four_hour(hourly):
    result = []

    for i in range(0, len(hourly) - 3, 4):
        group = hourly[i:i + 4]

        if len(group) != 4:
            continue

        result.append({
            "open": group[0]["open"],
            "high": max(x["high"] for x in group),
            "low": min(x["low"] for x in group),
            "close": group[-1]["close"],
            "volume": sum(x["volume"] for x in group),
        })

    return result


def get_market_candles(symbol, coin_id):
    # First try Binance.
    hourly = binance_candles(symbol, "1h", 100)
    four_hour = binance_candles(symbol, "4h", 60)

    if len(hourly) >= 25:
        if len(four_hour) < 10:
            four_hour = aggregate_four_hour(hourly)

        return hourly, four_hour, "Binance"

    # Binance may block requests from hosting providers.
    # Try Bybit instead.
    hourly = bybit_candles(symbol, "60", 100)
    four_hour = bybit_candles(symbol, "240", 60)

    if len(hourly) >= 25:
        if len(four_hour) < 10:
            four_hour = aggregate_four_hour(hourly)

        return hourly, four_hour, "Bybit"

    # CoinGecko is the next fallback.
    chart = coingecko_candles(coin_id)

    if chart:
        return (
            chart["hourly"],
            chart["four_hour"],
            "CoinGecko (исторические цены)",
        )

    return [], [], "нет данных"


# ============================================================
# DERIVATIVES
# ============================================================

def futures_data(symbol):
    oi = get_json(
        "https://fapi.binance.com/fapi/v1/openInterest",
        {"symbol": symbol},
    )

    premium = get_json(
        "https://fapi.binance.com/fapi/v1/premiumIndex",
        {"symbol": symbol},
    )

    ratio = get_json(
        "https://fapi.binance.com/futures/data/globalLongShortAccountRatio",
        {"symbol": symbol, "period": "1h", "limit": 2},
    )

    taker = get_json(
        "https://fapi.binance.com/futures/data/takerlongshortRatio",
        {"symbol": symbol, "period": "1h", "limit": 2},
    )

    funding = safe_float(
        premium.get("lastFundingRate")
    ) if isinstance(premium, dict) else None

    open_interest = safe_float(
        oi.get("openInterest")
    ) if isinstance(oi, dict) else None

    long_short = None
    if isinstance(ratio, list) and ratio:
        long_short = safe_float(ratio[-1].get("longShortRatio"))

    taker_ratio = None
    if isinstance(taker, list) and taker:
        taker_ratio = safe_float(taker[-1].get("buySellRatio"))

    return {
        "funding": funding,
        "open_interest": open_interest,
        "long_short": long_short,
        "taker_ratio": taker_ratio,
    }


# ============================================================
# MARKET SENTIMENT
# ============================================================

def fear_greed():
    data = get_json(
        "https://api.alternative.me/fng/",
        {"limit": 1},
    )

    try:
        item = data["data"][0]
        return {
            "value": int(item["value"]),
            "label": item["value_classification"],
        }
    except (TypeError, KeyError, IndexError, ValueError):
        return {}


# ============================================================
# NEWS
# ============================================================

POSITIVE_WORDS = (
    "approval", "approved", "adoption", "inflow", "bullish",
    "growth", "record high", "surge", "partnership",
    "одобр", "принят", "рост", "приток", "позитив",
)

NEGATIVE_WORDS = (
    "hack", "ban", "lawsuit", "outflow", "crash",
    "bearish", "sell-off", "decline", "inflation",
    "war", "exploit", "взлом", "запрет", "паден",
    "отток", "войн", "санкц", "иск",
)


def collect_news():
    items = []
    cutoff = datetime.now(timezone.utc) - timedelta(hours=24)

    for source, url in RSS_FEEDS:
        try:
            response = HTTP.get(url, timeout=10)
            response.raise_for_status()
            root = ET.fromstring(response.content)

            for item in root.findall(".//item"):
                title = (item.findtext("title") or "").strip()
                link = (item.findtext("link") or "").strip()
                pub = item.findtext("pubDate") or ""

                if not title:
                    continue

                try:
                    published = parsedate_to_datetime(pub)

                    if published.tzinfo is None:
                        published = published.replace(
                            tzinfo=timezone.utc
                        )

                    if published < cutoff:
                        continue

                except Exception:
                    continue

                items.append({
                    "title": title,
                    "link": link,
                    "source": source,
                })

        except Exception as exc:
            log.warning("RSS unavailable (%s): %s", source, exc)

    unique = {}

    for item in items:
        unique[item["title"].lower()] = item

    return list(unique.values())[:80]


def score_news(news, coin_name):
    coin_terms = {
        "Bitcoin (BTC)": ("bitcoin", "btc"),
        "Ethereum (ETH)": ("ethereum", "ether", "eth"),
        "BNB": ("bnb", "binance"),
        "Solana (SOL)": ("solana", "sol"),
        "XRP": ("xrp", "ripple"),
        "Dogecoin (DOGE)": ("dogecoin", "doge"),
        "Cardano (ADA)": ("cardano", "ada"),
        "TRON (TRX)": ("tron", "trx"),
        "Avalanche (AVAX)": ("avalanche", "avax"),
        "Toncoin (TON)": ("toncoin", "ton network"),
    }

    terms = coin_terms.get(coin_name, ())
    relevant = []
    score = 0

    for item in news:
        title = item["title"].lower()

        is_relevant = (
            any(term in title for term in terms)
            or any(word in title for word in (
                "crypto",
                "cryptocurrency",
                "bitcoin",
                "federal reserve",
                "fed rate",
                "inflation",
            ))
        )

        if not is_relevant:
            continue

        positive = sum(
            1 for word in POSITIVE_WORDS if word in title
        )
        negative = sum(
            1 for word in NEGATIVE_WORDS if word in title
        )

        score += positive - negative
        relevant.append(item)

    return max(-1.0, min(1.0, score / 5.0)), relevant[:6]


# ============================================================
# TECHNICAL ANALYSIS
# ============================================================

def sma(values, period):
    if len(values) < period:
        return None

    return sum(values[-period:]) / period


def rsi(values, period=14):
    if len(values) <= period:
        return None

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    recent = changes[-period:]
    gains = [max(x, 0) for x in recent]
    losses = [abs(min(x, 0)) for x in recent]

    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period

    if avg_loss == 0:
        return 100.0

    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))


def technical_features(hourly, four_hour):
    closes = [x["close"] for x in hourly]
    volumes = [x["volume"] for x in hourly]

    if len(closes) < 25:
        return {
            "score": 0.0,
            "rsi": None,
            "sma20": None,
            "sma50": None,
            "trend4h": 0.0,
            "volume_signal": 0.0,
        }

    current = closes[-1]
    ma20 = sma(closes, 20)
    ma50 = sma(closes, 50)
    current_rsi = rsi(closes)

    score = 0.0

    if ma20 is not None:
        score += 0.35 if current > ma20 else -0.35

    if ma50 is not None and ma20 is not None:
        score += 0.35 if ma20 > ma50 else -0.35

    if current_rsi is not None:
        if current_rsi < 30:
            score += 0.15
        elif current_rsi > 70:
            score -= 0.15
        elif current_rsi > 55:
            score += 0.10
        elif current_rsi < 45:
            score -= 0.10

    trend4h = 0.0
    four_closes = [x["close"] for x in four_hour]

    if len(four_closes) >= 4 and four_closes[-4] > 0:
        change4 = four_closes[-1] / four_closes[-4] - 1
        trend4h = max(-1.0, min(1.0, change4 * 18))

    volume_signal = 0.0

    # CoinGecko historical price points do not contain real candle volume.
    # Volume signal is only meaningful when exchange candle volumes exist.
    if len(volumes) >= 21 and any(v > 0 for v in volumes[-21:]):
        avg_vol = sum(volumes[-21:-1]) / 20

        if avg_vol > 0 and volumes[-1] > avg_vol * 1.25:
            move = (
                closes[-1] / closes[-2] - 1
                if closes[-2] else 0
            )
            volume_signal = max(-1.0, min(1.0, move * 30))

    return {
        "score": max(-1.0, min(1.0, score)),
        "rsi": round(current_rsi, 1) if current_rsi is not None else None,
        "sma20": ma20,
        "sma50": ma50,
        "trend4h": trend4h,
        "volume_signal": volume_signal,
    }


# ============================================================
# SIGNAL COMBINATION AND FORECASTS
# ============================================================

def build_features(technical, futures, bybit, news_score, market, fg):
    deriv = 0.0

    funding_values = [
        x for x in (
            futures.get("funding"),
            bybit.get("funding"),
        )
        if x is not None
    ]

    if funding_values:
        avg_funding = sum(funding_values) / len(funding_values)
        deriv -= max(-1.0, min(1.0, avg_funding * 1200))

    taker = futures.get("taker_ratio")

    if taker is not None:
        deriv += max(-0.5, min(0.5, (taker - 1.0) * 0.5))

    deriv = max(-1.0, min(1.0, deriv))

    sentiment = 0.0

    if fg.get("value") is not None:
        sentiment = (50 - fg["value"]) / 50 * 0.35

    change = market.get("change24")

    if change is not None:
        sentiment += max(-0.35, min(0.35, float(change) / 20))

    sentiment = max(-1.0, min(1.0, sentiment))

    return {
        "technical": technical["score"],
        "volume": technical["volume_signal"],
        "derivatives": deriv,
        "news": news_score,
        "sentiment": sentiment,
    }


def forecast_probabilities(features, horizon):
    weights = read_weights()

    total_weight = sum(
        max(0.2, min(2.0, weights.get(key, 1.0)))
        for key in features
    )

    score = sum(
        features[key] * max(
            0.2,
            min(2.0, weights.get(key, 1.0)),
        )
        for key in features
    ) / max(total_weight, 0.001)

    horizon_factor = {
        "1 час": 0.75,
        "4 часа": 0.90,
        "24 часа": 1.0,
    }[horizon]

    score = max(-1.0, min(1.0, score * horizon_factor))

    up = 35 + score * 25
    down = 35 - score * 25
    sideways = 30.0

    total = up + down + sideways

    probabilities = {
        "up": round(up / total * 100),
        "down": round(down / total * 100),
        "sideways": round(sideways / total * 100),
    }

    probabilities["sideways"] += (
        100 - sum(probabilities.values())
    )

    return probabilities, round(score, 3)


# ============================================================
# FORECAST HISTORY AND SELF-LEARNING
# ============================================================

def update_weights(features, actual):
    direction = (
        1 if actual == "up"
        else -1 if actual == "down"
        else 0
    )

    if direction == 0:
        return

    with connect_db() as con:
        for feature, value in features.items():
            old = con.execute(
                "SELECT value FROM weights WHERE feature=?",
                (feature,),
            ).fetchone()

            weight = float(old["value"]) if old else 1.0
            alignment = max(
                -1.0,
                min(1.0, float(value) * direction),
            )

            new_weight = max(
                0.5,
                min(1.5, weight + 0.015 * alignment),
            )

            con.execute("""
                INSERT OR REPLACE INTO weights(feature,value)
                VALUES (?,?)
            """, (feature, new_weight))


def check_old_forecasts():
    now = time.time()

    with connect_db() as con:
        rows = con.execute("""
            SELECT * FROM forecasts
            WHERE checked=0 AND target_time <= ?
            ORDER BY target_time ASC
            LIMIT 100
        """, (now,)).fetchall()

    for row in rows:
        try:
            coin = row["coin"]

            if coin not in COINS:
                continue

            symbol, coin_id, paprika_id = COINS[coin]

            market = coingecko_data(coin_id)
            bybit = bybit_data(symbol)
            price_now, source = get_current_price(
                coin,
                market,
                bybit,
            )

            if not price_now or not row["price"]:
                log.warning(
                    "Forecast %s not checked: price unavailable",
                    row["id"],
                )
                continue

            change = (
                price_now / row["price"] - 1
            ) * 100

            if change > 0.35:
                actual = "up"
            elif change < -0.35:
                actual = "down"
            else:
                actual = "sideways"

            probabilities = json.loads(row["probabilities"])
            predicted = max(probabilities, key=probabilities.get)
            correct = int(predicted == actual)

            with connect_db() as con:
                con.execute("""
                    UPDATE forecasts SET
                        checked=1,
                        actual_price=?,
                        actual_change=?,
                        actual_direction=?,
                        predicted_direction=?,
                        correct=?
                    WHERE id=? AND checked=0
                """, (
                    price_now,
                    change,
                    actual,
                    predicted,
                    correct,
                    row["id"],
                ))

            update_weights(
                json.loads(row["features"]),
                actual,
            )

            log.info(
                "Forecast %s verified: %s, correct=%s",
                row["id"],
                actual,
                correct,
            )

        except Exception:
            log.exception(
                "Forecast verification failed: %s",
                row["id"],
            )


def performance_report(coin=None, horizon=None):
    clauses = ["checked=1"]
    args = []

    if coin:
        clauses.append("coin=?")
        args.append(coin)

    if horizon:
        clauses.append("horizon=?")
        args.append(horizon)

    where = " AND ".join(clauses)

    with connect_db() as con:
        rows = con.execute(
            f"""
            SELECT correct, actual_change
            FROM forecasts
            WHERE {where}
            """,
            args,
        ).fetchall()

    if not rows:
        return None

    correct = sum(int(row["correct"] or 0) for row in rows)

    return {
        "count": len(rows),
        "correct": correct,
        "wrong": len(rows) - correct,
        "accuracy": round(correct / len(rows) * 100, 1),
    }


# ============================================================
# COMPLETE COIN ANALYSIS
# ============================================================

def analyze_coin(coin_name, news_items=None, fg=None):
    symbol, coin_id, paprika_id = COINS[coin_name]

    market = coingecko_data(coin_id)
    bybit_fallback = bybit_data(symbol)

    price, price_source = get_current_price(
        coin_name,
        market,
        bybit_fallback,
    )

    if price is None:
        paprika = coinpaprika_price(paprika_id)
        if paprika:
            market = market or paprika
            price = paprika["price"]
            price_source = "CoinPaprika"

    if price is None:
        return {
            "error": (
                "Не удалось получить текущую цену. "
                "Сейчас недоступны CoinGecko, Binance, Bybit "
                "и CoinPaprika. Попробуй немного позже."
            )
        }

    hourly, four_hour, candle_source = get_market_candles(
        symbol,
        coin_id,
    )

    if len(hourly) < 25:
        return {
            "error": (
                "Цена получена, но исторические данные для "
                "технического анализа сейчас недоступны."
            )
        }

    futures = futures_data(symbol)
    technical = technical_features(hourly, four_hour)

    if news_items is None:
        news_items = collect_news()

    if fg is None:
        fg = fear_greed()

    news_score, headlines = score_news(
        news_items,
        coin_name,
    )

    features = build_features(
        technical,
        futures,
        bybit_fallback,
        news_score,
        market or {},
        fg or {},
    )

    forecast_map = {}

    for horizon in HORIZONS:
        probabilities, score = forecast_probabilities(
            features,
            horizon,
        )

        forecast_map[horizon] = {
            "probabilities": probabilities,
            "score": score,
        }

        save_forecast(
            coin_name,
            horizon,
            price,
            probabilities,
            score,
            features,
        )

    data = {
        "name": coin_name,
        "price": price,
        "price_source": price_source,
        "candle_source": candle_source,
        "market": market or {},
        "technical": technical,
        "futures": futures,
        "bybit": bybit_fallback,
        "fear_greed": fg or {},
        "news_score": round(news_score, 2),
        "news": headlines,
        "features": features,
        "forecasts": forecast_map,
        "updated": datetime.now(timezone.utc).strftime(
            "%Y-%m-%d %H:%M UTC"
        ),
    }

    with connect_db() as con:
        con.execute("""
            INSERT OR REPLACE INTO snapshots(coin,updated,data)
            VALUES (?, ?, ?)
        """, (
            coin_name,
            time.time(),
            json.dumps(data, ensure_ascii=False),
        ))

    return data


# ============================================================
# TELEGRAM KEYBOARD AND REPORT FORMATTING
# ============================================================

def keyboard():
    rows = []
    names = list(COINS.keys())

    for i in range(0, len(names), 2):
        row = [
            InlineKeyboardButton(
                names[i],
                callback_data=f"coin:{names[i]}",
            )
        ]

        if i + 1 < len(names):
            row.append(
                InlineKeyboardButton(
                    names[i + 1],
                    callback_data=f"coin:{names[i + 1]}",
                )
            )

        rows.append(row)

    rows.append([
        InlineKeyboardButton(
            "🧠 Самоанализ",
            callback_data="self",
        ),
        InlineKeyboardButton(
            "🌍 Общий обзор",
            callback_data="overview",
        ),
    ])

    return InlineKeyboardMarkup(rows)


def fmt(value, digits=4):
    if value is None:
        return "нет данных"

    try:
        return f"{float(value):,.{digits}f}"
    except (TypeError, ValueError):
        return str(value)


def format_report(data):
    if data.get("error"):
        return "⚠️ " + data["error"]

    market = data["market"]
    technical = data["technical"]
    futures = data["futures"]
    fg = data["fear_greed"]

    lines = [
        f"📊 {data['name']}",
        f"💰 Цена: ${data['price']:,.6f}",
        f"Источник цены: {data['price_source']}",
        f"Источник истории: {data['candle_source']}",
        f"Изменение CoinGecko за 24ч: "
        f"{fmt(market.get('change24'), 2)}%",
        "",
        "🧠 ПРОГНОЗ МОДЕЛИ",
    ]

    for horizon, result in data["forecasts"].items():
        p = result["probabilities"]
        lines.append(
            f"{horizon}: 🟢 рост {p['up']}% | "
            f"🔴 падение {p['down']}% | "
            f"🟡 боковик {p['sideways']}%"
        )

    lines.extend([
        "",
        "📈 РЫНОЧНЫЕ ПОКАЗАТЕЛИ",
        f"RSI (1ч): {technical.get('rsi') if technical.get('rsi') is not None else 'нет данных'}",
        f"Технический сигнал: {technical['score']:+.2f}",
        f"Funding Binance: {fmt(futures.get('funding'), 6)}",
        f"Open Interest Binance: {fmt(futures.get('open_interest'), 2)}",
        f"Long/Short: {fmt(futures.get('long_short'), 3)}",
        f"Taker buy/sell: {fmt(futures.get('taker_ratio'), 3)}",
        f"Bybit: {'данные получены' if data['bybit'] else 'недоступно'}",
        f"Fear & Greed: {fg.get('value', 'нет данных')} "
        f"({fg.get('label', 'нет данных')})",
        "",
        "📰 ПУБЛИЧНЫЕ НОВОСТИ ЗА 24 ЧАСА",
    ])

    if data["news"]:
        for item in data["news"][:5]:
            lines.append(
                f"• [{item['source']}] {item['title'][:130]}"
            )
    else:
        lines.append("Подходящие свежие заголовки не получены.")

    lines.extend([
        "",
        "🔎 СОБСТВЕННАЯ ОЦЕНКА ФАКТОРОВ",
        f"Техника: {data['features']['technical']:+.2f}",
        f"Деривативы: {data['features']['derivatives']:+.2f}",
        f"Объём: {data['features']['volume']:+.2f}",
        f"Новости: {data['features']['news']:+.2f}",
        f"Настроение рынка: {data['features']['sentiment']:+.2f}",
        "",
        "⚠️ Проценты — эвристическая оценка модели, "
        "а не проверенная статистическая вероятность.",
        "CoinGecko предоставляет исторические ценовые точки, "
        "а не полноценные биржевые свечи.",
        "Если биржи недоступны, объёмный сигнал не учитывается.",
        "Прогнозы аналитиков, данные о китах и макроэкономические "
        "релизы пока не входят в подтверждённые источники.",
        f"Обновлено: {data['updated']}",
    ])

    return "\n".join(lines)


# ============================================================
# OVERVIEW AND SELF-ANALYSIS
# ============================================================

def overview_text():
    with connect_db() as con:
        rows = con.execute("""
            SELECT coin, updated, data
            FROM snapshots
            ORDER BY coin
        """).fetchall()

    if not rows:
        return (
            "Пока нет сохранённых обзоров. "
            "Запусти анализ любой монеты."
        )

    lines = [
        "🌍 ОБЩИЙ ОБЗОР CRYPTORADAR AI",
        "",
    ]

    for row in rows:
        try:
            data = json.loads(row["data"])
            probabilities = data["forecasts"]["24 часа"]["probabilities"]
            direction = max(probabilities, key=probabilities.get)

            label = {
                "up": "рост",
                "down": "падение",
                "sideways": "боковик",
            }[direction]

            lines.append(
                f"{row['coin']}: {label} — "
                f"{probabilities[direction]}% | "
                f"${data['price']:,.6f}"
            )

        except Exception:
            continue

    lines.extend([
        "",
        "Показатели берутся из последнего сохранённого анализа.",
    ])

    return "\n".join(lines)


def self_report():
    lines = [
        "🧠 САМОАНАЛИЗ CRYPTORADAR AI",
        "",
    ]

    any_data = False

    for horizon in HORIZONS:
        stats = performance_report(horizon=horizon)

        if stats:
            any_data = True
            lines.append(
                f"{horizon}: проверено {stats['count']}, "
                f"верно {stats['correct']}, "
                f"ошибок {stats['wrong']}, "
                f"точность {stats['accuracy']}%"
            )
        else:
            lines.append(
                f"{horizon}: пока нет завершённых прогнозов."
            )

    weights = read_weights()

    lines.extend([
        "",
        "Текущие адаптивные веса сигналов:",
        " | ".join(
            f"{key}: {value:.2f}"
            for key, value in weights.items()
        ),
        "",
        "Модель сохраняет прогнозы, сверяет их с фактической "
        "ценой и корректирует веса сигналов.",
        "Это простая адаптивная система, не нейросеть.",
    ])

    if not any_data:
        lines.insert(
            2,
            "Первый прогноз будет проверен после прохождения "
            "соответствующего горизонта.",
        )

    return "\n".join(lines)


# ============================================================
# TELEGRAM COMMANDS
# ============================================================

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "🤖 CryptoRadar AI запущен.\n\n"
        "Выбери монету для анализа.\n"
        "Бот собирает рыночные данные, деривативы, новости "
        "и настроение рынка.\n"
        "Фоновое обновление — каждые 15 минут.",
        reply_markup=keyboard(),
    )


async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "Команды:\n"
        "/start — главное меню\n"
        "/help — помощь\n\n"
        "Выбери монету кнопкой для анализа."
    )


async def button_handler(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
):
    query = update.callback_query
    await query.answer()

    if query.data.startswith("coin:"):
        coin = query.data.split(":", 1)[1]

        if coin not in COINS:
            await query.edit_message_text(
                "Неизвестная монета.",
                reply_markup=keyboard(),
            )
            return

        await query.edit_message_text(
            "🔎 Собираю данные из доступных источников..."
        )

        try:
            data = await asyncio.to_thread(analyze_coin, coin)
            report = format_report(data)

            await query.edit_message_text(
                report[:4000],
                reply_markup=keyboard(),
                disable_web_page_preview=True,
            )

        except Exception:
            log.exception("Coin analysis failed")
            await query.edit_message_text(
                "⚠️ Ошибка анализа. Подробности находятся в логах Render.",
                reply_markup=keyboard(),
            )

    elif query.data == "self":
        try:
            report = await asyncio.to_thread(self_report)
            await query.edit_message_text(
                report[:4000],
                reply_markup=keyboard(),
            )
        except Exception:
            log.exception("Self-report failed")
            await query.edit_message_text(
                "Ошибка формирования самоанализа.",
                reply_markup=keyboard(),
            )

    elif query.data == "overview":
        try:
            report = await asyncio.to_thread(overview_text)
            await query.edit_message_text(
                report[:4000],
                reply_markup=keyboard(),
            )
        except Exception:
            log.exception("Overview failed")
            await query.edit_message_text(
                "Ошибка формирования общего обзора.",
                reply_markup=keyboard(),
            )


# ============================================================
# BACKGROUND UPDATES
# ============================================================

async def background_job(context: ContextTypes.DEFAULT_TYPE):
    log.info("Background cycle started")

    try:
        await asyncio.to_thread(check_old_forecasts)

        news = await asyncio.to_thread(collect_news)
        fg = await asyncio.to_thread(fear_greed)

        for coin in COINS:
            try:
                await asyncio.to_thread(
                    analyze_coin,
                    coin,
                    news,
                    fg,
                )
            except Exception:
                log.exception(
                    "Background analysis failed for %s",
                    coin,
                )

        log.info("Background cycle completed")

    except Exception:
        log.exception("Background cycle failed")


# ============================================================
# APPLICATION STARTUP
# ============================================================

async def post_init(application):
    init_db()

    if application.job_queue is None:
        raise RuntimeError(
            'JobQueue недоступен. В requirements.txt добавь '
            'python-telegram-bot[job-queue,webhooks]>=21.0,<22.0'
        )

    application.job_queue.run_repeating(
        background_job,
        interval=UPDATE_INTERVAL,
        first=10,
        name="crypto_radar_background",
    )

    log.info("CryptoRadar AI initialized successfully")


# ============================================================
# START APPLICATION
# ============================================================

def main():
    if not TOKEN:
        raise RuntimeError(
            "Не задан BOT_TOKEN в переменных Render."
        )

    if not BASE_URL:
        raise RuntimeError(
            "Не задана переменная RENDER_EXTERNAL_URL в Render."
        )

    app = (
        ApplicationBuilder()
        .token(TOKEN)
        .post_init(post_init)
        .build()
    )

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_command))
    app.add_handler(CallbackQueryHandler(button_handler))

    log.info("Starting CryptoRadar AI webhook")

    app.run_webhook(
        listen="0.0.0.0",
        port=PORT,
        url_path=TOKEN,
        webhook_url=f"{BASE_URL}/{TOKEN}",
        drop_pending_updates=True,
    )


if __name__ == "__main__":
    main()
