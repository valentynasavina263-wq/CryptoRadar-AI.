
import os
import json
import time
import math
import sqlite3
import logging
import asyncio
import xml.etree.ElementTree as ET
from datetime import datetime, timezone, timedelta

import requests
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    ApplicationBuilder, CommandHandler, CallbackQueryHandler,
    ContextTypes
)

# ================= CONFIG =================

TOKEN = os.environ["BOT_TOKEN"]
PORT = int(os.environ.get("PORT", "10000"))
BASE_URL = os.environ.get("RENDER_EXTERNAL_URL", "").rstrip("/")
DB = "cryptoradar.db"

INTERVAL = 15 * 60
HORIZON = 24 * 60 * 60

COINS = {
    "Bitcoin (BTC)": ("BTCUSDT", "bitcoin"),
    "Ethereum (ETH)": ("ETHUSDT", "ethereum"),
    "BNB": ("BNBUSDT", "binancecoin"),
    "Solana (SOL)": ("SOLUSDT", "solana"),
    "XRP": ("XRPUSDT", "ripple"),
    "Dogecoin (DOGE)": ("DOGEUSDT", "dogecoin"),
    "Cardano (ADA)": ("ADAUSDT", "cardano"),
    "TRON (TRX)": ("TRXUSDT", "tron"),
    "Avalanche (AVAX)": ("AVAXUSDT", "avalanche-2"),
    "Toncoin (TON)": ("TONUSDT", "the-open-network"),
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)
log = logging.getLogger("CryptoRadar")

session = requests.Session()
session.headers.update({"User-Agent": "CryptoRadarAI/1.0"})


# ================= DATABASE =================

def db():
    return sqlite3.connect(DB, timeout=30)


def init_db():
    with db() as con:
        con.execute("""
        CREATE TABLE IF NOT EXISTS forecasts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            coin TEXT,
            created REAL,
            price REAL,
            up REAL,
            down REAL,
            sideways REAL,
            score REAL,
            checked INTEGER DEFAULT 0,
            actual REAL,
            result TEXT
        )
        """)
        con.execute("""
        CREATE TABLE IF NOT EXISTS weights (
            name TEXT PRIMARY KEY,
            value REAL
        )
        """)
        con.execute("""
        CREATE TABLE IF NOT EXISTS snapshots (
            coin TEXT PRIMARY KEY,
            updated REAL,
            data TEXT
        )
        """)
        defaults = {
            "technical": 1.0,
            "volume": 1.0,
            "derivatives": 1.0,
            "news": 1.0,
            "macro": 1.0,
            "whales": 1.0
        }
        for name, value in defaults.items():
            con.execute(
                "INSERT OR IGNORE INTO weights VALUES (?,?)",
                (name, value)
            )


def get_weights():
    with db() as con:
        return dict(con.execute("SELECT name,value FROM weights"))


def save_forecast(coin, price, probabilities, score):
    with db() as con:
        con.execute("""
        INSERT INTO forecasts
        (coin,created,price,up,down,sideways,score)
        VALUES (?,?,?,?,?,?,?)
        """, (
            coin, time.time(), price,
            probabilities["up"],
            probabilities["down"],
            probabilities["sideways"],
            score
        ))


def check_forecasts():
    now = time.time()
    with db() as con:
        rows = con.execute("""
        SELECT id,coin,created,price,up,down,sideways
        FROM forecasts
        WHERE checked=0 AND created <= ?
        """, (now - HORIZON,)).fetchall()

    for row in rows:
        fid, coin, created, old_price, up, down, sideways = row
        try:
            symbol = COINS[coin][0]
            current = get_price(symbol)
            if not current or not old_price:
                continue

            change = (current - old_price) / old_price * 100

            # Directional verification with a neutral band.
            if change > 0.5:
                actual = "up"
            elif change < -0.5:
                actual = "down"
            else:
                actual = "sideways"

            predicted = max(
                [("up", up), ("down", down), ("sideways", sideways)],
                key=lambda x: x[1]
            )[0]

            result = "correct" if predicted == actual else "wrong"

            with db() as con:
                con.execute("""
                UPDATE forecasts
                SET checked=1,actual=?,result=?
                WHERE id=?
                """, (current, result, fid))

        except Exception as e:
            log.warning("Forecast check failed: %s", e)


# ================= MARKET DATA =================

def get_json(url, params=None):
    try:
        r = session.get(url, params=params, timeout=12)
        r.raise_for_status()
        return r.json()
    except Exception as e:
        log.warning("Data source unavailable %s: %s", url, e)
        return None


def get_price(symbol):
    data = get_json(
        "https://api.binance.com/api/v3/ticker/price",
        {"symbol": symbol}
    )
    return float(data["price"]) if data else None


def get_klines(symbol):
    data = get_json(
        "https://api.binance.com/api/v3/klines",
        {"symbol": symbol, "interval": "1h", "limit": 50}
    )
    if not data:
        return None

    return [
        {
            "open": float(x[1]),
            "high": float(x[2]),
            "low": float(x[3]),
            "close": float(x[4]),
            "volume": float(x[5])
        }
        for x in data
    ]


def get_binance_futures(symbol):
    oi = get_json(
        "https://fapi.binance.com/fapi/v1/openInterest",
        {"symbol": symbol}
    )
    funding = get_json(
        "https://fapi.binance.com/fapi/v1/premiumIndex",
        {"symbol": symbol}
    )
    ratio = get_json(
        "https://fapi.binance.com/futures/data/globalLongShortAccountRatio",
        {"symbol": symbol, "period": "1h", "limit": 1}
    )
    liquidations = get_json(
        "https://fapi.binance.com/fapi/v1/allForceOrders",
        {"symbol": symbol, "limit": 100}
    )

    return {
        "open_interest": float(oi["openInterest"]) if oi else None,
        "funding": float(funding["lastFundingRate"]) if funding else None,
        "long_short": float(ratio[0]["longShortRatio"]) if ratio else None,
        "liquidations": len(liquidations) if isinstance(liquidations, list) else None
    }


def get_bybit(symbol):
    clean = symbol.replace("USDT", "")
    ticker = get_json(
        "https://api.bybit.com/v5/market/tickers",
        {"category": "linear", "symbol": symbol}
    )
    oi = get_json(
        "https://api.bybit.com/v5/market/open-interest",
        {"category": "linear", "symbol": symbol, "intervalTime": "1h", "limit": 2}
    )
    if not ticker:
        return {}

    try:
        item = ticker["result"]["list"][0]
        oi_list = oi["result"]["list"] if oi else []
        return {
            "price": float(item["lastPrice"]),
            "funding": float(item["fundingRate"]),
            "open_interest": float(oi_list[0]["openInterest"]) if oi_list else None
        }
    except Exception:
        return {}


def get_coingecko(coin_id):
    data = get_json(
        "https://api.coingecko.com/api/v3/coins/markets",
        {
            "vs_currency": "usd",
            "ids": coin_id,
            "price_change_percentage": "24h"
        }
    )
    if not data:
        return {}
    try:
        x = data[0]
        return {
            "price": x.get("current_price"),
            "change24": x.get("price_change_percentage_24h"),
            "market_cap": x.get("market_cap"),
            "volume24": x.get("total_volume")
        }
    except Exception:
        return {}


# ================= NEWS =================

RSS_FEEDS = [
    "https://feeds.reuters.com/reuters/businessNews",
    "https://www.coindesk.com/arc/outboundfeeds/rss/",
    "https://cointelegraph.com/rss",
    "https://feeds.bbci.co.uk/news/business/rss.xml"
]


def get_news():
    news = []
    cutoff = datetime.now(timezone.utc) - timedelta(hours=24)

    for url in RSS_FEEDS:
        try:
            r = session.get(url, timeout=10)
            r.raise_for_status()
            root = ET.fromstring(r.content)

            for item in root.findall(".//item"):
                title = item.findtext("title", "")
                link = item.findtext("link", "")
                pub = item.findtext("pubDate", "")

                if not title:
                    continue

                # If a source has no usable publication date,
                # do not pretend the item is from the last 24 hours.
                try:
                    from email.utils import parsedate_to_datetime
                    dt = parsedate_to_datetime(pub)
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    if dt < cutoff:
                        continue
                except Exception:
                    continue

                news.append({
                    "title": title,
                    "link": link,
                    "source": url.split("/")[2]
                })

        except Exception as e:
            log.warning("News unavailable: %s", e)

    return news[:60]


def analyze_news(news):
    positive = [
        "approval", "adoption", "inflow", "bullish", "growth",
        "approved", "record high", "buy", "surge", "positive",
        "одобр", "рост", "покуп", "приток", "позитив"
    ]
    negative = [
        "hack", "ban", "lawsuit", "outflow", "crash", "bearish",
        "sell", "decline", "inflation", "war", "negative",
        "взлом", "запрет", "паден", "продаж", "войн", "санкц"
    ]

    score = 0
    for item in news:
        title = item["title"].lower()
        score += sum(1 for word in positive if word in title)
        score -= sum(1 for word in negative if word in title)

    return max(-3, min(3, score)), news[:8]


# ================= TECHNICAL ANALYSIS =================

def technical_analysis(candles):
    if not candles or len(candles) < 25:
        return {"score": 0, "rsi": None, "sma20": None, "sma50": None}

    closes = [x["close"] for x in candles]
    volumes = [x["volume"] for x in candles]

    changes = [
        closes[i] - closes[i - 1]
        for i in range(1, len(closes))
    ]

    gains = [max(x, 0) for x in changes[-14:]]
    losses = [abs(min(x, 0)) for x in changes[-14:]]

    avg_gain = sum(gains) / 14
    avg_loss = sum(losses) / 14

    if avg_loss == 0:
        rsi = 100
    else:
        rs = avg_gain / avg_loss
        rsi = 100 - (100 / (1 + rs))

    sma20 = sum(closes[-20:]) / 20
    sma50 = sum(closes) / len(closes)
    volume_avg = sum(volumes[-20:]) / 20

    score = 0

    if closes[-1] > sma20:
        score += 1
    else:
        score -= 1

    if sma20 > sma50:
        score += 1
    else:
        score -= 1

    if rsi < 35:
        score += 1
    elif rsi > 70:
        score -= 1

    if volumes[-1] > volume_avg * 1.3:
        score += 1 if closes[-1] > closes[-2] else -1

    return {
        "score": score,
        "rsi": round(rsi, 2),
        "sma20": sma20,
        "sma50": sma50
    }


# ================= ANALYTICAL MODEL =================

def clamp(value, low, high):
    return max(low, min(high, value))


def calculate_forecast(technical, futures, bybit, news_score):
    weights = get_weights()

    components = {
        "technical": clamp(technical["score"] / 4, -1, 1),
        "volume": 0,
        "derivatives": 0,
        "news": news_score / 3,
        "macro": 0,
        "whales": 0
    }

    funding = futures.get("funding")
    ratio = futures.get("long_short")

    if funding is not None:
        components["derivatives"] -= clamp(funding * 1000, -1, 1)

    if ratio is not None:
        components["derivatives"] += clamp((ratio - 1) * 1.5, -1, 1)

    if bybit.get("funding") is not None:
        components["derivatives"] -= clamp(
            bybit["funding"] * 1000, -1, 1
        )

    total_weight = sum(weights.values())
    score = sum(
        components[k] * weights.get(k, 1)
        for k in components
    ) / max(total_weight, 0.001)

    score = clamp(score, -1, 1)

    # Convert model score into three probabilities.
    up = 0.333 + score * 0.40
    down = 0.333 - score * 0.40
    sideways = 1 - up - down

    values = [max(0.01, up), max(0.01, down), max(0.01, sideways)]
    total = sum(values)

    probabilities = {
        "up": round(values[0] / total * 100),
        "down": round(values[1] / total * 100),
        "sideways": round(values[2] / total * 100)
    }

    difference = 100 - sum(probabilities.values())
    probabilities["sideways"] += difference

    return probabilities, round(score, 3), components


# ================= SELF ANALYSIS =================

def self_analysis():
    now = time.time()
    with db() as con:
        rows = con.execute("""
        SELECT coin,result,up,down,sideways
        FROM forecasts
        WHERE checked=1 AND created >= ?
        """, (now - 86400,)).fetchall()

    if not rows:
        return {
            "count": 0,
            "accuracy": None,
            "message": "Пока недостаточно завершённых прогнозов."
        }

    correct = sum(1 for x in rows if x[1] == "correct")
    accuracy = correct / len(rows) * 100

    return {
        "count": len(rows),
        "correct": correct,
        "wrong": len(rows) - correct,
        "accuracy": round(accuracy, 1),
        "message": "Точность рассчитывается по завершённым прогнозам."
    }


def improve_weights():
    # Conservative online adjustment. This does not claim that a
    # small sample proves a real improvement.
    now = time.time()

    with db() as con:
        rows = con.execute("""
        SELECT result FROM forecasts
        WHERE checked=1 AND created >= ?
        """, (now - 7 * 86400,)).fetchall()

        if len(rows) < 30:
            return

        accuracy = sum(1 for r in rows if r[0] == "correct") / len(rows)

        # Do not automatically change weights based on weak evidence.
        # Weight tuning is enabled only after a larger validation sample.
        if len(rows) >= 100 and accuracy < 0.45:
            con.execute("""
            UPDATE weights SET value =
            CASE WHEN value > 0.5 THEN value * 0.95 ELSE value END
            """)


# ================= ANALYSIS =================

def analyze_coin(name):
    symbol, coin_id = COINS[name]

    price = get_price(symbol)
    candles = get_klines(symbol)

    if not price or not candles:
        return {"error": "Недостаточно актуальных данных Binance."}

    technical = technical_analysis(candles)
    futures = get_binance_futures(symbol)
    bybit = get_bybit(symbol)
    market = get_coingecko(coin_id)

    news = get_news()
    news_score, headlines = analyze_news(news)

    probabilities, score, components = calculate_forecast(
        technical, futures, bybit, news_score
    )

    save_forecast(name, price, probabilities, score)

    result = {
        "name": name,
        "price": price,
        "change24": market.get("change24"),
        "market": market,
        "technical": technical,
        "futures": futures,
        "bybit": bybit,
        "news_score": news_score,
        "news": headlines,
        "probabilities": probabilities,
        "score": score,
        "components": components,
        "updated": datetime.now(timezone.utc).strftime("%H:%M UTC")
    }

    with db() as con:
        con.execute("""
        INSERT OR REPLACE INTO snapshots VALUES (?,?,?)
        """, (name, time.time(), json.dumps(result)))

    return result


# ================= TELEGRAM UI =================

def main_keyboard():
    rows = []
    names = list(COINS.keys())

    for i in range(0, len(names), 2):
        rows.append([
            InlineKeyboardButton(
                names[i], callback_data=f"coin:{names[i]}"
            )
        ] if i + 1 >= len(names) else [
            InlineKeyboardButton(
                names[i], callback_data=f"coin:{names[i]}"
            ),
            InlineKeyboardButton(
                names[i + 1], callback_data=f"coin:{names[i + 1]}"
            )
        ])

    rows.append([
        InlineKeyboardButton("🧠 Самоанализ ИИ", callback_data="self")
    ])
    rows.append([
        InlineKeyboardButton("📊 Общий обзор", callback_data="overview")
    ])

    return InlineKeyboardMarkup(rows)


def format_coin(data):
    if data.get("error"):
        return "⚠️ " + data["error"]

    p = data["probabilities"]
    t = data["technical"]
    f = data["futures"]
    market = data["market"]

    news_text = "\n".join(
        "• " + x["title"][:180] for x in data["news"][:5]
    ) or "Свежие новости не получены."

    return (
        f"📊 {data['name']}\n\n"
        f"💰 Цена: ${data['price']:,.4f}\n"
        f"📈 Изменение за 24 часа: "
        f"{market.get('change24') if market.get('change24') is not None else 'Нет данных'}%\n"
        f"📉 RSI: {t['rsi']}\n\n"
        f"🧠 ПРОГНОЗ НА 24 ЧАСА\n"
        f"🟢 Рост: {p['up']}%\n"
        f"🔴 Падение: {p['down']}%\n"
        f"🟡 Боковое движение: {p['sideways']}%\n\n"
        f"Технический балл: {t['score']}/4\n"
        f"Funding Rate: {f.get('funding')}\n"
        f"Open Interest: {f.get('open_interest')}\n"
        f"Long/Short: {f.get('long_short')}\n"
        f"Ликвидации (доступная выборка): {f.get('liquidations')}\n"
        f"Bybit: {'получены данные' if data['bybit'] else 'недоступно'}\n\n"
        f"📰 НОВОСТИ ЗА 24 ЧАСА\n{news_text}\n\n"
        f"🕒 Обновлено: {data['updated']}\n\n"
        f"⚠️ Это модельная оценка, не гарантия движения цены. "
        f"Недоступные источники не учитываются."
    )


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "🤖 CryptoRadar AI\n\n"
        "Выбери криптовалюту для анализа.\n"
        "Система обновляет данные каждые 15 минут.",
        reply_markup=main_keyboard()
    )


async def button_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()

    if query.data.startswith("coin:"):
        name = query.data.split(":", 1)[1]
        await query.edit_message_text("🔍 Собираю данные и анализирую рынок...")
        data = await asyncio.to_thread(analyze_coin, name)
        await query.edit_message_text(
            format_coin(data),
            reply_markup=main_keyboard()
        )

    elif query.data == "self":
        report = await asyncio.to_thread(self_analysis)

        if report["count"] == 0:
            message = (
                "🧠 САМOАНАЛИЗ ИИ\n\n"
                "Пока нет завершённых прогнозов за последние 24 часа.\n"
                "Для первой проверки прогноз должен пройти полный "
                "24-часовой период."
            )
        else:
            message = (
                "🧠 САМОАНАЛИЗ ИИ\n\n"
                f"Проверено прогнозов: {report['count']}\n"
                f"Успешных: {report['correct']}\n"
                f"Ошибочных: {report['wrong']}\n"
                f"Точность: {report['accuracy']}%\n\n"
                f"{report['message']}"
            )

        await query.edit_message_text(
            message, reply_markup=main_keyboard()
        )

    elif query.data == "overview":
        await query.edit_message_text(
            "📊 CryptoRadar AI\n\n"
            "Все монеты анализируются фоновым циклом.\n"
            "Выбери монету для подробного отчёта.",
            reply_markup=main_keyboard()
        )


# ================= BACKGROUND ENGINE =================

async def background_job(context):
    log.info("Starting background analysis")

    await asyncio.to_thread(check_forecasts)
    await asyncio.to_thread(improve_weights)

    for name in COINS:
        try:
            await asyncio.to_thread(analyze_coin, name)
        except Exception:
            log.exception("Analysis failed for %s", name)

    log.info("Background analysis completed")


async def post_init(application):
    init_db()

    # Initial background analysis and then every 15 minutes.
    application.job_queue.run_repeating(
        background_job,
        interval=INTERVAL,
        first=5,
        name="market_analysis"
    )


# ================= START =================

def main():
    if not BASE_URL:
        raise RuntimeError(
            "Не задан RENDER_EXTERNAL_URL в настройках Render."
        )

    app = (
        ApplicationBuilder()
        .token(TOKEN)
        .post_init(post_init)
        .build()
    )

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CallbackQueryHandler(button_handler))

    app.run_webhook(
        listen="0.0.0.0",
        port=PORT,
        url_path=TOKEN,
        webhook_url=f"{BASE_URL}/{TOKEN}",
        drop_pending_updates=True
    )


if __name__ == "__main__":
    main()
