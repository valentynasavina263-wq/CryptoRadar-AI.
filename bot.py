
import os
import logging
import requests

from telegram import Update, ReplyKeyboardMarkup
from telegram.ext import (
    Application,
    CommandHandler,
    MessageHandler,
    ContextTypes,
    filters
)

TOKEN = os.environ["BOT_TOKEN"]
PORT = int(os.environ.get("PORT", "10000"))
RENDER_URL = os.environ.get("RENDER_EXTERNAL_URL", "").rstrip("/")

COINS = {
    "Bitcoin (BTC)": "BTCUSDT",
    "Ethereum (ETH)": "ETHUSDT",
    "Solana (SOL)": "SOLUSDT",
    "XRP": "XRPUSDT",
    "BNB": "BNBUSDT",
    "Dogecoin (DOGE)": "DOGEUSDT",
    "Cardano (ADA)": "ADAUSDT",
    "TRON (TRX)": "TRXUSDT",
    "Avalanche (AVAX)": "AVAXUSDT",
    "Chainlink (LINK)": "LINKUSDT"
}

MENU = [
    ["Bitcoin (BTC)", "Ethereum (ETH)"],
    ["Solana (SOL)", "XRP"],
    ["BNB", "Dogecoin (DOGE)"],
    ["Cardano (ADA)", "TRON (TRX)"],
    ["Avalanche (AVAX)", "Chainlink (LINK)"],
    ["Обзор рынка", "Помощь"]
]

BINANCE_HOSTS = [
    "https://data-api.binance.vision",
    "https://api.binance.com",
    "https://api1.binance.com",
    "https://api2.binance.com",
    "https://api3.binance.com"
]


def get_binance_data(endpoint, params):
    last_error = None

    for host in BINANCE_HOSTS:
        try:
            response = requests.get(
                host + endpoint,
                params=params,
                timeout=15
            )
            response.raise_for_status()
            data = response.json()

            if isinstance(data, dict) and "code" in data:
                raise ValueError(str(data)[:250])

            return data

        except Exception as error:
            last_error = error
            logging.warning(
                "Ошибка Binance %s: %s",
                host,
                error
            )

    raise RuntimeError(
        f"Не удалось получить данные Binance: {last_error}"
    )


def analyze(symbol):
    ticker = get_binance_data(
        "/api/v3/ticker/24hr",
        {"symbol": symbol}
    )

    if (
        not isinstance(ticker, dict)
        or "lastPrice" not in ticker
        or "priceChangePercent" not in ticker
    ):
        raise ValueError(
            f"Некорректные данные цены: {str(ticker)[:200]}"
        )

    candles = get_binance_data(
        "/api/v3/klines",
        {
            "symbol": symbol,
            "interval": "1h",
            "limit": 50
        }
    )

    if (
        not isinstance(candles, list)
        or len(candles) < 50
        or any(
            not isinstance(candle, (list, tuple))
            or len(candle) < 5
            for candle in candles
        )
    ):
        raise ValueError(
            f"Некорректные данные свечей: {str(candles)[:200]}"
        )

    closes = [float(candle[4]) for candle in candles]

    price = float(ticker["lastPrice"])
    change = float(ticker["priceChangePercent"])

    sma20 = sum(closes[-20:]) / 20
    sma50 = sum(closes[-50:]) / 50

    gains = [
        max(closes[i] - closes[i - 1], 0)
        for i in range(36, 50)
    ]

    losses = [
        max(closes[i - 1] - closes[i], 0)
        for i in range(36, 50)
    ]

    avg_gain = sum(gains) / 14
    avg_loss = sum(losses) / 14

    if avg_gain == 0 and avg_loss == 0:
        rsi = 50
    elif avg_loss == 0:
        rsi = 100
    else:
        rsi = 100 - 100 / (1 + avg_gain / avg_loss)

    score = 1 if price > sma20 else -1
    score += 1 if sma20 > sma50 else -1
    score += 1 if change > 0 else -1
    score += -1 if rsi > 70 else 1 if rsi < 30 else 0

    if score >= 2:
        direction = "вероятнее рост"
    elif score <= -2:
        direction = "вероятнее снижение"
    else:
        direction = "неопределённое движение"

    return (
        f"📊 {symbol}\n\n"
        f"Цена: ${price:,.6g}\n"
        f"Изменение за 24 часа: {change:+.2f}%\n"
        f"RSI: {rsi:.1f}\n\n"
        f"Прогноз-сигнал на 24 часа: {direction}\n"
        f"Технический балл: {score:+d} из 4\n\n"
        "Это техническая оценка, а не гарантия "
        "и не статистически подтверждённая вероятность."
    )


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "Привет! Я CryptoRadar AI 🤖\n\n"
        "Выбери криптовалюту для анализа:",
        reply_markup=ReplyKeyboardMarkup(
            MENU,
            resize_keyboard=True
        )
    )


async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "Выбери монету в меню.\n"
        "Я покажу цену, изменение за 24 часа, RSI "
        "и технический сигнал."
    )


async def handle(update: Update, context: ContextTypes.DEFAULT_TYPE):
    choice = update.message.text.strip()

    if choice == "Помощь":
        return await help_cmd(update, context)

    if choice == "Обзор рынка":
        await update.message.reply_text(
            "Собираю данные по рынку. Это может занять немного времени..."
        )

        results = []

        for name, symbol in COINS.items():
            try:
                result = analyze(symbol)
                price_line = result.splitlines()[2]
                results.append(name + "\n" + price_line)
            except Exception:
                logging.exception(
                    "Ошибка анализа %s",
                    symbol
                )
                results.append(name + "\nДанные недоступны")

        return await update.message.reply_text(
            "📊 Обзор рынка:\n\n" + "\n\n".join(results)
        )

    symbol = COINS.get(choice)

    if not symbol:
        return await update.message.reply_text(
            "Пожалуйста, выбери монету в меню."
        )

    await update.message.reply_text(
        "Анализирую рынок…"
    )

    try:
        result = analyze(symbol)
        await update.message.reply_text(result)

    except Exception:
        logging.exception(
            "Ошибка анализа %s",
            symbol
        )

        await update.message.reply_text(
            "Не удалось получить данные с Binance.\n"
            "Попробуй ещё раз немного позже."
        )


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s"
    )

    if not RENDER_URL:
        raise RuntimeError(
            "Не найдена переменная RENDER_EXTERNAL_URL в Render"
        )

    app = Application.builder().token(TOKEN).build()

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_cmd))

    app.add_handler(
        MessageHandler(
            filters.TEXT & ~filters.COMMAND,
            handle
        )
    )

    app.run_webhook(
        listen="0.0.0.0",
        port=PORT,
        url_path=TOKEN,
        webhook_url=f"{RENDER_URL}/{TOKEN}"
    )


if __name__ == "__main__":
    main()
