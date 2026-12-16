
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
RENDER_URL = os.environ["RENDER_EXTERNAL_URL"]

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
    
def analyze(symbol):
    ticker_response = requests.get(
        "https://api.binance.com/api/v3/ticker/24hr",
        params={"symbol": symbol},
        timeout=20
    )
    ticker_response.raise_for_status()
    ticker = ticker_response.json()

    if not isinstance(ticker, dict) or "lastPrice" not in ticker or "priceChangePercent" not in ticker:
        raise ValueError(
            f"Ошибка получения цены: {str(ticker)[:250]}"
        )

    candles_response = requests.get(
        "https://api.binance.com/api/v3/klines",
        params={
            "symbol": symbol,
            "interval": "1h",
            "limit": 50
        },
        timeout=20
    )
    candles_response.raise_for_status()
    candles = candles_response.json()

    if (
        not isinstance(candles, list)
        or len(candles) < 50
        or any(
            not isinstance(c, (list, tuple)) or len(c) < 5
            for c in candles
        )
    ):
        raise ValueError(
            f"Ошибка получения свечей: {str(candles)[:250]}"
        )

    closes = [float(c[4]) for c in candles]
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

    direction = (
        "вероятнее рост" if score >= 2
        else "вероятнее снижение" if score <= -2
        else "неопределённое движение"
    )

    return (
        f"📊 {symbol}\n"
        f"Цена: ${price:,.6g}\n"
        f"Изменение за 24 часа: {change:+.2f}%\n"
        f"RSI: {rsi:.1f}\n\n"
        f"Прогноз-сигнал на 24 часа: {direction}\n"
        f"Технический балл: {score:+d} из 4\n\n"
        "Это техническая оценка, не гарантия "
        "и не статистически подтверждённая вероятность."
    )

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "Привет! Я CryptoRadar AI 🤖\nВыбери монету:",
        reply_markup=ReplyKeyboardMarkup(
            MENU,
            resize_keyboard=True
        )
    )


async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "Выбери монету в меню. "
        "Я покажу цену, RSI и технический сигнал."
    )


async def handle(update: Update, context: ContextTypes.DEFAULT_TYPE):
    choice = update.message.text.strip()

    if choice == "Помощь":
        return await help_cmd(update, context)

    if choice == "Обзор рынка":
        results = []

        for name, symbol in COINS.items():
            try:
                result = analyze(symbol)
                results.append(
                    name + ": " + result.splitlines()[1]
                )
            except Exception:
                logging.exception("Ошибка анализа %s", symbol)
                results.append(name + ": данные недоступны")

        return await update.message.reply_text(
            "\n".join(results)
        )

    symbol = COINS.get(choice)

    if not symbol:
        return await update.message.reply_text(
            "Выбери монету в меню."
        )

    await update.message.reply_text("Анализирую рынок…")

    try:
        await update.message.reply_text(analyze(symbol))
    except Exception:
        logging.exception("Ошибка анализа")
        await update.message.reply_text(
            "Не удалось получить данные. Попробуй позже."
        )


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s"
    )

    app = Application.builder().token(TOKEN).build()

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_cmd))
    app.add_handler(
        MessageHandler(filters.TEXT & ~filters.COMMAND, handle)
    )

    app.run_webhook(
        listen="0.0.0.0",
        port=PORT,
        url_path=TOKEN,
        webhook_url=f"{RENDER_URL}/{TOKEN}"
    )


if __name__ == "__main__":
    main()

