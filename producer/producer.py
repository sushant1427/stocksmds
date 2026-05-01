import time
import json
import requests
from kafka import KafkaProducer

api_key = "d6vr161r01qiiutcrb5gd6vr161r01qiiutcrb60"
BASE_URL = "https://finnhub.io/api/v1/quote"
SYMBOLS = ["AAPL", "MSFT", "TSLA", "GOOGL", "AMZN"]

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],  # ✅ use 9092 now
    api_version=(0, 10),
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

def fetch_quote(symbol):
    url = f"{BASE_URL}?symbol={symbol}&token={api_key}"
    try:
        response = requests.get(url)

        print(f"\n--- {symbol} ---")
        print("Status Code:", response.status_code)

        response.raise_for_status()

        data = response.json()
        data["symbol"] = symbol
        data["fetched_at"] = int(time.time())  # ✅ FIXED

        return data

    except Exception as e:
        print(f"Error fetching {symbol}: {e}")
        return None


while True:
    for symbol in SYMBOLS:
        quote = fetch_quote(symbol)
        if quote:
            print(f"Producing: {symbol}")
            producer.send("stock-quotes", value=quote)
            producer.flush()  # ✅ IMPORTANT

    time.sleep(6)