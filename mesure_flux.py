import os
import json
import time
import websocket
from collections import Counter
from dotenv import load_dotenv

load_dotenv()
API_KEY = os.getenv("FINNHUB_API_KEY")

SYMBOLES = ["AAPL", "MSFT", "NVDA", "AMZN", "TSLA", "GOOGL", "META", "JPM"]

compteur = Counter()
exemples = []
debut = time.time()

def on_open(ws):
    for s in SYMBOLES:
        ws.send(json.dumps({"type": "subscribe", "symbol": s}))
    print("Abonné à", len(SYMBOLES), "symboles")

def on_message(ws, message):
    msg = json.loads(message)
    if msg.get("type") == "trade":
        for trade in msg["data"]:
            compteur[trade["s"]] += 1
            if len(exemples) < 5:
                exemples.append(trade)
    if time.time() - debut > 60:
        ws.close()

def on_error(ws, error):
    print("Erreur :", error)

ws = websocket.WebSocketApp(
    f"wss://ws.finnhub.io?token={API_KEY}",
    on_open=on_open,
    on_message=on_message,
    on_error=on_error,
)
ws.run_forever()

print("\nExemples de trades :")
for e in exemples:
    print(e)

print("\nTrades reçus en 60 s :")
for s in SYMBOLES:
    print(s, compteur[s])