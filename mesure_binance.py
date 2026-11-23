import json
import time
import websocket
from collections import Counter

SYMBOLES = ["btcusdt", "ethusdt", "bnbusdt", "xrpusdt", "solusdt", "dogeusdt",
            "adausdt", "trxusdt", "avaxusdt", "linkusdt", "ltcusdt", "dotusdt"]

flux = "/".join(f"{s}@trade" for s in SYMBOLES)
URL = f"wss://data-stream.binance.vision/stream?streams={flux}"

compteur = Counter()
ids_vus = set()
doublons = 0
exemples = []
debut = time.time()

def on_message(ws, message):
    global doublons
    trade = json.loads(message)["data"]
    cle = (trade["s"], trade["t"])
    if cle in ids_vus:
        doublons += 1
    ids_vus.add(cle)
    compteur[trade["s"]] += 1
    if len(exemples) < 5:
        exemples.append(trade)
    if time.time() - debut > 60:
        ws.close()

def on_error(ws, error):
    print("Erreur :", error)

ws = websocket.WebSocketApp(URL, on_message=on_message, on_error=on_error)
ws.run_forever()

print("Exemples :")
for e in exemples:
    print(e)
print("\nTrades reçus en 60 s :")
for s in SYMBOLES:
    print(s.upper(), compteur[s.upper()])
print("\nDoublons détectés :", doublons)