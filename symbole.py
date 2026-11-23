import os
import requests
from dotenv import load_dotenv

load_dotenv()
API_KEY = os.getenv("FINNHUB_API_KEY")

url = "https://finnhub.io/api/v1/crypto/symbol"
params = {"exchange": "binance", "token": API_KEY}

reponse = requests.get(url, params=params)
print("Code HTTP :", reponse.status_code)

symboles = reponse.json()
symboles_usdt = [s for s in symboles if s["displaySymbol"].endswith("/USDT")]
symboles_usdc = [s for s in symboles if s["displaySymbol"].endswith("/USDC")]

print("Paires en USDT :", len(symboles_usdt))
print("Paires en USDC :", len(symboles_usdc))
print("Exemples :", [s["symbol"] for s in symboles_usdc[:10]])
print("Exemples :", [s["symbol"] for s in symboles_usdt[:10]])