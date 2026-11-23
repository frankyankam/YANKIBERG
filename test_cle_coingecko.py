import os
import requests
from dotenv import load_dotenv

load_dotenv()
cle = os.getenv("COINGECKO_API_KEY")

print("Clé lue :", "oui" if cle else "NON")

r = requests.get(
    "https://api.coingecko.com/api/v3/ping",
    headers={"x-cg-demo-api-key": cle},
)
print("Code :", r.status_code)
print("Réponse :", r.text)