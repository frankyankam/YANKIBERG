import json
import os
import time
from collections import Counter

import requests

from categories_coingecko import charger_categories

BASE = "https://data-api.binance.vision/api/v3"
FICHIER = "symboles_binance.json"
N = 50

# Monnaies officielles (codes ISO 4217) susceptibles d'être cotées sur Binance
DEVISES = {"EUR", "GBP", "CHF", "JPY", "AUD", "CAD", "TRY", "BRL", "MXN", "ARS",
           "COP", "PLN", "CZK", "RON", "UAH", "RUB", "ZAR", "NGN", "IDR", "KZT"}

# Seuils de comportement
VARIATION_MAX_STABLE = 0.01       # variation haut/bas sur 24h < 1 % = prix stable
VARIATION_MAX_STABLE_7J = 0.05    # variation haut/bas sur 7 jours < 5 % = stablecoin confirmé
PROCHE_DE_1 = (0.98, 1.02)        # pour repérer un stablecoin en dollars inconnu de CoinGecko

# 1. Catégories (CoinGecko, ou cache en cas de panne)
categories = charger_categories()

# 2. Données Binance
infos = requests.get(f"{BASE}/exchangeInfo").json()
tickers = requests.get(f"{BASE}/ticker/24hr").json()
volumes = {t["symbol"]: t for t in tickers}


def variation_7j(symbole):
    bougies = requests.get(f"{BASE}/klines",
                           params={"symbol": symbole, "interval": "1d", "limit": 7}).json()
    haut = max(float(b[2]) for b in bougies)
    bas = min(float(b[3]) for b in bougies)
    return (haut - bas) / bas if bas > 0 else 0


exclusions = Counter()
candidats = []

for p in infos["symbols"]:
    if p["quoteAsset"] != "USDT":
        exclusions["pas_usdt"] += 1
        continue
    if p["status"] != "TRADING":
        exclusions["pas_trading"] += 1
        continue
    t = volumes.get(p["symbol"])
    if t is None:
        exclusions["sans_ticker"] += 1
        continue

    base = p["baseAsset"]
    prix = float(t["lastPrice"])
    haut = float(t["highPrice"])
    bas = float(t["lowPrice"])

    variation = (haut - bas) / prix if prix > 0 else 0
    prix_stable = variation < VARIATION_MAX_STABLE
    proche_de_1 = PROCHE_DE_1[0] < prix < PROCHE_DE_1[1]
    selon_coingecko = base in categories["stablecoin"]

    # Monnaies officielles
    if base in DEVISES:
        categorie = "devise"

    # Stablecoin selon CoinGecko : on confirme sur 7 jours
    elif selon_coingecko:
        var7 = variation_7j(p["symbol"])
        if var7 < VARIATION_MAX_STABLE_7J:
            exclusions["stablecoin"] += 1
            continue
        print("A VERIFIER :", p["symbol"], "| étiqueté stablecoin par CoinGecko mais le prix bouge",
              f"({var7:.1%} sur 7 jours) -> gardé")
        categorie = "crypto"

    # Inconnu de CoinGecko mais se comporte comme un stablecoin en dollars
    elif prix_stable and proche_de_1:
        print("A VERIFIER :", p["symbol"], "| inconnu de CoinGecko mais se comporte comme un stablecoin",
              f"(prix {prix}, variation {variation:.2%}) -> exclu")
        exclusions["stablecoin_presume"] += 1
        continue

    # Catégories CoinGecko
    elif base in categories["or_tokenise"]:
        categorie = "or_tokenise"
    elif base in categories["action_tokenisee"]:
        categorie = "action_tokenisee"
    else:
        categorie = "crypto"

    candidats.append({
        "symbole": p["symbol"],
        "categorie": categorie,
        "volume_usdt": float(t["quoteVolume"]),
        "trades_24h": t["count"],
    })

# 3. Les N plus actifs
candidats.sort(key=lambda c: c["volume_usdt"], reverse=True)
retenus = candidats[:N]

print()
print("Exclusions :", dict(exclusions))
print("Candidats USDT actifs :", len(candidats))
print()
for i, c in enumerate(retenus, 1):
    print(i, c["symbole"], c["categorie"], round(c["volume_usdt"] / 1e6, 1), "M$", c["trades_24h"], "trades")

total = sum(c["trades_24h"] for c in retenus)
print()
print("Trades par seconde attendus (moyenne) :", round(total / 86400))

# 4. Comparaison avec la liste précédente
anciens = set()
if os.path.exists(FICHIER):
    with open(FICHIER) as f:
        anciens = {c["symbole"] for c in json.load(f)["symboles"]}

nouveaux = {c["symbole"] for c in retenus}
print()
print("Ajoutés :", sorted(nouveaux - anciens))
print("Retirés :", sorted(anciens - nouveaux))
print("Par catégorie :", dict(Counter(c["categorie"] for c in retenus)))

# 5. Garde-fou puis enregistrement
if len(retenus) < N:
    print("ERREUR : seulement", len(retenus), "symboles retenus au lieu de", N, "- liste NON enregistrée")
    exit(1)

with open(FICHIER, "w") as f:
    json.dump({"date": time.strftime("%Y-%m-%d %H:%M:%S"), "symboles": retenus}, f, indent=2)
print("Liste enregistrée dans", FICHIER)