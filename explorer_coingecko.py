import requests
import time

CATEGORIES_CG = ["stablecoins", "tokenized-gold", "tokenized-stock", "bstocks-ecosystem"]


def symboles_categorie(categorie):
    symboles = set()
    page = 1
    essais = 0
    while True:
        r = requests.get(
            "https://api.coingecko.com/api/v3/coins/markets",
            params={"vs_currency": "usd", "category": categorie, "per_page": 250, "page": page},
        )
        if r.status_code == 429 and essais < 3:
            essais += 1
            print("  429 sur", categorie, "- pause de 30 s (essai", essais, "/ 3)")
            time.sleep(30)
            continue
        if r.status_code != 200:
            print("ECHEC", categorie, ": code", r.status_code)
            return None
        data = r.json()
        if not data:
            return symboles
        symboles |= {c["symbol"].upper() for c in data}
        page += 1
        essais = 0
        time.sleep(6)


resultats = {}
for cat in CATEGORIES_CG:
    resultats[cat] = symboles_categorie(cat)
    if resultats[cat] is None:
        print(cat, ": ECHEC, résultat inconnu")
    else:
        print(cat, ":", len(resultats[cat]), "actifs")
    time.sleep(6)

print()
CAS_CONNUS = ["USDC", "FDUSD", "XUSD", "BFUSD", "U", "RLUSD", "USDS",
              "XAUT", "PAXG", "SNDKB", "CRCLB", "SPCXB", "MSTRB",
              "BTC", "ETH", "JUP", "SYRUP"]
for s in CAS_CONNUS:
    trouve = [cat for cat in CATEGORIES_CG if resultats[cat] is not None and s in resultats[cat]]
    print(s, "->", trouve if trouve else "aucune catégorie")