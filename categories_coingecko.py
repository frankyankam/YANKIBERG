import os
import json
import time
import requests
from dotenv import load_dotenv

load_dotenv()
CLE = os.getenv("COINGECKO_API_KEY")
URL = "https://api.coingecko.com/api/v3/coins/markets"
FICHIER_CACHE = "categories_coingecko.json"

# notre nom de catégorie -> identifiant CoinGecko
CATEGORIES_CG = {
    "stablecoin": "stablecoins",
    "or_tokenise": "tokenized-gold",
    "action_tokenisee": "tokenized-stock",
}
MINIMUM_PLAUSIBLE = 10


def symboles_categorie(categorie):
    symboles = set()
    page = 1
    essais = 0
    while True:
        r = requests.get(
            URL,
            params={"vs_currency": "usd", "category": categorie, "per_page": 250, "page": page},
            headers={"x-cg-demo-api-key": CLE},
        )
        if r.status_code == 429 and essais < 3:
            essais += 1
            print("  429 sur", categorie, "- pause de 30 s (essai", essais, "/ 3)")
            time.sleep(30)
            continue
        if r.status_code != 200:
            print("  ECHEC", categorie, ": code", r.status_code)
            return None
        data = r.json()
        if not data:
            return symboles
        symboles |= {c["symbol"].upper() for c in data}
        page += 1
        essais = 0
        time.sleep(2)


def lire_cache():
    if not os.path.exists(FICHIER_CACHE):
        raise RuntimeError("CoinGecko indisponible et aucun cache : impossible de classer les actifs")
    with open(FICHIER_CACHE) as f:
        cache = json.load(f)
    print("Utilisation du cache du", cache["date"])
    return {nom: set(liste) for nom, liste in cache["categories"].items()}


def charger_categories():
    resultat = {}
    for nom, categorie_cg in CATEGORIES_CG.items():
        symboles = symboles_categorie(categorie_cg)
        if symboles is None or len(symboles) < MINIMUM_PLAUSIBLE:
            print("Résultat douteux pour", categorie_cg, "-> on garde le cache")
            return lire_cache()
        resultat[nom] = symboles
        time.sleep(2)

    with open(FICHIER_CACHE, "w") as f:
        json.dump(
            {"date": time.strftime("%Y-%m-%d %H:%M:%S"),
             "categories": {nom: sorted(s) for nom, s in resultat.items()}},
            f, indent=2,
        )
    print("Catégories à jour, cache enregistré")
    return resultat


if __name__ == "__main__":
    categories = charger_categories()
    for nom, symboles in categories.items():
        print(nom, ":", len(symboles), "actifs")