"""
Collecte des actualités financières (Finnhub), utilisée par le DAG actualites_marches.

Trois sources, toutes via l'API REST de Finnhub (clé FINNHUB_API_KEY) :
  crypto      /news?category=crypto     actualités du marché crypto
  general     /news?category=general    grandes nouvelles des marchés
  entreprise  /company-news             actualités de chaque action suivie (symboles_finnhub.json)

Chaque actualité est reliée aux symboles de la plateforme qu'elle concerne :
  - actualité d'entreprise : le symbole demandé (ex. NVDA) ;
  - actualité crypto : les cryptos citées dans le titre, converties en paires Binance
    (ex. « Bitcoin » ou « BTC » -> BTCUSDT), si la paire fait partie de l'univers suivi.
La reconnaissance des cryptos est volontairement prudente : les tickers ambigus (TRUMP, NEAR,
SAND, EUR...) ne sont reconnus que par leur nom complet, pour éviter de relier par exemple
une actualité sur Donald Trump à la paire TRUMPUSDT.

Ce module ne dépend pas d'Airflow : il peut être testé seul.
"""

import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

API = "https://finnhub.io/api/v1"
DONNEES = Path(os.environ.get("DONNEES_PLATEFORME", "/opt/airflow/donnees"))
PAUSE_S = 1.1                  # entre deux appels : 60 appels/minute au plus (offre gratuite)
JOURS_ENTREPRISE = 2           # actualités d'entreprise des 2 derniers jours à chaque passage
TAILLE_RESUME = 400

# Cryptos reconnues par leur NOM dans le titre (insensible à la casse) : base de la paire -> noms
NOMS_CRYPTOS = {
    "BTC": ["bitcoin"], "ETH": ["ethereum", "ether"], "SOL": ["solana"], "XRP": ["ripple labs"],
    "ADA": ["cardano"], "BNB": ["binance coin"], "DOGE": ["dogecoin"], "AVAX": ["avalanche network", "avalanche blockchain"],
    "LINK": ["chainlink"], "DOT": ["polkadot"], "LTC": ["litecoin"], "TRX": ["tron"],
    "XLM": ["stellar lumens", "stellar network"], "UNI": ["uniswap"], "AAVE": ["aave"], "FIL": ["filecoin"],
    "ICP": ["internet computer"], "HBAR": ["hedera"], "APT": ["aptos"], "ARB": ["arbitrum"],
    "TAO": ["bittensor"], "ZEC": ["zcash"], "SUI": ["sui network", "sui blockchain"],
    "NEAR": ["near protocol"], "PEPE": ["pepe coin", "pepecoin"], "TRUMP": ["trump coin", "$trump", "trump meme coin"],
    "WLD": ["worldcoin"], "FET": ["fetch.ai"], "ENA": ["ethena"], "ONDO": ["ondo finance"],
    "HYPE": ["hyperliquid"], "QNT": ["quant network"], "SAND": ["the sandbox"],
    "PAXG": ["pax gold"], "XAUT": ["tether gold"],
}
# Cryptos reconnues aussi par leur TICKER en majuscules (mot entier) : uniquement les non ambigus
TICKERS_SURS = {"BTC", "ETH", "SOL", "XRP", "ADA", "BNB", "DOGE", "AVAX", "LTC",
                "TRX", "XLM", "AAVE", "HBAR", "ZEC", "PEPE", "WLD", "ENA", "ONDO", "PAXG", "XAUT"}


def lire_univers():
    """Symboles suivis : actions Finnhub et paires Binance (fichiers du projet, montés en lecture)."""
    actions = [s["symbole"] for s in json.loads((DONNEES / "symboles_finnhub.json").read_text())["symboles"]]
    paires = [s["symbole"] for s in json.loads((DONNEES / "symboles_binance.json").read_text())["symboles"]]
    return actions, set(paires)


def appeler(chemin, **parametres):
    """Appel GET à Finnhub. La clé est envoyée dans un en-tête, jamais dans l'URL (journaux)."""
    url = f"{API}{chemin}?{urllib.parse.urlencode(parametres)}"
    requete = urllib.request.Request(url, headers={"X-Finnhub-Token": os.environ["FINNHUB_API_KEY"]})
    for essai in range(3):
        try:
            with urllib.request.urlopen(requete, timeout=20) as reponse:
                return json.load(reponse)
        except urllib.error.HTTPError as e:
            if e.code == 429 and essai < 2:          # limite dépassée : on attend et on réessaie
                time.sleep(20)
                continue
            raise RuntimeError(f"Finnhub {chemin} : erreur HTTP {e.code}") from None
    return []


def cryptos_citees(texte, paires_suivies):
    """Paires Binance (ex. BTCUSDT) des cryptos citées dans un texte."""
    trouvees = set()
    minuscules = texte.lower()
    for base, noms in NOMS_CRYPTOS.items():
        if any(re.search(rf"(?<![a-z]){re.escape(nom)}(?![a-z])", minuscules) for nom in noms):
            trouvees.add(base)
    for base in TICKERS_SURS:
        if re.search(rf"(?<![A-Za-z]){base}(?![A-Za-z])", texte):
            trouvees.add(base)
    return sorted(f"{b}USDT" for b in trouvees if f"{b}USDT" in paires_suivies)


def normaliser(article, categorie, symboles):
    """Ne garde que les champs utiles ; ignore les articles incomplets."""
    if not article.get("id") or not article.get("headline") or not article.get("datetime"):
        return None
    return {
        "id": int(article["id"]),
        "categorie": categorie,
        "publie_le": datetime.fromtimestamp(int(article["datetime"]), timezone.utc).isoformat(),
        "titre": article["headline"].strip()[:500],
        "resume": (article.get("summary") or "").strip()[:TAILLE_RESUME],
        "source": (article.get("source") or "").strip()[:100],
        "url": (article.get("url") or "")[:1000],
        "symboles": symboles,
    }


def collecter_marche(categorie):
    """Actualités de marché : categorie = 'crypto' ou 'general'."""
    _, paires = lire_univers()
    resultat = []
    for article in appeler("/news", category=categorie):
        symboles = cryptos_citees(f"{article.get('headline', '')} {article.get('summary', '')}", paires) \
            if categorie == "crypto" else []
        ligne = normaliser(article, categorie, symboles)
        if ligne:
            resultat.append(ligne)
    return resultat


def collecter_entreprises():
    """Actualités de chaque action suivie, sur les derniers jours."""
    actions, _ = lire_univers()
    aujourdhui = datetime.now(timezone.utc).date()
    debut = aujourdhui - timedelta(days=JOURS_ENTREPRISE)
    resultat = []
    for i, symbole in enumerate(actions):
        if i:
            time.sleep(PAUSE_S)
        for article in appeler("/company-news", symbol=symbole, **{"from": debut.isoformat(), "to": aujourdhui.isoformat()}):
            ligne = normaliser(article, "entreprise", [symbole])
            if ligne:
                resultat.append(ligne)
    return resultat


def config_postgres():
    return {
        "host": os.environ.get("PG_HOTE", "postgres"),
        "port": int(os.environ.get("PG_PORT", "5432")),
        "dbname": "pfe", "user": "actualites",
        "password": os.environ.get("ACTUALITES_PG_PASSWORD", ""),
        "sslmode": "verify-full",
        "sslrootcert": os.environ.get("CA_PLATEFORME", "/opt/airflow/certs/ca.crt"),
        "connect_timeout": 10,
    }


def enregistrer(lots):
    """Écrit les actualités (sans doublon) et leurs liens aux symboles ; purge au-delà de 30 jours.
    lots : listes renvoyées par les tâches de collecte (None si une tâche a échoué)."""
    import psycopg
    articles = [a for lot in lots if lot for a in lot]
    nouveaux = liens = 0
    with psycopg.connect(**config_postgres()) as conn:
        for a in articles:
            curseur = conn.execute(
                "INSERT INTO actualites (id, categorie, publie_le, titre, resume, source, url) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT (id) DO NOTHING",
                (a["id"], a["categorie"], a["publie_le"], a["titre"], a["resume"], a["source"], a["url"]))
            nouveaux += curseur.rowcount
            for symbole in a["symboles"]:
                liens += conn.execute(
                    "INSERT INTO actualites_symboles (id, symbole) VALUES (%s, %s) ON CONFLICT DO NOTHING",
                    (a["id"], symbole)).rowcount
        purgees = conn.execute("DELETE FROM actualites WHERE publie_le < now() - interval '30 days'").rowcount
    return {"recues": len(articles), "nouvelles": nouveaux, "liens_symboles": liens, "purgees": purgees}
