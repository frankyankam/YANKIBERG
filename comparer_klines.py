"""
Sprint 6, étape 5 : validation externe des barres Binance.

Compare les barres de 1 min et 5 min écrites par le pipeline dans le topic barres
avec les klines officielles de Binance (API publique GET /api/v3/klines),
calculées par Binance à partir des mêmes trades.

Seules les fenêtres entièrement comprises dans la session de collecte sont comparées :
la première et la dernière minute, partielles, sont exclues.

Lancement (dans WSL, venv activé, heures de Paris telles que l'adaptateur les affiche) :
python comparer_klines.py --debut "2026-11-15 11:40:12" --fin "2026-11-15 11:52:30"
"""

import argparse
import json
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from confluent_kafka import Consumer

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "barres"
URL_KLINES = "https://api.binance.com/api/v3/klines"
FUSEAU_ADAPTATEUR = ZoneInfo("Europe/Paris")   # l'adaptateur affiche l'heure de Paris
MARGE_HORLOGE_S = 5            # tolérance sur l'horloge de WSL, mesurée au sprint 5
ATTENTE_MAX_S = 5              # arrêt de la lecture après 5 s sans message
TOLERANCE_RELATIVE = 1e-9      # pour les sommes de décimaux (volumes, montants)

# Horizon du pipeline -> intervalle Binance et durée de la fenêtre
HORIZONS = {
    "1min": ("1m", timedelta(minutes=1)),
    "5min": ("5m", timedelta(minutes=5)),
}

# Champ de notre barre -> position dans une kline Binance, et type de comparaison
CHAMPS = {
    "ouverture":    (1, "exact"),
    "plus_haut":    (2, "exact"),
    "plus_bas":     (3, "exact"),
    "cloture":      (4, "exact"),
    "volume":       (5, "somme"),
    "montant_usd":  (7, "somme"),
    "nb_trades":    (8, "exact"),
    "volume_achat": (9, "somme"),
}


def heure_paris_vers_utc(texte):
    """Convertit "2026-11-15 11:40:12" (heure de Paris) en datetime UTC."""
    locale = datetime.strptime(texte, "%Y-%m-%d %H:%M:%S").replace(tzinfo=FUSEAU_ADAPTATEUR)
    return locale.astimezone(timezone.utc)


def lire_iso(texte):
    """Convertit "2026-11-15T10:16:00.000Z" en datetime UTC."""
    return datetime.fromisoformat(texte.replace("Z", "+00:00"))


def en_ms(moment):
    return int(moment.timestamp() * 1000)


def lire_barres(debut, fin):
    """Lit le topic barres et garde les barres Binance 1 min et 5 min complètes de la session."""
    consommateur = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": f"comparer-klines-{uuid.uuid4()}",   # groupe neuf : on relit tout le topic
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consommateur.subscribe([TOPIC])

    barres, lus, copies = {}, 0, 0
    dernier_message = time.monotonic()
    try:
        while time.monotonic() - dernier_message < ATTENTE_MAX_S:
            message = consommateur.poll(1.0)
            if message is None or message.error():
                continue
            dernier_message = time.monotonic()
            lus += 1
            barre = json.loads(message.value())
            if barre["source"] != "binance" or barre["horizon"] not in HORIZONS:
                continue
            debut_fenetre = lire_iso(barre["debut_fenetre"])
            fin_fenetre = lire_iso(barre["fin_fenetre"])
            if debut_fenetre < debut or fin_fenetre > fin:
                continue                                   # fenêtre partielle ou hors session
            cle = (barre["horizon"], barre["symbole"], en_ms(debut_fenetre))
            if cle in barres:
                copies += 1                                # écriture at-least-once : copie gardée une fois
            barres[cle] = barre
    finally:
        consommateur.close()
    return barres, lus, copies


def telecharger_klines(symbole, intervalle, debut, fin):
    """Télécharge les klines Binance d'un symbole entre debut (inclus) et fin (exclue)."""
    parametres = f"symbol={symbole}&interval={intervalle}&startTime={en_ms(debut)}&endTime={en_ms(fin) - 1}&limit=1000"
    with urllib.request.urlopen(f"{URL_KLINES}?{parametres}", timeout=10) as reponse:
        return {kline[0]: kline for kline in json.loads(reponse.read())}


def identiques(notre_valeur, valeur_binance, comparaison):
    if notre_valeur is None:
        return False
    if comparaison == "exact":
        return float(notre_valeur) == float(valeur_binance)
    reference = max(abs(float(valeur_binance)), 1e-12)
    return abs(float(notre_valeur) - float(valeur_binance)) / reference <= TOLERANCE_RELATIVE


def comparer(barres, klines_par_cle):
    """Compare chaque barre à sa kline. Renvoie les compteurs par horizon et la liste des écarts."""
    resultats = {h: {"comparees": 0, "sans_kline": 0, "achat_inverse": 0,
                     **{champ: 0 for champ in CHAMPS}} for h in HORIZONS}
    ecarts = []
    for cle, barre in sorted(barres.items()):
        horizon = cle[0]
        kline = klines_par_cle.get(cle)
        if kline is None:
            resultats[horizon]["sans_kline"] += 1
            continue
        resultats[horizon]["comparees"] += 1
        for champ, (position, comparaison) in CHAMPS.items():
            if identiques(barre[champ], kline[position], comparaison):
                resultats[horizon][champ] += 1
            else:
                ecarts.append((cle, champ, barre[champ], kline[position]))
        # Diagnostic du sens : un volume d'achat égal au volume vendeur de Binance = sens inversé
        if identiques(barre["volume_vente"], kline[9], "somme") and not identiques(barre["volume_achat"], kline[9], "somme"):
            resultats[horizon]["achat_inverse"] += 1
    return resultats, ecarts


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--debut", required=True, help='connexion de l\'adaptateur, heure de Paris, ex. "2026-11-15 11:40:12"')
    parser.add_argument("--fin", required=True, help='arrêt de l\'adaptateur, heure de Paris, ex. "2026-11-15 11:52:30"')
    args = parser.parse_args()

    # Marge de 5 s sur l'horloge de WSL : on ne garde que des fenêtres sûrement complètes
    debut = heure_paris_vers_utc(args.debut) + timedelta(seconds=MARGE_HORLOGE_S)
    fin = heure_paris_vers_utc(args.fin) - timedelta(seconds=MARGE_HORLOGE_S)

    barres, lus, copies = lire_barres(debut, fin)
    print(f"\nMessages lus dans {TOPIC} : {lus}")
    print(f"Barres Binance complètes de la session : {len(barres)} (copies ignorées : {copies})")
    if not barres:
        print("Aucune barre complète : la session était-elle assez longue, le pipeline arrêté après le watermark ?\n")
        return

    # Une requête Binance par symbole et par horizon
    klines_par_cle, erreurs = {}, []
    for horizon, (intervalle, _) in HORIZONS.items():
        for symbole in sorted({cle[1] for cle in barres if cle[0] == horizon}):
            try:
                for ouverture_ms, kline in telecharger_klines(symbole, intervalle, debut, fin).items():
                    klines_par_cle[(horizon, symbole, ouverture_ms)] = kline
            except (urllib.error.URLError, TimeoutError, ValueError) as erreur:
                erreurs.append(f"{symbole} {intervalle} : {erreur}")
            time.sleep(0.1)                                # rester loin des limites de l'API

    # Klines sans barre : Binance a des trades dans une fenêtre où le pipeline n'a rien produit
    klines_sans_barre = {h: 0 for h in HORIZONS}
    for cle, kline in klines_par_cle.items():
        horizon = cle[0]
        fin_kline = datetime.fromtimestamp(cle[2] / 1000, timezone.utc) + HORIZONS[horizon][1]
        if cle not in barres and int(kline[8]) > 0 and fin_kline <= fin:
            klines_sans_barre[horizon] += 1

    resultats, ecarts = comparer(barres, klines_par_cle)

    print(f"Fenêtres comparées (UTC) : {debut:%Y-%m-%d %H:%M:%S} -> {fin:%H:%M:%S}")
    for horizon, r in resultats.items():
        n = r["comparees"]
        print(f"\n================ BARRES {horizon} ================")
        print(f"Barres comparées à une kline       : {n}")
        print(f"Barres sans kline Binance          : {r['sans_kline']}")
        print(f"Klines sans barre du pipeline      : {klines_sans_barre[horizon]}")
        for champ in CHAMPS:
            print(f"   {champ:<14} identiques : {r[champ]:>5} / {n}")
        if r["achat_inverse"]:
            print(f"   ATTENTION : sens achat/vente inversé sur {r['achat_inverse']} barres")

    if ecarts:
        print(f"\nPremiers écarts (sur {len(ecarts)}) :")
        for (horizon, symbole, ouverture_ms), champ, notre, binance in ecarts[:15]:
            heure = datetime.fromtimestamp(ouverture_ms / 1000, timezone.utc)
            print(f"   {horizon} {symbole:<12} {heure:%H:%M} {champ:<13} pipeline = {notre}   Binance = {binance}")
    if erreurs:
        print("\nErreurs de téléchargement :")
        for erreur in erreurs:
            print(f"   {erreur}")

    total = sum(r["comparees"] for r in resultats.values())
    verdict = "toutes les barres sont identiques aux klines" if not ecarts and total else "des écarts sont à analyser"
    print(f"\nVerdict : {verdict}\n")


if __name__ == "__main__":
    main()