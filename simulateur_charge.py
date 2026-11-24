"""
Simulation Big Data : test de montée en charge de la plateforme.

Le simulateur envoie dans trades-bruts des trades fictifs au format exact de
l'adaptateur Binance (11 champs), avec un débit qui augmente par paliers.
Ils traversent la vraie chaîne : Spark (étages 1 et 2), chargeur, PostgreSQL.

Les trades simulés sont reconnaissables et séparés des vraies données :
  - symboles SIM001USDT, SIM002USDT, ... ;
  - identifiants de trade uniques d'une exécution à l'autre (pas de faux doublons).

À la fin de chaque palier, une ligne est ajoutée à simulation_paliers.csv
(heure de début et de fin, débit visé, débit réellement envoyé). Ce fichier
sert ensuite à relier chaque palier aux mesures enregistrées par Spark.

Ordre de lancement :
  1. pipeline Spark (pipeline.py), qui doit tourner AVANT le simulateur ;
  2. chargeur (charger_barres.py) ;
  3. ce simulateur. Les adaptateurs réels restent arrêtés pendant le test.

Exemples (depuis la racine du projet, venv activé) :
    python simulateur_charge.py                                  # paliers par défaut
    python simulateur_charge.py --paliers 500,1000 --duree 60    # essai court
"""

import argparse
import csv
import json
import random
import socket
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import KafkaException, Producer
from config_kafka import config_kafka

KAFKA = "localhost:9092"
TOPIC = "trades-bruts"
FICHIER_PALIERS = Path("simulation_paliers.csv")
TICKS_PAR_SECONDE = 10          # envoi par tranches de 100 ms pour lisser le débit

compteurs = {"livres": 0, "erreurs": 0}


def rapport_livraison(err, msg):
    if err is not None:
        compteurs["erreurs"] += 1
    else:
        compteurs["livres"] += 1


def creer_producteur():
    return Producer({
        **config_kafka("adaptateur"),
        "client.id": f"simulateur-{socket.gethostname()}",
        "enable.idempotence": True,   # comme les adaptateurs : pas de doublon en cas de nouvel envoi
        "acks": "all",
        "linger.ms": 20,              # regroupe les messages en lots pour tenir les forts débits
        "queue.buffering.max.messages": 1_000_000,
    })


class Marche:
    """Prix fictifs : une marche aléatoire par symbole, autour de prix de départ variés."""

    def __init__(self, nb_symboles):
        self.symboles = [f"SIM{i:03d}USDT" for i in range(1, nb_symboles + 1)]
        self.prix = {s: random.choice([0.05, 1.2, 25.0, 310.0, 2400.0, 65000.0]) for s in self.symboles}
        # Base de numérotation propre à cette exécution : millisecondes au lancement x 1000.
        # Deux exécutions n'auront jamais les mêmes trade_id (le dédoublonnage reste juste).
        self.prochain_id = int(time.time() * 1000) * 1000

    def trade(self):
        symbole = random.choice(self.symboles)
        self.prix[symbole] *= 1 + random.gauss(0, 0.0005)
        prix = round(self.prix[symbole], 6)
        quantite = round(random.uniform(0.001, 5.0), 6)
        maintenant = int(time.time() * 1000)
        self.prochain_id += 1
        return symbole, {
            "source": "binance",
            "symbole": symbole,
            "classe_actif": "crypto",
            "prix": prix,
            "quantite": quantite,
            "montant_usd": prix * quantite,      # règle C1 : prix x quantité exactement
            "sens": random.choice(["achat", "vente"]),
            "trade_id": self.prochain_id,
            "ts_trade": maintenant,
            "ts_reception": maintenant,
            "conditions": [],
        }


def jouer_palier(producteur, marche, debit, duree_s):
    """Envoie `debit` trades par seconde pendant `duree_s` secondes.

    Renvoie (envoyés, durée réelle, interrompu). Un Ctrl+C termine le palier en cours
    au lieu de le perdre : il est enregistré avec sa durée réelle.
    """
    par_tick = debit / TICKS_PAR_SECONDE
    debut = time.monotonic()

    try:
        envoyes, interrompu = _boucle(producteur, marche, par_tick, duree_s, debut)
    except KeyboardInterrupt:
        envoyes, interrompu = compteur_palier["envoyes"], True
    return envoyes, time.monotonic() - debut, interrompu


compteur_palier = {"envoyes": 0}


def _boucle(producteur, marche, par_tick, duree_s, debut):
    reste = 0.0
    compteur_palier["envoyes"] = 0
    prochain_tick = debut
    prochain_affichage = debut + 10
    while time.monotonic() - debut < duree_s:
        reste += par_tick
        a_envoyer = int(reste)
        reste -= a_envoyer
        for _ in range(a_envoyer):
            cle, trade = marche.trade()
            while True:
                try:
                    producteur.produce(TOPIC, key=cle, value=json.dumps(trade),
                                       on_delivery=rapport_livraison)
                    break
                except BufferError:          # file d'envoi pleine : on laisse Kafka la vider
                    producteur.poll(0.05)
            compteur_palier["envoyes"] += 1
        producteur.poll(0)
        envoyes = compteur_palier["envoyes"]

        maintenant = time.monotonic()
        if maintenant >= prochain_affichage:
            ecoule = maintenant - debut
            print(f"   {ecoule:5.0f} s | envoyés : {envoyes:>9} | débit réel : {envoyes / ecoule:8.0f} /s "
                  f"| livrés : {compteurs['livres']:>9} | erreurs : {compteurs['erreurs']}")
            prochain_affichage += 10

        prochain_tick += 1 / TICKS_PAR_SECONDE
        attente = prochain_tick - time.monotonic()
        if attente > 0:
            time.sleep(attente)
        else:
            prochain_tick = time.monotonic()   # en retard : le débit visé n'est plus tenable ici

    return compteur_palier["envoyes"], False


def heure_utc():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def main():
    parser = argparse.ArgumentParser(description="Test de montée en charge par paliers.")
    parser.add_argument("--paliers", default="500,1000,2000,4000,8000",
                        help="débits visés en trades par seconde, séparés par des virgules")
    parser.add_argument("--duree", type=int, default=180, help="durée de chaque palier en secondes")
    parser.add_argument("--symboles", type=int, default=50, help="nombre de symboles simulés")
    parser.add_argument("--scenario", default="4coeurs",
                        help="nom du scénario de ressources, recopié dans le CSV (ex. 4coeurs, 6coeurs)")
    args = parser.parse_args()
    paliers = [int(x) for x in args.paliers.split(",")]

    producteur = creer_producteur()
    marche = Marche(args.symboles)
    nouveau_fichier = not FICHIER_PALIERS.exists()

    print(f"Simulation « {args.scenario} » : paliers {paliers} trades/s, "
          f"{args.duree} s chacun, {args.symboles} symboles SIM.")
    print("Ctrl+C pour interrompre (le palier en cours est enregistré).\n")

    with open(FICHIER_PALIERS, "a", newline="", encoding="utf-8") as f:
        ecrivain = csv.writer(f)
        if nouveau_fichier:
            ecrivain.writerow(["scenario", "palier", "debit_vise", "debut_utc", "fin_utc",
                               "envoyes", "debit_reel"])
        for numero, debit in enumerate(paliers, start=1):
            print(f"Palier {numero}/{len(paliers)} : {debit} trades/s")
            debut = heure_utc()
            envoyes, duree, interrompu = jouer_palier(producteur, marche, debit, args.duree)
            fin = heure_utc()
            ecrivain.writerow([args.scenario, numero, debit, debut, fin, envoyes,
                               round(envoyes / duree) if duree > 0 else 0])
            f.flush()
            print(f"   -> {envoyes} envoyés en {duree:.0f} s, soit {envoyes / max(duree, 1e-9):.0f} trades/s\n")
            if interrompu:
                print("Interruption demandée : paliers suivants annulés.")
                break

    print("Envoi des derniers messages à Kafka (30 s maximum)...")
    restants = producteur.flush(30)
    print(f"Bilan : livrés {compteurs['livres']}, erreurs {compteurs['erreurs']}, "
          f"non livrés {restants}")
    if compteurs["erreurs"] or restants:
        sys.exit(1)


if __name__ == "__main__":
    try:
        main()
    except KafkaException as e:
        sys.exit(f"Kafka : {e}")
