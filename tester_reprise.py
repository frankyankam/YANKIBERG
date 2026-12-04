"""
Test de reprise automatique de la chaîne temps réel.

Pour chaque service, le script simule un vrai plantage (le programme est tué brutalement,
sans pouvoir rien envoyer), puis mesure :
  1. le temps que met Docker à relancer le conteneur, sans aucune intervention ;
  2. le temps avant qu'arrive dans PostgreSQL une barre Binance dont la fenêtre commence
     APRÈS la panne : elle ne peut venir que de trades reçus après la panne, ce qui prouve
     que toute la chaîne produit de nouveau des données.
  Ce temps est comparé au délai normal de la chaîne sans panne, mesuré au début du test.

Services testés, l'un après l'autre : adaptateur-binance, chargeur, spark-pipeline,
adaptateur-finnhub (pour Finnhub, seule la relance est vérifiée : hors des heures de cotation
de New York, aucun trade n'arrive).

Lecture seule pour les données : le script ne modifie rien dans la base ni dans Kafka.

Lancement, depuis ~/projet_pfe, environnement virtuel activé, chaîne démarrée et Binance actif :
    python tester_reprise.py
"""

import json
import subprocess
import sys
import time
from datetime import datetime, timezone

import psycopg

from config_postgres import config_postgres

TUER_PROGRAMME = ["python", "/opt/ingestion/simuler_panne.py"]
TUER_SPARK = ["python3", "-c", (
    "import os, signal\n"
    "for p in os.listdir('/proc'):\n"
    "    if p.isdigit() and int(p) not in (1, os.getpid()):\n"
    "        try: c = open(f'/proc/{p}/cmdline','rb').read().replace(b'\\0', b' ').decode(errors='ignore')\n"
    "        except OSError: continue\n"
    "        if 'SparkSubmit' in c:\n"
    "            print('Processus tué : programme pilote Spark', flush=True); os.kill(int(p), signal.SIGKILL)\n"
)]

# (conteneur, commande de plantage, vérifier les données ?, délai maximal en secondes)
TESTS = [
    ("adaptateur-binance", TUER_PROGRAMME, True, 120),
    ("chargeur", TUER_PROGRAMME, True, 120),
    ("spark-pipeline", TUER_SPARK, True, 420),
    ("adaptateur-finnhub", TUER_PROGRAMME, False, 60),
]


def docker(*args):
    return subprocess.run(["docker", *args], capture_output=True, text=True)


def etat(conteneur):
    r = docker("inspect", "-f", "{{json .State}}|{{.RestartCount}}", conteneur)
    if r.returncode != 0:
        sys.exit(f"Conteneur {conteneur} introuvable : as-tu lancé passer_en_services.py puis docker compose up -d ?")
    state, relances = r.stdout.strip().rsplit("|", 1)
    return json.loads(state), int(relances)


def barres_binance_depuis(instant):
    """Nombre de barres Binance dont la fenêtre COMMENCE après cet instant, déjà chargées dans PostgreSQL.

    Critère strict : une telle barre ne peut être calculée qu'à partir de trades reçus APRÈS
    l'instant donné. Elle prouve que toute la chaîne (adaptateur, Spark, chargeur) fonctionne de
    nouveau, et pas seulement que des barres déjà en cours de traitement ont fini d'arriver.
    """
    with psycopg.connect(**config_postgres("pfe_admin")) as conn:
        return conn.execute("SELECT count(*) FROM barres WHERE source = 'binance' AND debut_fenetre >= %s",
                            (instant,)).fetchone()[0]


def delai_normal():
    """Délai, sans panne, entre un instant et l'arrivée en base d'une barre dont la fenêtre commence après."""
    print("=== délai normal, sans panne (référence) ===")
    debut = time.monotonic()
    instant = datetime.now(timezone.utc)
    while time.monotonic() - debut < 300:
        if barres_binance_depuis(instant) > 0:
            duree = time.monotonic() - debut
            print(f"  première barre d'une fenêtre postérieure chargée en {duree:.0f} s")
            return duree
        time.sleep(2)
    sys.exit("Aucune nouvelle barre en 5 minutes sans panne : la chaîne ne fonctionne pas, test arrêté.")


def tester(conteneur, commande, verifier_donnees, delai_max):
    print(f"\n=== {conteneur} ===")
    state, relances_avant = etat(conteneur)
    if not state["Running"]:
        print("  le conteneur ne tourne pas : test impossible")
        return conteneur, None, None, "non testé"

    debut = time.monotonic()
    instant_panne = datetime.now(timezone.utc)
    r = docker("exec", conteneur, *commande)
    print("  " + (r.stdout.strip() or r.stderr.strip() or "plantage simulé"))

    # 1. relance du conteneur par Docker
    duree_relance = None
    while time.monotonic() - debut < delai_max:
        state, relances = etat(conteneur)
        if relances > relances_avant and state["Running"]:
            duree_relance = time.monotonic() - debut
            break
        time.sleep(1)
    if duree_relance is None:
        print(f"  ÉCHEC : le conteneur n'a pas été relancé en {delai_max} s")
        return conteneur, None, None, "échec"
    print(f"  relancé par Docker en {duree_relance:.0f} s (relances : {relances_avant} -> {relances})")

    # 2. reprise des données
    if not verifier_donnees:
        return conteneur, duree_relance, None, "relancé"
    while time.monotonic() - debut < delai_max:
        if barres_binance_depuis(instant_panne) > 0:
            duree_donnees = time.monotonic() - debut
            print(f"  barre d'une fenêtre postérieure à la panne chargée {duree_donnees:.0f} s après la panne")
            return conteneur, duree_relance, duree_donnees, "réussi"
        time.sleep(2)
    print(f"  ÉCHEC : aucune nouvelle barre en {delai_max} s après la panne")
    return conteneur, duree_relance, None, "échec"


def main():
    if barres_binance_depuis(datetime(2000, 1, 1, tzinfo=timezone.utc)) == 0:
        sys.exit("Aucune barre Binance en base : démarre la chaîne avant le test.")
    reference = delai_normal()
    time.sleep(20)
    resultats = []
    for conteneur, commande, verifier, delai in TESTS:
        resultats.append(tester(conteneur, commande, verifier, delai))
        time.sleep(20)                     # laisse la chaîne se stabiliser avant le test suivant

    print("\nBilan du test de reprise")
    print(f"  délai normal sans panne : {reference:.0f} s "
          "(une barre de 10 s n'est définitive qu'après la fin de sa fenêtre et le watermark de 30 s)")
    print(f"  {'service':20} {'relance':>9} {'données':>9} {'surcoût':>9}  résultat")
    for nom, relance, donnees, resultat in resultats:
        r = f"{relance:.0f} s" if relance is not None else "-"
        d = f"{donnees:.0f} s" if donnees is not None else "-"
        s = f"{donnees - reference:+.0f} s" if donnees is not None else "-"
        print(f"  {nom:20} {r:>9} {d:>9} {s:>9}  {resultat}")
    print("  surcoût = délai après la panne moins le délai normal : le temps réellement perdu à cause de la panne")
   


if __name__ == "__main__":
    main()
