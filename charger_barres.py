"""
Sprint 7, tâche 3 : chargement des barres de Kafka vers PostgreSQL.

Lit le topic barres et écrit chaque barre dans la table barres par upsert
(INSERT ... ON CONFLICT DO UPDATE), lot par lot.

Le topic contient deux sortes de barres pour une même clé : des barres provisoires
(fenêtre ouverte, republiées à chaque lot Spark) puis la barre définitive (fenêtre close).
Règle : une barre provisoire ne remplace jamais une barre définitive, quel que soit
l'ordre d'arrivée des messages. Une barre close en base est donc toujours la définitive.

Garantie : la position dans Kafka n'est validée qu'APRÈS l'écriture en base.
- si le chargeur s'arrête entre les deux, le lot est relu au redémarrage (au moins une fois) ;
- l'upsert rend cette relecture sans effet : une barre déjà écrite est remplacée, jamais dupliquée.
La table reflète donc exactement le topic, et peut être reconstruite en relisant le topic.

Connexion avec le rôle ecrivain_barres (SELECT, INSERT, UPDATE sur barres, rien d'autre).
Les paramètres viennent du fichier .env.

Lancement (dans WSL, venv activé) :
python charger_barres.py              # fonctionnement continu, Ctrl+C pour arrêter
python charger_barres.py --rejouer    # nouveau groupe Kafka : relit tout le topic (test d'idempotence)
"""

import argparse
import json
import os
import time
import uuid

import psycopg
from confluent_kafka import Consumer
from dotenv import load_dotenv

load_dotenv()

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "barres"
GROUPE = "chargeur-barres"          # groupe fixe : Kafka mémorise la position du chargeur
TAILLE_LOT = 500                    # messages lus au maximum avant une écriture en base
ATTENTE_LOT_S = 1.0                 # attente maximale pour remplir un lot
PERIODE_BILAN_S = 30

CONNEXION_PG = {
    "host": "localhost",
    "port": int(os.getenv("POSTGRES_PORT_HOTE", "15432")),
    "dbname": "pfe",
    "user": "ecrivain_barres",
    "password": os.getenv("ECRIVAIN_PASSWORD"),
}

# Les 17 champs d'une barre, dans l'ordre de COLONNES_BARRE (barres.py) et de la table
COLONNES = [
    "source", "classe_actif", "symbole", "horizon", "debut_fenetre", "fin_fenetre",
    "ouverture", "plus_haut", "plus_bas", "cloture",
    "volume", "montant_usd", "nb_trades", "volume_achat", "volume_vente", "vwap",
    "definitive",
]
CLE = ["source", "symbole", "horizon", "debut_fenetre"]

# Upsert : insère la barre, ou la remplace si sa clé existe déjà, SAUF si la barre en base
# est définitive et la nouvelle provisoire (condition WHERE) : la ligne est alors laissée intacte.
# RETURNING (xmax = 0) vaut vrai pour une insertion et faux pour une mise à jour ; une barre
# ignorée par la condition ne renvoie aucune ligne. On compte ainsi les trois cas.
UPSERT = f"""
    INSERT INTO barres ({", ".join(COLONNES)})
    VALUES ({", ".join(["%s"] * len(COLONNES))})
    ON CONFLICT ({", ".join(CLE)}) DO UPDATE SET
        {", ".join(f"{c} = EXCLUDED.{c}" for c in COLONNES if c not in CLE)},
        charge_le = now()
    WHERE barres.definitive = false OR EXCLUDED.definitive = true
    RETURNING (xmax = 0) AS insere
"""


def vers_ligne(message):
    """Transforme un message Kafka (JSON d'une barre) en tuple, dans l'ordre de COLONNES."""
    barre = json.loads(message.value())
    barre.setdefault("definitive", True)    # messages écrits avant le 16 novembre : tous définitifs
    return tuple(barre[c] for c in COLONNES)


def ecrire_lot(connexion, lignes):
    """Écrit un lot de barres en une transaction. Renvoie (insérées, mises à jour, ignorées)."""
    insere = maj = 0
    with connexion.transaction():
        with connexion.cursor() as curseur:
            curseur.executemany(UPSERT, lignes, returning=True)
            while True:
                resultat = curseur.fetchone()      # None : barre provisoire ignorée
                if resultat is not None:
                    insere += int(resultat[0])
                    maj += int(not resultat[0])
                if not curseur.nextset():
                    break
    return insere, maj, len(lignes) - insere - maj


def afficher_bilan(bilan, debut):
    duree = time.monotonic() - debut
    print(f"[{time.strftime('%H:%M:%S')}] lus : {bilan['lus']:>7} | insérées : {bilan['inserees']:>7} "
          f"| mises à jour : {bilan['maj']:>7} | ignorées : {bilan['ignorees']:>5} "
          f"| lots : {bilan['lots']:>5} | durée : {duree:>6.0f} s")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rejouer", action="store_true",
                        help="relit tout le topic avec un groupe neuf (test d'idempotence)")
    args = parser.parse_args()

    if not CONNEXION_PG["password"]:
        raise SystemExit("ECRIVAIN_PASSWORD manquant dans .env")

    groupe = f"{GROUPE}-rejeu-{uuid.uuid4()}" if args.rejouer else GROUPE
    consommateur = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": groupe,
        "auto.offset.reset": "earliest",      # premier lancement : tout l'historique du topic
        "enable.auto.commit": False,          # la position n'est validée qu'après l'écriture en base
    })
    consommateur.subscribe([TOPIC])
    connexion = psycopg.connect(**CONNEXION_PG)
    print(f"Chargeur démarré (groupe {groupe}). Ctrl+C pour arrêter.")

    bilan = dict(lus=0, inserees=0, maj=0, ignorees=0, lots=0)
    debut = dernier_bilan = time.monotonic()
    try:
        while True:
            messages = [m for m in consommateur.consume(TAILLE_LOT, ATTENTE_LOT_S) if not m.error()]
            if messages:
                insere, maj, ignore = ecrire_lot(connexion, [vers_ligne(m) for m in messages])   # 1. base
                consommateur.commit(asynchronous=False)                                           # 2. Kafka
                bilan["lus"] += len(messages)
                bilan["inserees"] += insere
                bilan["maj"] += maj
                bilan["ignorees"] += ignore
                bilan["lots"] += 1
            if time.monotonic() - dernier_bilan >= PERIODE_BILAN_S:
                afficher_bilan(bilan, debut)
                dernier_bilan = time.monotonic()
    except KeyboardInterrupt:
        print("\nArrêt demandé.")
    finally:
        afficher_bilan(bilan, debut)
        consommateur.close()
        connexion.close()


if __name__ == "__main__":
    main()