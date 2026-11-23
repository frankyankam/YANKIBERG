"""
Lit les messages d'un topic Kafka et affiche un résumé.

Lancement : python lire_topic.py trades-valides
            python lire_topic.py trades-rejetes --exemples 5
"""

import argparse
import json
import uuid
from collections import Counter

from confluent_kafka import Consumer

KAFKA_BOOTSTRAP = "localhost:9092"
ATTENTE_MAX_S = 5   # on s'arrête après 5 s sans nouveau message


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("topic")
    parser.add_argument("--exemples", type=int, default=3, help="nombre de messages affichés en entier")
    args = parser.parse_args()

    # Un groupe de consommateurs neuf à chaque lancement : on relit tout le topic depuis le début,
    # sans perturber aucun autre consommateur.
    consommateur = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": f"lecture-{uuid.uuid4()}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consommateur.subscribe([args.topic])

    total = 0
    par_partition = Counter()
    par_source = Counter()
    par_motif = Counter()
    champs_vus = Counter()
    exemples = []

    while True:
        message = consommateur.poll(ATTENTE_MAX_S)
        if message is None:
            break
        if message.error():
            print("Erreur :", message.error())
            continue
        total += 1
        par_partition[message.partition()] += 1
        trade = json.loads(message.value())
        par_source[trade.get("source")] += 1
        if "motif_rejet" in trade:
            par_motif[trade.get("motif_rejet")] += 1
        champs_vus[tuple(sorted(trade.keys()))] += 1
        if len(exemples) < args.exemples:
            exemples.append((message.key().decode() if message.key() else None, trade))

    consommateur.close()

    print(f"\n===== Topic {args.topic} =====")
    print(f"Messages lus        : {total}")
    print(f"Par partition       : {dict(sorted(par_partition.items()))}")
    print(f"Par source          : {dict(par_source)}")
    if par_motif:
        print(f"Par motif de rejet  : {dict(par_motif)}")
    print(f"Structures de message différentes : {len(champs_vus)}")
    for champs, nb in champs_vus.items():
        print(f"   {nb} messages avec {len(champs)} champs : {', '.join(champs)}")
    print("\nExemples :")
    for cle, trade in exemples:
        print(f"   clé = {cle} | {trade}")


if __name__ == "__main__":
    main()