"""
Création des topics du pipeline en deux étages (sprint 6, tâche 4).

  trades-valides : trades contrôlés et dédoublonnés (sortie de l'étage 1)
  trades-rejetes : trades qui violent une règle de qualité, avec leur motif
  barres         : barres de prix définitives (sortie de l'étage 2)

Le script ne recrée pas un topic qui existe déjà : on peut le relancer sans risque.

Lancement : python creer_topics.py
"""

from confluent_kafka.admin import AdminClient, NewTopic

KAFKA_BOOTSTRAP = "localhost:9092"
REPLICATION = 1   # un seul broker dans l'environnement de développement

# nom du topic : nombre de partitions
TOPICS = {
    "trades-valides": 3,   # même volume et même clé (symbole) que trades-bruts
    "barres": 3,           # clé = symbole : les barres d'un symbole restent dans l'ordre
    "trades-rejetes": 1,   # très peu de messages
}


def main():
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})

    # 1. Topics déjà présents
    existants = admin.list_topics(timeout=10).topics

    a_creer = [
        NewTopic(nom, num_partitions=partitions, replication_factor=REPLICATION)
        for nom, partitions in TOPICS.items()
        if nom not in existants
    ]
    for nom in TOPICS:
        if nom in existants:
            print(f"déjà présent : {nom}")

    # 2. Création des topics manquants
    if a_creer:
        resultats = admin.create_topics(a_creer)
        for nom, futur in resultats.items():
            try:
                futur.result()   # attend la réponse du broker
                print(f"créé         : {nom}")
            except Exception as erreur:
                print(f"ÉCHEC        : {nom} ({erreur})")

    # 3. Vérification : relecture de l'état réel dans Kafka
    print("\nÉtat des topics dans Kafka :")
    topics = admin.list_topics(timeout=10).topics
    for nom in ["trades-bruts", *TOPICS]:
        if nom in topics:
            print(f"   {nom:<16} {len(topics[nom].partitions)} partition(s)")
        else:
            print(f"   {nom:<16} ABSENT")


if __name__ == "__main__":
    main()