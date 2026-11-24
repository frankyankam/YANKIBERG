"""
Étape S3 : donne à chaque compte Kafka uniquement les droits dont il a besoin (ACL),
puis vérifie que tout le reste est refusé.

Droits accordés (tout ce qui n'est pas listé est refusé par Kafka) :
  adaptateur  écrire dans trades-bruts
  spark       lire trades-bruts et trades-valides ;
              écrire dans trades-valides, trades-rejetes et barres ;
              utiliser les groupes de lecture « spark-kafka-source-… » créés par Spark
  chargeur    lire barres avec le groupe chargeur-barres
  admin       super-utilisateur, déclaré dans docker-compose.yaml (KAFKA_SUPER_USERS)

Vérifications, toutes sans effet sur les données :
  - chaque compte ne voit que ses propres topics ;
  - le compte adaptateur ne peut pas créer de topic ;
  - le compte chargeur ne peut pas lire trades-bruts.

Relançable sans risque : une règle déjà présente n'est pas dupliquée.

Lancement (racine du projet, Kafka redémarré avec l'autorisation activée) :
    python configurer_droits_kafka.py
"""

import sys
import uuid

from confluent_kafka import Consumer, KafkaException, TopicPartition
from confluent_kafka.admin import (AclBinding, AclOperation, AclPermissionType, AdminClient,
                                   NewTopic, ResourcePatternType, ResourceType)

from config_kafka import config_kafka

TOPIC, GROUPE = ResourceType.TOPIC, ResourceType.GROUP
EXACT, PREFIXE = ResourcePatternType.LITERAL, ResourcePatternType.PREFIXED
LIRE, ECRIRE = AclOperation.READ, AclOperation.WRITE

# (compte, type de ressource, nom, nom exact ou préfixe, opération)
DROITS = [
    ("adaptateur", TOPIC, "trades-bruts", EXACT, ECRIRE),
    ("spark", TOPIC, "trades-bruts", EXACT, LIRE),
    ("spark", TOPIC, "trades-valides", EXACT, LIRE),
    ("spark", TOPIC, "trades-valides", EXACT, ECRIRE),
    ("spark", TOPIC, "trades-rejetes", EXACT, ECRIRE),
    ("spark", TOPIC, "barres", EXACT, ECRIRE),
    ("spark", GROUPE, "spark-kafka-source-", PREFIXE, LIRE),
    ("chargeur", TOPIC, "barres", EXACT, LIRE),
    ("chargeur", GROUPE, "chargeur-barres", EXACT, LIRE),
]

# Topics que chaque compte doit voir (un droit de lecture ou d'écriture donne aussi le droit de voir)
VISIBLES = {
    "adaptateur": {"trades-bruts"},
    "spark": {"trades-bruts", "trades-valides", "trades-rejetes", "barres"},
    "chargeur": {"barres"},
    "admin": {"trades-bruts", "trades-valides", "trades-rejetes", "barres"},
}


def creer_droits(admin):
    regles = [AclBinding(type_, nom, motif, f"User:{compte}", "*", operation, AclPermissionType.ALLOW)
              for compte, type_, nom, motif, operation in DROITS]
    for regle, futur in admin.create_acls(regles).items():
        futur.result(timeout=30)
        print(f"  autorisé : {regle.principal[5:]:<10} {regle.operation.name:<5} "
              f"{regle.restype.name.lower()} {regle.name}{'*' if regle.resource_pattern_type == PREFIXE else ''}")


def topics_visibles(compte):
    metadonnees = AdminClient({**config_kafka(compte), "log_level": 2}).list_topics(timeout=15)
    return {t for t in metadonnees.topics if not t.startswith("__")}


def creation_refusee(compte):
    """Tente de créer un topic : doit être refusé (aucun topic n'est créé)."""
    admin = AdminClient({**config_kafka(compte), "log_level": 2})
    futur = admin.create_topics([NewTopic(f"test-interdit-{uuid.uuid4().hex[:6]}", 1, 1)])
    try:
        list(futur.values())[0].result(timeout=15)
        return False
    except KafkaException as e:
        return "AUTHORIZATION" in e.args[0].name()


def lecture_refusee(compte, topic, groupe):
    """Tente de lire le début d'une partition, sans rejoindre de groupe ni rien enregistrer."""
    erreurs = []
    consommateur = Consumer({**config_kafka(compte), "group.id": groupe, "log_level": 2,
                             "enable.auto.commit": False, "auto.offset.reset": "earliest",
                             "error_cb": lambda e: erreurs.append(e.name())})
    consommateur.assign([TopicPartition(topic, 0)])
    try:
        for _ in range(10):
            message = consommateur.poll(1.0)
            if any("AUTHORIZATION" in nom for nom in erreurs):
                return True
            if message is None:
                continue
            if message.error():
                return "AUTHORIZATION" in message.error().name()
            return False                                   # un message a été lu : pas refusé
        return False
    finally:
        consommateur.close()


def main():
    admin = AdminClient({**config_kafka("admin"), "log_level": 2})
    print("Création des droits :")
    creer_droits(admin)

    print("\nVérifications :")
    echecs = 0
    for compte, attendus in VISIBLES.items():
        vus = topics_visibles(compte)
        # admin voit tout (y compris d'éventuels anciens topics) ; les autres, exactement leurs topics
        ok = attendus <= vus if compte == "admin" else vus == attendus
        echecs += not ok
        print(f"  {'OK    ' if ok else 'ERREUR'}  {compte:<10} voit : {', '.join(sorted(vus)) or 'aucun topic'}")

    ok = creation_refusee("adaptateur")
    echecs += not ok
    print(f"  {'OK    ' if ok else 'ERREUR'}  adaptateur ne peut pas créer de topic")

    ok = lecture_refusee("chargeur", "trades-bruts", "chargeur-barres")
    echecs += not ok
    print(f"  {'OK    ' if ok else 'ERREUR'}  chargeur ne peut pas lire trades-bruts")

    if echecs:
        sys.exit(f"\n{echecs} vérification(s) en échec.")
    print("\nDroits en place : chaque compte ne peut faire que son travail.")


if __name__ == "__main__":
    main()
