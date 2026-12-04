"""
Paramètres de connexion à Kafka, partagés par tous les programmes Python de la plateforme.

Chaque programme se connecte au port sécurisé (TLS + SCRAM) avec SON compte :
    from config_kafka import config_kafka
    producteur = Producer({**config_kafka("adaptateur"), "enable.idempotence": True})

Comptes et mot de passe correspondant :
    admin       KAFKA_ADMIN_PASSWORD        création des topics, comptes et droits ; outils de lecture
    adaptateur  KAFKA_ADAPTATEUR_PASSWORD   adaptateurs Binance et Finnhub, simulateur
    spark       KAFKA_SPARK_PASSWORD        (Spark utilise spark/config_kafka_spark.py)
    chargeur    KAFKA_CHARGEUR_PASSWORD     chargeur PostgreSQL

Deux façons de fonctionner, sans rien changer dans les programmes :
  - sur la machine : adresse localhost:9093, mots de passe lus dans .env ;
  - dans un conteneur Docker : docker-compose donne l'adresse interne (KAFKA_BOOTSTRAP=broker:19093)
    et le seul mot de passe utile, en variable d'environnement. Le conteneur ne voit jamais .env.

Les chemins sont calculés depuis l'emplacement de ce fichier : les programmes
fonctionnent quel que soit le dossier d'où on les lance.
"""

import os
from pathlib import Path

from dotenv import dotenv_values

RACINE = Path(__file__).resolve().parent
KAFKA_SECURISE = os.getenv("KAFKA_BOOTSTRAP", "localhost:9093")
CERTIFICAT_AUTORITE = Path(os.getenv("CA_PLATEFORME", RACINE / "certs" / "ca" / "ca.crt"))

MOTS_DE_PASSE = {
    "admin": "KAFKA_ADMIN_PASSWORD",
    "adaptateur": "KAFKA_ADAPTATEUR_PASSWORD",
    "spark": "KAFKA_SPARK_PASSWORD",
    "chargeur": "KAFKA_CHARGEUR_PASSWORD",
}


def config_kafka(compte):
    """Renvoie la configuration de connexion sécurisée pour ce compte."""
    if compte not in MOTS_DE_PASSE:
        raise ValueError(f"Compte Kafka inconnu : {compte} (attendus : {', '.join(MOTS_DE_PASSE)})")
    variable = MOTS_DE_PASSE[compte]
    # Dans un conteneur : variable d'environnement. Sur la machine : fichier .env.
    mot_de_passe = os.environ.get(variable) or dotenv_values(RACINE / ".env").get(variable)
    if not mot_de_passe:
        raise RuntimeError(f"{variable} absent de l'environnement et de .env : lance preparer_kafka_securite.py.")
    if not CERTIFICAT_AUTORITE.exists():
        raise RuntimeError(f"{CERTIFICAT_AUTORITE} introuvable : lance generer_certificats.py.")
    return {
        "bootstrap.servers": KAFKA_SECURISE,
        "security.protocol": "SASL_SSL",           # chiffrement TLS + authentification
        "sasl.mechanisms": "SCRAM-SHA-512",
        "sasl.username": compte,
        "sasl.password": mot_de_passe,
        "ssl.ca.location": str(CERTIFICAT_AUTORITE),   # vérifie que le broker est bien le nôtre
    }
