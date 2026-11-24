"""
Étape S2a, avant le redémarrage de Kafka : prépare les fichiers de sécurité.

1. Ajoute à .env les mots de passe des comptes Kafka s'ils n'y sont pas encore
   (48 caractères aléatoires chacun), et leurs noms seuls à .env.example :
     KAFKA_ADMIN_PASSWORD        compte d'administration (création de topics, comptes, droits)
     KAFKA_ADAPTATEUR_PASSWORD   adaptateurs Binance et Finnhub, simulateur
     KAFKA_SPARK_PASSWORD        pipeline Spark
     KAFKA_CHARGEUR_PASSWORD     chargeur PostgreSQL
2. Écrit certs/kafka/keystore_creds : le mot de passe du fichier kafka.p12, que l'image
   Docker de Kafka lit au démarrage (le mot de passe n'apparaît donc pas dans docker-compose).
3. Écrit kafka/kafka_server_jaas.conf : indique à Kafka d'accepter l'authentification SCRAM.
   Ce fichier ne contient aucun secret : les comptes sont stockés dans Kafka lui-même.

Aucune valeur secrète n'est affichée. Le script peut être relancé sans risque :
il ne remplace jamais un mot de passe déjà présent dans .env.

Lancement (racine du projet, venv activé) :
    python preparer_kafka_securite.py
"""

import os
import secrets
import sys
from pathlib import Path

from dotenv import dotenv_values

COMPTES = ["KAFKA_ADMIN_PASSWORD", "KAFKA_ADAPTATEUR_PASSWORD",
           "KAFKA_SPARK_PASSWORD", "KAFKA_CHARGEUR_PASSWORD"]
FICHIER_ENV = Path(".env")
FICHIER_EXEMPLE = Path(".env.example")
FICHIER_P12 = Path("certs/kafka/kafka.p12")
FICHIER_CREDS = Path("certs/kafka/keystore_creds")
FICHIER_JAAS = Path("kafka/kafka_server_jaas.conf")

JAAS = """\
// Configuration JAAS du broker Kafka.
// Active l'authentification SCRAM côté serveur. Aucun mot de passe ici :
// les comptes SCRAM sont enregistrés dans les métadonnées de Kafka (creer_comptes_kafka.py).
KafkaServer {
    org.apache.kafka.common.security.scram.ScramLoginModule required;
};
"""


def ajouter_lignes(fichier, lignes):
    """Ajoute des lignes à la fin d'un fichier, en s'assurant qu'il finit par un saut de ligne."""
    contenu = fichier.read_text(encoding="utf-8") if fichier.exists() else ""
    if contenu and not contenu.endswith("\n"):
        contenu += "\n"
    fichier.write_text(contenu + "".join(l + "\n" for l in lignes), encoding="utf-8")


def main():
    if not FICHIER_ENV.exists():
        sys.exit("Pas de .env ici : lance le script depuis la racine du projet.")
    if not FICHIER_P12.exists():
        sys.exit(f"{FICHIER_P12} introuvable : lance d'abord generer_certificats.py.")
    env = dotenv_values(FICHIER_ENV)
    if not env.get("KAFKA_KEYSTORE_PASSWORD"):
        sys.exit("KAFKA_KEYSTORE_PASSWORD absent de .env.")

    # 1. Mots de passe des comptes Kafka
    manquants = [nom for nom in COMPTES if not env.get(nom)]
    if manquants:
        ajouter_lignes(FICHIER_ENV, [f"{nom}={secrets.token_hex(24)}" for nom in manquants])
        os.chmod(FICHIER_ENV, 0o600)
        print(f"Mots de passe générés dans .env : {', '.join(manquants)}")
    else:
        print("Mots de passe des comptes Kafka déjà présents dans .env.")
    exemple = dotenv_values(FICHIER_EXEMPLE) if FICHIER_EXEMPLE.exists() else {}
    absents_exemple = [nom for nom in COMPTES if nom not in exemple]
    if absents_exemple:
        ajouter_lignes(FICHIER_EXEMPLE, [f"{nom}=" for nom in absents_exemple])
        print(f"Noms ajoutés à .env.example : {', '.join(absents_exemple)}")

    # 2. Fichier du mot de passe de kafka.p12, lu par l'image Docker de Kafka
    FICHIER_CREDS.write_text(env["KAFKA_KEYSTORE_PASSWORD"], encoding="utf-8")
    os.chmod(FICHIER_CREDS, 0o600)
    print(f"Mot de passe du keystore écrit dans {FICHIER_CREDS}")

    # 3. Configuration JAAS du broker (sans secret, versionnée avec le projet)
    FICHIER_JAAS.parent.mkdir(exist_ok=True)
    FICHIER_JAAS.write_text(JAAS, encoding="utf-8")
    print(f"Configuration SCRAM du broker écrite dans {FICHIER_JAAS}")

    print("\nPrêt. Étape suivante : modifier docker-compose.yaml puis redémarrer Kafka.")


if __name__ == "__main__":
    main()
