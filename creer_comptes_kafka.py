"""
Étape S2a, après le redémarrage de Kafka : crée les comptes SCRAM et vérifie le port sécurisé.

1. Crée (ou met à jour) les quatre comptes Kafka avec les mots de passe de .env.
   Pendant la migration, la création passe par l'ancien port 9092 (sans sécurité),
   qui reste ouvert jusqu'à l'étape S2c.
2. Vérifie sur le nouveau port 9093 (TLS + SCRAM) :
     - chaque compte se connecte avec son mot de passe ;
     - un mauvais mot de passe est refusé ;
     - une connexion sans TLS est refusée.

Aucun mot de passe n'est affiché. Relançable sans risque (les comptes sont mis à jour).

Lancement (racine du projet, venv activé, Kafka redémarré avec la nouvelle configuration) :
    python creer_comptes_kafka.py
"""

import sys

from confluent_kafka import KafkaException
from confluent_kafka.admin import (AdminClient, ScramCredentialInfo, ScramMechanism,
                                   UserScramCredentialUpsertion)
from dotenv import dotenv_values

ANCIEN_PORT = "localhost:9092"      # sans sécurité : sert uniquement à créer les comptes
PORT_SECURISE = "localhost:9093"    # TLS + SCRAM
CERTIFICAT_AUTORITE = "certs/ca/ca.crt"
ITERATIONS = 8192                   # minimum accepté par Kafka : 4096

COMPTES = {
    "admin": "KAFKA_ADMIN_PASSWORD",
    "adaptateur": "KAFKA_ADAPTATEUR_PASSWORD",
    "spark": "KAFKA_SPARK_PASSWORD",
    "chargeur": "KAFKA_CHARGEUR_PASSWORD",
}


def config_securisee(utilisateur, mot_de_passe, erreurs):
    return {
        "bootstrap.servers": PORT_SECURISE,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "SCRAM-SHA-512",
        "sasl.username": utilisateur,
        "sasl.password": mot_de_passe,
        "ssl.ca.location": CERTIFICAT_AUTORITE,          # notre autorité : vérifie le certificat du broker
        "error_cb": lambda e: erreurs.append(str(e)),
        "log_level": 2,                                  # n'affiche que les erreurs graves
    }


def tenter_connexion(config, erreurs):
    """Renvoie True si le client obtient la liste des topics."""
    try:
        AdminClient(config).list_topics(timeout=10)
        return True
    except KafkaException as e:
        erreurs.append(str(e))
        return False


def main():
    env = dotenv_values(".env")
    manquants = [var for var in COMPTES.values() if not env.get(var)]
    if manquants:
        sys.exit(f"Absents de .env : {', '.join(manquants)}. Lance d'abord preparer_kafka_securite.py.")

    # 1. Création des comptes par l'ancien port
    admin = AdminClient({"bootstrap.servers": ANCIEN_PORT, "log_level": 2})
    try:
        admin.list_topics(timeout=10)
    except KafkaException:
        sys.exit(f"Kafka injoignable sur {ANCIEN_PORT} : le conteneur broker tourne-t-il ? (docker compose ps)")
    alterations = [
        UserScramCredentialUpsertion(nom, ScramCredentialInfo(ScramMechanism.SCRAM_SHA_512, ITERATIONS),
                                     env[var].encode())
        for nom, var in COMPTES.items()
    ]
    for nom, futur in admin.alter_user_scram_credentials(alterations).items():
        try:
            futur.result(timeout=30)
            print(f"Compte créé ou mis à jour : {nom}")
        except Exception as e:
            sys.exit(f"Échec pour le compte {nom} : {type(e).__name__} {e}")

    # 2. Vérifications sur le port sécurisé
    print("\nVérifications sur le port sécurisé 9093 :")
    echecs = 0
    for nom, var in COMPTES.items():
        erreurs = []
        if tenter_connexion(config_securisee(nom, env[var], erreurs), erreurs):
            print(f"  OK      {nom} se connecte (TLS + SCRAM)")
        else:
            print(f"  ERREUR  {nom} ne se connecte pas : {erreurs[-1] if erreurs else 'raison inconnue'}")
            echecs += 1

    erreurs = []
    if tenter_connexion(config_securisee("adaptateur", "mauvais-mot-de-passe", erreurs), erreurs):
        print("  ERREUR  un mauvais mot de passe a été ACCEPTÉ")
        echecs += 1
    else:
        print("  OK      un mauvais mot de passe est refusé")

    erreurs = []
    sans_tls = {"bootstrap.servers": PORT_SECURISE, "log_level": 2,
                "error_cb": lambda e: erreurs.append(str(e))}
    if tenter_connexion(sans_tls, erreurs):
        print("  ERREUR  une connexion sans TLS ni compte a été ACCEPTÉE")
        echecs += 1
    else:
        print("  OK      une connexion sans TLS ni compte est refusée")

    if echecs:
        sys.exit(f"\n{echecs} vérification(s) en échec.")
    print("\nPort sécurisé opérationnel. L'ancien port 9092 reste ouvert jusqu'à la fin de la migration.")


if __name__ == "__main__":
    main()
