"""
Étape A1 : préparation d'Airflow, à lancer une fois avant le premier démarrage.

1. Génère dans .env les secrets d'Airflow s'ils manquent (rien n'est remplacé) :
     AIRFLOW_DB_PASSWORD     mot de passe du compte PostgreSQL « airflow »
     AIRFLOW_ADMIN_PASSWORD  mot de passe du compte « admin » de l'interface Airflow
     AIRFLOW_FERNET_KEY      clé qui chiffre les mots de passe enregistrés dans Airflow
     AIRFLOW_JWT_SECRET      clé qui signe les jetons échangés entre les composants d'Airflow
     AIRFLOW_SECRET_KEY      clé qui signe les sessions de l'interface web
   et AIRFLOW_UID (ton numéro d'utilisateur Linux, pour que les journaux t'appartiennent).
   Les noms sont ajoutés à .env.example, sans les valeurs.
2. Crée dans PostgreSQL (connexion TLS vérifiée, compte pfe_admin) :
     - le compte « airflow » ;
     - la base « airflow », qui lui appartient : elle contient les métadonnées d'Airflow
       (DAG, exécutions, journaux de tâches), séparées des données de marché (base pfe).
   Si le compte existe déjà, son mot de passe est simplement réaligné sur .env.
3. Crée les dossiers airflow/dags et airflow/logs.

Aucun secret n'est affiché. Le script peut être relancé sans risque.

Lancement (racine du projet, conteneur postgres démarré, venv activé) :
    python preparer_airflow.py
"""

import os
import secrets
import sys
from pathlib import Path

import psycopg
from cryptography.fernet import Fernet
from dotenv import dotenv_values
from psycopg import sql

from config_postgres import config_postgres

FICHIER_ENV = Path(".env")
FICHIER_EXEMPLE = Path(".env.example")
DOSSIERS = [Path("airflow/dags"), Path("airflow/logs")]

SECRETS = {
    "AIRFLOW_DB_PASSWORD": lambda: secrets.token_hex(24),
    "AIRFLOW_ADMIN_PASSWORD": lambda: secrets.token_hex(24),
    "AIRFLOW_FERNET_KEY": lambda: Fernet.generate_key().decode(),
    "AIRFLOW_JWT_SECRET": lambda: secrets.token_hex(32),
    "AIRFLOW_SECRET_KEY": lambda: secrets.token_hex(32),
}


def ajouter_lignes(fichier, lignes):
    """Ajoute des lignes à la fin d'un fichier, en s'assurant qu'il finit par un saut de ligne."""
    contenu = fichier.read_text(encoding="utf-8") if fichier.exists() else ""
    if contenu and not contenu.endswith("\n"):
        contenu += "\n"
    fichier.write_text(contenu + "".join(l + "\n" for l in lignes), encoding="utf-8")


def main():
    if not FICHIER_ENV.exists():
        sys.exit("Pas de .env ici : lance le script depuis la racine du projet.")

    # 1. Secrets dans .env
    env = dotenv_values(FICHIER_ENV)
    nouveaux = [f"{nom}={generer()}" for nom, generer in SECRETS.items() if not env.get(nom)]
    if not env.get("AIRFLOW_UID"):
        nouveaux.append(f"AIRFLOW_UID={os.getuid()}")
    if nouveaux:
        ajouter_lignes(FICHIER_ENV, nouveaux)
        os.chmod(FICHIER_ENV, 0o600)
        print(f"Ajouté à .env : {', '.join(l.split('=', 1)[0] for l in nouveaux)}")
    else:
        print("Secrets d'Airflow déjà présents dans .env.")
    exemple = dotenv_values(FICHIER_EXEMPLE) if FICHIER_EXEMPLE.exists() else {}
    absents = [nom for nom in [*SECRETS, "AIRFLOW_UID"] if nom not in exemple]
    if absents:
        ajouter_lignes(FICHIER_EXEMPLE, [f"{nom}=" for nom in absents])
        print(f"Noms ajoutés à .env.example : {', '.join(absents)}")
    env = dotenv_values(FICHIER_ENV)

    # 2. Compte et base dans PostgreSQL. CREATE DATABASE ne peut pas s'exécuter dans une
    #    transaction : la connexion est donc en mode autocommit.
    with psycopg.connect(**config_postgres("pfe_admin"), autocommit=True) as conn:
        mdp = sql.Literal(env["AIRFLOW_DB_PASSWORD"])
        if conn.execute("SELECT 1 FROM pg_roles WHERE rolname = 'airflow'").fetchone():
            conn.execute(sql.SQL("ALTER ROLE airflow WITH LOGIN PASSWORD {}").format(mdp))
            print("Compte PostgreSQL « airflow » : existait déjà, mot de passe réaligné sur .env.")
        else:
            conn.execute(sql.SQL("CREATE ROLE airflow WITH LOGIN PASSWORD {}").format(mdp))
            print("Compte PostgreSQL « airflow » créé.")
        if conn.execute("SELECT 1 FROM pg_database WHERE datname = 'airflow'").fetchone():
            print("Base « airflow » : existait déjà.")
        else:
            conn.execute("CREATE DATABASE airflow OWNER airflow")
            print("Base « airflow » créée (propriétaire : airflow).")
        # Personne d'autre ne peut se connecter à la base d'Airflow
        conn.execute("REVOKE ALL ON DATABASE airflow FROM PUBLIC")

    # Vérification : le compte airflow se connecte à sa base, en TLS vérifié
    parametres = {**config_postgres("pfe_admin"), "user": "airflow",
                  "password": env["AIRFLOW_DB_PASSWORD"], "dbname": "airflow"}
    with psycopg.connect(**parametres) as conn:
        chiffre, version = conn.execute(
            "SELECT ssl, version FROM pg_stat_ssl WHERE pid = pg_backend_pid()").fetchone()
    print(f"Vérification : le compte airflow se connecte à sa base ({version if chiffre else 'NON CHIFFRÉ'}).")
    # Cloisonnement : le compte airflow ne doit pas pouvoir ouvrir la base des données de marché
    try:
        psycopg.connect(**{**parametres, "dbname": "pfe"}).close()
        print("ATTENTION : le compte airflow peut se connecter à la base pfe.")
    except psycopg.OperationalError:
        print("Vérification : le compte airflow ne peut pas se connecter à la base pfe (cloisonnement).")

    # 3. Dossiers d'Airflow
    for dossier in DOSSIERS:
        dossier.mkdir(parents=True, exist_ok=True)
    print("Dossiers airflow/dags et airflow/logs prêts.")
    print("\nÉtape suivante : docker compose up -d")


if __name__ == "__main__":
    main()
