"""
Configuration commune des connexions à PostgreSQL, chiffrées par TLS.

Chaque programme Python qui se connecte à la base appelle config_postgres("<compte>")
et passe le résultat à psycopg.connect(**...). Ainsi les règles de sécurité sont écrites
une seule fois, ici :

  sslmode = verify-full   la connexion est chiffrée ET le client vérifie le serveur :
                          1. son certificat doit être signé par notre autorité (certs/ca/ca.crt) ;
                          2. le nom appelé (localhost, ou postgres dans Docker) doit figurer
                             dans ce certificat.
                          Un faux serveur ne peut pas présenter un tel certificat : le client
                          refuse alors la connexion AVANT d'envoyer son mot de passe.
  sslrootcert             le certificat de notre autorité, la seule à laquelle on fait confiance.

Deux façons de fonctionner, sans rien changer dans les programmes :
  - sur la machine : localhost:15432, mots de passe lus dans .env ;
  - dans un conteneur Docker : docker-compose donne POSTGRES_HOTE=postgres, POSTGRES_PORT=5432
    et le seul mot de passe utile, en variable d'environnement. Le conteneur ne voit jamais .env.
"""

import os
from pathlib import Path

from dotenv import load_dotenv

RACINE = Path(__file__).resolve().parent
load_dotenv(RACINE / ".env")           # sans effet dans un conteneur, où .env n'est pas monté

HOTE = os.getenv("POSTGRES_HOTE", "localhost")     # nom présent dans le certificat de PostgreSQL
BASE = "pfe"
CERTIFICAT_AUTORITE = Path(os.getenv("CA_PLATEFORME", RACINE / "certs" / "ca" / "ca.crt"))

MOTS_DE_PASSE = {
    "pfe_admin": "POSTGRES_PASSWORD",          # propriétaire de la base (administration)
    "ecrivain_barres": "ECRIVAIN_PASSWORD",    # chargeur : lit, insère, met à jour les barres
    "lecteur_grafana": "LECTEUR_PASSWORD",     # Grafana : lecture seule
}


def config_postgres(compte, mot_de_passe=None, port=None):
    """Paramètres de connexion psycopg pour un compte.

    mot_de_passe : à préciser seulement pour tester un mot de passe qui n'est pas encore
                   dans .env (cas de changer_mots_de_passe_pg.py) ; sinon lu dans
                   l'environnement ou dans .env.
    """
    if compte not in MOTS_DE_PASSE:
        raise ValueError(f"Compte PostgreSQL inconnu : {compte} (attendus : {', '.join(MOTS_DE_PASSE)})")
    if mot_de_passe is None:
        mot_de_passe = os.getenv(MOTS_DE_PASSE[compte])
    if not mot_de_passe:
        raise ValueError(f"{MOTS_DE_PASSE[compte]} manquant dans l'environnement et dans .env")
    if not CERTIFICAT_AUTORITE.exists():
        raise FileNotFoundError(f"Certificat de l'autorité introuvable : {CERTIFICAT_AUTORITE}")
    port_defaut = os.getenv("POSTGRES_PORT") or os.getenv("POSTGRES_PORT_HOTE", "15432")
    return {
        "host": HOTE,
        "port": int(port or port_defaut),
        "dbname": BASE,
        "user": compte,
        "password": mot_de_passe,
        "sslmode": "verify-full",
        "sslrootcert": str(CERTIFICAT_AUTORITE),
        "connect_timeout": 10,
    }
