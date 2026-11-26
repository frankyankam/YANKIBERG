"""
Étape A3 : tables et compte des actualités financières (DAG actualites_marches).

1. Génère dans .env, s'il manque : ACTUALITES_PG_PASSWORD.
2. PostgreSQL (base pfe, TLS vérifié, compte pfe_admin) :
     - table actualites : une ligne par actualité Finnhub (identifiant de Finnhub = clé, sans doublon) ;
     - table actualites_symboles : les symboles de la plateforme concernés par chaque actualité ;
     - compte « actualites » : écrit et purge ces deux tables, rien d'autre ;
     - lecteur_grafana peut les lire.
3. Vérifications :
     - la clé Finnhub (FINNHUB_API_KEY) est acceptée par l'API d'actualités ;
     - le compte actualites peut lire ses tables, mais ne peut pas modifier les barres.

Aucun secret n'est affiché. Relançable sans risque.

Lancement (racine du projet, conteneurs démarrés, venv activé) :
    python preparer_actualites.py
"""

import json
import os
import secrets
import sys
import urllib.error
import urllib.request
from pathlib import Path

import psycopg
from dotenv import dotenv_values
from psycopg import sql

from config_postgres import config_postgres

FICHIER_ENV = Path(".env")
FICHIER_EXEMPLE = Path(".env.example")

TABLES = """
CREATE TABLE IF NOT EXISTS actualites (
    id          bigint PRIMARY KEY,                -- identifiant de l'actualité chez Finnhub
    categorie   text NOT NULL CHECK (categorie IN ('crypto', 'general', 'entreprise')),
    publie_le   timestamptz NOT NULL,
    titre       text NOT NULL,
    resume      text,
    source      text,                              -- média d'origine (Reuters, CNBC...)
    url         text,
    recupere_le timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS actualites_publie_le ON actualites (publie_le DESC);
COMMENT ON TABLE actualites IS 'Actualités Finnhub collectées par le DAG Airflow actualites_marches, conservées 30 jours';

CREATE TABLE IF NOT EXISTS actualites_symboles (
    id      bigint NOT NULL REFERENCES actualites (id) ON DELETE CASCADE,
    symbole text   NOT NULL,                       -- symbole de la plateforme (NVDA, BTCUSDT...)
    PRIMARY KEY (id, symbole)
);
CREATE INDEX IF NOT EXISTS actualites_symboles_symbole ON actualites_symboles (symbole);
"""


def ajouter_lignes(fichier, lignes):
    contenu = fichier.read_text(encoding="utf-8") if fichier.exists() else ""
    if contenu and not contenu.endswith("\n"):
        contenu += "\n"
    fichier.write_text(contenu + "".join(l + "\n" for l in lignes), encoding="utf-8")


def main():
    if not FICHIER_ENV.exists():
        sys.exit("Pas de .env ici : lance le script depuis la racine du projet.")
    env = dotenv_values(FICHIER_ENV)
    if not env.get("FINNHUB_API_KEY"):
        sys.exit("FINNHUB_API_KEY absent de .env.")
    if not env.get("ACTUALITES_PG_PASSWORD"):
        ajouter_lignes(FICHIER_ENV, [f"ACTUALITES_PG_PASSWORD={secrets.token_hex(24)}"])
        os.chmod(FICHIER_ENV, 0o600)
        print("Ajouté à .env : ACTUALITES_PG_PASSWORD")
    exemple = dotenv_values(FICHIER_EXEMPLE) if FICHIER_EXEMPLE.exists() else {}
    if "ACTUALITES_PG_PASSWORD" not in exemple:
        ajouter_lignes(FICHIER_EXEMPLE, ["ACTUALITES_PG_PASSWORD="])
    env = dotenv_values(FICHIER_ENV)

    with psycopg.connect(**config_postgres("pfe_admin"), autocommit=True) as conn:
        mdp = sql.Literal(env["ACTUALITES_PG_PASSWORD"])
        existe = conn.execute("SELECT 1 FROM pg_roles WHERE rolname = 'actualites'").fetchone()
        conn.execute(sql.SQL("{} ROLE actualites WITH LOGIN PASSWORD {}").format(
            sql.SQL("ALTER" if existe else "CREATE"), mdp))
        conn.execute(TABLES)
        for ordre in [
            "GRANT CONNECT ON DATABASE pfe TO actualites",
            "GRANT USAGE ON SCHEMA public TO actualites",
            "GRANT SELECT, INSERT, DELETE ON actualites, actualites_symboles TO actualites",
            "GRANT SELECT ON actualites, actualites_symboles TO lecteur_grafana",
        ]:
            conn.execute(ordre)
    print("PostgreSQL : tables actualites et actualites_symboles, compte actualites prêts.")

    print("\nVérifications :")
    echecs = 0
    requete = urllib.request.Request("https://finnhub.io/api/v1/news?category=crypto",
                                     headers={"X-Finnhub-Token": env["FINNHUB_API_KEY"]})
    try:
        with urllib.request.urlopen(requete, timeout=20) as reponse:
            nombre = len(json.load(reponse))
        print(f"  OK      Finnhub accepte la clé : {nombre} actualités crypto disponibles")
    except urllib.error.HTTPError as e:
        echecs += 1
        print(f"  ERREUR  Finnhub refuse la requête (HTTP {e.code})")
    except OSError as e:
        echecs += 1
        print(f"  ERREUR  Finnhub injoignable : {e}")

    parametres = {**config_postgres("pfe_admin"), "user": "actualites",
                  "password": env["ACTUALITES_PG_PASSWORD"]}
    with psycopg.connect(**parametres) as conn:
        nombre, = conn.execute("SELECT count(*) FROM actualites").fetchone()
        print(f"  OK      le compte actualites lit sa table ({nombre} actualités)")
        try:
            with conn.transaction():
                conn.execute("DELETE FROM barres WHERE false")
            echecs += 1
            print("  ERREUR  le compte actualites peut modifier barres")
        except psycopg.errors.InsufficientPrivilege:
            print("  OK      le compte actualites ne peut pas modifier barres")
    if echecs:
        sys.exit(f"\n{echecs} vérification(s) en échec.")
    print("\nActualités prêtes. Étape suivante : docker compose up -d")


if __name__ == "__main__":
    main()
