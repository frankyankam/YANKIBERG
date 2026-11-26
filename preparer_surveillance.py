"""
Étape A2 : comptes et table de la surveillance de la plateforme (DAG sante_plateforme).

1. Génère dans .env, s'ils manquent : KAFKA_SURVEILLANCE_PASSWORD, SURVEILLANCE_PG_PASSWORD.
2. PostgreSQL (base pfe, connexion TLS vérifiée, compte pfe_admin) :
     - table sante_plateforme : un résultat de contrôle par ligne (service, état, détail) ;
     - compte « surveillance » : lit la table barres (fraîcheur des données), écrit et purge
       sante_plateforme ; rien d'autre ;
     - lecteur_grafana peut lire sante_plateforme (affichage et alertes dans Grafana).
3. Kafka (compte admin) :
     - compte SCRAM « surveillance » ;
     - droit DESCRIBE sur les 4 topics : voir qu'ils existent et lire leurs positions de fin,
       SANS pouvoir lire ni écrire un seul message.
4. Vérifications :
     - surveillance lit barres, mais ne peut pas y écrire ;
     - surveillance voit les 4 topics, mais ne peut pas lire trades-bruts.

Aucun secret n'est affiché. Relançable sans risque.

Lancement (racine du projet, conteneurs démarrés, venv activé) :
    python preparer_surveillance.py
"""

import os
import secrets
import sys
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import (AclBinding, AclOperation, AclPermissionType, AdminClient,
                                   ResourcePatternType, ResourceType, ScramCredentialInfo,
                                   ScramMechanism, UserScramCredentialUpsertion)
from dotenv import dotenv_values
from psycopg import sql

from config_kafka import config_kafka
from config_postgres import config_postgres

FICHIER_ENV = Path(".env")
FICHIER_EXEMPLE = Path(".env.example")
SECRETS = ["KAFKA_SURVEILLANCE_PASSWORD", "SURVEILLANCE_PG_PASSWORD"]
TOPICS = ["trades-bruts", "trades-valides", "trades-rejetes", "barres"]

TABLE = """
CREATE TABLE IF NOT EXISTS sante_plateforme (
    id          bigserial PRIMARY KEY,
    controle_le timestamptz NOT NULL DEFAULT now(),
    execution   text,                       -- exécution Airflow qui a fait le contrôle
    service     text NOT NULL,              -- kafka, spark, postgres, grafana
    etat        text NOT NULL CHECK (etat IN ('ok', 'alerte', 'panne')),
    mesure      double precision,           -- valeur chiffrée du contrôle (ex. : âge en secondes)
    detail      text NOT NULL
);
CREATE INDEX IF NOT EXISTS sante_plateforme_service_date ON sante_plateforme (service, controle_le DESC);
COMMENT ON TABLE sante_plateforme IS 'Résultats des contrôles de santé (DAG Airflow sante_plateforme), conservés 7 jours';
"""


def ajouter_lignes(fichier, lignes):
    contenu = fichier.read_text(encoding="utf-8") if fichier.exists() else ""
    if contenu and not contenu.endswith("\n"):
        contenu += "\n"
    fichier.write_text(contenu + "".join(l + "\n" for l in lignes), encoding="utf-8")


def preparer_env():
    env = dotenv_values(FICHIER_ENV)
    manquants = [nom for nom in SECRETS if not env.get(nom)]
    if manquants:
        ajouter_lignes(FICHIER_ENV, [f"{nom}={secrets.token_hex(24)}" for nom in manquants])
        os.chmod(FICHIER_ENV, 0o600)
        print(f"Ajouté à .env : {', '.join(manquants)}")
    else:
        print("Mots de passe de surveillance déjà présents dans .env.")
    exemple = dotenv_values(FICHIER_EXEMPLE) if FICHIER_EXEMPLE.exists() else {}
    absents = [nom for nom in SECRETS if nom not in exemple]
    if absents:
        ajouter_lignes(FICHIER_EXEMPLE, [f"{nom}=" for nom in absents])
    return dotenv_values(FICHIER_ENV)


def preparer_postgres(env):
    with psycopg.connect(**config_postgres("pfe_admin"), autocommit=True) as conn:
        mdp = sql.Literal(env["SURVEILLANCE_PG_PASSWORD"])
        if conn.execute("SELECT 1 FROM pg_roles WHERE rolname = 'surveillance'").fetchone():
            conn.execute(sql.SQL("ALTER ROLE surveillance WITH LOGIN PASSWORD {}").format(mdp))
        else:
            conn.execute(sql.SQL("CREATE ROLE surveillance WITH LOGIN PASSWORD {}").format(mdp))
        conn.execute(TABLE)
        for ordre in [
            "GRANT CONNECT ON DATABASE pfe TO surveillance",
            "GRANT USAGE ON SCHEMA public TO surveillance",
            "GRANT SELECT ON barres TO surveillance",
            "GRANT SELECT, INSERT, DELETE ON sante_plateforme TO surveillance",
            "GRANT USAGE ON SEQUENCE sante_plateforme_id_seq TO surveillance",
            "GRANT SELECT ON sante_plateforme TO lecteur_grafana",
        ]:
            conn.execute(ordre)
    print("PostgreSQL : table sante_plateforme et compte surveillance prêts.")


def preparer_kafka(env):
    admin = AdminClient({**config_kafka("admin"), "log_level": 2})
    alteration = UserScramCredentialUpsertion(
        "surveillance", ScramCredentialInfo(ScramMechanism.SCRAM_SHA_512, 8192),
        env["KAFKA_SURVEILLANCE_PASSWORD"].encode())
    for futur in admin.alter_user_scram_credentials([alteration]).values():
        futur.result(timeout=30)
    regles = [AclBinding(ResourceType.TOPIC, topic, ResourcePatternType.LITERAL, "User:surveillance",
                         "*", AclOperation.DESCRIBE, AclPermissionType.ALLOW) for topic in TOPICS]
    for futur in admin.create_acls(regles).values():
        futur.result(timeout=30)
    print("Kafka : compte surveillance prêt (DESCRIBE sur les 4 topics).")


def config_kafka_surveillance(env):
    return {**config_kafka("admin"), "sasl.username": "surveillance",
            "sasl.password": env["KAFKA_SURVEILLANCE_PASSWORD"], "log_level": 2}


def verifier(env):
    echecs = 0

    def ligne(ok, texte):
        nonlocal echecs
        echecs += not ok
        print(f"  {'OK    ' if ok else 'ERREUR'}  {texte}")

    parametres = {**config_postgres("pfe_admin"), "user": "surveillance",
                  "password": env["SURVEILLANCE_PG_PASSWORD"]}
    with psycopg.connect(**parametres) as conn:
        nombre, = conn.execute("SELECT count(*) FROM barres").fetchone()
        ligne(True, f"PostgreSQL : surveillance lit barres ({nombre} barres)")
        try:
            with conn.transaction():
                conn.execute("DELETE FROM barres WHERE false")    # ne supprimerait rien, même autorisé
            ligne(False, "PostgreSQL : surveillance peut modifier barres")
        except psycopg.errors.InsufficientPrivilege:
            ligne(True, "PostgreSQL : surveillance ne peut pas modifier barres")

    config = config_kafka_surveillance(env)
    vus = {t for t in AdminClient(config).list_topics(timeout=15).topics if not t.startswith("__")}
    ligne(set(TOPICS) <= vus, f"Kafka : surveillance voit {', '.join(sorted(vus)) or 'aucun topic'}")
    erreurs = []
    consommateur = Consumer({**config, "group.id": "surveillance-sante", "enable.auto.commit": False,
                             "error_cb": lambda e: erreurs.append(e.name())})
    try:
        _, fin = consommateur.get_watermark_offsets(TopicPartition("trades-bruts", 0), timeout=10)
        ligne(True, f"Kafka : surveillance lit la position de fin de trades-bruts ({fin})")
        consommateur.assign([TopicPartition("trades-bruts", 0, 0)])   # tentative de lecture du 1er message
        refus = False
        for _ in range(10):
            message = consommateur.poll(1.0)
            if any("AUTHORIZATION" in nom for nom in erreurs):
                refus = True
                break
            if message is None:
                continue
            refus = bool(message.error()) and "AUTHORIZATION" in message.error().name()
            break
        ligne(refus, "Kafka : surveillance ne peut pas lire le contenu de trades-bruts")
    finally:
        consommateur.close()
    return echecs


def main():
    if not FICHIER_ENV.exists():
        sys.exit("Pas de .env ici : lance le script depuis la racine du projet.")
    env = preparer_env()
    preparer_postgres(env)
    preparer_kafka(env)
    print("\nVérifications :")
    echecs = verifier(env)
    if echecs:
        sys.exit(f"\n{echecs} vérification(s) en échec.")
    print("\nSurveillance prête. Étape suivante : docker compose up -d --build")


if __name__ == "__main__":
    main()
