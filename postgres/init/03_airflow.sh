#!/bin/bash
# Compte et base des métadonnées d'Airflow, créés au premier démarrage de PostgreSQL
# (volume de données vide). Sur une base déjà existante, preparer_airflow.py fait le même travail.
# La base airflow est séparée de la base pfe (données de marché) : le compte airflow n'a
# aucun droit sur pfe, et personne d'autre que lui ne peut ouvrir la base airflow.
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
     -v mdp_airflow="$AIRFLOW_DB_PASSWORD" <<-'EOSQL'
	CREATE ROLE airflow LOGIN PASSWORD :'mdp_airflow';
	CREATE DATABASE airflow OWNER airflow;
	REVOKE ALL ON DATABASE airflow FROM PUBLIC;
EOSQL
