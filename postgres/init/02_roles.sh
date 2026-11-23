#!/bin/bash
# Rôles applicatifs au moindre privilège, créés au premier démarrage de PostgreSQL
# (après 01_schema.sql, ordre alphabétique). Les mots de passe viennent de .env,
# via les variables d'environnement du service : ils n'apparaissent jamais dans le code.
#   ecrivain_barres : le chargeur Kafka -> PostgreSQL ; lit, insère et met à jour les barres
#   lecteur_grafana : Grafana ; lecture seule
set -euo pipefail

# Les mots de passe sont passés en variables psql (:'...') : psql les place entre
# guillemets lui-même, sans que le shell interprète leur contenu.
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
     -v base="$POSTGRES_DB" \
     -v mdp_ecrivain="$ECRIVAIN_PASSWORD" \
     -v mdp_lecteur="$LECTEUR_PASSWORD" <<-'EOSQL'
	CREATE ROLE ecrivain_barres LOGIN PASSWORD :'mdp_ecrivain';
	CREATE ROLE lecteur_grafana LOGIN PASSWORD :'mdp_lecteur';

	-- Personne ne se connecte par défaut : seuls les deux rôles y sont autorisés
	REVOKE ALL ON DATABASE :"base" FROM PUBLIC;
	GRANT CONNECT ON DATABASE :"base" TO ecrivain_barres, lecteur_grafana;
	GRANT USAGE ON SCHEMA public TO ecrivain_barres, lecteur_grafana;

	-- Écrivain : pas de DELETE, pas de TRUNCATE, pas de création de table
	GRANT SELECT, INSERT, UPDATE ON barres TO ecrivain_barres;

	-- Lecteur : lecture seule, et ses transactions sont en lecture seule par défaut
	GRANT SELECT ON barres TO lecteur_grafana;
	ALTER ROLE lecteur_grafana SET default_transaction_read_only = on;
EOSQL