"""
Remplace les mots de passe des trois comptes PostgreSQL par des mots de passe forts.

Comptes concernés et variable de .env correspondante :
  pfe_admin        POSTGRES_PASSWORD   (propriétaire de la base)
  ecrivain_barres  ECRIVAIN_PASSWORD   (chargeur)
  lecteur_grafana  LECTEUR_PASSWORD    (Grafana, lecture seule)

Déroulé, conçu pour ne jamais rester bloqué hors de la base :
  1. connexion avec les mots de passe actuels de .env ;
  2. sauvegarde de .env dans .env.sauvegarde (qui doit être ignoré par Git) ;
  3. changement des trois mots de passe dans une seule transaction ;
  4. écriture des nouveaux mots de passe dans .env ;
  5. vérification : chaque compte se connecte avec son nouveau mot de passe.
Aucun mot de passe n'est affiché.

Lancement (racine du projet, conteneur postgres démarré, venv activé) :
    python changer_mots_de_passe_pg.py
"""

import os
import secrets
import shutil
import subprocess
import sys
from pathlib import Path

import psycopg
from dotenv import dotenv_values
from psycopg import sql
from config_postgres import config_postgres

COMPTES = [
    ("pfe_admin", "POSTGRES_PASSWORD"),
    ("ecrivain_barres", "ECRIVAIN_PASSWORD"),
    ("lecteur_grafana", "LECTEUR_PASSWORD"),
]
FICHIER_ENV = Path(".env")
SAUVEGARDE = Path(".env.sauvegarde")
BASE = "pfe"


def connexion(port, utilisateur, mot_de_passe):
    # TLS vérifié (verify-full), voir config_postgres.py
    return psycopg.connect(**config_postgres(utilisateur, mot_de_passe, port=port))


def ecrire_env(nouveaux):
    """Remplace les lignes VARIABLE=... concernées, garde les autres telles quelles (fins de ligne Linux)."""
    lignes = FICHIER_ENV.read_text(encoding="utf-8").splitlines()
    remplacees = set()
    for i, ligne in enumerate(lignes):
        nom = ligne.split("=", 1)[0].strip()
        if nom in nouveaux and "=" in ligne and not ligne.lstrip().startswith("#"):
            lignes[i] = f"{nom}={nouveaux[nom]}"
            remplacees.add(nom)
    for nom in nouveaux.keys() - remplacees:
        lignes.append(f"{nom}={nouveaux[nom]}")
    temporaire = FICHIER_ENV.with_name(".env.nouveau")
    temporaire.write_text("\n".join(lignes) + "\n", encoding="utf-8")
    os.chmod(temporaire, 0o600)
    os.replace(temporaire, FICHIER_ENV)      # remplacement en une seule opération


def main():
    if not FICHIER_ENV.exists():
        sys.exit("Pas de .env ici : lance le script depuis la racine du projet.")
    # La sauvegarde contient les anciens mots de passe : elle ne doit jamais être publiée.
    ignore = subprocess.run(["git", "check-ignore", "-q", str(SAUVEGARDE)]).returncode == 0
    if not ignore:
        sys.exit(f"{SAUVEGARDE} n'est pas ignoré par Git. Ajoute ces deux lignes à .gitignore puis relance :\n"
                 "    .env.*\n    !.env.example")

    env = dotenv_values(FICHIER_ENV)
    port = int(env.get("POSTGRES_PORT_HOTE") or 15432)
    manquants = [var for _, var in COMPTES if not env.get(var)]
    if manquants:
        sys.exit(f"Variables absentes de .env : {', '.join(manquants)}")

    # 1. Les mots de passe actuels doivent fonctionner, sinon on ne touche à rien
    for compte, var in COMPTES:
        try:
            connexion(port, compte, env[var]).close()
        except psycopg.OperationalError as e:
            sys.exit(f"Connexion impossible pour {compte} avec le mot de passe actuel : rien n'a été modifié.\n{e}")
    print("Mots de passe actuels vérifiés pour les 3 comptes.")

    nouveaux = {var: secrets.token_hex(24) for _, var in COMPTES}   # 48 caractères chacun

    # 2. Sauvegarde de .env
    shutil.copy2(FICHIER_ENV, SAUVEGARDE)
    os.chmod(SAUVEGARDE, 0o600)
    print(f"Sauvegarde de l'ancien .env : {SAUVEGARDE}")

    # 3. Changement dans PostgreSQL, en une seule transaction
    with connexion(port, "pfe_admin", env["POSTGRES_PASSWORD"]) as conn:
        with conn.cursor() as cur:
            for compte, var in COMPTES:
                cur.execute(sql.SQL("ALTER ROLE {} PASSWORD {}").format(
                    sql.Identifier(compte), sql.Literal(nouveaux[var])))
        conn.commit()
    print("Mots de passe changés dans PostgreSQL.")

    # 4. Écriture dans .env (juste après, pour que .env et la base restent d'accord)
    ecrire_env(nouveaux)
    print("Nouveaux mots de passe écrits dans .env.")

    # 5. Vérification avec les nouveaux mots de passe
    erreurs = 0
    for compte, var in COMPTES:
        try:
            with connexion(port, compte, nouveaux[var]) as conn:
                utilisateur = conn.execute("SELECT current_user").fetchone()[0]
            print(f"  OK  {compte} se connecte (session : {utilisateur})")
        except psycopg.OperationalError as e:
            print(f"  ERREUR  {compte} : {e}")
            erreurs += 1

    if erreurs:
        sys.exit(f"\n{erreurs} compte(s) en erreur. Les anciens mots de passe sont dans {SAUVEGARDE}.")
    print(f"\nTerminé. Redémarre Grafana pour qu'il prenne le nouveau mot de passe :\n"
          f"    docker compose up -d\n"
          f"Puis supprime la sauvegarde une fois Grafana et le chargeur vérifiés :\n"
          f"    rm {SAUVEGARDE}")


if __name__ == "__main__":
    main()
