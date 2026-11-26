"""
Change le mot de passe du compte « admin » de l'interface Airflow, sans jamais l'afficher.

1. génère un nouveau mot de passe (48 caractères) ;
2. l'applique dans Airflow (commande airflow users reset-password, dans le conteneur) ;
3. l'écrit dans .env (AIRFLOW_ADMIN_PASSWORD), seulement si l'étape 2 a réussi.

Pour te connecter ensuite sans afficher le mot de passe à l'écran, copie-le directement
dans le presse-papiers de Windows :
    grep '^AIRFLOW_ADMIN_PASSWORD=' .env | cut -d= -f2 | tr -d '\\n' | clip.exe

Lancement (racine du projet, conteneurs Airflow démarrés, venv activé) :
    python changer_mot_de_passe_airflow.py
"""

import os
import secrets
import subprocess
import sys
from pathlib import Path

FICHIER_ENV = Path(".env")
NOM = "AIRFLOW_ADMIN_PASSWORD"


def main():
    if not FICHIER_ENV.exists():
        sys.exit("Pas de .env ici : lance le script depuis la racine du projet.")
    nouveau = secrets.token_hex(24)

    # 1. Dans Airflow d'abord : si cela échoue, .env n'est pas touché
    resultat = subprocess.run(
        ["docker", "exec", "airflow-apiserver", "airflow", "users", "reset-password",
         "--username", "admin", "--password", nouveau],
        capture_output=True, text=True)
    if resultat.returncode != 0:
        erreur = (resultat.stderr or resultat.stdout).replace(nouveau, "***").strip().splitlines()
        sys.exit("Échec dans Airflow, rien n'a été modifié :\n" + "\n".join(erreur[-5:]))
    print("Mot de passe changé dans Airflow.")

    # 2. Puis dans .env, en remplaçant la ligne existante
    lignes = FICHIER_ENV.read_text(encoding="utf-8").splitlines()
    lignes = [l for l in lignes if not l.startswith(f"{NOM}=")] + [f"{NOM}={nouveau}"]
    temporaire = FICHIER_ENV.with_name(".env.nouveau")
    temporaire.write_text("\n".join(lignes) + "\n", encoding="utf-8")
    os.chmod(temporaire, 0o600)
    os.replace(temporaire, FICHIER_ENV)
    print(f"Nouveau mot de passe écrit dans .env ({NOM}). Il n'a pas été affiché.")


if __name__ == "__main__":
    main()
