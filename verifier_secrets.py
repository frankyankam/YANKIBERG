"""
Vérifie qu'aucun secret du fichier .env ne se trouve dans les fichiers suivis par Git.

À lancer avant chaque commit important et avant toute publication sur GitHub.
Pour chaque valeur de .env (mots de passe, clés d'API), le script cherche cette
valeur exacte dans tous les fichiers que Git va enregistrer (git ls-files).
Il n'affiche jamais les valeurs : seulement le nom de la variable et le fichier.

Il vérifie aussi que :
  - .env et certs/ ne sont pas suivis par Git ;
  - .env.example contient les mêmes variables que .env, sans aucune valeur.

Lancement (racine du projet, venv activé) :
    python verifier_secrets.py
"""

import subprocess
import sys
from pathlib import Path

from dotenv import dotenv_values

LONGUEUR_MIN = 8      # en dessous, une valeur (un numéro de port par exemple) n'est pas un secret


def fichiers_suivis():
    sortie = subprocess.run(["git", "ls-files", "--cached", "-z"], capture_output=True, check=True)
    return [Path(f) for f in sortie.stdout.decode().split("\0") if f]


def main():
    if not Path(".env").exists():
        sys.exit("Pas de fichier .env dans ce dossier : lance le script depuis la racine du projet.")
    secrets = {nom: valeur for nom, valeur in dotenv_values(".env").items()
               if valeur and len(valeur) >= LONGUEUR_MIN}
    suivis = fichiers_suivis()
    problemes = 0

    # 1. Fichiers qui ne doivent jamais être suivis
    for f in suivis:
        if f.name == ".env" or f.parts[0] == "certs":
            print(f"INTERDIT  {f} est suivi par Git")
            problemes += 1

    # 2. Valeurs de .env recopiées dans un fichier suivi
    for f in suivis:
        try:
            contenu = f.read_bytes()
        except (FileNotFoundError, IsADirectoryError):
            continue
        for nom, valeur in secrets.items():
            if valeur.encode() in contenu:
                print(f"SECRET    {f} contient la valeur de {nom}")
                problemes += 1

    # 3. .env.example : mêmes noms, aucune valeur
    exemple = Path(".env.example")
    if not exemple.exists():
        print("MANQUANT  .env.example n'existe pas")
        problemes += 1
    else:
        noms_exemple = dotenv_values(exemple)
        for nom, valeur in noms_exemple.items():
            if valeur:
                print(f"VALEUR    .env.example donne une valeur à {nom} : à supprimer")
                problemes += 1
        for nom in dotenv_values(".env"):
            if nom not in noms_exemple:
                print(f"ABSENT    {nom} est dans .env mais pas dans .env.example")
                problemes += 1

    print(f"\n{len(suivis)} fichiers suivis vérifiés, {len(secrets)} secrets recherchés : "
          f"{problemes} problème(s).")
    sys.exit(1 if problemes else 0)


if __name__ == "__main__":
    main()
