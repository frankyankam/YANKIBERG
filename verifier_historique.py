"""
Vérifie tout l'historique Git avant la première publication sur GitHub.

verifier_secrets.py contrôle les fichiers dans leur état actuel. Mais publier un dépôt publie
aussi tous les anciens commits : un secret retiré depuis resterait visible. Ce script examine
TOUTES les versions de TOUS les fichiers jamais commités et signale :
  1. toute valeur de .env (mot de passe, clé) présente dans l'une de ces versions ;
  2. tout fichier .env ou tout fichier du dossier certs/ jamais commité ;
  3. toute clé privée (« PRIVATE KEY ») jamais commitée.

Les secrets ne sont jamais affichés : seuls le nom de la variable et le fichier concerné le sont.
Lecture seule : le script ne modifie rien.

Lancement, depuis ~/projet_pfe, environnement virtuel activé :
    python verifier_historique.py
"""

import subprocess
import sys

from dotenv import dotenv_values


def git(*args, entree=None):
    r = subprocess.run(["git", *args], input=entree, capture_output=True)
    if r.returncode != 0:
        sys.exit(f"Erreur git {' '.join(args)} : {r.stderr.decode(errors='ignore')}")
    return r.stdout


def main():
    secrets = {nom: valeur for nom, valeur in dotenv_values(".env").items() if valeur and len(valeur) >= 8}
    if not secrets:
        sys.exit("Aucune valeur trouvée dans .env : lance le script depuis ~/projet_pfe.")

    # tous les objets de l'historique, avec leur chemin
    objets = {}
    for ligne in git("rev-list", "--all", "--objects").decode(errors="ignore").splitlines():
        parties = ligne.split(" ", 1)
        if len(parties) == 2:
            objets.setdefault(parties[0], parties[1])
    nb_commits = len(git("rev-list", "--all").split())

    problemes = []
    for sha, chemin in objets.items():
        nom = chemin.rsplit("/", 1)[-1]
        if nom == ".env" or chemin.startswith("certs/"):
            problemes.append(f"fichier sensible présent dans l'historique : {chemin}")

    # contenu de chaque version de fichier (« blob »)
    types = git("cat-file", "--batch-check", entree="\n".join(objets).encode()).decode().splitlines()
    blobs = [l.split()[0] for l in types if l.split()[1:2] == ["blob"]]
    sortie = git("cat-file", "--batch", entree="\n".join(blobs).encode())
    position = 0
    for _ in blobs:
        entete_fin = sortie.index(b"\n", position)
        sha, _type, taille = sortie[position:entete_fin].decode().split()
        contenu = sortie[entete_fin + 1:entete_fin + 1 + int(taille)]
        position = entete_fin + 1 + int(taille) + 1
        chemin = objets.get(sha, sha)
        if b"PRIVATE KEY" in contenu and not chemin.endswith(".py"):
            problemes.append(f"clé privée dans l'historique : {chemin}")
        for variable, valeur in secrets.items():
            if valeur.encode() in contenu:
                problemes.append(f"valeur de {variable} dans l'historique : {chemin}")

    print(f"{nb_commits} commits, {len(blobs)} versions de fichiers, {len(secrets)} secrets recherchés.")
    if problemes:
        print(f"\n{len(problemes)} PROBLÈME(S) : NE PAS PUBLIER avant de les traiter.")
        for p in sorted(set(problemes)):
            print("  " + p)
        sys.exit(1)
    print("0 problème : l'historique peut être publié.")


if __name__ == "__main__":
    main()
