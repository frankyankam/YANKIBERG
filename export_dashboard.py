"""
Exporte les tableaux de bord Grafana de la plateforme dans le projet.

Le script interroge l'API HTTP de Grafana, récupère toutes les pages qui
portent le tag choisi (par défaut « marches ») et écrit chacune dans
grafana/dashboards/<nom>.json. Ces fichiers sont versionnés avec le projet
et serviront au provisioning (rechargement automatique au démarrage).

À relancer après chaque modification d'une page dans Grafana.

Lancement (depuis la racine du projet, venv activé) :
    python exporter_dashboards.py
    python exporter_dashboards.py --tag administration

Le mot de passe administrateur est lu dans .env (GRAFANA_ADMIN_PASSWORD),
jamais écrit dans le code ni affiché.
"""

import argparse
import base64
import json
import os
import re
import ssl
import sys
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from dotenv import load_dotenv

DOSSIER_SORTIE = Path("grafana/dashboards")
# Grafana est en HTTPS : son certificat est vérifié avec notre autorité
CONTEXTE_TLS = ssl.create_default_context(cafile="certs/ca/ca.crt")


def nom_de_fichier(titre):
    """« Marchés » -> « marches » : minuscules, sans accent ni espace."""
    sans_accent = unicodedata.normalize("NFKD", titre).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", "_", sans_accent.lower()).strip("_")


def appeler(url_base, chemin, entete_auth):
    requete = urllib.request.Request(url_base + chemin, headers={
        "Authorization": entete_auth,
        "Accept": "application/json",
    })
    with urllib.request.urlopen(requete, timeout=10, context=CONTEXTE_TLS) as reponse:
        return json.load(reponse)


def main():
    parser = argparse.ArgumentParser(description="Exporte les tableaux de bord Grafana en JSON.")
    parser.add_argument("--tag", default="marches", help="tag des pages à exporter (défaut : marches)")
    args = parser.parse_args()

    load_dotenv()
    mot_de_passe = os.getenv("GRAFANA_ADMIN_PASSWORD")
    if not mot_de_passe:
        sys.exit("GRAFANA_ADMIN_PASSWORD absent du fichier .env.")
    port = os.getenv("GRAFANA_PORT_HOTE", "3000")
    url_base = f"https://localhost:{port}"     # nom présent dans le certificat de Grafana
    jeton = base64.b64encode(f"admin:{mot_de_passe}".encode()).decode()
    entete_auth = f"Basic {jeton}"

    try:
        pages = appeler(url_base, "/api/search?type=dash-db&tag="
                        + urllib.parse.quote(args.tag), entete_auth)
    except urllib.error.HTTPError as e:
        sys.exit(f"Grafana refuse la recherche (HTTP {e.code}). "
                 "Vérifie le mot de passe administrateur dans .env.")
    except urllib.error.URLError as e:
        sys.exit(f"Grafana injoignable sur {url_base} ({e.reason}). Le conteneur tourne-t-il ?")

    if not pages:
        sys.exit(f"Aucune page avec le tag « {args.tag} ».")

    DOSSIER_SORTIE.mkdir(parents=True, exist_ok=True)
    erreurs = 0
    for page in pages:
        try:
            reponse = appeler(url_base, f"/api/dashboards/uid/{page['uid']}", entete_auth)
        except urllib.error.HTTPError as e:
            print(f"ERREUR  {page['title']} : HTTP {e.code}")
            erreurs += 1
            continue

        tableau = reponse["dashboard"]
        # L'identifiant numérique est propre à la base de cette installation ;
        # l'uid, lui, est conservé car les liens entre pages en dépendent.
        tableau.pop("id", None)

        fichier = DOSSIER_SORTIE / f"{nom_de_fichier(tableau['title'])}.json"
        with open(fichier, "w", encoding="utf-8", newline="\n") as f:
            json.dump(tableau, f, ensure_ascii=False, indent=2)
            f.write("\n")
        nb_panneaux = len(tableau.get("panels", []))
        print(f"OK      {tableau['title']:<12} uid={page['uid']:<10} "
              f"{nb_panneaux} panneaux -> {fichier}")

    print(f"\n{len(pages) - erreurs} page(s) exportée(s), {erreurs} erreur(s).")
    if erreurs:
        sys.exit(1)


if __name__ == "__main__":
    main()