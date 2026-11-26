"""
Étape A3 : affichage des actualités dans Grafana, par l'API (HTTPS vérifié, compte admin de .env).

1. Publie le tableau de bord « Actualités » (grafana/tableaux/actualites.json) dans le dossier Plateforme.
2. Ajoute aux tableaux de bord existants, sans toucher au reste :
     - Détail  : un panneau « Actualités : $symbole » et des repères d'actualités sur les chandeliers ;
     - Marchés : un panneau « Dernières actualités », qui suit la variable source.
   Les éléments ajoutés sont décrits dans grafana/tableaux/ajouts_actualites.json.
   AVANT toute modification, la version actuelle est sauvegardée dans grafana/sauvegardes/.
   Relancer le script remplace les éléments ajoutés (même identifiant), sans les dupliquer.
3. Fait exécuter chaque nouvelle requête par Grafana, pour vérifier qu'aucune n'est en erreur.

Pour revenir en arrière : python creer_tableaux_actualites.py --restaurer
(republie les sauvegardes les plus récentes de Détail et Marchés).

Ensuite, exporter les tableaux de bord modifiés dans le projet : python export_dashboard.py

Lancement (racine du projet, conteneurs démarrés, venv activé) :
    python creer_tableaux_actualites.py
"""

import argparse
import base64
import json
import os
import ssl
import sys
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path

from dotenv import load_dotenv

RACINE = Path(__file__).resolve().parent
load_dotenv(RACINE / ".env")
URL = f"https://localhost:{os.getenv('GRAFANA_PORT_HOTE', '3000')}"
CONTEXTE = ssl.create_default_context(cafile=str(RACINE / "certs" / "ca" / "ca.crt"))
TABLEAUX = RACINE / "grafana" / "tableaux"
SAUVEGARDES = RACINE / "grafana" / "sauvegardes"
SOURCE = "pg-barres"
# Valeurs d'essai des variables, pour faire exécuter les requêtes par Grafana lors de la vérification
VALEURS_ESSAI = {"$categorie": "'crypto','entreprise','general'", "$source": "binance", "$symbole": "BTCUSDT"}


def appeler(methode, chemin, corps=None):
    jeton = base64.b64encode(f"admin:{os.getenv('GRAFANA_ADMIN_PASSWORD', '')}".encode()).decode()
    requete = urllib.request.Request(
        URL + chemin, method=methode, data=json.dumps(corps).encode() if corps is not None else None,
        headers={"Authorization": f"Basic {jeton}", "Content-Type": "application/json", "Accept": "application/json"})
    try:
        with urllib.request.urlopen(requete, timeout=20, context=CONTEXTE) as reponse:
            texte = reponse.read().decode()
            return reponse.status, json.loads(texte) if texte else {}
    except urllib.error.HTTPError as e:
        texte = e.read().decode(errors="replace")
        try:
            return e.code, json.loads(texte)
        except json.JSONDecodeError:
            return e.code, {"message": texte[:300]}


def publier(tableau, dossier_uid, message):
    code, reponse = appeler("POST", "/api/dashboards/db", {
        "dashboard": tableau, "folderUid": dossier_uid, "overwrite": True, "message": message})
    if code != 200:
        sys.exit(f"Publication de « {tableau.get('title')} » impossible ({code}) : {reponse}")
    return reponse.get("url", "")


def lire(uid):
    code, reponse = appeler("GET", f"/api/dashboards/uid/{uid}")
    if code != 200:
        sys.exit(f"Tableau de bord {uid} introuvable ({code}) : {reponse}")
    return reponse["dashboard"], reponse.get("meta", {}).get("folderUid", "")


def completer(nom, ajout):
    """Ajoute (ou remplace) le panneau et l'annotation d'actualités dans un tableau existant."""
    tableau, dossier = lire(ajout["uid"])
    SAUVEGARDES.mkdir(parents=True, exist_ok=True)
    sauvegarde = SAUVEGARDES / f"{nom}_{datetime.now():%Y%m%d_%H%M%S}.json"
    sauvegarde.write_text(json.dumps({"dashboard": tableau, "folderUid": dossier}, ensure_ascii=False, indent=2),
                          encoding="utf-8")
    panneau = ajout["panneau"]
    tableau["panels"] = [p for p in tableau.get("panels", []) if p.get("id") != panneau["id"]] + [panneau]
    if ajout.get("annotation"):
        liste = tableau.setdefault("annotations", {}).setdefault("list", [])
        liste[:] = [a for a in liste if a.get("name") != ajout["annotation"]["name"]] + [ajout["annotation"]]
    url = publier(tableau, dossier, "actualités ajoutées par creer_tableaux_actualites.py")
    print(f"{tableau['title']} : actualités ajoutées (sauvegarde : {sauvegarde.relative_to(RACINE)}) -> {URL}{url}")
    return [panneau] + ([{"title": "repères sur les chandeliers", "targets": [ajout["annotation"]["target"]]}]
                        if ajout.get("annotation") else [])


def verifier(panneaux):
    echecs = 0
    for panneau in panneaux:
        sql = panneau["targets"][0]["rawSql"]
        for variable, valeur in VALEURS_ESSAI.items():
            sql = sql.replace(variable, valeur)
        code, reponse = appeler("POST", "/api/ds/query", {
            "from": "now-7d", "to": "now",
            "queries": [{"refId": "A", "datasource": {"uid": SOURCE}, "rawSql": sql, "format": "table", "rawQuery": True}]})
        resultat = reponse.get("results", {}).get("A", {})
        erreur = resultat.get("error") or (None if code == 200 else reponse.get("message"))
        echecs += bool(erreur)
        print(f"  {'ERREUR' if erreur else 'OK    '}  {panneau['title']}" + (f" : {erreur}" if erreur else ""))
    return echecs


def restaurer():
    for nom in ("detail", "marches"):
        fichiers = sorted(SAUVEGARDES.glob(f"{nom}_*.json"))
        if not fichiers:
            print(f"{nom} : aucune sauvegarde.")
            continue
        contenu = json.loads(fichiers[-1].read_text(encoding="utf-8"))
        publier(contenu["dashboard"], contenu["folderUid"], f"restauration de {fichiers[-1].name}")
        print(f"{nom} : restauré depuis {fichiers[-1].name}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--restaurer", action="store_true", help="republie les dernières sauvegardes")
    args = parser.parse_args()
    if not os.getenv("GRAFANA_ADMIN_PASSWORD"):
        sys.exit("GRAFANA_ADMIN_PASSWORD absent de .env.")
    if args.restaurer:
        restaurer()
        return

    tableau = json.loads((TABLEAUX / "actualites.json").read_text(encoding="utf-8"))
    code, _ = appeler("GET", "/api/folders/plateforme")
    if code != 200:
        sys.exit("Dossier « Plateforme » absent : lance d'abord creer_tableau_sante.py.")
    print(f"Actualités : tableau de bord publié -> {URL}{publier(tableau, 'plateforme', 'publié par creer_tableaux_actualites.py')}")

    a_verifier = list(tableau["panels"])
    ajouts = json.loads((TABLEAUX / "ajouts_actualites.json").read_text(encoding="utf-8"))
    for nom, ajout in ajouts.items():
        a_verifier += completer(nom, ajout)

    print("\nVérification des requêtes :")
    if verifier(a_verifier):
        sys.exit("\nRequête(s) en erreur. Pour annuler les ajouts : python creer_tableaux_actualites.py --restaurer")
    print("\nTout est en place. Exporte maintenant les tableaux modifiés : python export_dashboard.py")


if __name__ == "__main__":
    main()
