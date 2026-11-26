"""
Étape A2b : tableau de bord « Santé de la plateforme » et alertes, dans Grafana.

Le script passe par l'API de Grafana (HTTPS, certificat vérifié, compte admin de .env) :
  1. crée le dossier « Plateforme » s'il n'existe pas ;
  2. publie le tableau de bord décrit dans grafana/tableaux/sante_plateforme.json
     (le fichier versionné dans Git est la référence : relancer le script le remet à jour) ;
  3. crée ou met à jour deux règles d'alerte, évaluées par Grafana toutes les minutes :
       - « Airflow ne contrôle plus la plateforme » : aucun contrôle depuis plus de 10 minutes.
         C'est la surveillance du surveillant : si Airflow s'arrête, Grafana le voit ;
       - « Service en panne » : une alerte par service dont le dernier contrôle est en panne ;
  4. vérifie que chaque requête du tableau de bord s'exécute sans erreur dans Grafana.

Relançable sans risque : tout est créé ou mis à jour, jamais dupliqué.

Lancement (racine du projet, conteneurs démarrés, venv activé) :
    python creer_tableau_sante.py
"""

import base64
import json
import os
import ssl
import sys
import urllib.error
import urllib.request
from pathlib import Path

from dotenv import load_dotenv

RACINE = Path(__file__).resolve().parent
load_dotenv(RACINE / ".env")
URL = f"https://localhost:{os.getenv('GRAFANA_PORT_HOTE', '3000')}"
CONTEXTE = ssl.create_default_context(cafile=str(RACINE / "certs" / "ca" / "ca.crt"))
FICHIER_TABLEAU = RACINE / "grafana" / "tableaux" / "sante_plateforme.json"
DOSSIER = {"uid": "plateforme", "title": "Plateforme"}
SOURCE = "pg-barres"        # uid de la source PostgreSQL (grafana/provisioning/datasources/postgres.yml)


def appeler(methode, chemin, corps=None, entetes=None):
    """Appel de l'API de Grafana ; renvoie (code HTTP, réponse JSON)."""
    jeton = base64.b64encode(f"admin:{os.getenv('GRAFANA_ADMIN_PASSWORD', '')}".encode()).decode()
    requete = urllib.request.Request(
        URL + chemin, method=methode,
        data=json.dumps(corps).encode() if corps is not None else None,
        headers={"Authorization": f"Basic {jeton}", "Content-Type": "application/json",
                 "Accept": "application/json", **(entetes or {})})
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


def requete_sql(ref, sql):
    return {"refId": ref, "relativeTimeRange": {"from": 600, "to": 0}, "datasourceUid": SOURCE,
            "model": {"refId": ref, "datasource": {"type": "grafana-postgresql-datasource", "uid": SOURCE},
                      "rawSql": sql, "format": "table", "rawQuery": True, "editorMode": "code"}}


def seuil(ref, entree, operateur, valeur):
    return {"refId": ref, "relativeTimeRange": {"from": 0, "to": 0}, "datasourceUid": "__expr__",
            "model": {"refId": ref, "type": "threshold", "expression": entree,
                      "datasource": {"type": "__expr__", "uid": "__expr__"},
                      "conditions": [{"evaluator": {"type": operateur, "params": [valeur]}}]}}


REGLES = [
    {
        "uid": "sante-airflow-muet",
        "title": "Airflow ne contrôle plus la plateforme",
        "condition": "C",
        "data": [requete_sql("A", "SELECT EXTRACT(EPOCH FROM (now() - max(controle_le))) / 60 AS minutes "
                                  "FROM sante_plateforme"),
                 seuil("C", "A", "gt", 10)],
        "noDataState": "Alerting",          # table vide ou illisible : on alerte aussi
        "execErrState": "Error",
        "for": "0s",
        "annotations": {"summary": "Aucun contrôle de santé depuis plus de 10 minutes.",
                        "description": "Le DAG Airflow sante_plateforme ne s'exécute plus : vérifier les "
                                       "conteneurs airflow-scheduler et airflow-dag-processor."},
        "labels": {"plateforme": "pfe", "gravite": "critique"},
    },
    {
        "uid": "sante-service-en-panne",
        "title": "Service en panne",
        "condition": "C",
        # Une ligne par service : la colonne texte « service » devient une étiquette, ce qui donne
        # une alerte distincte pour chaque service en panne.
        "data": [requete_sql("A", "SELECT DISTINCT ON (service) service, "
                                  "CASE WHEN etat = 'panne' THEN 1 ELSE 0 END AS en_panne "
                                  "FROM sante_plateforme ORDER BY service, controle_le DESC"),
                 seuil("C", "A", "gt", 0)],
        "noDataState": "OK",                # l'absence de contrôle est couverte par la règle précédente
        "execErrState": "Error",
        "for": "0s",
        "annotations": {"summary": "Le dernier contrôle de {{ $labels.service }} est en panne.",
                        "description": "Voir le tableau de bord Santé de la plateforme pour le détail."},
        "labels": {"plateforme": "pfe", "gravite": "majeure"},
    },
]


def main():
    if not os.getenv("GRAFANA_ADMIN_PASSWORD"):
        sys.exit("GRAFANA_ADMIN_PASSWORD absent de .env.")
    code, reponse = appeler("GET", "/api/health")
    if code != 200:
        sys.exit(f"Grafana injoignable sur {URL} ({code}) : {reponse}")

    # 1. Dossier
    code, _ = appeler("GET", f"/api/folders/{DOSSIER['uid']}")
    if code == 404:
        code, reponse = appeler("POST", "/api/folders", DOSSIER)
        if code not in (200, 201):
            sys.exit(f"Création du dossier impossible ({code}) : {reponse}")
        print("Dossier « Plateforme » créé.")
    else:
        print("Dossier « Plateforme » : existe déjà.")

    # 2. Tableau de bord
    tableau = json.loads(FICHIER_TABLEAU.read_text(encoding="utf-8"))
    code, reponse = appeler("POST", "/api/dashboards/db", {
        "dashboard": tableau, "folderUid": DOSSIER["uid"], "overwrite": True,
        "message": "publié par creer_tableau_sante.py"})
    if code != 200:
        sys.exit(f"Publication du tableau de bord impossible ({code}) : {reponse}")
    print(f"Tableau de bord publié : {URL}{reponse.get('url', '')}")

    # 3. Règles d'alerte. X-Disable-Provenance : les règles restent modifiables dans l'interface.
    for regle in REGLES:
        corps = {**regle, "folderUID": DOSSIER["uid"], "ruleGroup": "sante", "orgID": 1}
        code, _ = appeler("GET", f"/api/v1/provisioning/alert-rules/{regle['uid']}")
        if code == 404:
            code, reponse = appeler("POST", "/api/v1/provisioning/alert-rules", corps,
                                    {"X-Disable-Provenance": "true"})
            action = "créée"
        else:
            code, reponse = appeler("PUT", f"/api/v1/provisioning/alert-rules/{regle['uid']}", corps,
                                    {"X-Disable-Provenance": "true"})
            action = "mise à jour"
        if code not in (200, 201):
            sys.exit(f"Règle « {regle['title']} » refusée ({code}) : {reponse}")
        print(f"Règle d'alerte {action} : {regle['title']}")

    # 4. Chaque requête du tableau de bord, exécutée par Grafana lui-même
    print("\nVérification des requêtes du tableau de bord :")
    echecs = 0
    for panneau in tableau["panels"]:
        cible = panneau["targets"][0]
        code, reponse = appeler("POST", "/api/ds/query", {
            "from": "now-6h", "to": "now",
            "queries": [{"refId": "A", "datasource": {"uid": SOURCE}, "rawSql": cible["rawSql"],
                         "format": "table", "rawQuery": True}]})
        resultat = reponse.get("results", {}).get("A", {})
        erreur = resultat.get("error") or (None if code == 200 else reponse.get("message"))
        lignes = sum(len(t.get("data", {}).get("values", [[]])[0]) for t in resultat.get("frames", [])
                     if t.get("data", {}).get("values"))
        echecs += bool(erreur)
        print(f"  {'ERREUR' if erreur else 'OK    '}  {panneau['title']}"
              + (f" : {erreur}" if erreur else f" ({lignes} ligne(s))"))
    if echecs:
        sys.exit(f"\n{echecs} requête(s) en erreur.")
    print("\nTout est en place. Les alertes apparaissent dans Grafana : Alerting > Alert rules "
          "(premier calcul dans la minute).")


if __name__ == "__main__":
    main()
