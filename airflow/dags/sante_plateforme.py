"""
Étape A2 : santé de la plateforme, contrôlée toutes les 5 minutes.

Quatre contrôles indépendants, lancés en parallèle (voir plugins/controles_plateforme.py) :
  kafka     le broker répond, les topics existent, de nouveaux trades arrivent
  spark     le maître et le travailleur sont actifs, le pipeline tourne
  postgres  la dernière barre Binance est récente : toute la chaîne produit des données
  grafana   l'interface répond en HTTPS

Puis :
  enregistrer  écrit les résultats dans la table sante_plateforme (base pfe), lue par Grafana ;
  verdict      échoue (rouge dans Airflow) si au moins un service est en panne.

Un contrôle ne fait jamais échouer sa propre tâche : un service en panne est un RÉSULTAT,
qui doit être enregistré. Seul le verdict, à la fin, rend l'exécution rouge.
Si Airflow lui-même s'arrête, plus aucun contrôle n'arrive : c'est Grafana qui le détecte
(alerte quand le dernier contrôle a plus de 10 minutes).
"""

import sys
from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, get_current_context, task

# Le code des contrôles est dans airflow/plugins (monté dans /opt/airflow/plugins)
if "/opt/airflow/plugins" not in sys.path:
    sys.path.append("/opt/airflow/plugins")
import controles_plateforme as controles  # noqa: E402


@dag(
    dag_id="sante_plateforme",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,                              # jamais deux contrôles en même temps
    dagrun_timeout=timedelta(minutes=4),            # un contrôle bloqué ne chevauche pas le suivant
    default_args={"retries": 0, "execution_timeout": timedelta(minutes=1)},
    tags=["surveillance"],
    doc_md=__doc__,
)
def sante_plateforme():

    @task
    def kafka():
        return controles.controler_kafka()

    @task
    def spark():
        return controles.controler_spark()

    @task
    def postgres():
        return controles.controler_postgres()

    @task
    def grafana():
        return controles.controler_grafana()

    @task
    def enregistrer(resultats):
        execution = get_current_context()["run_id"]
        resultats = controles.enregistrer(list(resultats), execution)
        for r in resultats:
            print(f"{r['service']:<9} {r['etat'].upper():<7} {r['detail']}")
        return resultats

    @task
    def verdict(resultats):
        pannes = [f"{r['service']} : {r['detail']}" for r in resultats if r["etat"] == "panne"]
        if pannes:
            raise RuntimeError("Service(s) en panne :\n" + "\n".join(pannes))
        alertes = [r["service"] for r in resultats if r["etat"] == "alerte"]
        print("Aucune panne." + (f" Alertes : {', '.join(alertes)}." if alertes else ""))

    verdict(enregistrer([kafka(), spark(), postgres(), grafana()]))


sante_plateforme()
