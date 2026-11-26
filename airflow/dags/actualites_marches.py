"""
Étape A3 : collecte des actualités financières (Finnhub), toutes les 30 minutes.

  crypto       actualités du marché crypto, reliées aux paires Binance citées
  generales    grandes nouvelles des marchés
  entreprises  actualités de chaque action suivie (environ 40 appels, espacés d'une seconde)
  enregistrer  écrit les actualités dans PostgreSQL (tables actualites et actualites_symboles),
               sans doublon, et supprime celles de plus de 30 jours

Contrairement au DAG de santé, un échec de collecte est ici une vraie erreur (clé refusée,
Finnhub indisponible) : la tâche passe au rouge et Airflow la réessaie deux fois.
L'enregistrement s'exécute même si une collecte a échoué : les autres actualités sont gardées.
Grafana affiche les actualités (tableau de bord Actualités, panneaux dans Marchés et Détail).
"""

import sys
from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, get_current_context, task

if "/opt/airflow/plugins" not in sys.path:
    sys.path.append("/opt/airflow/plugins")
import actualites  # noqa: E402


@dag(
    dag_id="actualites_marches",
    schedule="*/30 * * * *",
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=20),
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2),
                  "execution_timeout": timedelta(minutes=5)},
    tags=["actualites"],
    doc_md=__doc__,
)
def actualites_marches():

    @task
    def crypto():
        return actualites.collecter_marche("crypto")

    @task
    def generales():
        return actualites.collecter_marche("general")

    @task
    def entreprises():
        return actualites.collecter_entreprises()

    @task(trigger_rule="all_done")          # s'exécute même si une collecte a échoué
    def enregistrer():
        # Lecture explicite des résultats : une collecte en échec renvoie simplement None
        ti = get_current_context()["ti"]
        lots = [ti.xcom_pull(task_ids=t) for t in ("crypto", "generales", "entreprises")]
        bilan = actualites.enregistrer(lots)
        print(f"Actualités reçues : {bilan['recues']}, nouvelles : {bilan['nouvelles']}, "
              f"liens à des symboles : {bilan['liens_symboles']}, purgées : {bilan['purgees']}")
        return bilan

    [crypto(), generales(), entreprises()] >> enregistrer()


actualites_marches()
