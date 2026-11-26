"""
Étape A1 : DAG de vérification de l'installation d'Airflow.

Deux tâches enchaînées, lancées à la main depuis l'interface (pas de planification) :
  1. decrire_environnement : renvoie l'heure, la machine et la version de Python ;
  2. confirmer : reçoit ce résultat de la première tâche (XCom) et l'écrit dans le journal.

Si les deux tâches passent au vert, toute la chaîne fonctionne : lecture du fichier par le
dag-processor, planification par le scheduler, exécution de la tâche, échange de résultat
entre tâches, et enregistrement dans la base airflow de PostgreSQL (en TLS).
"""

import platform
import socket
from datetime import datetime, timezone

from airflow.sdk import dag, task


@dag(
    dag_id="verification_installation",
    schedule=None,                       # pas de planification : lancement manuel
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["installation"],
    doc_md=__doc__,
)
def verification_installation():

    @task
    def decrire_environnement():
        return {
            "heure_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "machine": socket.gethostname(),
            "python": platform.python_version(),
        }

    @task
    def confirmer(environnement):
        print(f"Tâche exécutée sur {environnement['machine']} à {environnement['heure_utc']} "
              f"(Python {environnement['python']}).")
        print("Installation d'Airflow vérifiée : planification, exécution et XCom fonctionnent.")

    confirmer(decrire_environnement())


verification_installation()
