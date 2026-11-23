"""
Sprint 6, tâche 4 : le pipeline complet dans une seule application Spark.

Étage 1 (pipeline_qualite) : trades-bruts -> trades-valides et trades-rejetes (3 requêtes)
Étage 2 (barres)           : trades-valides -> barres (10 requêtes : 6 définitives, 4 provisoires)

Une seule application, parce que le cluster donne ses 4 cœurs à la première application
lancée : les 13 requêtes se partagent ces cœurs au lieu de s'attendre.

Lancement (avant les adaptateurs, pour ne manquer aucun trade) :
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
  --conf spark.jars.ivy=/opt/spark/ivy \
  /app/pipeline.py

Arrêt propre (dans un autre terminal) :
docker exec spark-master touch /app/ARRET
"""

from pyspark.sql import SparkSession

import pipeline_qualite as etage1
import barres as etage2


def main():
    spark = (
        SparkSession.builder
        .appName("pipeline")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Les 13 requêtes dans un seul dictionnaire : l'étage 1 d'abord, puis l'étage 2
    requetes = {**etage1.lancer_requetes(spark), **etage2.lancer_requetes(spark)}
    etage1.surveiller(requetes)


if __name__ == "__main__":
    main()