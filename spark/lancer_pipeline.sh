#!/bin/bash
# Lance le pipeline Spark (les deux étages) dans le conteneur spark-pipeline.
#
# - Si le pipeline plante ou s'arrête, ce script s'arrête avec le même code,
#   et Docker relance le conteneur (restart: unless-stopped). Grâce aux checkpoints,
#   Spark reprend exactement là où il s'était arrêté dans Kafka.
# - Quand Docker arrête le conteneur (docker compose stop), on crée le fichier ARRET :
#   le pipeline termine ses lots en cours et ferme ses requêtes proprement.
#
# Pour arrêter le pipeline : docker compose stop spark-pipeline
# (créer ARRET à la main ne suffit plus : Docker relancerait aussitôt le pipeline).

/opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
  --conf spark.jars.ivy=/opt/spark/ivy \
  --conf spark.driver.host=spark-pipeline \
  /app/pipeline.py &
PID=$!

arreter() {
  echo "Arrêt demandé par Docker : arrêt propre du pipeline (fichier ARRET)"
  touch /app/ARRET
  wait "$PID"
  exit $?
}
trap arreter TERM INT

wait "$PID"
CODE=$?
echo "Le pipeline s'est arrêté (code $CODE) : Docker va le relancer."
exit "$CODE"
