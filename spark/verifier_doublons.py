"""
Vérification indépendante du test de dédoublonnage (sprint 6, tâche 3b).

Relit en batch (une seule fois) les trades Binance stockés dans Kafka sur une période donnée,
puis compte, sans passer par le pipeline :
  - combien de fois chaque clé (symbole, trade_id) apparaît ;
  - si des trades manquent dans la numérotation de chaque symbole (trous de trade_id).

Lancement (heures en UTC) :
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
  --conf spark.jars.ivy=/opt/spark/ivy \
  /app/verifier_doublons.py --debut "2026-11-02 10:51:13" --fin "2026-11-02 10:54:21"
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from controle_qualite import SCHEMA

KAFKA_BOOTSTRAP = "broker:19092"
TOPIC = "trades-bruts"
MARGE = "5 minutes"     # marge sur l'heure d'écriture Kafka, pour ne pas relire tout le topic


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--debut", required=True, help='début de la période, UTC, ex. "2026-11-02 10:51:13"')
    parser.add_argument("--fin", required=True, help='fin de la période, UTC, ex. "2026-11-02 10:54:21"')
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("verifier-doublons")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    debut = F.to_timestamp(F.lit(args.debut))
    fin = F.to_timestamp(F.lit(args.fin))

    # 1. Lecture batch de tout le topic (spark.read, et non readStream)
    brut = (
        spark.read
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
        # On ne garde que les messages écrits autour de la période (plus rapide)
        .filter(F.col("timestamp").between(debut - F.expr(f"INTERVAL {MARGE}"),
                                           fin + F.expr(f"INTERVAL {MARGE}")))
    )

    # 2. Même schéma que le pipeline, trades Binance de la période (sur l'heure du trade)
    trades = (
        brut.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("t"))
        .select("t.*")
        .withColumn("heure_trade", F.timestamp_millis(F.col("ts_trade")))
        .filter((F.col("source") == "binance") & F.col("heure_trade").between(debut, fin))
        .cache()
    )

    total_messages = trades.count()

    # 3. Nombre d'apparitions de chaque clé (symbole, trade_id)
    par_cle = trades.groupBy("symbole", "trade_id").count()
    repartition = {r["count"]: r["nb_cles"] for r in
                   par_cle.groupBy("count").agg(F.count("*").alias("nb_cles")).collect()}
    cles_distinctes = sum(repartition.values())

    # 4. Trous dans la numérotation : pour chaque symbole, trade_id attendus entre le min et le max
    par_symbole = (
        trades.groupBy("symbole")
        .agg(
            F.countDistinct("trade_id").alias("distincts"),
            (F.max("trade_id") - F.min("trade_id") + 1).alias("attendus"),
        )
        .withColumn("manquants", F.col("attendus") - F.col("distincts"))
    )
    totaux = par_symbole.agg(F.sum("attendus").alias("attendus"),
                             F.sum("manquants").alias("manquants")).collect()[0]
    symboles_avec_trous = (
        par_symbole.filter(F.col("manquants") > 0)
        .orderBy(F.col("manquants").desc())
        .limit(10)
        .collect()
    )

    # 5. Résultats
    print("\n=============== VÉRIFICATION DES DOUBLONS ===============")
    print(f"Période (UTC)                  : {args.debut} -> {args.fin}")
    print(f"Messages Binance dans Kafka    : {total_messages}")
    print(f"Clés (symbole, trade_id) uniques : {cles_distinctes}")
    for nb_apparitions in sorted(repartition):
        print(f"   clés vues {nb_apparitions} fois           : {repartition[nb_apparitions]}")
    print(f"Doublons attendus (messages - clés uniques) : {total_messages - cles_distinctes}")
    print()
    print(f"trade_id attendus (sans trou)  : {totaux['attendus']}")
    print(f"trade_id absents des deux adaptateurs : {totaux['manquants']}")
    if symboles_avec_trous:
        print("Symboles avec le plus de trade_id absents :")
        for r in symboles_avec_trous:
            print(f"   {r['symbole']:<12} {r['manquants']:>6} absents sur {r['attendus']}")
    print("==========================================================\n")

    spark.stop()


if __name__ == "__main__":
    main()