"""
Vérification indépendante du flux Finnhub (sprint 6, clôture de la tâche 3).

Relit en batch les trades Finnhub stockés dans Kafka sur une période donnée et mesure :
  1. le nombre de trades, de symboles (sur 40) et de rejets par motif ;
  2. les trades identiques (même symbole, prix, quantité, horodatage, conditions),
     conservés volontairement car Finnhub n'a pas d'identifiant ;
  3. le désordre des horodatages : de combien un trade arrive en retard par rapport
     au trade le plus récent déjà reçu, ce qui valide (ou non) le watermark de 30 s.

Lancement (heures en UTC) :
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
  --conf spark.jars.ivy=/opt/spark/ivy \
  /app/verifier_finnhub.py --debut "2026-11-03 14:30:00" --fin "2026-11-03 14:40:00"
"""

import argparse

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from controle_qualite import SCHEMA, motif_rejet

KAFKA_BOOTSTRAP = "broker:19092"
TOPIC = "trades-bruts"
MARGE = "5 minutes"         # marge sur l'heure d'écriture Kafka
WATERMARK_S = 30


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--debut", required=True, help='début, UTC, ex. "2026-11-03 14:30:00"')
    parser.add_argument("--fin", required=True, help='fin, UTC, ex. "2026-11-03 14:40:00"')
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("verifier-finnhub")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    debut = F.to_timestamp(F.lit(args.debut))
    fin = F.to_timestamp(F.lit(args.fin))

    brut = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
        .filter(F.col("timestamp").between(debut - F.expr(f"INTERVAL {MARGE}"),
                                           fin + F.expr(f"INTERVAL {MARGE}")))
    )

    trades = (
        brut.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("t"),
                    F.col("timestamp").alias("ts_kafka"), "partition", "offset")
        .select("t.*", "ts_kafka", "partition", "offset")
        .withColumn("heure_trade", F.timestamp_millis(F.col("ts_trade")))
        .filter((F.col("source") == "finnhub") & F.col("heure_trade").between(debut, fin))
        .withColumn("motif_rejet", motif_rejet())
        .cache()
    )

    total = trades.count()
    if total == 0:
        print("\nAucun trade Finnhub sur la période : la bourse était-elle ouverte, l'adaptateur lancé ?\n")
        spark.stop()
        return

    # 1. Volume, symboles, rejets
    nb_symboles = trades.select("symbole").distinct().count()
    rejets = trades.filter(F.col("motif_rejet").isNotNull()).groupBy("motif_rejet").count().collect()
    top_symboles = trades.groupBy("symbole").count().orderBy(F.col("count").desc()).limit(5).collect()

    # 2. Trades identiques (aucun identifiant chez Finnhub)
    cle = ["symbole", "prix", "quantite", "ts_trade", F.array_join("conditions", ",").alias("cond")]
    groupes = trades.groupBy(*cle).count()
    repartition = {r["count"]: r["n"] for r in groupes.groupBy("count").agg(F.count("*").alias("n")).collect()}
    trades_en_groupe = sum(k * v for k, v in repartition.items() if k > 1)

    # 3. Désordre : retard de chaque trade sur le trade le plus récent déjà écrit dans Kafka
    ordre = Window.orderBy("ts_kafka", "partition", "offset").rowsBetween(Window.unboundedPreceding, -1)
    retards = (
        trades.withColumn("max_avant", F.max("ts_trade").over(ordre))
        .withColumn("retard_ms", F.greatest(F.col("max_avant") - F.col("ts_trade"), F.lit(0)))
        .filter(F.col("max_avant").isNotNull())
    )
    stats = retards.agg(
        F.expr("percentile_approx(retard_ms, 0.5)").alias("p50"),
        F.expr("percentile_approx(retard_ms, 0.95)").alias("p95"),
        F.expr("percentile_approx(retard_ms, 0.99)").alias("p99"),
        F.max("retard_ms").alias("max"),
        F.sum(F.when(F.col("retard_ms") > 0, 1).otherwise(0)).alias("en_desordre"),
        F.sum(F.when(F.col("retard_ms") > WATERMARK_S * 1000, 1).otherwise(0)).alias("au_dela_watermark"),
    ).collect()[0]

    print("\n================ VÉRIFICATION DU FLUX FINNHUB ================")
    print(f"Période (UTC)                 : {args.debut} -> {args.fin}")
    print(f"Trades Finnhub dans Kafka     : {total}")
    print(f"Symboles présents             : {nb_symboles} / 40")
    print("Symboles les plus actifs      : " + ", ".join(f"{r['symbole']} ({r['count']})" for r in top_symboles))
    print(f"Trades rejetés                : {sum(r['count'] for r in rejets)}")
    for r in rejets:
        print(f"   {r['motif_rejet']:<22}: {r['count']}")
    print()
    print("Trades identiques (conservés, Finnhub n'a pas d'identifiant)")
    for n in sorted(repartition):
        print(f"   groupes de {n} trade(s) identique(s) : {repartition[n]}")
    print(f"   trades appartenant à un groupe       : {trades_en_groupe} ({100 * trades_en_groupe / total:.1f} %)")
    print()
    print("Désordre des horodatages (retard sur le trade le plus récent déjà reçu)")
    print(f"   trades en désordre            : {stats['en_desordre']} ({100 * stats['en_desordre'] / total:.1f} %)")
    print(f"   retard médian / p95 / p99     : {stats['p50']} / {stats['p95']} / {stats['p99']} ms")
    print(f"   retard maximal                : {stats['max']} ms")
    print(f"   au-delà du watermark ({WATERMARK_S} s)  : {stats['au_dela_watermark']}")
    print("===============================================================\n")

    spark.stop()


if __name__ == "__main__":
    main()