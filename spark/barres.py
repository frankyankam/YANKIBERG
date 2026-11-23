"""
Étage 2 : barres de prix calculées à partir de trades-valides.

Deux familles de requêtes lisent le topic trades-valides et écrivent dans le topic barres :
  - 6 requêtes de barres DÉFINITIVES (Binance et Finnhub x 10 s, 1 min, 5 min), en mode append :
    une barre n'est écrite qu'une fois, quand sa fenêtre est close ;
  - 4 requêtes de barres PROVISOIRES (Binance et Finnhub x 1 min, 5 min), en mode update :
    la barre de la fenêtre en cours est republiée à chaque lot, pour suivre la bougie en direct.
Le champ definitive distingue les deux ; la barre définitive remplace la provisoire en base.

Toutes les 30 s, un bilan cumulé est affiché pour chaque requête.

Ce module peut être lancé seul pour tester l'étage 2 ; en exploitation,
c'est pipeline.py qui lance les deux étages ensemble.

Lancement de l'étage 2 seul :
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
  --conf spark.jars.ivy=/opt/spark/ivy \
  /app/barres.py

Arrêt propre (dans un autre terminal) :
docker exec spark-master touch /app/ARRET
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, window, struct, when, lit, from_json, timestamp_millis,
    min, max, sum, count, min_by, max_by,
)

# Le même schéma que l'étage 1 : les messages de trades-valides ont les 11 champs
from controle_qualite import SCHEMA
# Fonctions de l'étage 1, déjà testées : écriture Kafka et surveillance commune
from pipeline_qualite import vers_kafka, surveiller

KAFKA_BOOTSTRAP = "broker:19092"
TOPIC_ENTREE = "trades-valides"
TOPIC_SORTIE = "barres"
DOSSIER_CHECKPOINTS = "/opt/spark/checkpoints/barres"   # un sous-dossier par requête
STARTING_OFFSETS = "earliest"       # test : relit les trades déjà présents dans trades-valides
WATERMARK = "30 seconds"            # même retard accepté qu'à l'étage 1

# Barres définitives : (source, durée au format Spark, horizon stocké dans la barre)
COMBINAISONS = [
    ("binance", "10 seconds", "10s"),
    ("binance", "1 minute", "1min"),
    ("binance", "5 minutes", "5min"),
    ("finnhub", "10 seconds", "10s"),
    ("finnhub", "1 minute", "1min"),
    ("finnhub", "5 minutes", "5min"),
]

# Barres provisoires (bougie en direct). Pas de 10 s : la fenêtre se ferme presque aussi vite
# qu'un lot Spark (10 s), une version provisoire n'apporterait rien.
COMBINAISONS_PROVISOIRES = [
    ("binance", "1 minute", "1min"),
    ("binance", "5 minutes", "5min"),
    ("finnhub", "1 minute", "1min"),
    ("finnhub", "5 minutes", "5min"),
]

# Les 17 champs d'une barre : identité, prix (OHLC), volumes, statut
COLONNES_BARRE = [
    "source", "classe_actif", "symbole", "horizon", "debut_fenetre", "fin_fenetre",
    "ouverture", "plus_haut", "plus_bas", "cloture",
    "volume", "montant_usd", "nb_trades", "volume_achat", "volume_vente", "vwap",
    "definitive",
]


def lire_trades_valides(spark):
    """Lit trades-valides, applique le schéma et ajoute l'heure du trade en UTC."""
    flux = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_ENTREE)
        .option("startingOffsets", STARTING_OFFSETS)
        .load()
    )
    return (
        flux.select(from_json(col("value").cast("string"), SCHEMA).alias("t"))
        .select("t.*")
        .withColumn("heure_trade", timestamp_millis(col("ts_trade")))
    )


def trades_binance(trades):
    """Trades Binance valides, avec watermark et dédoublonnage sur (symbole, trade_id)."""
    return (
        trades
        .filter(col("source") == "binance")                       # 1. Binance uniquement
        .withWatermark("heure_trade", WATERMARK)                  # 2. retard accepté : 30 s
        .dropDuplicatesWithinWatermark(["symbole", "trade_id"])   # 3. un seul trade par clé
    )


def trades_binance_provisoires(trades):
    """Trades Binance valides, avec watermark, SANS le second dédoublonnage.

    Le mode update de Spark refuse d'enchaîner deux opérations à état (dédoublonnage puis
    agrégation). Les trades sont déjà dédoublonnés par l'étage 1 ; le second dédoublonnage ne
    rattrape que de rares copies dues à un lot rejoué après une panne. Si une telle copie fausse
    une barre provisoire, la barre définitive, elle dédoublonnée, la remplace à la clôture.
    """
    return (
        trades
        .filter(col("source") == "binance")
        .withWatermark("heure_trade", WATERMARK)
    )


def trades_finnhub(trades):
    """Trades Finnhub valides, avec watermark, sans dédoublonnage."""
    return (
        trades
        .filter(col("source") == "finnhub")
        .withWatermark("heure_trade", WATERMARK)
    )


def barres(trades_valides, duree, horizon, definitive):
    """Calcule les barres d'une durée donnée (ex. "1 minute") ; definitive : True ou False."""
    ordre = struct(col("heure_trade"), col("trade_id"))
    return (
        trades_valides
        .groupBy(
            window(col("heure_trade"), duree),
            col("source"),
            col("classe_actif"),
            col("symbole"),
        )
        .agg(
            max("prix").alias("plus_haut"),
            min("prix").alias("plus_bas"),
            min_by("prix", ordre).alias("ouverture"),
            max_by("prix", ordre).alias("cloture"),
            sum("quantite").alias("volume"),
            sum(col("prix") * col("quantite")).alias("montant_usd"),
            count("*").alias("nb_trades"),
            sum(when(col("sens") == "achat", col("quantite")).otherwise(0)).alias("volume_achat"),
            sum(when(col("sens") == "vente", col("quantite")).otherwise(0)).alias("volume_vente"),
        )
        # Finnhub ne fournit pas le sens du trade : null (inconnu) et non 0 (« aucun achat »)
        .withColumn("volume_achat", when(col("source") == "binance", col("volume_achat")))
        .withColumn("volume_vente", when(col("source") == "binance", col("volume_vente")))
        .withColumn("horizon", lit(horizon))
        .withColumn("debut_fenetre", col("window.start"))
        .withColumn("fin_fenetre", col("window.end"))
        .withColumn("vwap", col("montant_usd") / col("volume"))
        .withColumn("definitive", lit(definitive))
        .drop("window")
    )


def demarrer(df, nom, mode):
    """Démarre une requête qui écrit des barres dans le topic barres, avec son propre checkpoint.

    mode "append" : barres définitives, écrites une fois la fenêtre close ;
    mode "update" : barres provisoires, republiées à chaque lot tant que la fenêtre est ouverte.
    """
    return (
        df.writeStream
        .queryName(nom)
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", TOPIC_SORTIE)
        .option("checkpointLocation", f"{DOSSIER_CHECKPOINTS}/{nom}")
        .outputMode(mode)
        .trigger(processingTime="10 seconds")
        .start()
    )


def lancer_requetes(spark):
    """Lance les 10 requêtes de l'étage 2 (6 définitives, 4 provisoires) et renvoie leur dictionnaire."""
    trades = lire_trades_valides(spark)

    # Les trades de chaque source, préparés une seule fois
    trades_par_source = {
        "binance": trades_binance(trades),
        "finnhub": trades_finnhub(trades),
    }
    trades_provisoires = {
        "binance": trades_binance_provisoires(trades),
        "finnhub": trades_finnhub(trades),
    }

    requetes = {}
    # Barres définitives (mode append)
    for source, duree, horizon in COMBINAISONS:
        nom = f"{source}_{horizon}"                                  # ex. binance_10s
        barres_source = barres(trades_par_source[source], duree, horizon, definitive=True)
        requetes[nom] = demarrer(vers_kafka(barres_source, COLONNES_BARRE), nom, "append")
    # Barres provisoires (mode update) : la bougie en direct
    for source, duree, horizon in COMBINAISONS_PROVISOIRES:
        nom = f"{source}_{horizon}_prov"                             # ex. binance_1min_prov
        barres_source = barres(trades_provisoires[source], duree, horizon, definitive=False)
        requetes[nom] = demarrer(vers_kafka(barres_source, COLONNES_BARRE), nom, "update")
    return requetes


def main():
    spark = (
        SparkSession.builder
        .appName("barres")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    surveiller(lancer_requetes(spark))


if __name__ == "__main__":
    main()