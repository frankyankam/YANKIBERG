from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, LongType, ArrayType, DoubleType, StringType
from pyspark.sql.functions import col, from_json, timestamp_millis, isnan, trim, when
from pyspark.sql.functions import abs as abs_spark

# Adresse du broker vue depuis les conteneurs Docker (et non localhost:9092)
KAFKA_BOOTSTRAP = "broker:19092"
TOPIC = "trades-bruts"
CHECKPOINT = "/opt/spark/checkpoints/controle_qualite"

# Seuils des règles de qualité
TOLERANCE_MONTANT_USD = 0.01        # arrondi au centime de l'adaptateur
TOLERANCE_FUTUR_MS = 5_000          # 4,7 fois le pire décalage d'horloge mesuré (1,06 s)
TS_MIN_MS = 1_483_228_800_000       # 1er janvier 2017 00:00 UTC

# Schéma du format commun (11 champs)
SCHEMA = StructType([
    StructField("source", StringType(), True),
    StructField("symbole", StringType(), True),
    StructField("classe_actif", StringType(), True),
    StructField("trade_id", LongType(), True),
    StructField("prix", DoubleType(), True),
    StructField("quantite", DoubleType(), True),
    StructField("montant_usd", DoubleType(), True),
    StructField("sens", StringType(), True),
    StructField("conditions", ArrayType(StringType()), True),
    StructField("ts_trade", LongType(), True),
    StructField("ts_reception", LongType(), True),
])


def motif_rejet():
    """Renvoie le motif de la première règle violée, ou null si le trade est valide."""
    return (
        # P1 : un champ indispensable est vide
        when(
            col("source").isNull()
            | col("symbole").isNull()
            | col("classe_actif").isNull()
            | col("prix").isNull()
            | col("quantite").isNull()
            | col("ts_trade").isNull(),
            "champ_manquant",
        )
        # P2 : symbole vide une fois les espaces retirés
        .when(trim(col("symbole")) == "", "symbole_vide")
        # V1 : source hors liste
        .when(~col("source").isin("binance", "finnhub"), "source_inconnue")
        # N1 : prix négatif, nul ou NaN
        .when((col("prix") <= 0) | isnan(col("prix")), "prix_invalide")
        # N2 : quantité négative, nulle ou NaN
        .when((col("quantite") <= 0) | isnan(col("quantite")), "quantite_invalide")
        # C1 : montant absent ou incohérent avec prix x quantité
        .when(
            col("montant_usd").isNull()
            | (abs_spark(col("montant_usd") - col("prix") * col("quantite")) > TOLERANCE_MONTANT_USD),
            "montant_incoherent",
        )
        # T1 : horodatage antérieur à 2017
        .when(col("ts_trade") < TS_MIN_MS, "horodatage_absurde")
        # T2 : horodatage dans le futur (non testé si ts_reception est vide)
        .when(col("ts_trade") > (col("ts_reception") + TOLERANCE_FUTUR_MS), "horodatage_futur")
        # S1 : Binance sans identifiant de trade valide
        .when(
            (col("source") == "binance")
            & (col("trade_id").isNull() | (col("trade_id") <= 0)),
            "trade_id_invalide",
        )
        # S2 : Binance sans sens valide
        .when(
            (col("source") == "binance")
            & (col("sens").isNull() | ~col("sens").isin("achat", "vente")),
            "sens_invalide",
        )
        # S3 : Binance avec une classe d'actif inconnue
        .when(
            (col("source") == "binance")
            & ~col("classe_actif").isin("crypto", "or_tokenise", "action_tokenisee", "devise"),
            "classe_invalide",
        )
        # S4 : Finnhub avec une classe d'actif autre que action
        .when(
            (col("source") == "finnhub") & (col("classe_actif") != "action"),
            "classe_invalide",
        )
        # Aucune règle violée : le trade est valide
        .otherwise(None)
    )


def main():

    # Connexion au cluster
    spark = (
        SparkSession.builder
        .appName("controle-qualite")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    # On masque les messages INFO pour ne garder que l'essentiel
    spark.sparkContext.setLogLevel("WARN")

    flux = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    trade = (
        flux.select(from_json(col("value").cast("string"), SCHEMA).alias("t"))
        .select("t.*")
    )

    trade = (
        trade.withColumn("heure_trade", timestamp_millis(col("ts_trade")))
        .withColumn("heure_reception", timestamp_millis(col("ts_reception")))
        .withColumn("motif_rejet", motif_rejet())
    )

    trade.printSchema()

    requete = (
        trade.writeStream
        .format("console")
        .option("truncate", "false")
        .option("numRows", 5)
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime="10 seconds")
        .start()
    )
    requete.awaitTermination()


if __name__ == "__main__":
    main()