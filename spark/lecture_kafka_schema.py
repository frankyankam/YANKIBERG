from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, LongType, ArrayType, DoubleType, StringType 
from pyspark.sql.functions import col, from_json, timestamp_millis

## Adresse du broker vue depuis les conteneurs Docker (et non localhost:9092
KAFKA_BOOTSTRAP = "broker:19092"
TOPIC = "trades-bruts"
CHECKPOINT = "/opt/spark/checkpoints/test_lecture_schema_v2"

# création du schema de notre json
SCHEMA= StructType([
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

def main():

    #connexion du cluster
    spark = (SparkSession.builder
            .appName("test-lecture-schema")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
            )

    # On masque les messages INFO pour ne garder que l'essentiel
    spark.sparkContext.setLogLevel("WARN")

    flux = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers",KAFKA_BOOTSTRAP )
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .load()
        )


    trade = (flux.select(from_json(col("value").cast("string"),SCHEMA).alias("t"))
                        .select("t.*"))

    trade = trade.withColumn("heure_trade", timestamp_millis(col("ts_trade")))\
                 .withColumn("heure_reception", timestamp_millis(col("ts_reception")))

    trade.printSchema()
    requete = (
        trade.writeStream
        .format("console")
        .option("truncate", "false")
        .option("numRows", 5)
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime = "10 seconds")
        .start()
    )
    requete.awaitTermination()

if __name__ == "__main__":
    main()