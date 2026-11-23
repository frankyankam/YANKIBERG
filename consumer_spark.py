from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StringType, DoubleType, IntegerType, BooleanType, StructField
from pyspark.sql.functions import from_json,  col, to_timestamp, window , avg
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle
import pandas as pd
from typing import Iterator

schema = StructType([
    StructField("symbole", StringType(), True),
    StructField("prix", DoubleType(), True),
    StructField("volume", IntegerType(), True),
    StructField("horodatage", StringType(), True),
    StructField("anomalie", BooleanType(), True)
])

spark = SparkSession.builder \
    .appName("MarketPricesConsumer") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0") \
    .getOrCreate()

spark.conf.set("spark.sql.streaming.stateStore.providerClass", "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "market-prices") \
    .option("startingOffsets", "earliest") \
    .load()

df_lisible = df.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")
df_parsed= df_lisible.select(from_json(col("value"), schema).alias("data")).select("data.*")
df_avec_timestamp= df_parsed.withColumn("horodatage", to_timestamp(col("horodatage")))

df_moyenne= df_avec_timestamp.groupBy( 
    window(col("horodatage"), "2 minutes"), col("symbole")
).agg( avg("prix").alias("prix_moyen"))


output_schema = StructType([
    StructField("symbole", StringType(), True),
    StructField("prix", DoubleType(), True),
    StructField("prix_moyen", DoubleType(), True),
    StructField("anomalie", BooleanType(), True)
])

state_schema = StructType([
    StructField("somme", DoubleType(), True),
    StructField("compteur", IntegerType(), True)
])
class SimpleStatefulProcessor(StatefulProcessor):
    def init(self, handle: StatefulProcessorHandle):
        self.moyenne_state= handle.getValueState("Moyennestate", state_schema)

    def handleInputRows(self, key, rows, timerValues)-> Iterator[pd.DataFrame]:
         
        exists = self.moyenne_state.exists()
        if exists:
            somme, compteur = self.moyenne_state.get()
        else:
            somme, compteur = 0.0, 0

        for pdf in rows:
            for _, ligne in pdf.iterrows():
                prix = ligne["prix"]
                # calcule la moyenne actuelle avec somme/compteur
                if compteur > 0:
                    moyenne_actuelle= somme/compteur
                else:
                    moyenne_actuelle= prix
                # compare prix à cette moyenne pour décider anomalie

                ecart= abs(prix-moyenne_actuelle)/moyenne_actuelle
                anomalie = ecart> 0.03
                # met à jour somme et compteur
                somme += prix
                compteur += 1
                # yield le résultat pour cette ligne
                yield pd.DataFrame({
                "symbole": [key[0]],
                "prix": [prix],
                "prix_moyen": [round(moyenne_actuelle, 2)],
                "anomalie": [anomalie]
            })

        self.moyenne_state.update((somme, compteur))



    def close(self) -> None:
        pass            

df_anomalies = df_avec_timestamp.groupBy("symbole").transformWithStateInPandas(
    statefulProcessor=SimpleStatefulProcessor(),
    outputStructType=output_schema,
    outputMode="Update",
    timeMode="None"
)

query = df_anomalies.writeStream \
    .outputMode("update") \
    .format("console") \
    .start()

query.awaitTermination()