"""
Sprint 6, étage 1 : contrôle qualité, watermark et dédoublonnage.

Trois requêtes Spark lisent le topic trades-bruts et écrivent dans Kafka :
  1. trades Binance valides : watermark + dédoublonnage (symbole, trade_id) -> trades-valides
  2. trades Finnhub valides : watermark, pas de dédoublonnage              -> trades-valides
  3. trades rejetés, avec leur motif                                        -> trades-rejetes

Toutes les 30 s, un bilan cumulé est affiché pour chaque requête, et chaque lot
traité est enregistré dans /app/mesures/progression_<date>.csv (spark/mesures/ côté
projet) : débit reçu, débit traité, durée du lot. Ces mesures servent à la simulation
Big Data et à la surveillance de la plateforme.

Ce module fournit aussi à l'étage 2 et à pipeline.py l'écriture Kafka (vers_kafka)
et la surveillance commune (surveiller). Il peut être lancé seul pour tester l'étage 1 ;
en exploitation, c'est pipeline.py qui lance les deux étages ensemble.

Lancement de l'étage 1 seul :
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0 \
  --conf spark.jars.ivy=/opt/spark/ivy \
  /app/pipeline_qualite.py

Arrêt propre (dans un autre terminal) :
docker exec spark-master touch /app/ARRET
"""

import csv
import time
import os
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, timestamp_millis, to_json, struct

# Schéma et règles de qualité : le même code que celui testé (20 / 20)
from controle_qualite import SCHEMA, motif_rejet

KAFKA_BOOTSTRAP = "broker:19092"
TOPIC = "trades-bruts"
DOSSIER_CHECKPOINTS = "/opt/spark/checkpoints/pipeline_qualite"
WATERMARK = "30 seconds"            # désordre normal + blocages courts d'un adaptateur
PERIODE_BILAN_S = 30                # affichage du bilan toutes les 30 s
CHAMPS = [champ.name for champ in SCHEMA.fields]
FICHIER_ARRET = "/app/ARRET"        # sa création demande un arrêt propre du pipeline
DOSSIER_MESURES = "/app/mesures"    # un fichier CSV de mesures par exécution
COLONNES_MESURES = ["heure_utc", "requete", "lot", "lignes_entree", "debit_entree_par_s",
                    "debit_traite_par_s", "duree_lot_ms", "lignes_sortie", "cles_en_memoire",
                    "ignores_retard"]


def vers_kafka(df, colonnes):
    """Prépare l'écriture Kafka : clé = symbole, valeur = JSON des colonnes, champs null conservés."""
    return df.select(
        col("symbole").alias("key"),
        to_json(struct(*colonnes), options={"ignoreNullFields": "false"}).alias("value")
    )


def lire_trades(spark):
    """Lit le topic, applique le schéma, ajoute les heures UTC et le motif de rejet."""
    flux = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )
    return (
        flux.select(from_json(col("value").cast("string"), SCHEMA).alias("t"))
        .select("t.*")
        .withColumn("heure_trade", timestamp_millis(col("ts_trade")))
        .withColumn("heure_reception", timestamp_millis(col("ts_reception")))
        .withColumn("motif_rejet", motif_rejet())
    )


def trades_binance(trades):
    """Trades Binance valides, avec watermark et dédoublonnage sur (symbole, trade_id)."""
    return (
        trades
        .filter(col("source") == "binance")                       # 1. Binance uniquement
        .filter(col("motif_rejet").isNull())                      # 2. trades valides
        .withWatermark("heure_trade", WATERMARK)                  # 3. retard accepté : 30 s
        .dropDuplicatesWithinWatermark(["symbole", "trade_id"])   # 4. un seul trade par clé
    )


def trades_finnhub(trades):
    """Trades Finnhub valides, avec watermark, sans dédoublonnage."""
    return (
        trades
        .filter(col("source") == "finnhub")
        .filter(col("motif_rejet").isNull())
        .withWatermark("heure_trade", WATERMARK)
    )


def trades_rejetes(trades):
    """Trades qui violent au moins une règle de qualité."""
    return trades.filter(col("motif_rejet").isNotNull())


def demarrer(df, nom, topic):
    """Démarre une requête qui écrit dans un topic Kafka, avec son propre checkpoint."""
    return (
        df.writeStream
        .queryName(nom)
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", topic)
        .option("checkpointLocation", f"{DOSSIER_CHECKPOINTS}/{nom}")
        .trigger(processingTime="10 seconds")
        .start()
    )


def ouvrir_fichier_mesures():
    """Crée le fichier CSV des mesures de cette exécution et renvoie (fichier, écrivain)."""
    os.makedirs(DOSSIER_MESURES, exist_ok=True)
    chemin = f"{DOSSIER_MESURES}/progression_{datetime.now():%Y%m%d_%H%M%S}.csv"
    fichier = open(chemin, "w", newline="", encoding="utf-8")
    ecrivain = csv.writer(fichier)
    ecrivain.writerow(COLONNES_MESURES)
    print(f"Mesures de chaque lot enregistrées dans {chemin}")
    return fichier, ecrivain


def enregistrer_mesure(ecrivain, nom, progres):
    """Écrit une ligne de mesures pour un lot qui a reçu des données."""
    if progres["numInputRows"] == 0:
        return                                          # lot vide : rien à mesurer
    operateurs = progres.get("stateOperators", [])
    ecrivain.writerow([
        progres["timestamp"],
        nom,
        progres["batchId"],
        progres["numInputRows"],
        round(progres.get("inputRowsPerSecond") or 0, 1),
        round(progres.get("processedRowsPerSecond") or 0, 1),
        progres["durationMs"]["triggerExecution"],
        progres["sink"].get("numOutputRows", -1),
        sum(o.get("numRowsTotal", 0) for o in operateurs),
        sum(o.get("numRowsDroppedByWatermark", 0) for o in operateurs),
    ])


def mettre_a_jour_bilan(requete, bilan, nom=None, ecrivain=None):
    """Ajoute au bilan les rapports de progression reçus depuis le dernier appel,
    et les enregistre dans le fichier de mesures si un écrivain est fourni."""
    for progres in requete.recentProgress:
        # Chaque rapport a sa propre heure, même les rapports « à vide » qui
        # réutilisent un numéro de lot : on se repère donc à l'heure.
        if progres["timestamp"] <= bilan["derniere_heure"]:
            continue
        bilan["derniere_heure"] = progres["timestamp"]
        if ecrivain is not None:
            enregistrer_mesure(ecrivain, nom, progres)
        bilan["lus_kafka"] += progres["numInputRows"]
        if progres["numInputRows"] > 0:                 # lot avec des données
            bilan["nb_lots"] += 1
            bilan["duree_totale_ms"] += progres["durationMs"]["triggerExecution"]
        sortis = progres["sink"].get("numOutputRows", 0)
        if sortis >= 0:                                 # -1 = valeur inconnue (lot vide)
            bilan["sortis"] += sortis
        for operateur in progres.get("stateOperators", []):
            bilan["ignores_retard"] += operateur.get("numRowsDroppedByWatermark", 0)
            bilan["doublons_supprimes"] += operateur.get("customMetrics", {}).get("numDroppedDuplicateRows", 0)
            bilan["cles_en_memoire"] = operateur.get("numRowsTotal", 0)


def afficher_bilans(bilans):
    """Affiche le bilan cumulé de chaque requête."""
    print("\n========== BILAN CUMULÉ ==========")
    for nom, b in bilans.items():
        duree_moy = b["duree_totale_ms"] / b["nb_lots"] if b["nb_lots"] > 0 else 0
        print(
            f"{nom:<17} | lus dans Kafka : {b['lus_kafka']:>8} | sortis : {b['sortis']:>7} "
            f"| doublons supprimés : {b['doublons_supprimes']:>6} | ignorés (retard) : {b['ignores_retard']:>5} "
            f"| clés en mémoire : {b['cles_en_memoire']:>6}| durée moy. lot : {duree_moy:>6.0f} ms"
        )
    print("==================================\n")


def surveiller(requetes):
    """Affiche un bilan toutes les 30 s et arrête proprement les requêtes à la demande (fichier d'arrêt ou Ctrl+C)."""
    bilans = {
        nom: dict(derniere_heure="", lus_kafka=0, sortis=0, doublons_supprimes=0,
                  ignores_retard=0, cles_en_memoire=0, nb_lots=0, duree_totale_ms=0)
        for nom in requetes
    }

    # Un fichier d'arrêt laissé par une exécution précédente arrêterait tout de suite le pipeline
    if os.path.exists(FICHIER_ARRET):
        os.remove(FICHIER_ARRET)
    print(f"\nPour arrêter proprement : docker exec spark-master touch {FICHIER_ARRET}\n")
    fichier_mesures, ecrivain = ouvrir_fichier_mesures()

    try:
        dernier_bilan = time.monotonic()
        while all(r.isActive for r in requetes.values()) and not os.path.exists(FICHIER_ARRET):
            time.sleep(1)                                               # fichier vérifié chaque seconde
            if time.monotonic() - dernier_bilan >= PERIODE_BILAN_S:     # bilan toutes les 30 s
                for nom, r in requetes.items():
                    mettre_a_jour_bilan(r, bilans[nom], nom, ecrivain)
                fichier_mesures.flush()                                 # mesures sur disque à chaque bilan
                afficher_bilans(bilans)
                dernier_bilan = time.monotonic()
        print("\nFichier d'arrêt détecté : fermeture propre des requêtes...")

    except KeyboardInterrupt:
        print("\nArrêt demandé (Ctrl+C) : le bilan final peut ne pas s'afficher...")

    finally:
        for nom, r in requetes.items():
            try:
                mettre_a_jour_bilan(r, bilans[nom], nom, ecrivain)   # derniers lots, si Spark répond encore
            except Exception:
                pass
            try:
                r.stop()
            except Exception:
                pass                                  # Spark déjà arrêté par le Ctrl+C
        afficher_bilans(bilans)
        fichier_mesures.close()
        if os.path.exists(FICHIER_ARRET):
            os.remove(FICHIER_ARRET)


def lancer_requetes(spark):
    """Lance les 3 requêtes de l'étage 1 (qualité et dédoublonnage) et renvoie leur dictionnaire."""
    trades = lire_trades(spark)
    return {
        "binance": demarrer(vers_kafka(trades_binance(trades), CHAMPS), "binance", "trades-valides"),
        "finnhub": demarrer(vers_kafka(trades_finnhub(trades), CHAMPS), "finnhub", "trades-valides"),
        "rejets": demarrer(vers_kafka(trades_rejetes(trades), CHAMPS + ["motif_rejet"]), "rejets", "trades-rejetes"),
    }


def main():
    spark = (
        SparkSession.builder
        .appName("pipeline-qualite")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    surveiller(lancer_requetes(spark))


if __name__ == "__main__":
    main()