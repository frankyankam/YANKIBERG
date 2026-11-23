"""
Tests des 12 règles de qualité sur des trades fabriqués à la main.

Chaque cas part d'un trade valide et modifie un seul champ pour violer une seule règle.
On compare le motif obtenu au motif attendu.

Lancement (pas besoin de Kafka) :
docker exec -it spark-master /opt/spark/bin/spark-submit /app/test_controle_qualite.py
"""

import sys

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType

# On réutilise exactement le schéma et les règles du traitement réel
from controle_qualite import SCHEMA, motif_rejet

# Trades valides servant de base
TS = 1_793_200_000_000  # 28 octobre 2026, en millisecondes

BASE_BINANCE = dict(
    source="binance", symbole="BTCUSDT", classe_actif="crypto", trade_id=1,
    prix=100.0, quantite=2.0, montant_usd=200.0, sens="achat",
    conditions=None, ts_trade=TS, ts_reception=TS + 200,
)

BASE_FINNHUB = dict(
    source="finnhub", symbole="AAPL", classe_actif="action", trade_id=None,
    prix=100.0, quantite=2.0, montant_usd=200.0, sens=None,
    conditions=["1", "12"], ts_trade=TS, ts_reception=TS + 200,
)


def cas(nom, base, attendu, **modifs):
    """Copie le trade de base, applique les modifications, et note le motif attendu."""
    trade = dict(base)
    trade.update(modifs)
    return nom, trade, attendu


CAS = [
    # Trades valides : aucun motif attendu
    cas("binance valide", BASE_BINANCE, None),
    cas("finnhub valide", BASE_FINNHUB, None),

    # A. Une règle violée par cas : un motif attendu
    cas("P1 prix absent", BASE_BINANCE, "champ_manquant", prix=None),
    cas("P2 symbole fait d'espaces", BASE_BINANCE, "symbole_vide", symbole="   "),
    cas("V1 source inconnue", BASE_BINANCE, "source_inconnue", source="kraken"),
    cas("N1 prix NaN", BASE_BINANCE, "prix_invalide", prix=float("nan")),
    cas("N2 quantite nulle", BASE_BINANCE, "quantite_invalide", quantite=0.0),
    cas("C1 montant incoherent", BASE_BINANCE, "montant_incoherent", montant_usd=250.0),
    cas("C1 montant absent", BASE_BINANCE, "montant_incoherent", montant_usd=None),
    cas("T1 horodatage en 1970", BASE_BINANCE, "horodatage_absurde", ts_trade=1_000),
    cas("T2 trade 6 s dans le futur", BASE_BINANCE, "horodatage_futur", ts_trade=TS + 200 + 6_000),
    cas("S1 binance sans trade_id", BASE_BINANCE, "trade_id_invalide", trade_id=None),
    cas("S2 binance sans sens", BASE_BINANCE, "sens_invalide", sens=None),
    cas("S2 sens en anglais", BASE_BINANCE, "sens_invalide", sens="buy"),
    cas("S3 classe mal ecrite", BASE_BINANCE, "classe_invalide", classe_actif="cripto"),
    cas("S4 finnhub classe crypto", BASE_FINNHUB, "classe_invalide", classe_actif="crypto"),

    # B. Cas limites : le trade doit être accepté
    cas("C1 ecart 0,004 accepte", BASE_BINANCE, None, montant_usd=200.004),
    cas("T2 trade 4 s dans le futur accepte", BASE_BINANCE, None, ts_trade=TS + 200 + 4_000),
    cas("T2 sans ts_reception accepte", BASE_BINANCE, None, ts_reception=None),

    # C. Ordre des règles : deux règles violées, la première l'emporte
    cas("P1 avant V1 (prix absent + source)", BASE_BINANCE, "champ_manquant", prix=None, source="kraken"),
]


def main():
    spark = SparkSession.builder.appName("test-controle-qualite").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # Schéma des tests = nom du cas + 11 champs + motif attendu
    schema_test = StructType(
        [StructField("cas", StringType(), False)]
        + SCHEMA.fields
        + [StructField("attendu", StringType(), True)]
    )
    lignes = [
        (nom, *[trade[champ.name] for champ in SCHEMA.fields], attendu)
        for nom, trade, attendu in CAS
    ]
    df = spark.createDataFrame(lignes, schema_test).withColumn("obtenu", motif_rejet())

    resultats = df.select("cas", "attendu", "obtenu").collect()

    echecs = 0
    for r in resultats:
        ok = r["attendu"] == r["obtenu"]
        echecs += 0 if ok else 1
        print(f"{'OK   ' if ok else 'ECHEC'} | {r['cas']:<35} | attendu : {r['attendu']} | obtenu : {r['obtenu']}")

    print(f"\n{len(resultats) - echecs} / {len(resultats)} cas conformes")
    spark.stop()
    sys.exit(1 if echecs else 0)


if __name__ == "__main__":
    main()