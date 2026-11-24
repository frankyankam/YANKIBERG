"""
Options de connexion de Spark à Kafka par le port sécurisé (TLS + SCRAM, compte « spark »).

Utilisation dans une lecture ou une écriture Kafka :
    from config_kafka_spark import options_kafka
    spark.readStream.format("kafka").options(**options_kafka()).option("subscribe", ...)

Le mot de passe vient de la variable d'environnement KAFKA_SPARK_PASSWORD, que
docker-compose transmet aux conteneurs Spark depuis .env. Le certificat de notre
autorité est monté dans les conteneurs en lecture seule.
Le préfixe « kafka. » indique à Spark de transmettre l'option au client Kafka.
"""

import os

KAFKA_SECURISE = "broker:19093"                       # port sécurisé interne au réseau Docker
CERTIFICAT_AUTORITE = "/opt/spark/certs/ca.crt"


def options_kafka():
    mot_de_passe = os.environ.get("KAFKA_SPARK_PASSWORD")
    if not mot_de_passe:
        raise RuntimeError("KAFKA_SPARK_PASSWORD absent de l'environnement du conteneur Spark "
                           "(vérifier docker-compose.yaml et .env).")
    if not os.path.exists(CERTIFICAT_AUTORITE):
        raise RuntimeError(f"{CERTIFICAT_AUTORITE} absent du conteneur (vérifier les volumes de docker-compose.yaml).")
    return {
        "kafka.bootstrap.servers": KAFKA_SECURISE,
        "kafka.security.protocol": "SASL_SSL",        # chiffrement TLS + authentification
        "kafka.sasl.mechanism": "SCRAM-SHA-512",
        "kafka.sasl.jaas.config": (
            "org.apache.kafka.common.security.scram.ScramLoginModule required "
            f'username="spark" password="{mot_de_passe}";'
        ),
        "kafka.ssl.truststore.type": "PEM",          # le certificat de l'autorité, au format PEM
        "kafka.ssl.truststore.location": CERTIFICAT_AUTORITE,
    }
