"""
Contrôles de santé de la plateforme, utilisés par le DAG sante_plateforme.

Chaque fonction contrôle un service et renvoie TOUJOURS un résultat, même si le service
est injoignable (elle ne lève pas d'exception) :
    {"service": ..., "etat": "ok" | "alerte" | "panne", "mesure": nombre ou None, "detail": texte}

  ok      le service fonctionne et fait son travail
  alerte  le service répond, mais quelque chose ne va pas (ex. : Spark tourne, pas le pipeline)
  panne   le service ne répond pas, ou la chaîne ne produit plus de données

Toutes les connexions sont chiffrées et le serveur est vérifié avec l'autorité de la
plateforme (CA), comme pour les autres programmes du projet. Les comptes utilisés n'ont
que des droits de lecture minimaux (voir preparer_surveillance.py).

Ce fichier est dans airflow/plugins : Airflow ajoute ce dossier aux chemins de Python,
le DAG peut donc l'importer. Il ne dépend pas d'Airflow et peut être testé seul.
"""

import json
import os
import ssl
import urllib.request

CA = os.environ.get("CA_PLATEFORME", "/opt/airflow/certs/ca.crt")
TOPICS = ["trades-bruts", "trades-valides", "trades-rejetes", "barres"]

# Fraîcheur des barres Binance (le marché crypto ne ferme jamais) : âge de la dernière barre
SEUIL_ALERTE_S = 5 * 60
SEUIL_PANNE_S = 15 * 60


def resultat(service, etat, detail, mesure=None):
    return {"service": service, "etat": etat, "mesure": mesure, "detail": detail[:500]}


def config_kafka():
    return {
        "bootstrap.servers": os.environ.get("KAFKA_INTERNE", "broker:19093"),
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "SCRAM-SHA-512",
        "sasl.username": "surveillance",
        "sasl.password": os.environ.get("KAFKA_SURVEILLANCE_PASSWORD", ""),
        "ssl.ca.location": CA,
        "log_level": 2,
    }


def config_postgres():
    return {
        "host": os.environ.get("PG_HOTE", "postgres"),
        "port": int(os.environ.get("PG_PORT", "5432")),
        "dbname": "pfe",
        "user": "surveillance",
        "password": os.environ.get("SURVEILLANCE_PG_PASSWORD", ""),
        "sslmode": "verify-full",
        "sslrootcert": CA,
        "connect_timeout": 10,
    }


def controler_kafka():
    """Le broker répond, les 4 topics existent ; mesure = nombre total de messages écrits
    dans trades-bruts (comparé au contrôle précédent pour savoir si des trades arrivent)."""
    from confluent_kafka import Consumer, TopicPartition
    from confluent_kafka.admin import AdminClient
    try:
        config = config_kafka()
        metadonnees = AdminClient(config).list_topics(timeout=10)
        absents = [t for t in TOPICS if t not in metadonnees.topics]
        if absents:
            return resultat("kafka", "panne", f"topics absents : {', '.join(absents)}")
        # Lecture des seules positions de fin (aucun message lu, aucun groupe rejoint)
        consommateur = Consumer({**config, "group.id": "surveillance-sante", "enable.auto.commit": False})
        try:
            total = 0
            for partition in metadonnees.topics["trades-bruts"].partitions:
                _, fin = consommateur.get_watermark_offsets(TopicPartition("trades-bruts", partition), timeout=10)
                total += fin
        finally:
            consommateur.close()
        return resultat("kafka", "ok", f"broker joignable, 4 topics présents ; {total} trades écrits "
                                       f"au total dans trades-bruts", total)
    except Exception as e:                       # noqa: BLE001 : toute erreur = service en panne
        return resultat("kafka", "panne", f"broker injoignable : {e}")


def controler_spark(url=None):
    """Le maître est actif, au moins un travailleur est vivant, le pipeline tourne."""
    url = url or os.environ.get("SPARK_MAITRE_JSON", "http://spark-master:8080/json/")
    try:
        with urllib.request.urlopen(url, timeout=10) as reponse:
            etat = json.load(reponse)
    except Exception as e:                       # noqa: BLE001
        return resultat("spark", "panne", f"maître Spark injoignable : {e}")
    travailleurs = etat.get("aliveworkers",
                            sum(1 for w in etat.get("workers", []) if w.get("state") == "ALIVE"))
    applications = [a.get("name") for a in etat.get("activeapps", [])]
    if etat.get("status") != "ALIVE" or travailleurs < 1:
        return resultat("spark", "panne", f"maître : {etat.get('status')}, travailleurs actifs : {travailleurs}",
                        travailleurs)
    if "pipeline" not in applications:
        return resultat("spark", "alerte", f"maître et {travailleurs} travailleur(s) actifs, mais le "
                                           f"pipeline ne tourne pas", travailleurs)
    return resultat("spark", "ok", f"maître et {travailleurs} travailleur(s) actifs, pipeline en cours",
                    travailleurs)


def controler_postgres():
    """La base répond, et la dernière barre Binance est récente : preuve que toute la chaîne
    (adaptateur, Kafka, Spark, chargeur) produit des données. Mesure = âge en secondes."""
    import psycopg
    try:
        with psycopg.connect(**config_postgres()) as conn:
            age, = conn.execute("SELECT EXTRACT(EPOCH FROM (now() - max(charge_le))) "
                                "FROM barres WHERE source = 'binance'").fetchone()
    except Exception as e:                       # noqa: BLE001
        return resultat("postgres", "panne", f"base injoignable : {e}")
    if age is None:
        return resultat("postgres", "alerte", "base joignable, mais aucune barre Binance en base")
    age = float(age)
    texte = f"dernière barre Binance chargée il y a {age / 60:.1f} min"
    if age <= SEUIL_ALERTE_S:
        return resultat("postgres", "ok", texte, age)
    if age <= SEUIL_PANNE_S:
        return resultat("postgres", "alerte", texte + " (flux ralenti ?)", age)
    return resultat("postgres", "panne", texte + " : la chaîne ne produit plus de données", age)


def controler_grafana(url=None):
    """Grafana répond en HTTPS (certificat vérifié) et accède à sa propre base."""
    url = url or os.environ.get("GRAFANA_SANTE", "https://grafana:3000/api/health")
    try:
        contexte = ssl.create_default_context(cafile=CA)
        with urllib.request.urlopen(url, timeout=10, context=contexte) as reponse:
            corps = json.load(reponse)
    except Exception as e:                       # noqa: BLE001
        return resultat("grafana", "panne", f"Grafana injoignable : {e}")
    if corps.get("database") != "ok":
        return resultat("grafana", "alerte", f"Grafana répond, base interne : {corps.get('database')}")
    return resultat("grafana", "ok", f"Grafana {corps.get('version', '')} répond en HTTPS")


def enregistrer(resultats, execution):
    """Écrit les résultats dans sante_plateforme. Pour Kafka, compare le nombre de trades au
    contrôle précédent : s'il n'a pas augmenté, aucun trade n'arrive (adaptateurs arrêtés ?).
    Supprime les contrôles de plus de 7 jours. Renvoie les résultats, éventuellement corrigés."""
    import psycopg
    with psycopg.connect(**config_postgres()) as conn:
        for r in resultats:
            if r["service"] == "kafka" and r["etat"] == "ok":
                precedent = conn.execute(
                    "SELECT mesure FROM sante_plateforme WHERE service = 'kafka' AND mesure IS NOT NULL "
                    "ORDER BY controle_le DESC LIMIT 1").fetchone()
                if precedent and r["mesure"] <= precedent[0]:
                    r["etat"] = "alerte"
                    r["detail"] += " ; aucun nouveau trade depuis le contrôle précédent (adaptateurs arrêtés ?)"
                elif precedent:
                    r["detail"] += f" ; {int(r['mesure'] - precedent[0])} nouveaux depuis le contrôle précédent"
            conn.execute(
                "INSERT INTO sante_plateforme (execution, service, etat, mesure, detail) "
                "VALUES (%s, %s, %s, %s, %s)",
                (execution, r["service"], r["etat"], r["mesure"], r["detail"]))
        conn.execute("DELETE FROM sante_plateforme WHERE controle_le < now() - interval '7 days'")
    return resultats
