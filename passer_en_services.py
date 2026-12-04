"""
Transforme la chaîne temps réel en services Docker qui redémarrent seuls.

Avant : les adaptateurs, le pipeline Spark et le chargeur étaient lancés à la main, et
Kafka, PostgreSQL, Spark et Grafana n'avaient aucune règle de redémarrage. Après une panne
ou un redémarrage de la machine, la chaîne restait arrêtée.

Ce script modifie docker-compose.yaml :
  1. ajoute « restart: unless-stopped » à broker, postgres, spark-master, spark-worker, grafana ;
  2. déplace l'interface du traitement en cours (port 4040) de spark-master vers spark-pipeline,
     et ramène la mémoire de spark-master à 1 Go (le programme pilote n'y tourne plus) ;
  3. ajoute quatre services qui redémarrent seuls :
       spark-pipeline       les deux étages de Spark (spark/lancer_pipeline.sh)
       adaptateur-binance   adaptateur_binance.py
       adaptateur-finnhub   adaptateur_finnhub.py
       chargeur             charger_barres.py
     Ordre de démarrage imposé : Kafka et PostgreSQL, puis le pipeline, puis les adaptateurs
     et le chargeur.

Sécurité : chaque conteneur ne reçoit que les fichiers et le mot de passe dont il a besoin,
en variable d'environnement. Ni .env ni les clés privées ne sont montés.

Le script vérifie tout avant de modifier quoi que ce soit, garde une copie de l'ancien fichier
(docker-compose.avant_services.yaml) et affiche chaque modification.

Lancement, depuis ~/projet_pfe, environnement virtuel activé :
    python passer_en_services.py
"""

import difflib
import re
import shutil
import sys
from pathlib import Path

from dotenv import dotenv_values

COMPOSE = Path("docker-compose.yaml")
SAUVEGARDE = Path("docker-compose.avant_services.yaml")

FICHIERS_REQUIS = [
    "adaptateur_binance.py", "adaptateur_finnhub.py", "charger_barres.py",
    "config_kafka.py", "config_postgres.py",
    "symboles_binance.json", "symboles_finnhub.json",
    "spark/pipeline.py", "spark/lancer_pipeline.sh",
    "ingestion/Dockerfile", "ingestion/lancer.py", "ingestion/simuler_panne.py",
    "certs/ca/ca.crt",
]
VARIABLES_REQUISES = [
    "KAFKA_ADAPTATEUR_PASSWORD", "KAFKA_CHARGEUR_PASSWORD", "KAFKA_SPARK_PASSWORD",
    "ECRIVAIN_PASSWORD", "FINNHUB_API_KEY", "PLATEFORME_UID",
]
A_REDEMARRER = ["broker", "postgres", "spark-master", "spark-worker", "grafana"]

NOUVEAUX_SERVICES = """
  # ===== Chaîne temps réel : services qui redémarrent seuls =====
  # Ordre de démarrage : broker et postgres, puis spark-pipeline (sain), puis adaptateurs et chargeur.
  # Chaque conteneur ne reçoit que ses fichiers (lecture seule) et son mot de passe : jamais .env.

  # ----- pipeline Spark : étages 1 (qualité) et 2 (barres), programme pilote -----
  # Arrêt propre : docker compose stop spark-pipeline (le script crée alors le fichier ARRET).
  spark-pipeline:
    image: pfe-spark:4.2.0          # même image que spark-master, qui est seul à la construire
    pull_policy: never
    hostname: spark-pipeline
    container_name: spark-pipeline
    command: ['bash', '/app/lancer_pipeline.sh']
    environment:
      KAFKA_SPARK_PASSWORD: ${KAFKA_SPARK_PASSWORD:?KAFKA_SPARK_PASSWORD manquant dans .env}
    ports:
      - '127.0.0.1:4040:4040'   # interface du traitement en cours
    volumes:
      - ./spark:/app
      - spark_ivy:/opt/spark/ivy
      - spark_checkpoints:/opt/spark/checkpoints
      - ./certs/ca/ca.crt:/opt/spark/certs/ca.crt:ro
    healthcheck:
      test: ['CMD', 'python3', '-c', "import urllib.request; urllib.request.urlopen('http://localhost:4040/api/v1/applications', timeout=3)"]
      interval: 15s
      timeout: 5s
      retries: 3
      start_period: 180s
    stop_grace_period: 90s          # laisse le temps de terminer les lots en cours
    restart: unless-stopped
    mem_limit: 2g
    depends_on:
      - broker
      - spark-worker

  # ----- adaptateur Binance -----
  adaptateur-binance:
    build: ./ingestion
    image: pfe-ingestion:1.0
    container_name: adaptateur-binance
    user: '${PLATEFORME_UID:?PLATEFORME_UID manquant, lance preparer_plateforme.py}'
    command: ['python', '/opt/ingestion/lancer.py', 'adaptateur_binance.py']
    environment:
      PYTHONUNBUFFERED: '1'
      KAFKA_BOOTSTRAP: broker:19093       # port sécurisé interne au réseau Docker
      KAFKA_ADAPTATEUR_PASSWORD: ${KAFKA_ADAPTATEUR_PASSWORD:?KAFKA_ADAPTATEUR_PASSWORD manquant dans .env}
    volumes:
      - ./adaptateur_binance.py:/app/adaptateur_binance.py:ro
      - ./config_kafka.py:/app/config_kafka.py:ro
      - ./symboles_binance.json:/app/symboles_binance.json:ro
      - ./certs/ca/ca.crt:/app/certs/ca/ca.crt:ro
    stop_grace_period: 20s          # laisse le temps d'envoyer les derniers messages à Kafka
    restart: unless-stopped
    mem_limit: 256m
    depends_on:
      spark-pipeline:
        condition: service_healthy

  # ----- adaptateur Finnhub -----
  adaptateur-finnhub:
    image: pfe-ingestion:1.0
    pull_policy: never              # image construite par adaptateur-binance
    container_name: adaptateur-finnhub
    user: '${PLATEFORME_UID:?PLATEFORME_UID manquant, lance preparer_plateforme.py}'
    command: ['python', '/opt/ingestion/lancer.py', 'adaptateur_finnhub.py']
    environment:
      PYTHONUNBUFFERED: '1'
      KAFKA_BOOTSTRAP: broker:19093
      KAFKA_ADAPTATEUR_PASSWORD: ${KAFKA_ADAPTATEUR_PASSWORD:?KAFKA_ADAPTATEUR_PASSWORD manquant dans .env}
      FINNHUB_API_KEY: ${FINNHUB_API_KEY:?FINNHUB_API_KEY manquant dans .env}
    volumes:
      - ./adaptateur_finnhub.py:/app/adaptateur_finnhub.py:ro
      - ./config_kafka.py:/app/config_kafka.py:ro
      - ./symboles_finnhub.json:/app/symboles_finnhub.json:ro
      - ./certs/ca/ca.crt:/app/certs/ca/ca.crt:ro
    stop_grace_period: 20s
    restart: unless-stopped
    mem_limit: 256m
    depends_on:
      spark-pipeline:
        condition: service_healthy

  # ----- chargeur : topic barres vers PostgreSQL -----
  chargeur:
    image: pfe-ingestion:1.0
    pull_policy: never              # image construite par adaptateur-binance
    container_name: chargeur
    user: '${PLATEFORME_UID:?PLATEFORME_UID manquant, lance preparer_plateforme.py}'
    command: ['python', '/opt/ingestion/lancer.py', 'charger_barres.py']
    environment:
      PYTHONUNBUFFERED: '1'
      KAFKA_BOOTSTRAP: broker:19093
      KAFKA_CHARGEUR_PASSWORD: ${KAFKA_CHARGEUR_PASSWORD:?KAFKA_CHARGEUR_PASSWORD manquant dans .env}
      POSTGRES_HOTE: postgres             # nom présent dans le certificat de PostgreSQL
      POSTGRES_PORT: '5432'
      ECRIVAIN_PASSWORD: ${ECRIVAIN_PASSWORD:?ECRIVAIN_PASSWORD manquant dans .env}
    volumes:
      - ./charger_barres.py:/app/charger_barres.py:ro
      - ./config_kafka.py:/app/config_kafka.py:ro
      - ./config_postgres.py:/app/config_postgres.py:ro
      - ./certs/ca/ca.crt:/app/certs/ca/ca.crt:ro
    stop_grace_period: 20s
    restart: unless-stopped
    mem_limit: 256m
    depends_on:
      postgres:
        condition: service_healthy
      spark-pipeline:
        condition: service_healthy
"""


def bloc_service(texte, nom):
    """Renvoie (début, fin) du bloc d'un service de premier niveau dans docker-compose."""
    m = re.search(rf"^  {re.escape(nom)}:\n", texte, re.M)
    if not m:
        return None
    suivant = re.search(r"^(  \S|\S)", texte[m.end():], re.M)
    fin = m.end() + suivant.start() if suivant else len(texte)
    return m.start(), fin


def arreter(message):
    sys.exit(f"ARRÊT, rien n'a été modifié : {message}")


def verifier_prerequis():
    manquants = [f for f in FICHIERS_REQUIS if not Path(f).exists()]
    if manquants:
        arreter("fichiers absents : " + ", ".join(manquants))

    if 'os.getenv("KAFKA_BOOTSTRAP"' not in Path("config_kafka.py").read_text(encoding="utf-8"):
        arreter("config_kafka.py est l'ancienne version : remplace-le par le nouveau.")
    if 'os.getenv("POSTGRES_HOTE"' not in Path("config_postgres.py").read_text(encoding="utf-8"):
        arreter("config_postgres.py est l'ancienne version : remplace-le par le nouveau.")

    chargeur = Path("charger_barres.py").read_text(encoding="utf-8")
    if 'config_kafka("chargeur")' not in chargeur or "config_postgres(" not in chargeur:
        arreter("charger_barres.py ne passe pas par config_kafka(\"chargeur\") et config_postgres(...). "
                "Envoie-le-moi pour que je l'adapte.")

    env = dotenv_values(".env")
    absentes = [v for v in VARIABLES_REQUISES if not env.get(v)]
    if absentes:
        arreter("variables absentes de .env : " + ", ".join(absentes))


def modifier(texte):
    if re.search(r"^  spark-pipeline:\n", texte, re.M):
        arreter("le service spark-pipeline existe déjà : ce script a déjà été appliqué.")

    # 1. règles de redémarrage
    for nom in A_REDEMARRER:
        position = bloc_service(texte, nom)
        if position is None:
            arreter(f"service {nom} introuvable dans {COMPOSE}.")
        debut, fin = position
        bloc = texte[debut:fin]
        if re.search(r"^    restart:", bloc, re.M):
            continue
        nouveau, n = re.subn(r"^(    container_name: .*\n)", r"\1    restart: unless-stopped\n", bloc, count=1, flags=re.M)
        if n != 1:
            arreter(f"pas de ligne container_name dans le service {nom}.")
        texte = texte[:debut] + nouveau + texte[fin:]

    # 2. spark-master : port 4040 et mémoire
    debut, fin = bloc_service(texte, "spark-master")
    bloc = texte[debut:fin]
    bloc, n_port = re.subn(r"^      - '127\.0\.0\.1:4040:4040'.*\n", "", bloc, flags=re.M)
    if n_port != 1:
        arreter("ligne du port 4040 introuvable dans spark-master.")
    bloc = re.sub(r"^    mem_limit: 2g\n", "    mem_limit: 1g                  # le programme pilote tourne dans spark-pipeline\n",
                  bloc, count=1, flags=re.M)
    texte = texte[:debut] + bloc + texte[fin:]

    # 3. nouveaux services, juste avant la section volumes
    m = re.search(r"^volumes:\n", texte, re.M)
    if not m:
        arreter("section « volumes: » introuvable à la fin du fichier.")
    return texte[:m.start()].rstrip("\n") + "\n" + NOUVEAUX_SERVICES + "\n" + texte[m.start():]


def main():
    if not COMPOSE.exists():
        arreter("lance le script depuis la racine du projet (~/projet_pfe).")
    verifier_prerequis()
    avant = COMPOSE.read_text(encoding="utf-8")
    apres = modifier(avant)

    print("Modifications de docker-compose.yaml :\n")
    for ligne in difflib.unified_diff(avant.splitlines(), apres.splitlines(), "avant", "après", lineterm="", n=1):
        print("   " + ligne)

    shutil.copy2(COMPOSE, SAUVEGARDE)
    COMPOSE.write_text(apres, encoding="utf-8")
    print(f"\n{COMPOSE} enregistré. Ancienne version gardée dans {SAUVEGARDE}.")
    print("\nÉtapes suivantes :")
    print("  1. arrêter les programmes lancés à la main (Ctrl+C dans leurs terminaux) et le pipeline :")
    print("       docker exec spark-master touch /app/ARRET")
    print("  2. docker compose up -d --build")
    print("  3. docker compose ps        (les 4 nouveaux services doivent être « Up »)")
    print("  4. python tester_reprise.py")


if __name__ == "__main__":
    main()
