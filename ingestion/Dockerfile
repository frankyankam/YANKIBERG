# Image des programmes Python de la chaîne temps réel : adaptateurs Binance et Finnhub, chargeur.
# Le code n'est pas copié dans l'image : docker-compose monte les fichiers du projet en lecture
# seule, un par un, sans jamais monter .env ni le dossier des clés privées.
FROM python:3.12-slim

RUN pip install --no-cache-dir \
        confluent-kafka==2.15.0 \
        websocket-client==1.9.2 \
        python-dotenv==1.2.3 \
        "psycopg[binary]==3.3.9"

COPY lancer.py simuler_panne.py /opt/ingestion/
WORKDIR /app
