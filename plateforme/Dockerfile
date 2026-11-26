# Interface web de la plateforme : Python, FastAPI et Uvicorn (versions figées).
# Le code est monté en lecture seule par docker-compose (./plateforme -> /app) :
# l'image ne contient que les dépendances.
FROM python:3.12-slim
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
WORKDIR /app
ENV PYTHONUNBUFFERED=1
CMD ["python", "serveur.py"]
