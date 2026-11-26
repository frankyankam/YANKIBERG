# Image Airflow du projet : l'image officielle, plus les deux bibliothèques dont les DAG
# ont besoin pour contrôler la plateforme. Versions figées pour la reproductibilité.
# Réinstaller apache-airflow à la même version empêche pip de le mettre à jour par erreur
# (méthode recommandée par la documentation de l'image officielle).
FROM apache/airflow:3.3.2
RUN pip install --no-cache-dir \
        "apache-airflow==3.3.2" \
        "confluent-kafka==2.16.2" \
        "psycopg[binary]==3.3.9"
