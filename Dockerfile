# Utiliser une image de base Python
FROM python:3.10-slim

# Définir le répertoire de travail
WORKDIR /app

# Installer les dépendances système nécessaires
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    gcc g++ libc-dev librdkafka-dev openjdk-17-jre && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

# On défini le java home
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
# Copier les fichiers de l'application
COPY . /app

# Installer les dépendances Python
RUN pip install --no-cache-dir -r requirements.txt

# Exposer les ports nécessaires (exemple Kafka ou PySpark)
EXPOSE 9092
EXPOSE 7077

# Exécuter les deux scripts avec `CMD`
CMD ["sh", "-c", "python kafka_consumer.py & python kafka_producer.py"]
