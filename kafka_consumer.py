import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit
from os import environ

# Initialisation de la session Spark avec le connecteur Kafka et PostgreSQL
spark = SparkSession.builder \
    .appName("CryptoNewsStreaming") \
    .master(os.environ.get("SPARK_HOST", "local")) \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.2,org.postgresql:postgresql:42.2.18") \
    .getOrCreate()

# Connexion au topic Kafka
kafka_topic = "decrypt"
kafka_server = environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_server) \
    .option("subscribe", kafka_topic) \
    .load()

# Conversion du flux Kafka en chaînes de caractères
crypto_news = df.selectExpr("CAST(values AS STRING)")

# filtrer les messages contenant le mot "Crypto"
processed_news = crypto_news.filter(col("value").contains("Crypto"))

# Config PostgreSQL
db_url = os.environ.get("DB_URL", "jdbc:postgresql://localhost:5432/cryptodb")  # URL JDBC PostgreSQL
db_properties = {
    "user": "postgres",        # Remplace par ton nom d'utilisateur PostgreSQL
    "password": "admin",    # Remplace par ton mot de passe PostgreSQL
    "driver": "org.postgresql.Driver"
}

# Fonction pour écrire les données dans PostgreSQL par micro-batch
def write_to_postgres(batch_df, batch_id):
    batch_df.selectExpr("value AS news", "CURRENT_TIMESTAMP AS ingested_at") \
        .withColumn("source", lit("Kafka")) \
        .write \
        .jdbc(url=db_url, table="crypto_news", mode="append", properties=db_properties)

# Écriture des résultats dans PostgreSQL avec foreachBatch
query = processed_news.writeStream \
    .outputMode("append") \
    .foreachBatch(write_to_postgres) \
    .option("checkpointLocation", "/tmp/spark-checkpoint") \
    .start()

query.awaitTermination()
