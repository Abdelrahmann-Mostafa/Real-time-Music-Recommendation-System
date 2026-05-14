from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("SimpleKafkaReader") \
    .master("local[*]") \
    .getOrCreate()

# Read from Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "music-events") \
    .option("startingOffsets", "latest") \
    .load()

# Print the raw data
query = df.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)") \
    .writeStream \
    .outputMode("append") \
    .format("console") \
    .start()

query.awaitTermination()