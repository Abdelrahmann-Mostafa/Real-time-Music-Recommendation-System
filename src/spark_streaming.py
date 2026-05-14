"""
Music Recommendation System — Spark Structured Streaming
Consumes from Kafka topic 'music-events' and computes:
  - Window analytics (30s window / 10s slide)
  - Average rating per artist
  - Interactions per user
  - Trending score (custom metric)
  - Alert system (trending + activity spike)
  - ML integration (Top-5 recommendations per user)
  - Late data handling via watermarking
"""

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, IntegerType,
    FloatType, StringType, TimestampType
)
from pyspark.ml.recommendation import ALSModel

# ─────────────────────────────────────────────
# 1. SPARK SESSION
# ─────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("MusicStreamingPipeline") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "8") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print("✓ Spark session started")

# ─────────────────────────────────────────────
# 2. LOAD SAVED ALS MODEL & COLD-START DATA
# ─────────────────────────────────────────────
MODEL_PATH          = "../models/als_music_model"
POPULAR_ARTISTS_CSV = "../data/processed/popular_artists.csv"

try:
    als_model = ALSModel.load(MODEL_PATH)
    print("✓ ALS model loaded")
except Exception as e:
    print(f"⚠ Could not load ALS model: {e}")
    als_model = None

# Cold-start fallback: top popular artists
try:
    popular_df = pd.read_csv(POPULAR_ARTISTS_CSV)
    top_popular = popular_df.sort_values("popularity_score", ascending=False).head(5)
    print("✓ Popular artists loaded for cold-start fallback")
except Exception as e:
    print(f"⚠ Could not load popular artists: {e}")
    top_popular = None

# Build artist ID -> name mapping from popular artists
artist_names = {}
if top_popular is not None:
    for row in top_popular.itertuples():
        artist_names[int(row.artist_id)] = f"Artist_{int(row.artist_id)}"  # Placeholder

print(f"✓ Artist mapping initialized")

# ─────────────────────────────────────────────
# 3. KAFKA SOURCE
# ─────────────────────────────────────────────
raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "music-events") \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

# ─────────────────────────────────────────────
# 4. PARSE JSON + SCHEMA VALIDATION
# ─────────────────────────────────────────────
event_schema = StructType([
    StructField("user_id",    IntegerType(),   True),
    StructField("artist_id",  IntegerType(),   True),
    StructField("artist_name", StringType(),   True),
    StructField("action",     StringType(),    True),
    StructField("rating",     FloatType(),     True),
    StructField("timestamp",  StringType(),    True),
])

parsed = raw_stream \
    .selectExpr("CAST(value AS STRING) as json_str") \
    .withColumn("data", F.from_json(F.col("json_str"), event_schema)) \
    .select("data.*") \
    .withColumn("event_time",
                F.to_timestamp(F.col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS")) \
    .filter(
        # Drop malformed records (nulls in critical fields)
        F.col("user_id").isNotNull() &
        F.col("artist_id").isNotNull() &
        F.col("rating").isNotNull() &
        F.col("event_time").isNotNull() &
        (F.col("rating") >= 1.0) &
        (F.col("rating") <= 5.0)
    )

# ─────────────────────────────────────────────
# 5. LATE DATA HANDLING — WATERMARK
# ─────────────────────────────────────────────
# Events arriving more than 10 seconds late will be dropped.
# This is mandatory per the assignment requirements.
watermarked = parsed.withWatermark("event_time", "10 seconds")

# ─────────────────────────────────────────────
# 6. WINDOW ANALYTICS (30s window / 10s slide)
# ─────────────────────────────────────────────

# 6a. Average rating per artist
avg_rating_per_artist = watermarked \
    .groupBy(
        F.window(F.col("event_time"), "30 seconds", "10 seconds"),
        F.col("artist_id")
    ) \
    .agg(
        F.avg("rating").alias("avg_rating"),
        F.count("*").alias("interaction_count")
    )

# 6b. Interaction count per user
interactions_per_user = watermarked \
    .groupBy(
        F.window(F.col("event_time"), "30 seconds", "10 seconds"),
        F.col("user_id")
    ) \
    .agg(F.count("*").alias("user_interactions"))

# ─────────────────────────────────────────────
# 7. CUSTOM METRIC — TRENDING SCORE
# ─────────────────────────────────────────────
# Trending score = interaction_count * avg_rating
# High score → artist is both popular AND well-rated right now
trending = avg_rating_per_artist \
    .withColumn(
        "trending_score",
        F.round(F.col("interaction_count") * F.col("avg_rating"), 2)
    ) \
    .orderBy(F.desc("trending_score"))

# ─────────────────────────────────────────────
# 8. ALERT SYSTEM
# ─────────────────────────────────────────────
# Alert 1: Artist trending (trending_score > 10)
artist_alerts = trending \
    .filter(F.col("trending_score") > 10) \
    .withColumn(
        "alert_message",
        F.concat_ws("",
            F.lit("ALERT: Artist "),
            F.col("artist_id").cast(StringType()),
            F.lit(" is TRENDING! (score="),
            F.col("trending_score").cast(StringType()),
            F.lit(")")
        )
    )

# Alert 2: User activity spike (> 5 interactions in 30s)
user_alerts = interactions_per_user \
    .filter(F.col("user_interactions") > 5) \
    .withColumn(
        "alert_message",
        F.concat_ws("",
            F.lit("ALERT: User "),
            F.col("user_id").cast(StringType()),
            F.lit(" activity spike! ("),
            F.col("user_interactions").cast(StringType()),
            F.lit(" interactions in 30s)")
        )
    )

# ─────────────────────────────────────────────
# 9. ML + STREAMING INTEGRATION
# ─────────────────────────────────────────────
# For each incoming event, generate Top-5 recommendations for that user.
# Uses the saved ALS model; falls back to popular artists for cold-start users.

def generate_recommendations(batch_df, batch_id):
    """
    Runs on each micro-batch.
    For each unique user in the batch, generate Top-5 recommendations.
    """
    if batch_df.count() == 0:
        return

    print(f"\n{'='*60}")
    print(f"Micro-batch {batch_id} — {batch_df.count()} events")
    print(f"{'='*60}")

    # Build artist name mapping from this batch
    local_artist_names = {}
    for row in batch_df.select("artist_id", "artist_name").distinct().collect():
        local_artist_names[row["artist_id"]] = row["artist_name"]
    
    # Update global mapping
    artist_names.update(local_artist_names)

    # Show raw events
    batch_df.select("user_id", "artist_id", "artist_name", "action", "rating", "event_time") \
            .show(5, truncate=False)

    if als_model is None:
        print("⚠ No ALS model available — skipping recommendations")
        return

    # Get unique users in this batch
    unique_users = batch_df.select("user_id").distinct()
    n_users = unique_users.count()

    # Split into warm vs cold-start users
    # Cold-start heuristic: user_id > 350000 (beyond training data range)
    warm_users = unique_users.filter(F.col("user_id") <= 350000)
    cold_users = unique_users.filter(F.col("user_id") >  350000)

    # Warm users → ALS recommendations
    if warm_users.count() > 0:
        recs = als_model.recommendForUserSubset(warm_users, 5)
        print(f"\n🎯 Top-5 Recommendations ({warm_users.count()} warm users):")
        for row in recs.collect():
            print(f"  User {row.user_id}:")
            for i, rec in enumerate(row.recommendations, 1):
                artist_name = artist_names.get(rec.artist_id, f"Artist_{rec.artist_id}")
                print(f"    {i}. {artist_name} (id={rec.artist_id}, score={rec.rating:.2f})")

    # Cold-start users → popular artists fallback
    if cold_users.count() > 0 and top_popular is not None:
        print(f"\n🆕 Cold-start fallback ({cold_users.count()} new users):")
        for row in cold_users.collect():
            print(f"  User {row.user_id}: Top popular artists")

    print(f"\n⏱ Batch {batch_id} processed")

# ─────────────────────────────────────────────
# 10. WRITE STREAMS
# ─────────────────────────────────────────────

# Stream A: ML recommendations (foreachBatch)
recs_query = parsed.writeStream \
    .foreachBatch(generate_recommendations) \
    .outputMode("append") \
    .trigger(processingTime="10 seconds") \
    .option("checkpointLocation", "/tmp/checkpoints/recs") \
    .start()

# Stream B: Trending scores to console
trending_query = trending.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .option("numRows", 10) \
    .trigger(processingTime="10 seconds") \
    .option("checkpointLocation", "/tmp/checkpoints/trending") \
    .start()

# Stream C: Artist alerts to console
artist_alert_query = artist_alerts \
    .select("alert_message", "window", "artist_id", "trending_score") \
    .writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="10 seconds") \
    .option("checkpointLocation", "/tmp/checkpoints/artist_alerts") \
    .start()

# Stream D: User activity alerts to console
user_alert_query = user_alerts \
    .select("alert_message", "window", "user_id", "user_interactions") \
    .writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="10 seconds") \
    .option("checkpointLocation", "/tmp/checkpoints/user_alerts") \
    .start()

print("\n✓ All streaming queries started")
print("  → Consuming from: music-events")
print("  → Windows: 30s / 10s slide / 10s watermark")
print("  → Waiting for events from Kafka...\n")

# Keep all streams running
spark.streams.awaitAnyTermination()
