# Real-Time Music Recommendation System
### Big Data Analytics – Mini Project 3
**Domain:** Music | **Focus:** Personalization | **Dataset:** Last.fm 360K

---

## Project Files

| File | Purpose |
|------|---------|
| `BigData_MiniProject_3.ipynb` | ALS model training + preprocessing |
| `kafka_producer.py` | Real-time event generator (Kafka producer) |
| `spark_streaming.py` | Spark Structured Streaming pipeline (windows, alerts, ML integration) |
| `popular_artists.csv` | Cold-start fallback data |

---

## Prerequisites

```bash
# Python dependencies
pip install pyspark kafka-python pandas numpy

# Java 8 or 11 required for Kafka and Spark
java -version

# Apache Kafka 2.13-3.9.0
# Apache Spark 3.5+ with PySpark
```

---

## Step 1 — Start Zookeeper & Kafka

**Terminal 1 – Zookeeper:**
```bash
cd kafka_2.13-3.9.0
bin/zookeeper-server-start.sh config/zookeeper.properties
```

**Terminal 2 – Kafka Broker:**
```bash
cd kafka_2.13-3.9.0
bin/kafka-server-start.sh config/server.properties
```

Wait for `[KafkaServer id=0] started` before continuing.

---

## Step 2 — Create the Kafka Topic

```bash
cd kafka_2.13-3.9.0
bin/kafka-topics.sh --create \
  --topic music-events \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

**Partitioning strategy:** 3 partitions keyed by `user_id` — ensures all events for the same user go to the same partition, preserving ordering for per-user analytics.

Verify:
```bash
bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

---

## Step 3 — Train the ALS Model

Open `BigData_MiniProject_3.ipynb` in Jupyter and run all cells.

This will:
- Load the Last.fm 360K dataset (17.5M records)
- Preprocess play counts → ratings (log normalization → 1–5 scale)
- Index user/artist string IDs to integers via StringIndexer
- Identify and separate cold-start users (< 3 interactions)
- Train ALS model (rank=10, regParam=0.1, maxIter=10) on 80% of data
- Evaluate RMSE on 20% test set (achieved: ~0.2522)
- Save model to `saved_model/als_music_model`
- Save `popular_artists.csv` for cold-start fallback

> **Note:** Training uses 40% sampling due to memory constraints. Full training ~12 min.

---

## Step 4 — Start the Spark Streaming Pipeline

**Terminal 3:**
```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  src/spark_streaming.py
```

This starts 4 concurrent streaming queries:
- **Recommendations** — Top-5 per user via ALS, every 10s micro-batch
- **Trending scores** — artist trending score (interactions × avg rating) in 30s windows
- **Artist alerts** — fires when trending score > 10
- **User alerts** — fires when a user has > 5 interactions in 30s

---

## Step 5 — Start the Kafka Producer

**Terminal 4:**
```bash
python3 src/kafka_producer.py
```

Produces 2 events/second simulating play, skip, and like actions. Every ~50 events, a trending burst is injected for one artist to trigger the alert system.

---

## Expected Output

```
============================================================
Micro-batch 3 — 18 events
============================================================
+-------+---------+------+------+-------------------+
|user_id|artist_id|action|rating|event_time         |
+-------+---------+------+------+-------------------+
|145210 |76729    |play  |3.8   |2026-05-12 03:41:00|
...

🎯 Top-5 Recommendations (5 warm users):
  User 145210: Artists [100452, 129729, 88341, 55210, 73001] (scores: [4.0, 3.95, 3.87, 3.72, 3.61])

🆕 Cold-start fallback (2 new users):
  User 359239: Popular artists [1, 2, 3, 4, 5]

ALERT: Artist 76729 is TRENDING! (score=12.4)
ALERT: User 145210 activity spike! (6 interactions in 30s)
```

---

## System Architecture

```
Last.fm 360K Dataset (17.5M records)
         │
         ▼
   Spark Batch Layer
   Preprocessing → ALS Training → RMSE: 0.2522
         │
         ▼ (saved model)
   ┌─────────────────────────────────┐
   │  Kafka Topic: music-events      │
   │  3 partitions (keyed: user_id)  │
   └─────────────────────────────────┘
         │
         ▼
   Spark Structured Streaming
   ├── Watermark: 10s (late data handling)
   ├── Window: 30s / 10s slide
   ├── Avg rating per artist
   ├── Interactions per user
   ├── Trending score (custom metric)
   └── Alert system
         │
         ▼
   ML + Streaming Integration
   ├── Warm users  → ALS Top-5 recommendations
   └── Cold users  → Popular artists fallback
```

---

## Key Configuration

| Parameter | Value |
|-----------|-------|
| ALS rank | 10 |
| ALS regParam | 0.1 |
| ALS maxIter | 10 |
| Training split | 80/20 |
| Window duration | 30 seconds |
| Slide interval | 10 seconds |
| Watermark (late data) | 10 seconds |
| Trending alert threshold | score > 10 |
| Activity spike threshold | > 5 actions in 30s |
| Kafka partitions | 3 (by user_id) |
| Producer rate | 2 events/sec |

---

## Troubleshooting

**Spark-Kafka version mismatch:**
Make sure the `--packages` version in `spark-submit` matches your Spark version (`3.5.0`).

**Kafka connection refused:**
Ensure both Zookeeper and the broker are fully started before running the producer or streaming app.

**Model not found:**
Run all cells in the notebook first. The model must be saved to `saved_model/als_music_model` before starting the streaming app.

**Cold-start users getting no recommendations:**
Ensure `popular_artists.csv` is in the same directory as `spark_streaming.py`.

**Checkpoint errors on restart:**
```bash
rm -rf /tmp/checkpoints/
```
