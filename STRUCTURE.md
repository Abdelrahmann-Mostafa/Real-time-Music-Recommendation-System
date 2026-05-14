# Project Structure

```
Mini Project 3/
│
├── README.md                    # Project overview & documentation
├── STRUCTURE.md                 # This file
│
├── src/                         # Source code
│   ├── kafka_producer.py        # Kafka producer (streams real data)
│   ├── spark_streaming.py       # Spark Structured Streaming pipeline
│   └── simple_consumer.py       # Simple Kafka consumer (debugging)
│
├── data/                        # All data files
│   ├── raw/                     # Original datasets
│   │   ├── lastfm-dataset-360K/
│   │   │   ├── usersha1-artmbid-artname-plays.tsv  (1.6GB - main dataset)
│   │   │   ├── usersha1-profile.tsv
│   │   │   └── README.txt
│   │   ├── lastfm-dataset-360K.tar.gz  (compressed archive)
│   │   └── hetrec2011-lastfm-2k.zip    (alternative dataset)
│   │
│   └── processed/               # Processed data
│       ├── popular_artists.csv  (top 20+ artists for cold-start fallback)
│       └── artist_mapping.csv   (artist ID -> name mapping)
│
├── models/                      # Machine learning models
│   ├── als_music_model/         # Pre-trained ALS model
│   │   ├── metadata/
│   │   ├── userFactors/
│   │   ├── itemFactors/
│   │   └── _SUCCESS
│   └── saved_model.zip          (model archive backup)
│
├── notebooks/                   # Jupyter notebooks
│   └── BigData_MiniProject_3.ipynb  # ALS training + preprocessing
│
├── reports/                     # Reports & diagrams
│   ├── BigData_MiniProject_3_Report.pdf
│   ├── music_recommendation_architecture.svg
│   └── music_rec_full_workflow.svg
│
└── docs/                        # Documentation
    └── (setup guides, additional docs)
```

## File Descriptions

### Source Code (`src/`)
- **kafka_producer.py** - Streams real listening events from Last.fm dataset to Kafka
  - Loads data from `data/raw/lastfm-dataset-360K/`
  - Maps user/artist IDs and converts play counts to ratings
  - Publishes to `music-events` topic (3 partitions, keyed by user_id)

- **spark_streaming.py** - Spark Structured Streaming pipeline
  - Consumes Kafka events in real-time
  - Generates Top-5 recommendations per user using ALS model
  - Computes trending scores, alerts, windowed analytics
  - Loads model from `models/als_music_model/`
  - Uses fallback data from `data/processed/popular_artists.csv`

- **simple_consumer.py** - Basic Kafka consumer for debugging

### Data (`data/`)
- **raw/** - Original datasets (not processed)
  - Last.fm 360K: 17.5M listening events from 359K users
  - Artist names included for reference

- **processed/** - Derived data ready for streaming
  - `popular_artists.csv` - Used by streaming pipeline for cold-start recommendations
  - `artist_mapping.csv` - Useful for ID ↔ Name lookups

### Models (`models/`)
- **als_music_model/** - Pre-trained ALS collaborative filtering model
  - Trained on 40% of dataset (memory constraints)
  - RMSE: 0.2522
  - Configured for rank=10, regParam=0.1

### Notebooks (`notebooks/`)
- **BigData_MiniProject_3.ipynb** - Jupyter notebook containing:
  - Data preprocessing pipeline
  - ALS model training
  - RMSE evaluation
  - Hyperparameter tuning (if needed)
  - Generates `models/als_music_model/` and `data/processed/popular_artists.csv`

## How to Run

### 1. Ensure dataset is extracted
```bash
cd data/raw/
tar -xzf lastfm-dataset-360K.tar.gz
```

### 2. Train ALS model (if needed)
```bash
jupyter notebook notebooks/BigData_MiniProject_3.ipynb
# Run all cells
```

### 3. Start Kafka & Zookeeper
**Terminal 1 - Zookeeper:**
```bash
cd kafka_2.13-3.9.0
bin/zookeeper-server-start.sh config/zookeeper.properties
```

**Terminal 2 - Kafka Broker:**
```bash
cd kafka_2.13-3.9.0
bin/kafka-server-start.sh config/server.properties
```

**Terminal 3 - Create Topic:**
```bash
cd kafka_2.13-3.9.0
bin/kafka-topics.sh --create \
  --topic music-events \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

### 4. Start Producer (streams real data)
```bash
cd src
python kafka_producer.py
```

### 5. Start Streaming Pipeline
```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  src/spark_streaming.py
```

## Key Metrics
- **Dataset Size:** 17.5M listening events
- **Users:** 359,238
- **Artists:** 293,672
- **Model RMSE:** 0.2522
- **Streaming Latency:** <10 seconds per micro-batch
- **Window Size:** 30 seconds / 10 second slide
- **Partitions:** 3 (keyed by user_id)

## File Paths (Relative to `src/`)
- Producer dataset: `../data/raw/lastfm-dataset-360K/...`
- ALS model: `../models/als_music_model/`
- Popular artists: `../data/processed/popular_artists.csv`
