"""
Music Recommendation System — Kafka Producer
Streams real listening events from Last.fm 360K dataset to Kafka.
Topic: music-events (3 partitions, keyed by user_id)
"""

import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer
import hashlib

# ─────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────
KAFKA_BROKER   = "localhost:9092"
TOPIC          = "music-events"
EVENTS_PER_SEC = 2      # how fast to produce
TOTAL_EVENTS   = 1000   # set to None to run forever
DATASET_PATH   = "../data/raw/lastfm-dataset-360K/usersha1-artmbid-artname-plays.tsv"

# ─────────────────────────────────────────────
# LOAD REAL DATA FROM DATASET
# ─────────────────────────────────────────────
print("Loading dataset...")
events_data = []
user_id_map = {}  # Map user_sha1 → numeric user_id
artist_id_map = {}  # Map artist_mbid → numeric artist_id
user_counter = 0
artist_counter = 0

with open(DATASET_PATH, 'r', encoding='utf-8') as f:
    for line_num, line in enumerate(f):
        if line_num >= 50000:  # Limit to 50k records for streaming demo
            break
        
        parts = line.strip().split('\t')
        if len(parts) < 4:
            continue
        
        user_sha1, artist_mbid, artist_name, play_count = parts[0], parts[1], parts[2], parts[3]
        
        try:
            play_count = int(play_count)
        except:
            continue
        
        # Map user_sha1 to numeric ID
        if user_sha1 not in user_id_map:
            user_id_map[user_sha1] = user_counter
            user_counter += 1
        
        # Map artist_mbid to numeric ID
        if artist_mbid not in artist_id_map:
            artist_id_map[artist_mbid] = artist_counter
            artist_counter += 1
        
        # Convert play_count to rating (log scale: 1-5)
        # log_plays = log(play_count + 1)
        log_plays = __import__('math').log1p(play_count)
        rating = round(1.0 + 4.0 * (log_plays - 0) / (14 - 0), 1)  # Normalize to [1, 5]
        rating = min(5.0, max(1.0, rating))  # Clamp to [1, 5]
        
        events_data.append({
            "user_id": user_id_map[user_sha1],
            "artist_id": artist_id_map[artist_mbid],
            "artist_name": artist_name[:50],  # Truncate long names
            "play_count": play_count,
            "rating": rating,
            "action": "play"  # All dataset entries are plays
        })

print(f"✓ Loaded {len(events_data):,} events from dataset")
print(f"✓ Unique users: {len(user_id_map)}")
print(f"✓ Unique artists: {len(artist_id_map)}\n")

# ─────────────────────────────────────────────
# PRODUCER SETUP
# ─────────────────────────────────────────────
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    # Partition by user_id so all events for a user go to the same partition
    key_serializer=lambda k: str(k).encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all",           # wait for all replicas to confirm
    retries=3
)

print(f"✓ Connected to Kafka broker at {KAFKA_BROKER}")
print(f"✓ Producing to topic: {TOPIC}")
print(f"✓ Rate: {EVENTS_PER_SEC} events/sec\n")

# ─────────────────────────────────────────────
# MAIN LOOP - Stream real events with some randomization
# ─────────────────────────────────────────────
count = 0
event_index = 0
try:
    while (TOTAL_EVENTS is None or count < TOTAL_EVENTS) and event_index < len(events_data):
        # Get real event and add timestamp
        base_event = events_data[event_index]
        event = {
            "user_id": base_event["user_id"],
            "artist_id": base_event["artist_id"],
            "artist_name": base_event["artist_name"],
            "rating": base_event["rating"],
            "action": base_event["action"],
            "timestamp": datetime.utcnow().isoformat()
        }
        
        producer.send(
            topic=TOPIC,
            key=event["user_id"],       # partition by user_id
            value=event
        )

        print(f"[{count+1:04d}] User {event['user_id']:6d} plays '{event['artist_name'][:30]:30s}' "
              f"| rating={event['rating']} | {event['timestamp']}")
        
        count += 1
        event_index += 1
        
        # Sleep to control event rate
        time.sleep(1.0 / EVENTS_PER_SEC)

except KeyboardInterrupt:
    print(f"\n✓ Stopped after {count} events")
finally:
    producer.flush()
    producer.close()
    print("✓ Producer closed")
