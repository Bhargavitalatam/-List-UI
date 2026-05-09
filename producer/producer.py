import json
import time
import random
import os
from kafka import KafkaProducer
from faker import Faker
from datetime import datetime, timedelta

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
USER_EVENTS_TOPIC = os.getenv('USER_EVENTS_TOPIC', 'user-events')
CONTENT_METADATA_TOPIC = os.getenv('CONTENT_METADATA_TOPIC', 'content-metadata')
PRODUCER_INTERVAL_MS = int(os.getenv('PRODUCER_INTERVAL_MS', '100'))
LATE_EVENT_PROBABILITY = float(os.getenv('LATE_EVENT_PROBABILITY', '0.05'))
ACCELERATION_FACTOR = int(os.getenv('ACCELERATION_FACTOR', '60'))  # 1 real sec = 1 simulated min

fake = Faker()

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    key_serializer=lambda k: k.encode('utf-8') if k else None
)

USER_ARCHETYPES = [
    {'type': 'binge-watcher', 'session_prob': 0.1, 'clicks_per_session': (10, 30)},
    {'type': 'news-scanner', 'session_prob': 0.3, 'clicks_per_session': (2, 5)},
    {'type': 'casual-surfer', 'session_prob': 0.05, 'clicks_per_session': (1, 10)},
]

USERS = [
    {'id': f'user_{i}', 'archetype': random.choice(USER_ARCHETYPES)}
    for i in range(100)
]

CONTENT = [
    {'id': f'content_{i}', 'category': random.choice(['Sci-Fi', 'News', 'Comedy', 'Drama', 'Tech']), 'creator': f'creator_{random.randint(1, 20)}'}
    for i in range(200)
]

def publish_metadata():
    print("Publishing content metadata...")
    for item in CONTENT:
        producer.send(CONTENT_METADATA_TOPIC, key=item['id'], value=item)
    producer.flush()
    print("Metadata published.")

def generate_event(user, simulated_time):
    # Determine if it's a late event
    is_late = random.random() < LATE_EVENT_PROBABILITY
    if is_late:
        # 1-2 minutes in the past (simulated time)
        lag_minutes = random.uniform(1, 2)
        event_time = simulated_time - timedelta(minutes=lag_minutes)
    else:
        event_time = simulated_time

    event = {
        'user_id': user['id'],
        'content_id': random.choice(CONTENT)['id'],
        'event_type': 'click',
        'timestamp': event_time.isoformat(),
        'is_late': is_late
    }
    return event

def main():
    publish_metadata()
    
    start_real_time = time.time()
    start_sim_time = datetime.now()
    
    print("Starting user interaction simulation...")
    while True:
        elapsed_real = time.time() - start_real_time
        current_sim_time = start_sim_time + timedelta(seconds=elapsed_real * ACCELERATION_FACTOR)
        
        for user in USERS:
            # Simple probability check for activity
            if random.random() < user['archetype']['session_prob'] / 10:
                event = generate_event(user, current_sim_time)
                producer.send(USER_EVENTS_TOPIC, key=user['id'], value=event)
        
        time.sleep(PRODUCER_INTERVAL_MS / 1000.0)

if __name__ == '__main__':
    main()
