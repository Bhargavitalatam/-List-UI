import json
import pandas as pd
from kafka import KafkaConsumer
from datetime import datetime
import os

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:29092')
USER_EVENTS_TOPIC = 'user-events'

def run_batch_comparison():
    print("Collecting events from Kafka for batch comparison...")
    consumer = KafkaConsumer(
        USER_EVENTS_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset='earliest',
        enable_auto_commit=False,
        consumer_timeout_ms=5000,
        value_deserializer=lambda v: json.loads(v.decode('utf-8'))
    )
    
    events = []
    for msg in consumer:
        events.append(msg.value)
    
    if not events:
        print("No events found in Kafka. Make sure the producer is running.")
        return

    df = pd.DataFrame(events)
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    
    print(f"Total events collected: {len(df)}")
    
    # Batch Computation: User Click Count (1H Tumbling)
    # Note: We use floor('H') to simulate tumbling windows
    df['window_end'] = df['timestamp'].dt.floor('H') + pd.Timedelta(hours=1)
    batch_features = df.groupby(['user_id', 'window_end']).size().reset_index(name='batch_count')
    
    print("\nSample Batch Features (User Click Count 1H):")
    print(batch_features.head())
    
    # Late Event Analysis
    late_events = df[df['is_late'] == True]
    print(f"\nLate Events Detected: {len(late_events)}")
    
    # Check if any late events would fall into an older window
    for idx, row in late_events.iterrows():
        # Arrival time (simulated) would be when it was sent, but here we just look at the timestamp vs window
        # In Flink, if an event with timestamp T arrives after the watermark has passed T, it's 'late'.
        pass

    batch_features.to_csv('batch_results.csv', index=False)
    print("\nBatch results saved to batch_results.csv")

if __name__ == '__main__':
    run_batch_comparison()
