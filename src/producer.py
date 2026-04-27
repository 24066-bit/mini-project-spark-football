import json
import time
import pandas as pd
from kafka import KafkaProducer

KAFKA_BROKER  = 'kafka:9092'
TOPIC         = 'football-matches'
DATA_PATH     = '/home/jovyan/work/data/processed/current_season_2025_2026.csv'
DELAY_SECONDS = 1.0

def create_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
        key_serializer=lambda k: k.encode('utf-8') if k else None,
    )

def load_matches(path):
    df = pd.read_csv(path)
    df['home_goals'] = df['home_goals'].astype(int)
    df['away_goals'] = df['away_goals'].astype(int)
    df['date']       = df['date'].astype(str)
    return df

def send_matches(producer, df, topic, delay):
    print(f'Envoi de {len(df)} matchs vers topic {topic}...')
    for i, row in df.iterrows():
        message = {
            'season':     row['season'],
            'date':       row['date'],
            'home_team':  row['home_team'],
            'away_team':  row['away_team'],
            'home_goals': row['home_goals'],
            'away_goals': row['away_goals'],
            'timestamp':  pd.Timestamp.now().isoformat(),
        }
        key = f"{row['date']}_{row['home_team']}"
        producer.send(topic, key=key, value=message).get(timeout=10)
        print(f"[{i+1:02d}/{len(df)}] {row['home_team']:20s} {row['home_goals']}-{row['away_goals']} {row['away_team']}")
        time.sleep(delay)
    producer.flush()
    print(f'Termine. {len(df)} messages envoyes.')

if __name__ == '__main__':
    producer = create_producer()
    df       = load_matches(DATA_PATH)
    send_matches(producer, df, TOPIC, DELAY_SECONDS)
    producer.close()
