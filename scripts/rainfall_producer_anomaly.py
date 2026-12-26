import json
import time
import os
from confluent_kafka import Producer

bootstrap = os.getenv('KAFKA_BOOTSTRAP', 'localhost:29092')
p = Producer({'bootstrap.servers': bootstrap, 'client.id': 'kestrel-anomaly-producer'})

samples = [
    {"event_id": "2026-12-27T23:00", "timestamp": "2026-12-27T23:00", "city": "Jakarta",
     "precipitation_mm": 5.0, "temperature_c": 28.0, "humidity_pct": 85.0, "wind_kmh": 12.0},
    {"event_id": "2026-12-28T00:00", "timestamp": "2026-12-28T00:00", "city": "Jakarta",
     "precipitation_mm": 8.5, "temperature_c": 26.0, "humidity_pct": 92.0, "wind_kmh": 15.0},
    {"event_id": "2026-12-28T01:00", "timestamp": "2026-12-28T01:00", "city": "Jakarta",
     "precipitation_mm": 3.0, "temperature_c": 27.5, "humidity_pct": 88.0, "wind_kmh": 10.0},
]

for row in samples:
    p.produce('rainfall.raw', key=row['city'], value=json.dumps(row))
    p.flush()
    print('published anomaly', row['timestamp'], row['precipitation_mm'], 'mm')
    time.sleep(3)