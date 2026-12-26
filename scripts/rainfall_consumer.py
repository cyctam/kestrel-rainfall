#!/usr/bin/env python3
"""Readable terminal consumer for Spark ML prediction events."""
import json, os
from confluent_kafka import Consumer
c=Consumer({'bootstrap.servers':os.getenv('KAFKA_BOOTSTRAP','localhost:29092'),
 'group.id':'kestrel-rainfall-inspector','auto.offset.reset':'latest'})
c.subscribe(['rainfall.predictions']); print('Listening: rainfall.predictions (Ctrl+C to stop)')
try:
 while True:
  m=c.poll(1)
  if m is None: continue
  if m.error(): print('Kafka:',m.error()); continue
  x=json.loads(m.value()); anomaly=int(x['prediction'])==1
  print(('⚠ ANOMALY' if anomaly else 'NORMAL'),x['timestamp'],f"rain={x['precipitation_mm']} mm",'probability=',x['probability'])
except KeyboardInterrupt: pass
finally: c.close()
