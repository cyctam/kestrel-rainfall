#!/usr/bin/env python3
"""Publish hourly Open-Meteo forecast observations to Kafka."""
import argparse, json, os, time, urllib.parse, urllib.request
from datetime import datetime, timezone
from confluent_kafka import Producer

URL = "https://api.open-meteo.com/v1/forecast"
LAT, LON = -6.2088, 106.8456  # Jakarta
VARS = "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m"

def fetch():
    q = urllib.parse.urlencode({"latitude": LAT, "longitude": LON, "hourly": VARS,
                                "forecast_days": 2, "timezone": "Asia/Jakarta"})
    req = urllib.request.Request(URL + "?" + q, headers={"User-Agent":"Kestrel-Rainfall-Lab/1.0"})
    with urllib.request.urlopen(req, timeout=30) as r: data=json.load(r)
    h=data["hourly"]
    for i, stamp in enumerate(h["time"]):
        yield {"event_id": stamp, "timestamp": stamp,
               "temperature_c": h["temperature_2m"][i],
               "humidity_pct": h["relative_humidity_2m"][i],
               "precipitation_mm": h["precipitation"][i],
               "wind_kmh": h["wind_speed_10m"][i], "city":"Jakarta",
               "source":"open-meteo-forecast"}

def main():
    ap=argparse.ArgumentParser(); ap.add_argument('--bootstrap',default=os.getenv('KAFKA_BOOTSTRAP','localhost:29092'))
    ap.add_argument('--topic',default='rainfall.raw'); ap.add_argument('--interval',type=float,default=3.0)
    ap.add_argument('--once',action='store_true',help='publish the current 48-hour forecast once')
    args=ap.parse_args(); p=Producer({'bootstrap.servers':args.bootstrap,'client.id':'kestrel-rainfall-producer'})
    while True:
        rows=list(fetch())
        for row in rows:
            p.produce(args.topic,key=row['event_id'],value=json.dumps(row).encode(),
                      on_delivery=lambda err,msg: print('delivery failed:',err) if err else None)
            p.poll(0); print('published',row['timestamp'],row['precipitation_mm'],'mm')
            time.sleep(args.interval)
        p.flush()
        if args.once: break
        time.sleep(300)
if __name__=='__main__': main()
