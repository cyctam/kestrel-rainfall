# Kestrel · Rainfall anomaly streaming + ML

This is the first end-to-end ML workload for Kestrel. It uses hourly Jakarta weather observations from Open-Meteo, Kafka for transport, Spark Structured Streaming for processing, and a Spark ML Random Forest classifier for anomaly scoring.

## Data contract

`rainfall.raw` carries `event_id`, `timestamp`, `temperature_c`, `humidity_pct`, `precipitation_mm`, `wind_kmh`, `city`, and `source`. `rainfall.predictions` carries those measurements plus `prediction` and `probability`.

The training label is explicitly defined as hourly precipitation at or above the 95th percentile of the selected historical period. This is a statistical extreme-rainfall flag, not a flood warning or meteorological diagnosis. The model is trained from Open-Meteo archive data; live/replay scoring uses Open-Meteo forecast values.

## Prerequisites

Start the existing Kafka + Spark stack and JupyterLab using the repository's documented Docker Compose command. In JupyterLab terminal, install the Kafka Python client if needed:

```bash
pip install confluent-kafka
```

The Spark ML job uses the existing Spark runtime and Kafka connector. Run the commands inside the Jupyter container so the Spark version and connector match the cluster.

## 1. Train the model

```bash
cd /opt/notebooks
spark-submit --master spark://localhost:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3 \
  /path/to/scripts/rainfall_ml_stream.py train --model /opt/kestrel/models/rainfall-rf
```

Set `RAIN_START` and `RAIN_END` to change the historical training window. The script reports the row count and the training-period 95th-percentile rainfall threshold. The model is saved to `/opt/kestrel/models/rainfall-rf`.

## 2. Start Spark streaming inference

```bash
spark-submit --master spark://localhost:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3 \
  /path/to/scripts/rainfall_ml_stream.py stream --model /opt/kestrel/models/rainfall-rf
```

The stream reads `rainfall.raw`, applies the persisted Spark ML PipelineModel, and writes prediction events to `rainfall.predictions`.

## 3. Publish weather events

In another JupyterLab terminal:

```bash
python /path/to/scripts/rainfall_producer.py --once
```

The producer retrieves the next 48 hourly forecast points and publishes them to Kafka. Without `--once`, it repeats every five minutes. This is a periodic forecast feed, not a sensor network.

## 4. Inspect predictions

```bash
python /path/to/scripts/rainfall_consumer.py
```

`prediction=1` means the model classified the observation as part of the historical top-5% rainfall class. It is not a public safety alert.

## Important operational notes

- Kafka topics: `rainfall.raw` and `rainfall.predictions`.
- Spark checkpoint: `/opt/kestrel/checkpoints/rainfall-ml`.
- Keep model and checkpoint paths on persistent mounted storage before restarting containers.
- The current frontend remains a static portfolio until a read-only API/metrics adapter is added. Do not present static frontend numbers as live values.
- The scripts are supplied but have not been executed against the user's local Docker environment. Validate the Spark connector coordinate against the Spark image version before running.

## 5. Connect the browser live feed

Install `confluent-kafka` in the Python environment, then run the read-only SSE bridge in another terminal:

```bash
pip install confluent-kafka
python scripts/rainfall_dashboard_api.py
```

Serve the frontend separately with `python -m http.server 5173 --directory frontend` and open `http://localhost:5173`. The Live Data Plane section subscribes to the bridge at `http://localhost:8765/api/stream`. Keep the bridge running alongside the producer and Spark stream.
