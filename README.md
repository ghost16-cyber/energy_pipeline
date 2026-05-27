# Energy Pipeline

Real-time streaming pipeline using:

- Apache Kafka
- Python
- InfluxDB
- Grafana
- Docker

## Services

| Service  | Port |
| -------- | ---- |
| Kafka    | 9092 |
| InfluxDB | 8086 |
| Grafana  | 3000 |

## Start Infrastructure

```bash
docker compose up -d
```

## Run Producer

```bash
python producer/producer.py
```

## Run Consumer

```bash
python consumer/consumer.py
```

## Dataset

Located in:

```text
data/
```

## Grafana

URL:

```text
http://localhost:3000
```

## InfluxDB

URL:

```text
http://localhost:8086
```
