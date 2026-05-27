import json
from kafka import KafkaConsumer

from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS
from datetime import datetime

# =========================
# INFLUXDB CONFIG
# =========================

import os
from dotenv import load_dotenv

load_dotenv()

TOKEN = os.getenv("INFLUX_TOKEN")
ORG = os.getenv("INFLUX_ORG", "my-org")
BUCKET = os.getenv("INFLUX_BUCKET", "energy")
URL = os.getenv("INFLUX_URL", "http://localhost:8086")

# =========================
# CONNECT TO INFLUXDB
# =========================

client = InfluxDBClient(
    url=URL,
    token=TOKEN,
    org=ORG
)

write_api = client.write_api(write_options=SYNCHRONOUS)

# =========================
# KAFKA CONSUMER
# =========================

consumer = KafkaConsumer(
    "energy-stream",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    group_id="energy-group",
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
)

print("Consumer started...")

# =========================
# READ + WRITE TO INFLUXDB
# =========================

for message in consumer:

    data = message.value

    print(f"Received: {data}")

    try:
        timestamp = datetime.strptime(
        data["datetime"],
        "%Y-%m-%d %H:%M:%S"
        )

        point = (
            Point("household_power_live")
            .field("Global_active_power", float(data["Global_active_power"]))
            .field("Global_reactive_power", float(data["Global_reactive_power"]))
            .field("Voltage", float(data["Voltage"]))
            .field("Global_intensity", float(data["Global_intensity"]))
            .field("Sub_metering_1", float(data["Sub_metering_1"]))
            .field("Sub_metering_2", float(data["Sub_metering_2"]))
            .field("Sub_metering_3", float(data["Sub_metering_3"]))
            .time(timestamp)
        )

        print(point.to_line_protocol())

        write_api.write(
            bucket=BUCKET,
            org=ORG,
            record=point
        )

        print("Written to InfluxDB")

    except Exception as e:
        print("INFLUX ERROR:", e)