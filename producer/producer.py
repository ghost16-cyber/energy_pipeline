import json
import time
import pandas as pd
from kafka import KafkaProducer

# =========================
# LOAD DATASET
# =========================

df = pd.read_csv(
    "data/household_power_consumption.txt",
    sep=";",
    low_memory=False,
    nrows=5000
)

# Remove missing values
df = df.replace("?", pd.NA)
df = df.dropna()

# Combine date + time
df["datetime"] = pd.to_datetime(
    df["Date"] + " " + df["Time"],
    format="%d/%m/%Y %H:%M:%S"
)

# =========================
# KAFKA PRODUCER
# =========================

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# =========================
# STREAM DATA
# =========================

for _, row in df.iterrows():

    message = {
        "datetime": str(row["datetime"]),
        "Global_active_power": float(row["Global_active_power"]),
        "Global_reactive_power": float(row["Global_reactive_power"]),
        "Voltage": float(row["Voltage"]),
        "Global_intensity": float(row["Global_intensity"]),
        "Sub_metering_1": float(row["Sub_metering_1"]),
        "Sub_metering_2": float(row["Sub_metering_2"]),
        "Sub_metering_3": float(row["Sub_metering_3"])
    }

    producer.send("energy-stream", value=message)

    print(f"Sent: {message}")

    # Simulate real-time streaming
    time.sleep(1)

print("Streaming completed.")