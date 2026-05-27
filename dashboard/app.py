import streamlit as st
from streamlit_autorefresh import st_autorefresh
import redis
import json
import pandas as pd
import time
import plotly.express as px

# Page config
st.set_page_config(
    page_title="Energy Streaming Dashboard",
    layout="wide"
)

# Auto refresh every 5 seconds
st_autorefresh(interval=5000, key="refresh")

# Redis connection
redis_client = redis.Redis(
    host="localhost",
    port=6379,
    decode_responses=True
)

# Dashboard title
st.title("Real-Time Energy Analytics Dashboard")

# Collect data from Redis
data = []

for key in ["LOW", "MEDIUM", "HIGH"]:

    value = redis_client.get(key)

    if value:

        parsed = json.loads(value)

        parsed["power_status"] = key

        data.append(parsed)

# Build dashboard
if data:

    df = pd.DataFrame(data)

    # =========================
    # KPI METRICS
    # =========================

    col1, col2, col3 = st.columns(3)

    col1.metric(
        "Highest Average Power",
        f"{df['avg_power'].max():.2f} kW"
    )

    col2.metric(
        "Highest Maximum Voltage",
        f"{df['max_voltage'].max():.2f} V"
    )

    col3.metric(
        "Highest Average Intensity",
        f"{df['avg_intensity'].max():.2f} A"
    )

    st.divider()

    # =========================
    # LIVE TABLE
    # =========================

    st.subheader("Live Metrics")

    st.dataframe(
        df,
        use_container_width=True
    )

    st.divider()

    # =========================
    # BAR CHART
    # =========================

    st.subheader("Average Power by Status")

    fig_power = px.bar(
        df,
        x="power_status",
        y="avg_power",
        color="power_status",
        labels={
            "avg_power": "Average Power (kW)",
            "power_status": "Power Status"
        },
        title="Average Power by Status"
    )

    st.plotly_chart(
        fig_power,
        use_container_width=True
    )

    # =========================
    # LINE CHART
    # =========================

    st.subheader("Average Intensity")

    fig_intensity = px.line(
        df,
        x="power_status",
        y="avg_intensity",
        color="power_status",
        markers=True,
        labels={
            "avg_intensity": "Average Intensity (A)",
            "power_status": "Power Status"
        },
        title="Average Intensity by Status"
    )

    st.plotly_chart(
        fig_intensity,
        use_container_width=True
    )

    st.divider()

    # =========================
    # RECENT RECORDS
    # =========================

    st.subheader("Recent Streaming Records")

    st.dataframe(
        df.tail(10),
        use_container_width=True
    )

    # =========================
    # LAST UPDATED
    # =========================

    st.caption(
        f"Last Updated: {time.strftime('%H:%M:%S')}"
    )

else:

    st.warning("No streaming data available yet.")