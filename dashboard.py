import time
import boto3
import pandas as pd
import streamlit as st

st.set_page_config(page_title="Real Time Weather Telemetry", layout="wide")
st.title("Real Time Cloud Weather Streaming Pipeline")
st.caption("Open Meteo API → Amazon Kinesis → AWS Lambda → DynamoDB → Streamlit")

dynamodb = boto3.resource("dynamodb", region_name="us-east-2")
table = dynamodb.Table("WeatherTelemetry")


def load_data():
  response = table.scan()
  items = response.get("Items", [])
  if not items:
    return pd.DataFrame()
  df = pd.DataFrame(items)
  df["temp_f"] = df["temp_f"].astype(float)
  df["wind_mph"] = df["wind_mph"].astype(float)
  df["humidity"] = df["humidity"].astype(float)
  df["timestamp"] = pd.to_datetime(df["timestamp"])
  return df.sort_values("timestamp", ascending=False)


df = load_data()

if df.empty:
  st.warning("Waiting for streaming data from Kinesis...")
else:
  latest = df.groupby("city").first().reset_index()
  cols = st.columns(len(latest))
  for idx, row in latest.iterrows():
    cols[idx].metric(
        label=f"{row['city']} ({row['alert_status']})",
        value=f"{row['temp_f']:.1f} °F",
        delta=f"Wind: {row['wind_mph']:.1f} mph",
    )

  st.subheader("Live Temperature Stream (°F)")
  chart_df = (
      df.head(60)
      .pivot_table(index="timestamp", columns="city", values="temp_f")
      .ffill()
  )
  st.line_chart(chart_df)

  st.subheader("Processed Kinesis Events (DynamoDB)")
  st.dataframe(
      df[[
          "timestamp",
          "city",
          "temp_f",
          "wind_mph",
          "humidity",
          "alert_status",
      ]].head(20),
      use_container_width=True,
  )

time.sleep(3)
st.rerun()