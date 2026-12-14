from datetime import datetime, timezone
import json
import random
import time
import boto3
import requests

kinesis = boto3.client("kinesis", region_name="us-east-2")
STREAM_NAME = "Weather-Telemetry-Stream"

CITIES = {
    "Miami": (25.7617, -80.1918),
    "New York": (40.7128, -74.0060),
    "Chicago": (41.8781, -87.6298),
    "Denver": (39.7392, -104.9903),
}


def fetch_weather(city, lat, lon):
  url = (
      f"https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lon}"
      "&current=temperature_2m,relative_humidity_2m,wind_speed_10m"
      "&temperature_unit=fahrenheit&wind_speed_unit=mph"
  )
  resp = requests.get(url, timeout=5).json()["current"]
  return {
      "city": city,
      "timestamp": datetime.now(timezone.utc).isoformat(),
      "temp_f": round(resp["temperature_2m"] + random.uniform(-0.3, 0.3), 2),
      "wind_mph": round(resp["wind_speed_10m"] + random.uniform(-0.2, 0.2), 2),
      "humidity": resp["relative_humidity_2m"],
  }


if __name__ == "__main__":
  print(f"Streaming live weather telemetry to {STREAM_NAME}...")
  while True:
    for city, (lat, lon) in CITIES.items():
      event = fetch_weather(city, lat, lon)
      kinesis.put_record(
          StreamName=STREAM_NAME,
          Data=json.dumps(event),
          PartitionKey=city,
      )
      print(f"Sent: {event}")
      time.sleep(1.5)