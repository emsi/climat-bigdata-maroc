python
import json
import time
from datetime import datetime, timezone
import requests
from kafka import KafkaProducer

KAFKA_BROKER = "localhost:9092"
TOPIC = "meteo-live"

# Coordinates for key Moroccan stations from your Cahier des charges
STATIONS = [
    {"station_id": "TANGER", "lat": 35.7595, "lon": -5.8340},
    {"station_id": "TETOUAN", "lat": 35.5785, "lon": -5.3684},
    {"station_id": "AL_HOCEIMA", "lat": 35.2517, "lon": -3.9372},
    {"station_id": "CASABLANCA", "lat": 33.5731, "lon": -7.5898},
    {"station_id": "MARRAKECH", "lat": 31.6295, "lon": -7.9811},
    {"station_id": "OUJDA", "lat": 34.6814, "lon": -1.9086},
    {"station_id": "OUARZAZATE", "lat": 30.9335, "lon": -6.9370},
]

def fetch_weather(station):
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": station["lat"],
        "longitude": station["lon"],
        "current": "temperature_2m,precipitation,wind_speed_10m",
        "timezone": "UTC"
    }
    resp = requests.get(url, params=params, timeout=10)
    resp.raise_for_status()
    current = resp.json()["current"]
    return {
        "station_id": station["station_id"],
        "horodatage": current.get("time", datetime.now(timezone.utc).isoformat()),
        "temperature_c": current.get("temperature_2m"),
        "precipitation_mm": current.get("precipitation"),
        "vent_ms": round(current.get("wind_speed_10m", 0) / 3.6, 2),
        "source": "open-meteo-model"
    }

def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    print(f"Sending weather events to topic '{TOPIC}'... Press Ctrl+C to stop.")
    while True:
        for st in STATIONS:
            try:
                event = fetch_weather(st)
                producer.send(TOPIC, value=event)
                print(f"Sent: {event}")
            except Exception as e:
                print(f"Error for {st['station_id']}: {e}")
        producer.flush()
        time.sleep(60)  # Poll every 60s to respect API limits (<10k/day)

if __name__ == "__main__":
    main()