from __future__ import annotations

import json
import math
import os
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer


BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "events.raw")

# 20 devices across 5 locations, each with a fixed role, baseline, and variance.
# Outdoor and loading-dock devices carry higher natural variance.
DEVICES: dict[str, dict] = {
    # warehouse-a: cold-chain storage, kept between -2 °C and 4 °C
    "temp-wa-01": {"location": "warehouse-a", "event_type": "temperature", "base": 2.0,    "variance": 2.5},
    "temp-wa-02": {"location": "warehouse-a", "event_type": "temperature", "base": 1.5,    "variance": 3.0},
    "temp-wa-03": {"location": "warehouse-a", "event_type": "temperature", "base": 3.0,    "variance": 2.0},
    "hum-wa-01":  {"location": "warehouse-a", "event_type": "humidity",    "base": 72.0,   "variance": 8.0},
    "hum-wa-02":  {"location": "warehouse-a", "event_type": "humidity",    "base": 68.0,   "variance": 10.0},
    # warehouse-b: general ambient storage, 15–25 °C
    "temp-wb-01": {"location": "warehouse-b", "event_type": "temperature", "base": 20.0,   "variance": 4.0},
    "temp-wb-02": {"location": "warehouse-b", "event_type": "temperature", "base": 19.0,   "variance": 3.5},
    "temp-wb-03": {"location": "warehouse-b", "event_type": "temperature", "base": 21.0,   "variance": 5.0},
    "hum-wb-01":  {"location": "warehouse-b", "event_type": "humidity",    "base": 55.0,   "variance": 12.0},
    # server-room: IT infrastructure, must stay 18–24 °C
    "temp-sr-01": {"location": "server-room", "event_type": "temperature", "base": 21.0,   "variance": 2.0},
    "temp-sr-02": {"location": "server-room", "event_type": "temperature", "base": 22.0,   "variance": 1.5},
    "hum-sr-01":  {"location": "server-room", "event_type": "humidity",    "base": 45.0,   "variance": 5.0},
    # outdoor: weather station
    "temp-out-01":{"location": "outdoor",     "event_type": "temperature", "base": 18.0,   "variance": 8.0},
    "temp-out-02":{"location": "outdoor",     "event_type": "temperature", "base": 17.5,   "variance": 9.0},
    "pres-out-01":{"location": "outdoor",     "event_type": "pressure",    "base": 1013.25,"variance": 6.0},
    "pres-out-02":{"location": "outdoor",     "event_type": "pressure",    "base": 1013.25,"variance": 6.0},
    "hum-out-01": {"location": "outdoor",     "event_type": "humidity",    "base": 62.0,   "variance": 20.0},
    # loading-dock: transitional zone between indoor and outdoor
    "temp-ld-01": {"location": "loading-dock","event_type": "temperature", "base": 16.0,   "variance": 6.0},
    "temp-ld-02": {"location": "loading-dock","event_type": "temperature", "base": 15.0,   "variance": 7.0},
    "hum-ld-01":  {"location": "loading-dock","event_type": "humidity",    "base": 58.0,   "variance": 15.0},
}

DEVICE_IDS = list(DEVICES.keys())

# Slow sinusoidal drift simulates sensor calibration decay over hours.
_DRIFT_PERIOD_SECONDS = 7200  # 2-hour cycle


def _circadian_offset(device_id: str, hour: int) -> float:
    """Return a temperature adjustment based on time of day.

    Peak warmth at 14:00, coldest at 04:00 — applies only to temperature
    sensors that are partially exposed to outdoor conditions.
    """
    meta = DEVICES[device_id]
    if meta["event_type"] != "temperature":
        return 0.0
    if meta["location"] in ("outdoor", "loading-dock"):
        # Outdoor swings ±4 °C; loading-dock ±2 °C
        amplitude = 4.0 if meta["location"] == "outdoor" else 2.0
        # sin peaks at 14:00 (hour=14), trough at 02:00 (hour=2)
        return amplitude * math.sin((hour - 2) * math.pi / 12)
    return 0.0


def _drift_offset(device_id: str) -> float:
    """Slow sinusoidal drift per device using unique phase derived from device name."""
    phase = sum(ord(c) for c in device_id) % 100 / 100.0 * 2 * math.pi
    return math.sin(time.time() / _DRIFT_PERIOD_SECONDS + phase) * 0.08


def build_event(device_id: str) -> dict | None:
    """Build one sensor event.  Returns None on simulated dropout (1 % chance)."""
    if random.random() < 0.01:
        # Simulate a sensor dropout — device goes quiet for this cycle
        return None

    meta = DEVICES[device_id]
    now = datetime.now(timezone.utc)
    hour = now.hour

    base = meta["base"]
    variance = meta["variance"]
    noise = random.gauss(0, variance * 0.4)
    circadian = _circadian_offset(device_id, hour)
    drift = _drift_offset(device_id)

    reading = base + noise + circadian + drift

    # 3 % chance of a transient spike (faulty reading or real event)
    if random.random() < 0.03:
        reading *= random.uniform(1.4, 2.5)

    return {
        "event_id": str(uuid.uuid4()),
        "device_id": device_id,
        "event_type": meta["event_type"],
        "event_time": now.isoformat(),
        "reading": round(reading, 3),
        "location": meta["location"],
    }


def main() -> None:
    producer = None
    for attempt in range(1, 31):
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                linger_ms=100,
                compression_type="gzip",
            )
            break
        except Exception as exc:
            print(f"[attempt {attempt}/30] Kafka not ready: {exc} — retrying in 5s", flush=True)
            time.sleep(5)
    if producer is None:
        raise RuntimeError("Could not connect to Kafka after 30 attempts.")

    print(f"Producer started — publishing to {TOPIC} on {BOOTSTRAP_SERVERS}", flush=True)

    # Rotate through devices so each one emits ~1 reading every 20 seconds at
    # ~3 events/s total across the 20-device fleet.
    idx = 0
    while True:
        device_id = DEVICE_IDS[idx % len(DEVICE_IDS)]
        idx += 1

        event = build_event(device_id)
        if event is not None:
            producer.send(TOPIC, event)
            print(
                f"[{event['event_time']}] {device_id} ({event['location']}) "
                f"{event['event_type']}={event['reading']}",
                flush=True,
            )

        producer.flush()
        time.sleep(0.33)  # ~3 events per second across all devices


if __name__ == "__main__":
    main()
