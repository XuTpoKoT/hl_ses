import os
import random
import time

from locust import HttpUser, constant_pacing, task

# LOCUST_MODE:
#   mixed          - 80% ingest + 20% predict (default load profile)
#   ingest         - only POST /api/v1/events
#   predict_hit    - only GET /api/v1/predict (uses Redis cache)
#   predict_nocache- only GET /api/v1/predict?nocache=1 (recomputes from raw events)
MODE = os.getenv("LOCUST_MODE", "mixed")
ANOMALY_RATE = float(os.getenv("ANOMALY_RATE", "0.01"))
PACE = float(os.getenv("LOCUST_PACE", "1.0"))
DEVICES = os.getenv("LOCUST_DEVICES", "20")
DEVICES = [f"sensor-{i:02d}" for i in range(int(DEVICES))]
CACHE_DEVICE = "sensor-00"


def sensor_value():
    # Bounded sensor jitter keeps the normal z-score below the threshold of 2
    # (uniform noise max deviation is 1.73 sigma), so anomalies are the
    # explicitly injected spikes.
    value = 100.0 + random.uniform(-1.5, 1.5)
    if random.random() < ANOMALY_RATE:
        value += random.choice((-1, 1)) * random.uniform(25.0, 35.0)
    return round(value, 3)


class IoTSensorUser(HttpUser):
    wait_time = constant_pacing(PACE)

    def on_start(self):
        self.device = random.choice(DEVICES)

    @task
    def dispatch(self):
        if MODE == "ingest":
            self.ingest()
        elif MODE == "predict_hit":
            self.predict(cache=False)
        elif MODE == "predict_nocache":
            self.predict(cache=False, nocache=True)
        else:
            if random.random() < 0.8:
                self.ingest()
            else:
                self.predict()

    def ingest(self):
        device = random.choice(DEVICES)
        payload = {
            "device_id": device,
            "value": sensor_value(),
            "ts": int(time.time() * 1000),
        }
        self.client.post("/api/v1/events", json=payload, name="/api/v1/events")

    def predict(self, cache=True, nocache=False):
        path = f"/api/v1/predict?device_id={CACHE_DEVICE}"
        if nocache:
            path += "&nocache=1"
        self.client.get(path, name="/api/v1/predict")
