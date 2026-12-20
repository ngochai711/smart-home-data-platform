import json
import os
import random
import uuid
from datetime import datetime, timezone
from pathlib import Path


import paho.mqtt.client as mqtt
import yaml
from dotenv import load_dotenv

load_dotenv()
ROOT = Path(__file__).resolve().parents[2]

UNITS = {"power": "W", "temperature": "celsius", "humidity": "percent"}

def make_value(metric):
    if metric == "state":
        return random.choice(["on", "off"])
    if metric == "speed":
        return random.randint(0, 3)
    if metric == "power":
        return round(random.uniform(0, 45), 1)
    if metric == "temperature":
        return random.randint(24,35)
    if metric == "humidity":
        return random.randint(50,90)
    raise ValueError(f"Unknown metric: {metric}")

def build_message(device, metric):
    return {
        "schema_version": 1,
        "message_id": str(uuid.uuid4()),
        "device_id": device["device_id"],
        "device_type": device["type"],
        "room": device["room"],
        "metric": metric,
        "value": make_value(metric),
        "unit": UNITS.get(metric),
        "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source": "simulator",
    }

with open(ROOT / "contracts" / "devices.yaml", encoding="utf-8") as f:
    devices = yaml.safe_load(f)["devices"]

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
client.username_pw_set(os.environ["MQTT_USERNAME"], os.environ["MQTT_PASSWORD"])
client.connect("localhost", int(os.environ.get("MQTT_PORT", "1883")))
client.loop_start()

sent = 0
for device in devices:
    for metric in device["metrics"]:
        message = build_message(device, metric)
        topic = f"home/{message['room']}/{message['device_id']}/{metric}"
        result = client.publish(topic, json.dumps(message), qos=1)
        result.wait_for_publish(timeout=5)
        if result.is_published():
            sent += 1

print(f"Sent {sent} messages")
client.disconnect()
client.loop_stop()