import json
import os
import uuid
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
from dotenv import load_dotenv

load_dotenv()
username = os.environ["MQTT_USERNAME"]
password = os.environ["MQTT_PASSWORD"]
port = int(os.environ["MQTT_PORT"])

message = {
    "schema_version": 1,
    "message_id": str(uuid.uuid4()),
    "device_id": "light_kitchen",
    "device_type": "light",
    "room": "kitchen",
    "metric": "state",
    "value": "on",
    "unit": None,
    "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "source": "simulator",
}

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
client.username_pw_set(username, password)
client.connect("localhost", port)
client.loop_start()

topic = f"home/{message['room']}/{message['device_id']}/{message['metric']}"
result = client.publish(topic, json.dumps(message), qos=1)

result.wait_for_publish(timeout=5)
print("Sent" if result.is_published() else "NOT sent", topic)
client.disconnect()
client.loop_stop()