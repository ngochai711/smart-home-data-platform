import json
import os
from pathlib import Path
from datetime import datetime, timezone
from confluent_kafka import Producer

import paho.mqtt.client as mqtt
from dotenv import load_dotenv
from jsonschema import Draft202012Validator

load_dotenv()
ROOT = Path(__file__).resolve().parents[2]
SCHEMA_PATH = ROOT / "contracts" / "schemas" / "sensor_reading.v1.json"

schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
validator = Draft202012Validator(
    schema, format_checker=Draft202012Validator.FORMAT_CHECKER
)

TOPIC_VALID = "sensor.readings"
TOPIC_DLQ = "sensor.readings.dlq"

producer = Producer({
    "bootstrap.servers": f"localhost:{os.environ.get('KAFKA_HOST_PORT', '9094')}",
    "enable.idempotence": True,
    "partitioner": "murmur2_random",
})


def on_delivery(err, record):
    if err:
        print("FAILED", err)
    else:
        key = record.key().decode() if record.key() else None
        print(f"{record.topic()} p{record.partition()} offset={record.offset()} key={key}")

def validate(payload):
    """Return (message, error). error is None when the message is valid."""
    try:
        message = json.loads(payload)
    except ValueError as e:
        return None, f"Invalid JSON: {e}"

    error = next(validator.iter_errors(message), None)
    if error:
        return message, f"Schema error: {error.message}"
    return message, None

def on_connect(client, userdata, flags, reason_code, properties):
    print("MQTT:", reason_code)
    if not reason_code.is_failure:
        client.subscribe("home/#", qos=1)


def build_dlq_record(msg, message, error):
    key = message.get("device_id") if isinstance(message, dict) else None
    record = {
        "error": error,
        "mqtt_topic": msg.topic,
        "payload": msg.payload.decode("utf-8", errors="replace"),
        "failed_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    return (str(key) if key else None), json.dumps(record)


def on_message(client, userdata, msg):
    message, error = validate(msg.payload)
    if error:
        key, value = build_dlq_record(msg, message, error)
        producer.produce(TOPIC_DLQ, key=key, value=value, on_delivery=on_delivery)
    else:
        producer.produce(
            TOPIC_VALID, key=message["device_id"], value=msg.payload, on_delivery=on_delivery
        )
    producer.poll(0)

client = mqtt.Client(
    mqtt.CallbackAPIVersion.VERSION2,
    client_id="ingestion-bridge",
    clean_session=False,
)
client.username_pw_set(os.environ["MQTT_USERNAME"], os.environ["MQTT_PASSWORD"])
client.on_connect = on_connect
client.on_message = on_message
client.connect("localhost", int(os.environ.get("MQTT_PORT", "1883")))

try:
    client.loop_forever()
except KeyboardInterrupt:
    print("Stopping...")
    client.disconnect()
finally:
    producer.flush(10)