#!/bin/sh
# Builds the Mosquitto password file from environment variables, then starts the broker.
# Credentials come from .env and are never committed to the repository.
set -eu

: "${MQTT_USERNAME:?MQTT_USERNAME is not set}"
: "${MQTT_PASSWORD:?MQTT_PASSWORD is not set}"

PASSWORD_FILE=/mosquitto/data/passwd

rm -f "$PASSWORD_FILE"
mosquitto_passwd -c -b "$PASSWORD_FILE" "$MQTT_USERNAME" "$MQTT_PASSWORD"

# Mosquitto expects the password file to be private and owned by its own user
chown mosquitto:mosquitto "$PASSWORD_FILE" 2>/dev/null || true
chmod 0700 "$PASSWORD_FILE"

exec mosquitto -c /mosquitto/config/mosquitto.conf
