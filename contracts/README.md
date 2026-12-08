# Data contracts

Every producer in this project, the simulator today and real devices later, must follow the rules in this folder. Downstream components (MQTT-to-Kafka bridge, Spark jobs, ClickHouse tables) rely on them.

| File | Purpose |
|---|---|
| [`devices.yaml`](devices.yaml) | Registry of floors, rooms, devices, their metrics and publishing rules |
| [`schemas/sensor_reading.v1.json`](schemas/sensor_reading.v1.json) | JSON Schema of one message |

## Devices

| Device | Type | Room | Floor | Metrics | Status |
|---|---|---|---|---|---|
| `light_living_room` | light | living_room | downstairs | state, power | active |
| `light_kitchen` | light | kitchen | downstairs | state, power | active |
| `light_bathroom` | light | bathroom | downstairs | state, power | active |
| `fan_downstairs` | fan | living_room | downstairs | state, speed, power | active |
| `fan_upstairs` | fan | upstairs_room | upstairs | state, speed, power | active |
| `env_downstairs` | env_sensor | living_room | downstairs | temperature, humidity | planned |
| `env_upstairs` | env_sensor | upstairs_room | upstairs | temperature, humidity | planned |

`planned` devices are not installed yet. They are simulated so the pipeline can relate fan usage to room temperature.

## MQTT topics

**Readings (device → platform)**

```
home/{room}/{device_id}/{metric}
```

Examples:

```
home/living_room/light_living_room/state
home/upstairs_room/fan_upstairs/speed
home/living_room/env_downstairs/temperature
```

**Commands (platform → device), reserved for Phase 4**

```
home/{room}/{device_id}/{metric}/set
```

Example: `home/kitchen/light_kitchen/state/set` with payload `{"value": "on"}`.

Rules:

- Lowercase letters, digits and `_` only
- The topic must match the `room`, `device_id` and `metric` fields inside the payload
- Readings are published with QoS 1 (at least once). Duplicates are expected and removed downstream using `message_id`

## Message schema (v1)

```json
{
  "schema_version": 1,
  "message_id": "3f6c1e0a-8b2d-4c55-9a51-2a7d4f0e9b13",
  "device_id": "fan_upstairs",
  "device_type": "fan",
  "room": "upstairs_room",
  "metric": "speed",
  "value": 2,
  "unit": null,
  "event_time": "2026-12-08T15:30:00Z",
  "source": "simulator"
}
```

| Field | Type | Notes |
|---|---|---|
| `schema_version` | integer | Always `1` for this version |
| `message_id` | UUID string | Unique per message, used for deduplication |
| `device_id` | string | Must exist in `devices.yaml` |
| `device_type` | `light`, `fan`, `env_sensor` | |
| `room` | string | Must exist in `devices.yaml` |
| `metric` | `state`, `speed`, `power`, `temperature`, `humidity` | |
| `value` | string or number | Depends on metric, see below |
| `unit` | `W`, `celsius`, `percent` or `null` | Depends on metric, see below |
| `event_time` | ISO 8601 UTC, ends with `Z` | Time on the device, used for windowing. Not the arrival time |
| `source` | `simulator` or `device` | Separates simulated and real data |

**Value rules per metric**

| Metric | Value | Unit |
|---|---|---|
| `state` | `"on"` or `"off"` | `null` |
| `speed` | integer 0 to 3 (0 = off) | `null` |
| `power` | number ≥ 0 | `W` |
| `temperature` | number between -10 and 60 | `celsius` |
| `humidity` | number between 0 and 100 | `percent` |

## Publishing rules

| Metric | Mode | Frequency |
|---|---|---|
| `state`, `speed` | On change, plus heartbeat | Heartbeat every 300 s |
| `power` | Periodic | Every 30 s |
| `temperature`, `humidity` | Periodic | Every 60 s |

The heartbeat lets the pipeline tell "nothing changed" apart from "device went offline".

## Kafka

| Topic | Key | Content |
|---|---|---|
| `sensor.readings` | `device_id` | All valid messages, unchanged |
| `sensor.readings.dlq` | `device_id` | Messages that fail schema validation, with the error reason |

Using `device_id` as the key keeps all messages of one device in the same partition, so their order is preserved.

## Changing the contract

- **Backward compatible** changes (adding an optional field, adding a new metric or device) stay in v1
- **Breaking** changes (renaming or removing a field, changing a type) create `sensor_reading.v2.json` and bump `schema_version`. Consumers must handle both versions during the transition