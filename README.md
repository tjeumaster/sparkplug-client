# Sparkplug B Client

Small Sparkplug B client built on top of `paho-mqtt`.

It supports:

- group, edge node, and device identity
- metric definitions for node and device birth certificates
- `NBIRTH`, `DBIRTH`, `NDATA`, and `DDATA` publishes
- graceful `NDEATH` and `DDEATH` publishes
- MQTT last-will `NDEATH` for ungraceful disconnects
- reconnect rebirth behavior with `seq` and `bdSeq` counters

## Example

```python
import asyncio

from sparkplug_client import DataType, Metric, SparkplugClient

async def main():
    client = SparkplugClient(
        broker_host="localhost",
        group_id="plant-a",
        edge_node_id="line-1",
    )

    client.set_node_metrics([
        Metric("Node Control/Rebirth", False, DataType.BOOLEAN),
        Metric("cpu_percent", 0.0, DataType.DOUBLE),
        Metric("heartbeat", 0, DataType.UINT32),
    ])

    client.define_device("pump-1", [
        Metric("running", False, DataType.BOOLEAN),
        Metric("speed_rpm", 0, DataType.UINT32),
        Metric("publish_count", 0, DataType.UINT32),
    ])

    await client.connect(wait_for_birth=True)
    publish_count = 0
    while True:
        publish_count += 1
        await client.publish_node_data([
            Metric.now("cpu_percent", 35.0 + publish_count % 10, DataType.DOUBLE),
            Metric.now("heartbeat", publish_count, DataType.UINT32),
        ])
        await client.publish_device_data("pump-1", [
            Metric.now("running", publish_count % 2 == 0, DataType.BOOLEAN),
            Metric.now("speed_rpm", 1480 + publish_count % 20, DataType.UINT32),
            Metric.now("publish_count", publish_count, DataType.UINT32),
        ])
        await asyncio.sleep(1)

asyncio.run(main())
```

Topics are emitted as:

- `spBv1.0/{group_id}/NBIRTH/{edge_node_id}`
- `spBv1.0/{group_id}/NDEATH/{edge_node_id}`
- `spBv1.0/{group_id}/NDATA/{edge_node_id}`
- `spBv1.0/{group_id}/DBIRTH/{edge_node_id}/{device_id}`
- `spBv1.0/{group_id}/DDEATH/{edge_node_id}/{device_id}`
- `spBv1.0/{group_id}/DDATA/{edge_node_id}/{device_id}`

## Metric Types

These `DataType` values can be published by the current encoder:

| DataType | Python value | Sparkplug value field |
| --- | --- | --- |
| `INT8` | `int` | `int_value` |
| `INT16` | `int` | `int_value` |
| `INT32` | `int` | `int_value` |
| `INT64` | `int` | `long_value` |
| `UINT8` | `int` | `int_value` |
| `UINT16` | `int` | `int_value` |
| `UINT32` | `int` | `int_value` |
| `UINT64` | `int` | `long_value` |
| `FLOAT` | `float` | `float_value` |
| `DOUBLE` | `float` | `double_value` |
| `BOOLEAN` | `bool` | `boolean_value` |
| `STRING` | `str` | `string_value` |
| `DATETIME` | `int` UTC epoch milliseconds | `long_value` |
| `TEXT` | `str` | `string_value` |
| `UUID` | `str` | `string_value` |
| `BYTES` | `bytes` | `bytes_value` |
| `FILE` | `bytes` | `bytes_value` |

The Sparkplug datatype enum also includes these values, but this client does not encode them yet:

- `UNKNOWN`
- `DATASET`
- `TEMPLATE`
- `PROPERTY_SET`
- `PROPERTY_SET_LIST`
- `INT8_ARRAY`
- `INT16_ARRAY`
- `INT32_ARRAY`
- `INT64_ARRAY`
- `UINT8_ARRAY`
- `UINT16_ARRAY`
- `UINT32_ARRAY`
- `UINT64_ARRAY`
- `FLOAT_ARRAY`
- `DOUBLE_ARRAY`
- `BOOLEAN_ARRAY`
- `STRING_ARRAY`
- `DATETIME_ARRAY`

`seq` starts at `0`, is included on publishes, increments per message, and wraps after `255`.
`bdSeq` is included in `NBIRTH` and `NDEATH`, and advances after unexpected disconnects before the next reconnect.

The client uses Paho MQTT's external socket callbacks and drives them from `asyncio`.
It does not use Paho's `loop_start()` background thread.
