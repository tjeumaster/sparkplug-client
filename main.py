import asyncio
import contextlib

from sparkplug_client import DataType, Metric, SparkplugClient


async def main() -> None:
    client = SparkplugClient(
        broker_host="localhost",
        group_id="plant-a",
        edge_node_id="line-1",
    )

    client.set_node_metrics(
        [
            Metric("Node Control/Rebirth", False, DataType.BOOLEAN),
            Metric("Node Control/Reboot", False, DataType.BOOLEAN),
        ]
    )
    client.define_device(
        "pump-1",
        [
            Metric("running", False, DataType.BOOLEAN),
            Metric("speed_rpm", 0, DataType.UINT32),
            Metric("temperature_c", 0.0, DataType.DOUBLE),
            Metric("publish_count", 0, DataType.UINT32),
        ],
    )

    try:
        await client.connect(wait_for_birth=True)
        publish_count = 0
        while True:
            publish_count += 1
            temperature = 42.0 + (publish_count % 10) / 10
            speed = 1480 + publish_count % 20
            running = publish_count % 2 == 0
            metrics = [
                Metric.now("running", running, DataType.BOOLEAN),
                Metric.now("speed_rpm", speed, DataType.UINT32),
                Metric.now("temperature_c", temperature, DataType.DOUBLE),
                Metric.now("publish_count", publish_count, DataType.UINT32),
            ]

            await client.publish_device_data("pump-1", metrics)
            timestamps = ", ".join(f"{metric.name}={metric.timestamp}" for metric in metrics)
            print(f"Published DDATA #{publish_count}: {timestamps}")
            await asyncio.sleep(1)
    finally:
        with contextlib.suppress(Exception):
            await client.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
