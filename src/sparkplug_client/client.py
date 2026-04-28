from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

from .counters import BdSeqCounter, SeqCounter
from .metrics import Metric, utc_millis
from .payload import encode_payload
from .topic import MessageType, topic_for

LOGGER = logging.getLogger(__name__)


@dataclass(slots=True)
class _DeviceState:
    birth_metrics: list[Metric] = field(default_factory=list)
    online: bool = False


class SparkplugClient:
    def __init__(
        self,
        *,
        broker_host: str,
        broker_port: int = 1883,
        group_id: str,
        edge_node_id: str,
        client_id: str | None = None,
        username: str | None = None,
        password: str | None = None,
        keepalive: int = 60,
        qos: int = 1,
        namespace: str = "spBv1.0",
        initial_bdseq: int = 0,
        reconnect_min_delay: float = 1.0,
        reconnect_max_delay: float = 120.0,
    ) -> None:
        import paho.mqtt.client as mqtt

        self.broker_host = broker_host
        self.broker_port = broker_port
        self.group_id = group_id
        self.edge_node_id = edge_node_id
        self.keepalive = keepalive
        self.qos = qos
        self.namespace = namespace
        self.seq = SeqCounter()
        self.bdseq = BdSeqCounter(initial_bdseq)
        self.node_birth_metrics: list[Metric] = []
        self.devices: dict[str, _DeviceState] = {}
        self.reconnect_min_delay = reconnect_min_delay
        self.reconnect_max_delay = reconnect_max_delay

        self._loop: asyncio.AbstractEventLoop | None = None
        self._misc_task: asyncio.Task[None] | None = None
        self._reconnect_task: asyncio.Task[None] | None = None
        self._birth_complete: asyncio.Event | None = None
        self._disconnect_complete: asyncio.Event | None = None
        self._intentional_disconnect = False
        self._connected = False
        self._socket_fd: int | None = None
        self._writer_registered = False

        client_id = client_id or f"{group_id}:{edge_node_id}"
        self.mqtt = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id)
        if username is not None:
            self.mqtt.username_pw_set(username, password)

        self.mqtt.on_connect = self._on_connect
        self.mqtt.on_disconnect = self._on_disconnect
        self.mqtt.on_socket_open = self._on_socket_open
        self.mqtt.on_socket_close = self._on_socket_close
        self.mqtt.on_socket_register_write = self._on_socket_register_write
        self.mqtt.on_socket_unregister_write = self._on_socket_unregister_write
        self._configure_will()

    @property
    def is_connected(self) -> bool:
        return self._connected and self.mqtt.is_connected()

    def set_node_metrics(self, metrics: Iterable[Metric]) -> None:
        self.node_birth_metrics = list(metrics)

    def add_node_metric(self, metric: Metric) -> None:
        self.node_birth_metrics.append(metric)

    def define_device(self, device_id: str, metrics: Iterable[Metric] = ()) -> None:
        if not device_id:
            raise ValueError("device_id is required")
        self.devices[device_id] = _DeviceState(list(metrics))

    def add_device_metric(self, device_id: str, metric: Metric) -> None:
        self._device(device_id).birth_metrics.append(metric)

    async def connect(self, *, wait_for_birth: bool = True, birth_timeout: float | None = 10.0) -> None:
        self._loop = asyncio.get_running_loop()
        self._birth_complete = asyncio.Event()
        self._disconnect_complete = asyncio.Event()
        self._intentional_disconnect = False
        self._connected = False
        self._configure_will()
        rc = self.mqtt.connect(self.broker_host, self.broker_port, self.keepalive)
        if rc != 0:
            raise RuntimeError(f"MQTT connect failed: rc={rc}")
        self._ensure_misc_task()
        if wait_for_birth:
            await asyncio.wait_for(self.wait_for_birth(), timeout=birth_timeout)

    async def disconnect(self, *, send_death: bool = True, death_timeout: float | None = 10.0) -> None:
        self._intentional_disconnect = True
        self._cancel_reconnect_task()
        publish_infos = []
        if send_death and self.is_connected:
            for device_id in list(self.devices):
                publish_infos.append(self._publish_device_death(device_id))
            publish_infos.append(self._publish_node_death())
            await asyncio.gather(
                *[self._wait_for_publish(info, death_timeout) for info in publish_infos],
                return_exceptions=False,
            )

        if self._disconnect_complete is None:
            self._disconnect_complete = asyncio.Event()
        self.mqtt.disconnect()
        try:
            await asyncio.wait_for(self._disconnect_complete.wait(), timeout=death_timeout)
        except TimeoutError:
            LOGGER.warning("Timed out waiting for MQTT disconnect acknowledgement")
        self._stop_misc_task()
        self._remove_socket()

    async def wait_for_birth(self) -> None:
        if self._birth_complete is None:
            self._birth_complete = asyncio.Event()
        await self._birth_complete.wait()

    async def publish_node_birth(self) -> Any:
        return self._publish_node_birth()

    async def publish_device_birth(self, device_id: str) -> Any:
        return self._publish_device_birth(device_id)

    async def publish_node_data(self, metrics: Iterable[Metric]) -> Any:
        return self._publish(MessageType.NDATA, metrics)

    async def publish_device_data(self, device_id: str, metrics: Iterable[Metric]) -> Any:
        self._device(device_id)
        return self._publish(MessageType.DDATA, metrics, device_id=device_id)

    async def publish_node_death(self) -> Any:
        return self._publish_node_death()

    async def publish_device_death(self, device_id: str) -> Any:
        return self._publish_device_death(device_id)

    def _publish_node_birth(self) -> Any:
        self.seq.reset()
        metrics = [Metric.bdseq(self.bdseq.value), *self.node_birth_metrics]
        return self._publish(MessageType.NBIRTH, metrics)

    def _publish_device_birth(self, device_id: str) -> Any:
        device = self._device(device_id)
        info = self._publish(MessageType.DBIRTH, device.birth_metrics, device_id=device_id)
        device.online = True
        return info

    def _publish_node_death(self) -> Any:
        return self._publish(MessageType.NDEATH, [Metric.bdseq(self.bdseq.value)])

    def _publish_device_death(self, device_id: str) -> Any:
        device = self._device(device_id)
        info = self._publish(MessageType.DDEATH, (), device_id=device_id)
        device.online = False
        return info

    def _publish(
        self,
        message_type: MessageType,
        metrics: Iterable[Metric],
        *,
        device_id: str | None = None,
        retain: bool = False,
    ) -> Any:
        topic = topic_for(
            self.group_id,
            message_type,
            self.edge_node_id,
            device_id,
            namespace=self.namespace,
        )
        timestamp = utc_millis()
        payload = encode_payload(
            metrics,
            seq=self.seq.next(),
            timestamp=timestamp,
            default_metric_timestamp=timestamp,
        )
        info = self.mqtt.publish(topic, payload, qos=self.qos, retain=retain)
        if info.rc != 0:
            raise RuntimeError(f"MQTT publish failed for {topic}: rc={info.rc}")
        return info

    def _configure_will(self) -> None:
        topic = topic_for(
            self.group_id,
            MessageType.NDEATH,
            self.edge_node_id,
            namespace=self.namespace,
        )
        timestamp = utc_millis()
        payload = encode_payload(
            [Metric.bdseq(self.bdseq.value)],
            timestamp=timestamp,
            default_metric_timestamp=timestamp,
        )
        self.mqtt.will_set(topic, payload, qos=self.qos, retain=False)

    def _on_connect(self, client: Any, userdata: Any, flags: Any, reason_code: Any, properties: Any) -> None:
        if self._is_failure(reason_code):
            LOGGER.error("MQTT connection failed: %s", reason_code)
            return

        self._connected = True
        self._cancel_reconnect_task()
        LOGGER.info("MQTT connected; publishing Sparkplug birth certificates")
        self._publish_node_birth()
        for device_id in list(self.devices):
            self._publish_device_birth(device_id)
        if self._birth_complete is not None:
            self._birth_complete.set()

    def _on_disconnect(
        self,
        client: Any,
        userdata: Any,
        disconnect_flags: Any,
        reason_code: Any,
        properties: Any,
    ) -> None:
        self._connected = False
        for device in self.devices.values():
            device.online = False
        if self._birth_complete is not None:
            self._birth_complete.clear()
        if self._disconnect_complete is not None:
            self._disconnect_complete.set()

        if self._intentional_disconnect:
            return

        self.bdseq.advance()
        self.seq.reset()
        LOGGER.warning("MQTT disconnected unexpectedly: %s; scheduling reconnect", reason_code)
        self._schedule_reconnect()

    def _on_socket_open(self, client: Any, userdata: Any, sock: Any) -> None:
        if self._loop is None:
            self._loop = asyncio.get_running_loop()
        sock.setblocking(False)
        self._socket_fd = sock.fileno()
        self._loop.add_reader(self._socket_fd, self._loop_read)
        self._ensure_misc_task()

    def _on_socket_close(self, client: Any, userdata: Any, sock: Any) -> None:
        self._remove_socket()

    def _on_socket_register_write(self, client: Any, userdata: Any, sock: Any) -> None:
        if self._loop is None:
            return
        fileno = sock.fileno()
        self._loop.add_writer(fileno, self._loop_write)
        self._writer_registered = True

    def _on_socket_unregister_write(self, client: Any, userdata: Any, sock: Any) -> None:
        if self._loop is None:
            return
        self._loop.remove_writer(sock.fileno())
        self._writer_registered = False

    def _loop_read(self) -> None:
        self.mqtt.loop_read()

    def _loop_write(self) -> None:
        self.mqtt.loop_write()

    async def _loop_misc_forever(self) -> None:
        try:
            while True:
                self.mqtt.loop_misc()
                await asyncio.sleep(1)
        except asyncio.CancelledError:
            pass

    async def _reconnect_forever(self) -> None:
        delay = self.reconnect_min_delay
        while not self._intentional_disconnect and not self.is_connected:
            await asyncio.sleep(delay)
            try:
                self._disconnect_complete = asyncio.Event()
                self._birth_complete = asyncio.Event()
                self._configure_will()
                rc = self.mqtt.reconnect()
                if rc != 0:
                    raise OSError(f"MQTT reconnect failed: rc={rc}")
                return
            except OSError as exc:
                LOGGER.warning("MQTT reconnect failed: %s", exc)
                delay = min(delay * 2, self.reconnect_max_delay)

    async def _wait_for_publish(self, info: Any, timeout: float | None) -> None:
        async def poll() -> None:
            while not info.is_published():
                await asyncio.sleep(0.01)

        await asyncio.wait_for(poll(), timeout=timeout)

    def _ensure_misc_task(self) -> None:
        if self._loop is None:
            return
        if self._misc_task is None or self._misc_task.done():
            self._misc_task = self._loop.create_task(self._loop_misc_forever())

    def _stop_misc_task(self) -> None:
        if self._misc_task is not None:
            self._misc_task.cancel()
            self._misc_task = None

    def _schedule_reconnect(self) -> None:
        if self._loop is None:
            return
        if self._reconnect_task is None or self._reconnect_task.done():
            self._reconnect_task = self._loop.create_task(self._reconnect_forever())

    def _cancel_reconnect_task(self) -> None:
        if self._reconnect_task is not None:
            self._reconnect_task.cancel()
            self._reconnect_task = None

    def _remove_socket(self) -> None:
        if self._loop is None or self._socket_fd is None:
            return
        self._loop.remove_reader(self._socket_fd)
        if self._writer_registered:
            self._loop.remove_writer(self._socket_fd)
        self._socket_fd = None
        self._writer_registered = False

    def _device(self, device_id: str) -> _DeviceState:
        try:
            return self.devices[device_id]
        except KeyError as exc:
            raise KeyError(f"Device {device_id!r} is not defined") from exc

    @staticmethod
    def _is_failure(reason_code: Any) -> bool:
        is_failure = getattr(reason_code, "is_failure", False)
        if is_failure:
            return True
        try:
            return int(reason_code) != 0
        except (TypeError, ValueError):
            return str(reason_code).lower() not in {"0", "success", "normal disconnection"}
