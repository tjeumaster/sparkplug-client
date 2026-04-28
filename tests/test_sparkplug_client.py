import struct
import unittest

from sparkplug_client.client import SparkplugClient, _DeviceState
from sparkplug_client.counters import BdSeqCounter, SeqCounter
from sparkplug_client.metrics import DataType, Metric
from sparkplug_client.payload import encode_payload
from sparkplug_client.topic import MessageType, topic_for


class SparkplugTests(unittest.TestCase):
    def test_topic_for_node_and_device_messages(self) -> None:
        self.assertEqual(
            topic_for("group", MessageType.NBIRTH, "edge"),
            "spBv1.0/group/NBIRTH/edge",
        )
        self.assertEqual(
            topic_for("group", MessageType.DDATA, "edge", "device"),
            "spBv1.0/group/DDATA/edge/device",
        )

        with self.assertRaises(ValueError):
            topic_for("group", MessageType.DDATA, "edge")
        with self.assertRaises(ValueError):
            topic_for("group", MessageType.NDATA, "edge", "device")

    def test_seq_counter_wraps_after_255(self) -> None:
        counter = SeqCounter(254)

        self.assertEqual(counter.next(), 254)
        self.assertEqual(counter.next(), 255)
        self.assertEqual(counter.next(), 0)

    def test_bdseq_counter_wraps_after_255(self) -> None:
        counter = BdSeqCounter(255)

        self.assertEqual(counter.advance(), 0)

    def test_payload_encodes_metric_types_and_seq(self) -> None:
        payload = encode_payload(
            [
                Metric("running", True, DataType.BOOLEAN),
                Metric("temperature_c", 42.5, DataType.DOUBLE),
            ],
            seq=7,
            timestamp=1000,
        )
        decoded = _decode_message(payload)

        self.assertEqual(decoded[1], [1000])
        self.assertEqual(decoded[3], [7])
        running = _decode_message(decoded[2][0])
        temperature = _decode_message(decoded[2][1])
        self.assertEqual(running[1], ["running"])
        self.assertEqual(running[4], [DataType.BOOLEAN])
        self.assertEqual(running[14], [True])
        self.assertEqual(temperature[1], ["temperature_c"])
        self.assertEqual(temperature[4], [DataType.DOUBLE])
        self.assertEqual(temperature[13], [42.5])

    def test_payload_encodes_numeric_arrays_as_little_endian_bytes(self) -> None:
        payload = encode_payload(
            [
                Metric("int8_array", [-23, 123], DataType.INT8_ARRAY),
                Metric("int16_array", [-30000, 30000], DataType.INT16_ARRAY),
                Metric("int32_array", [123456789, 987654321], DataType.INT32_ARRAY),
                Metric("float_array", [1.25, 2.5], DataType.FLOAT_ARRAY),
            ],
            timestamp=1000,
        )
        decoded = _decode_message(payload)
        int8_array = _decode_message(decoded[2][0])
        int16_array = _decode_message(decoded[2][1])
        int32_array = _decode_message(decoded[2][2])
        float_array = _decode_message(decoded[2][3])

        self.assertEqual(int8_array[4], [DataType.INT8_ARRAY])
        self.assertEqual(int8_array[16], [bytes.fromhex("e97b")])
        self.assertEqual(int16_array[16], [bytes.fromhex("d08a3075")])
        self.assertEqual(int32_array[16], [bytes.fromhex("15cd5b07b168de3a")])
        self.assertEqual(float_array[16], [struct.pack("<ff", 1.25, 2.5)])

    def test_payload_encodes_boolean_string_and_datetime_arrays(self) -> None:
        payload = encode_payload(
            [
                Metric(
                    "boolean_array",
                    [False, False, True, True, False, True, False, False, True, True, False, True],
                    DataType.BOOLEAN_ARRAY,
                ),
                Metric("string_array", ["ABC", "hello"], DataType.STRING_ARRAY),
                Metric("datetime_array", [1256102875335, 1656107875000], DataType.DATETIME_ARRAY),
            ],
            timestamp=1000,
        )
        decoded = _decode_message(payload)
        boolean_array = _decode_message(decoded[2][0])
        string_array = _decode_message(decoded[2][1])
        datetime_array = _decode_message(decoded[2][2])

        self.assertEqual(boolean_array[4], [DataType.BOOLEAN_ARRAY])
        self.assertEqual(boolean_array[16], [bytes.fromhex("0c00000034d0")])
        self.assertEqual(string_array[16], [b"ABC\x00hello\x00"])
        self.assertEqual(
            datetime_array[16],
            [struct.pack("<QQ", 1256102875335, 1656107875000)],
        )

    def test_null_metric_encodes_null_flag_without_value(self) -> None:
        metric = Metric("offline_value", None, DataType.STRING, is_null=True)
        decoded = _decode_message(encode_payload([metric], timestamp=1000))
        decoded_metric = _decode_message(decoded[2][0])

        self.assertEqual(decoded_metric[1], ["offline_value"])
        self.assertEqual(decoded_metric[4], [DataType.STRING])
        self.assertEqual(decoded_metric[7], [True])
        self.assertNotIn(15, decoded_metric)

    def test_default_payload_timestamps_strictly_increase(self) -> None:
        first = _decode_message(encode_payload())[1][0]
        second = _decode_message(encode_payload())[1][0]
        third = _decode_message(encode_payload())[1][0]

        self.assertLess(first, second)
        self.assertLess(second, third)

    def test_metric_now_timestamps_strictly_increase(self) -> None:
        first = Metric.now("first", 1).timestamp
        second = Metric.now("second", 2).timestamp

        self.assertIsNotNone(first)
        self.assertIsNotNone(second)
        self.assertLess(first, second)

    def test_client_publish_sequence_and_birth_payloads(self) -> None:
        client = _fake_client()
        client._publish_node_birth()
        client._publish_device_birth("pump-1")
        client._publish(MessageType.DDATA, [Metric("running", True, DataType.BOOLEAN)], device_id="pump-1")
        client._publish_device_death("pump-1")

        self.assertEqual(
            [message[0] for message in client.mqtt.messages],
            [
                "spBv1.0/group/NBIRTH/edge",
                "spBv1.0/group/DBIRTH/edge/pump-1",
                "spBv1.0/group/DDATA/edge/pump-1",
                "spBv1.0/group/DDEATH/edge/pump-1",
            ],
        )

        node_birth = _decode_message(client.mqtt.messages[0][1])
        node_birth_bdseq = _decode_message(node_birth[2][0])
        node_birth_metric = _decode_message(node_birth[2][1])
        self.assertEqual(node_birth[3], [0])
        self.assertEqual(node_birth_bdseq[1], ["bdSeq"])
        self.assertEqual(node_birth_bdseq[11], [9])
        self.assertEqual(node_birth_bdseq[3], node_birth[1])
        self.assertEqual(node_birth_metric[3], node_birth[1])

        device_birth = _decode_message(client.mqtt.messages[1][1])
        device_data = _decode_message(client.mqtt.messages[2][1])
        device_death = _decode_message(client.mqtt.messages[3][1])
        device_birth_metric = _decode_message(device_birth[2][0])
        device_data_metric = _decode_message(device_data[2][0])
        self.assertEqual(device_birth[3], [1])
        self.assertEqual(device_data[3], [2])
        self.assertEqual(device_death[3], [3])
        self.assertLess(node_birth[1][0], device_birth[1][0])
        self.assertLess(device_birth[1][0], device_data[1][0])
        self.assertLess(device_data[1][0], device_death[1][0])
        self.assertEqual(device_birth_metric[3], device_birth[1])
        self.assertEqual(device_data_metric[3], device_data[1])

    def test_client_preserves_explicit_metric_timestamp(self) -> None:
        client = _fake_client()
        client._publish(
            MessageType.DDATA,
            [Metric("running", True, DataType.BOOLEAN, timestamp=1234)],
            device_id="pump-1",
        )

        payload = _decode_message(client.mqtt.messages[0][1])
        metric = _decode_message(payload[2][0])
        self.assertEqual(metric[3], [1234])
        self.assertNotEqual(payload[1], metric[3])


def _decode_message(buffer: bytes) -> dict[int, list[object]]:
    pos = 0
    fields: dict[int, list[object]] = {}
    while pos < len(buffer):
        key, pos = _read_varint(buffer, pos)
        field_number = key >> 3
        wire_type = key & 0x07
        if wire_type == 0:
            value, pos = _read_varint(buffer, pos)
            if field_number in {5, 6, 7, 14}:
                value = bool(value)
        elif wire_type == 1:
            value = struct.unpack("<d", buffer[pos : pos + 8])[0]
            pos += 8
        elif wire_type == 2:
            size, pos = _read_varint(buffer, pos)
            raw = buffer[pos : pos + size]
            pos += size
            if field_number in {1, 15}:
                value = raw.decode("utf-8")
            else:
                value = bytes(raw)
        elif wire_type == 5:
            value = struct.unpack("<f", buffer[pos : pos + 4])[0]
            pos += 4
        else:
            raise AssertionError(f"unsupported wire type {wire_type}")
        fields.setdefault(field_number, []).append(value)
    return fields


def _read_varint(buffer: bytes, pos: int) -> tuple[int, int]:
    shift = 0
    value = 0
    while True:
        byte = buffer[pos]
        pos += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, pos
        shift += 7


def _fake_client() -> SparkplugClient:
    client = SparkplugClient.__new__(SparkplugClient)
    client.group_id = "group"
    client.edge_node_id = "edge"
    client.namespace = "spBv1.0"
    client.qos = 1
    client.seq = SeqCounter()
    client.bdseq = BdSeqCounter(9)
    client.node_birth_metrics = [Metric("node_metric", 1, DataType.UINT32)]
    client.devices = {
        "pump-1": _DeviceState([Metric("running", False, DataType.BOOLEAN)])
    }
    client.mqtt = _FakeMqtt()
    return client


class _FakeInfo:
    rc = 0


class _FakeMqtt:
    def __init__(self) -> None:
        self.messages: list[tuple[str, bytes, int, bool]] = []

    def publish(self, topic: str, payload: bytes, qos: int, retain: bool) -> _FakeInfo:
        self.messages.append((topic, payload, qos, retain))
        return _FakeInfo()


if __name__ == "__main__":
    unittest.main()
