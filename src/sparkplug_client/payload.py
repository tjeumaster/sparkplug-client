from __future__ import annotations

import struct
from collections.abc import Iterable

from .metrics import DataType, Metric, infer_datatype, utc_millis
from .sparkplug_b_pb2 import Payload


def encode_payload(
    metrics: Iterable[Metric] = (),
    *,
    seq: int | None = None,
    timestamp: int | None = None,
    default_metric_timestamp: int | None = None,
    uuid: str | None = None,
    body: bytes | None = None,
) -> bytes:
    payload = Payload()
    payload.timestamp = timestamp if timestamp is not None else utc_millis()
    for metric in metrics:
        _apply_metric(payload.metrics.add(), metric, default_metric_timestamp)
    if seq is not None:
        if not 0 <= seq <= 255:
            raise ValueError("seq must be between 0 and 255")
        payload.seq = seq
    if uuid is not None:
        payload.uuid = uuid
    if body is not None:
        payload.body = body
    return payload.SerializeToString()


def _apply_metric(
    metric_message: object,
    metric: Metric,
    default_metric_timestamp: int | None,
) -> None:
    datatype = DataType(metric.datatype) if metric.datatype is not None else None

    if metric.name:
        metric_message.name = metric.name
    if metric.alias is not None:
        metric_message.alias = metric.alias
    metric_timestamp = metric.timestamp if metric.timestamp is not None else default_metric_timestamp
    if metric_timestamp is not None:
        metric_message.timestamp = metric_timestamp

    if metric.is_null:
        if datatype is not None:
            metric_message.datatype = int(datatype)
        metric_message.is_null = True
        return

    if datatype is None:
        datatype = infer_datatype(metric.value)
    metric_message.datatype = int(datatype)

    if metric.is_historical is not None:
        metric_message.is_historical = metric.is_historical
    if metric.is_transient is not None:
        metric_message.is_transient = metric.is_transient

    _set_value(metric_message, datatype, metric.value)


def _set_value(metric_message: object, datatype: DataType, value: object) -> None:
    if datatype in {
        DataType.INT8,
        DataType.INT16,
        DataType.INT32,
        DataType.UINT8,
        DataType.UINT16,
        DataType.UINT32,
    }:
        metric_message.int_value = int(value) & 0xFFFFFFFF
    elif datatype in {DataType.INT64, DataType.UINT64, DataType.DATETIME}:
        metric_message.long_value = int(value) & 0xFFFFFFFFFFFFFFFF
    elif datatype == DataType.FLOAT:
        metric_message.float_value = float(value)
    elif datatype == DataType.DOUBLE:
        metric_message.double_value = float(value)
    elif datatype == DataType.BOOLEAN:
        metric_message.boolean_value = bool(value)
    elif datatype in {DataType.STRING, DataType.TEXT, DataType.UUID}:
        metric_message.string_value = str(value)
    elif datatype in {DataType.BYTES, DataType.FILE}:
        metric_message.bytes_value = bytes(value)
    elif datatype in _ARRAY_FORMATS:
        metric_message.bytes_value = _pack_struct_array(datatype, value)
    elif datatype == DataType.BOOLEAN_ARRAY:
        metric_message.bytes_value = _pack_boolean_array(value)
    elif datatype == DataType.STRING_ARRAY:
        metric_message.bytes_value = _pack_string_array(value)
    elif datatype == DataType.DATETIME_ARRAY:
        metric_message.bytes_value = _pack_struct_array(datatype, value)
    else:
        raise NotImplementedError(f"Encoding {datatype.name} metrics is not implemented")


_ARRAY_FORMATS = {
    DataType.INT8_ARRAY: "b",
    DataType.INT16_ARRAY: "h",
    DataType.INT32_ARRAY: "i",
    DataType.INT64_ARRAY: "q",
    DataType.UINT8_ARRAY: "B",
    DataType.UINT16_ARRAY: "H",
    DataType.UINT32_ARRAY: "I",
    DataType.UINT64_ARRAY: "Q",
    DataType.FLOAT_ARRAY: "f",
    DataType.DOUBLE_ARRAY: "d",
    DataType.DATETIME_ARRAY: "Q",
}


def _pack_struct_array(datatype: DataType, value: object) -> bytes:
    values = _as_sequence(value)
    fmt = "<" + (_ARRAY_FORMATS[datatype] * len(values))
    try:
        return struct.pack(fmt, *values)
    except struct.error as exc:
        raise ValueError(f"Cannot encode {datatype.name}: {exc}") from exc


def _pack_boolean_array(value: object) -> bytes:
    values = [bool(item) for item in _as_sequence(value)]
    out = bytearray(struct.pack("<I", len(values)))
    for offset in range(0, len(values), 8):
        byte = 0
        for bit, item in enumerate(values[offset : offset + 8]):
            if item:
                byte |= 1 << (7 - bit)
        out.append(byte)
    return bytes(out)


def _pack_string_array(value: object) -> bytes:
    out = bytearray()
    for item in _as_sequence(value):
        text = str(item)
        if "\x00" in text:
            raise ValueError("STRING_ARRAY values cannot contain null characters")
        out.extend(text.encode("utf-8"))
        out.append(0)
    return bytes(out)


def _as_sequence(value: object) -> list[object]:
    if isinstance(value, (str, bytes, bytearray)):
        raise TypeError("Array metrics require an iterable of values")
    return list(value)
