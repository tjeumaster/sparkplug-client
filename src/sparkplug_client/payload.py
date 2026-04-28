from __future__ import annotations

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
    else:
        raise NotImplementedError(f"Encoding {datatype.name} metrics is not implemented")
