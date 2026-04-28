from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum
from time import time
from typing import Any

_last_utc_millis = 0


class DataType(IntEnum):
    UNKNOWN = 0
    INT8 = 1
    INT16 = 2
    INT32 = 3
    INT64 = 4
    UINT8 = 5
    UINT16 = 6
    UINT32 = 7
    UINT64 = 8
    FLOAT = 9
    DOUBLE = 10
    BOOLEAN = 11
    STRING = 12
    DATETIME = 13
    TEXT = 14
    UUID = 15
    DATASET = 16
    BYTES = 17
    FILE = 18
    TEMPLATE = 19
    PROPERTY_SET = 20
    PROPERTY_SET_LIST = 21
    INT8_ARRAY = 22
    INT16_ARRAY = 23
    INT32_ARRAY = 24
    INT64_ARRAY = 25
    UINT8_ARRAY = 26
    UINT16_ARRAY = 27
    UINT32_ARRAY = 28
    UINT64_ARRAY = 29
    FLOAT_ARRAY = 30
    DOUBLE_ARRAY = 31
    BOOLEAN_ARRAY = 32
    STRING_ARRAY = 33
    DATETIME_ARRAY = 34


@dataclass(frozen=True, slots=True)
class Metric:
    name: str
    value: Any = None
    datatype: DataType | int | None = None
    alias: int | None = None
    timestamp: int | None = None
    is_historical: bool | None = None
    is_transient: bool | None = None
    is_null: bool = False

    @classmethod
    def bdseq(cls, value: int) -> "Metric":
        return cls("bdSeq", value, DataType.UINT64)

    @classmethod
    def now(cls, name: str, value: Any, datatype: DataType | int | None = None) -> "Metric":
        return cls(name=name, value=value, datatype=datatype, timestamp=utc_millis())

    def with_value(self, value: Any, *, timestamp: int | None = None) -> "Metric":
        return Metric(
            name=self.name,
            value=value,
            datatype=self.datatype,
            alias=self.alias,
            timestamp=timestamp if timestamp is not None else utc_millis(),
            is_historical=self.is_historical,
            is_transient=self.is_transient,
            is_null=value is None,
        )


def utc_millis() -> int:
    global _last_utc_millis

    current = int(time() * 1000)
    if current <= _last_utc_millis:
        current = _last_utc_millis + 1
    _last_utc_millis = current
    return current


def infer_datatype(value: Any) -> DataType:
    if isinstance(value, bool):
        return DataType.BOOLEAN
    if isinstance(value, int):
        if -(2**31) <= value <= (2**32 - 1):
            return DataType.INT32 if value < 0 else DataType.UINT32
        return DataType.INT64 if value < 0 else DataType.UINT64
    if isinstance(value, float):
        return DataType.DOUBLE
    if isinstance(value, bytes):
        return DataType.BYTES
    if isinstance(value, str):
        return DataType.STRING
    raise TypeError(f"Cannot infer Sparkplug datatype for {type(value).__name__}")
