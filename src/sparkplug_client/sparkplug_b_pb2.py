from google.protobuf import descriptor_pb2, descriptor_pool, message_factory


def _add_field(
    message: descriptor_pb2.DescriptorProto,
    *,
    name: str,
    number: int,
    field_type: int,
    label: int = descriptor_pb2.FieldDescriptorProto.LABEL_OPTIONAL,
    type_name: str | None = None,
    oneof_index: int | None = None,
) -> None:
    field = message.field.add()
    field.name = name
    field.number = number
    field.label = label
    field.type = field_type
    if type_name is not None:
        field.type_name = type_name
    if oneof_index is not None:
        field.oneof_index = oneof_index


def _build_descriptor() -> descriptor_pb2.FileDescriptorProto:
    file_proto = descriptor_pb2.FileDescriptorProto()
    file_proto.name = "sparkplug_b.proto"
    file_proto.package = "sparkplug"
    file_proto.syntax = "proto2"

    payload = file_proto.message_type.add()
    payload.name = "Payload"

    metric = payload.nested_type.add()
    metric.name = "Metric"
    metric.oneof_decl.add().name = "value"
    _add_field(metric, name="name", number=1, field_type=descriptor_pb2.FieldDescriptorProto.TYPE_STRING)
    _add_field(metric, name="alias", number=2, field_type=descriptor_pb2.FieldDescriptorProto.TYPE_UINT64)
    _add_field(metric, name="timestamp", number=3, field_type=descriptor_pb2.FieldDescriptorProto.TYPE_UINT64)
    _add_field(metric, name="datatype", number=4, field_type=descriptor_pb2.FieldDescriptorProto.TYPE_UINT32)
    _add_field(metric, name="is_historical", number=5, field_type=descriptor_pb2.FieldDescriptorProto.TYPE_BOOL)
    _add_field(metric, name="is_transient", number=6, field_type=descriptor_pb2.FieldDescriptorProto.TYPE_BOOL)
    _add_field(metric, name="is_null", number=7, field_type=descriptor_pb2.FieldDescriptorProto.TYPE_BOOL)
    _add_field(metric, name="int_value", number=10, field_type=descriptor_pb2.FieldDescriptorProto.TYPE_UINT32, oneof_index=0)
    _add_field(metric, name="long_value", number=11, field_type=descriptor_pb2.FieldDescriptorProto.TYPE_UINT64, oneof_index=0)
    _add_field(metric, name="float_value", number=12, field_type=descriptor_pb2.FieldDescriptorProto.TYPE_FLOAT, oneof_index=0)
    _add_field(metric, name="double_value", number=13, field_type=descriptor_pb2.FieldDescriptorProto.TYPE_DOUBLE, oneof_index=0)
    _add_field(metric, name="boolean_value", number=14, field_type=descriptor_pb2.FieldDescriptorProto.TYPE_BOOL, oneof_index=0)
    _add_field(metric, name="string_value", number=15, field_type=descriptor_pb2.FieldDescriptorProto.TYPE_STRING, oneof_index=0)
    _add_field(metric, name="bytes_value", number=16, field_type=descriptor_pb2.FieldDescriptorProto.TYPE_BYTES, oneof_index=0)

    _add_field(payload, name="timestamp", number=1, field_type=descriptor_pb2.FieldDescriptorProto.TYPE_UINT64)
    _add_field(
        payload,
        name="metrics",
        number=2,
        label=descriptor_pb2.FieldDescriptorProto.LABEL_REPEATED,
        field_type=descriptor_pb2.FieldDescriptorProto.TYPE_MESSAGE,
        type_name=".sparkplug.Payload.Metric",
    )
    _add_field(payload, name="seq", number=3, field_type=descriptor_pb2.FieldDescriptorProto.TYPE_UINT64)
    _add_field(payload, name="uuid", number=4, field_type=descriptor_pb2.FieldDescriptorProto.TYPE_STRING)
    _add_field(payload, name="body", number=5, field_type=descriptor_pb2.FieldDescriptorProto.TYPE_BYTES)

    return file_proto


_POOL = descriptor_pool.DescriptorPool()
DESCRIPTOR = _POOL.AddSerializedFile(_build_descriptor().SerializeToString())
Payload = message_factory.GetMessageClass(DESCRIPTOR.message_types_by_name["Payload"])
Metric = message_factory.GetMessageClass(
    DESCRIPTOR.message_types_by_name["Payload"].nested_types_by_name["Metric"]
)
