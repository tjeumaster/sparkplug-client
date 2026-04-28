from enum import StrEnum


class MessageType(StrEnum):
    NBIRTH = "NBIRTH"
    NDEATH = "NDEATH"
    NDATA = "NDATA"
    NCMD = "NCMD"
    DBIRTH = "DBIRTH"
    DDEATH = "DDEATH"
    DDATA = "DDATA"
    DCMD = "DCMD"


def topic_for(
    group_id: str,
    message_type: MessageType | str,
    edge_node_id: str,
    device_id: str | None = None,
    *,
    namespace: str = "spBv1.0",
) -> str:
    if not group_id:
        raise ValueError("group_id is required")
    if not edge_node_id:
        raise ValueError("edge_node_id is required")

    message_type = MessageType(message_type)
    parts = [namespace, group_id, message_type.value, edge_node_id]
    if message_type.value.startswith("D"):
        if not device_id:
            raise ValueError(f"{message_type.value} requires device_id")
        parts.append(device_id)
    elif device_id is not None:
        raise ValueError(f"{message_type.value} must not include device_id")
    return "/".join(parts)
