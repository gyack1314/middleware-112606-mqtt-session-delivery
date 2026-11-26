"""场景与协议消息的通用结构。

这里不实现真实 MQTT 二进制帧。JSONL 演练记录本身就是消息级事件：
``at`` 是逻辑到达时间，``kind`` 是消息名，``record`` 是报文字段。
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any, Mapping

from errors import ValidationError

# 与 examples/message_types.json 保持一致；额外的内部事件不要求出现在演练登记中。
SCENARIO_KINDS = (
    "connect",
    "disconnect",
    "inspect",
    "out_comp",
    "out_rec",
    "outgoing",
    "publish",
    "release",
    "restart",
    "subscribe",
    "tick",
)

QOS2_ORDER = ("publish", "pubrec", "release", "pubcomp")


class MessageType:
    """场景登记的消息名，避免调用方到处写字面量。"""

    CONNECT = "connect"
    DISCONNECT = "disconnect"
    SUBSCRIBE = "subscribe"
    PUBLISH = "publish"
    RELEASE = "release"
    OUTGOING = "outgoing"
    OUT_REC = "out_rec"
    OUT_COMP = "out_comp"
    TICK = "tick"
    RESTART = "restart"
    INSPECT = "inspect"

    ALL = SCENARIO_KINDS


@dataclass(frozen=True)
class Message:
    """带逻辑时间和名称的一条输入消息。"""

    at: int
    kind: str
    record: dict[str, Any]

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "Message":
        if not isinstance(row, Mapping):
            raise ValidationError("消息行必须是对象")
        if set(row) != {"at", "kind", "record"}:
            raise ValidationError("消息需要 at、kind 和 record 字段")
        at = row["at"]
        if type(at) is not int or at < 0:
            raise ValidationError("到达秒点必须是非负整数")
        kind = row["kind"]
        if not isinstance(kind, str) or not kind:
            raise ValidationError("kind 必须是非空字符串")
        record = row["record"]
        if not isinstance(record, dict):
            raise ValidationError("record 应为对象")
        return cls(at=at, kind=kind, record=record)

    def to_row(self) -> dict[str, Any]:
        return {"at": self.at, "kind": self.kind, "record": self.record}


def as_message(row: Message | Mapping[str, Any]) -> Message:
    if isinstance(row, Message):
        return row
    return Message.from_row(row)


def require_fields(record: Mapping[str, Any], *fields: str) -> None:
    missing = [name for name in fields if name not in record]
    if missing:
        raise ValidationError("缺少字段", missing=missing)


def require_int(record: Mapping[str, Any], field: str, *, minimum: int | None = None,
                maximum: int | None = None) -> int:
    value = record.get(field)
    if type(value) is not int:
        raise ValidationError(f"{field} 必须是整数", field=field)
    if minimum is not None and value < minimum:
        raise ValidationError(f"{field} 不能小于 {minimum}", field=field, value=value)
    if maximum is not None and value > maximum:
        raise ValidationError(f"{field} 不能大于 {maximum}", field=field, value=value)
    return value


def require_str(record: Mapping[str, Any], field: str) -> str:
    value = record.get(field)
    if not isinstance(value, str) or not value:
        raise ValidationError(f"{field} 必须是非空字符串", field=field)
    return value


def publish_wire_bytes(topic: str, payload: Any, *, qos: int = 2,
                       retain: bool = False) -> bytes:
    """返回用于判断“同一发布字节”的规范编码。

    DUP 标志和报文编号不参与发布内容指纹：重发时 DUP 可能变化，而编号已经由
    会话命名空间单独限定。topic/payload/QoS/retain 中任何业务字节不同都会得到
    不同摘要。使用长度前缀避免字段拼接歧义。
    """

    if isinstance(payload, bytes):
        payload_bytes = payload
    elif isinstance(payload, str):
        payload_bytes = payload.encode("utf-8")
    else:
        payload_bytes = json.dumps(
            payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
    topic_bytes = topic.encode("utf-8")
    return b"".join(
        [
            b"QPB1\n",
            len(topic_bytes).to_bytes(4, "big"),
            topic_bytes,
            bytes([qos & 0xFF, 1 if retain else 0]),
            len(payload_bytes).to_bytes(8, "big"),
            payload_bytes,
        ]
    )


def publish_fingerprint(topic: str, payload: Any, *, qos: int = 2,
                        retain: bool = False) -> str:
    return hashlib.sha256(
        publish_wire_bytes(topic, payload, qos=qos, retain=retain)
    ).hexdigest()


def short_fingerprint(value: str | None) -> str | None:
    return value[:12] if value else None


@dataclass(frozen=True)
class QoS2Packet:
    """QoS 2 报文中与身份/编号有关的公共字段。"""

    conn: str
    pid: int
    at: int = 0


@dataclass(frozen=True)
class PublishMessage(QoS2Packet):
    topic: str = ""
    payload: Any = None
    dup: bool = False
    qos: int = 2
    retain: bool = False


@dataclass(frozen=True)
class PubrecMessage(QoS2Packet):
    """接收方已收到 PUBLISH（演练中的下游 out_rec 或代理内部 PUBREC）。"""


@dataclass(frozen=True)
class PubrelMessage(QoS2Packet):
    """发送方释放编号（演练中的 release）。"""


@dataclass(frozen=True)
class PubcompMessage(QoS2Packet):
    """接收方完成 QoS 2 握手（演练中的 out_comp）。"""


# 常见大写/无缩写别名。
PUBLISH = PublishMessage
PUBREC = PubrecMessage
PUBREL = PubrelMessage
PUBCOMP = PubcompMessage
