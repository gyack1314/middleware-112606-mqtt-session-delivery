"""QoS 2 本地代理使用的异常类型。

所有可预期的协议/身份冲突都继承 :class:`BrokerError`。仿真入口可以捕获它们，
把“代理已报告并拒绝”与程序自身故障区分开。
"""

from __future__ import annotations

from typing import Any


class BrokerError(Exception):
    """代理规则错误的基类。"""

    code = "broker_error"

    def __init__(self, message: str = "", **details: Any) -> None:
        super().__init__(message or self.__class__.__doc__ or self.code)
        self.message = message or self.code
        self.details = details

    def to_dict(self) -> dict[str, Any]:
        data = {"code": self.code, "error": self.message}
        if self.details:
            data["details"] = self.details
        return data


class ValidationError(BrokerError):
    """输入消息缺少字段或字段类型不合法。"""

    code = "invalid_message"


class ConflictError(BrokerError):
    """同一编号被不同字节或不同握手实例复用。"""

    code = "conflict"


class StaleConnectionError(BrokerError):
    """旧物理连接的迟到报文不能操作新连接/新会话。"""

    code = "stale_connection"


class UnknownPacketError(BrokerError):
    """当前会话中不存在对应编号的在途握手。"""

    code = "unknown_packet"


class ProtocolOrderError(BrokerError):
    """报文不符合 PUBLISH/PUBREC/PUBREL/PUBCOMP 的业务顺序。"""

    code = "protocol_order"


class WindowFullError(BrokerError):
    """订阅会话的真实在途握手已达到接收窗口上限。"""

    code = "window_full"


class SessionNotFoundError(BrokerError):
    """客户端没有可查询的当前会话。"""

    code = "session_not_found"
