"""物理网络连接与客户端身份/会话代际的区分。"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any, Optional

from errors import ConflictError, StaleConnectionError


@dataclass
class Connection:
    """一个唯一的物理连接名。

    ``client_id`` 是 MQTT 客户端身份；同一个 client 重连会得到新的 conn_id。
    ``generation`` 指向该连接建立时接管/新建的会话代际。旧连接对象始终保留这个
    代际，因此迟到报文不可能被误记到清理后的新会话。
    """

    conn_id: str
    client_id: str
    generation: int
    opened_at: int = 0
    clean: bool = False
    expires_seconds: int = 0
    window: int = 1
    active: bool = True
    closed_at: Optional[int] = None
    close_reason: Optional[str] = None

    @property
    def connection_id(self) -> str:
        return self.conn_id

    @property
    def id(self) -> str:
        return self.conn_id

    def close(self, at: int, reason: str) -> None:
        if self.active:
            self.active = False
            self.closed_at = at
            self.close_reason = reason

    def require_active(self) -> None:
        if not self.active:
            raise StaleConnectionError(
                "连接已关闭，迟到报文不能接管当前会话",
                conn=self.conn_id,
                client=self.client_id,
                generation=self.generation,
                reason=self.close_reason or "closed",
                closed_at=self.closed_at,
            )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Connection":
        return cls(**data)


class ConnectionRegistry:
    def __init__(self) -> None:
        self.by_id: dict[str, Connection] = {}
        self.current_id_by_client: dict[str, str] = {}

    def open(self, *, conn_id: str, client_id: str, generation: int, at: int,
             clean: bool, expires_seconds: int, window: int) -> Connection:
        if conn_id in self.by_id:
            existing = self.by_id[conn_id]
            raise ConflictError(
                "conn 是唯一物理连接名，不能重复建立",
                conn=conn_id,
                existing_client=existing.client_id,
                client=client_id,
            )
        connection = Connection(
            conn_id=conn_id,
            client_id=client_id,
            generation=generation,
            opened_at=at,
            clean=clean,
            expires_seconds=expires_seconds,
            window=window,
        )
        self.by_id[conn_id] = connection
        return connection

    def get(self, conn_id: str) -> Connection:
        try:
            return self.by_id[conn_id]
        except KeyError as exc:
            raise StaleConnectionError(
                "未知连接；代理重启或清理后不能用未建立的 conn 操作会话",
                conn=conn_id,
            ) from exc

    def require_active(self, conn_id: str) -> Connection:
        connection = self.get(conn_id)
        connection.require_active()
        return connection

    def current(self, client_id: str) -> Optional[Connection]:
        conn_id = self.current_id_by_client.get(client_id)
        return self.by_id.get(conn_id) if conn_id else None

    def set_current(self, connection: Connection) -> None:
        self.current_id_by_client[connection.client_id] = connection.conn_id

    def close(self, conn_id: str, at: int, reason: str) -> Connection:
        connection = self.get(conn_id)
        connection.close(at, reason)
        if self.current_id_by_client.get(connection.client_id) == conn_id:
            self.current_id_by_client.pop(connection.client_id, None)
        return connection

    def takeover_or_close_current(self, client_id: str, at: int,
                                 reason: str) -> Optional[Connection]:
        current = self.current(client_id)
        if current is not None and current.active:
            current.close(at, reason)
            self.current_id_by_client.pop(client_id, None)
            return current
        return None

    def to_state(self) -> dict[str, Any]:
        return {
            "by_id": {cid: conn.to_dict() for cid, conn in self.by_id.items()},
            "current_id_by_client": dict(self.current_id_by_client),
        }

    @classmethod
    def from_state(cls, state: dict[str, Any]) -> "ConnectionRegistry":
        registry = cls()
        registry.by_id = {
            cid: Connection.from_dict(data)
            for cid, data in state.get("by_id", {}).items()
        }
        registry.current_id_by_client = dict(
            state.get("current_id_by_client", {})
        )
        return registry

    # 常见命名别名。
    def register(self, **kwargs: Any) -> Connection:
        return self.open(**kwargs)

    def add_connection(self, **kwargs: Any) -> Connection:
        return self.open(**kwargs)


ConnectionManager = ConnectionRegistry
