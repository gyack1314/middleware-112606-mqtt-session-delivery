"""QoS 2 双边握手、持久会话、扇出去重和订阅窗口的核心代理。。

编号命名空间有三层，绝不能混用：

1. 上游设备 -> 代理：按 ``(client/session generation, pid)`` 跟踪；
2. 下游代理 -> 订阅者：按订阅会话代际内的 ``pid`` 跟踪；
3. 物理连接：conn 只负责判断当前报文是否来自当前连接。

发布内容在第一次 PUBLISH 时确定并快照命中的会话；PUBREL 只做一次扇出。
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from typing import Any, Optional

from connection import ConnectionRegistry
from errors import (
    BrokerError,
    ConflictError,
    ProtocolOrderError,
    SessionNotFoundError,
    UnknownPacketError,
    ValidationError,
    WindowFullError,
)
from messages import publish_fingerprint, require_int, require_str
from persistence import MemoryStateStore, StateStore


@dataclass
class IngressHandshake:
    """设备到代理的一条 QoS 2 发送握手。"""

    pid: int
    session_id: str
    client_id: str
    connection_id: str
    topic: str
    payload: Any
    fingerprint: str
    publication_id: str
    state: str = "await_release"  # await_release | complete
    created_at: int = 0
    pubrec_at: Optional[int] = None
    released_at: Optional[int] = None
    pubcomp_at: Optional[int] = None
    publish_count: int = 1
    release_count: int = 0
    duplicate_connections: list[str] = field(default_factory=list)
    release_connections: list[str] = field(default_factory=list)

    def device_view(self) -> dict[str, Any]:
        if self.state == "complete":
            waiting_for: Optional[str] = None
            device_action = "握手已完成"
        else:
            waiting_for = "PUBREL"
            device_action = "如已收到 PUBREC，可发送 release；断线重连后可重发同一 PUBLISH"
        return {
            "pid": self.pid,
            "direction": "device_to_broker",
            "state": self.state,
            "broker_received_publish": True,
            "broker_pubrec_sent": self.pubrec_at is not None,
            "waiting_for": waiting_for,
            "device_action": device_action,
            "topic": self.topic,
            "publication_id": self.publication_id,
            "publish_count": self.publish_count,
            "fingerprint": self.fingerprint[:12],
        }


@dataclass
class Publication:
    """一条已被代理接受的规范发布。重复 PUBLISH 不会产生第二个 Publication。"""

    publication_id: str
    source_client: str
    source_conn: str
    source_pid: int
    topic: str
    payload: Any
    message_ref: Any
    fingerprint: str
    created_at: int
    matched: list[dict[str, Any]] = field(default_factory=list)
    released: bool = False
    fanout_completed: bool = False
    released_at: Optional[int] = None
    skipped_session_ids: list[str] = field(default_factory=list)

    def trace_view(self) -> dict[str, Any]:
        return {
            "publication_id": self.publication_id,
            "source": {
                "client": self.source_client,
                "conn": self.source_conn,
                "pid": self.source_pid,
            },
            "topic": self.topic,
            "message": self.message_ref,
            "fingerprint": self.fingerprint[:12],
            "created_at": self.created_at,
            "released": self.released,
            "released_at": self.released_at,
            "matched_sessions": self.matched,
            "skipped_session_ids": self.skipped_session_ids,
            "fanout_completed": self.fanout_completed,
        }


@dataclass
class Delivery:
    """写入某个订阅会话扇出队列后的一条消息及其下游握手。"""

    sequence: int
    item_id: str
    publication_id: str
    message_ref: Any
    topic: str
    payload: Any
    enqueued_at: int
    status: str = "queued"  # queued | await_pubrec | await_pubcomp | complete
    pid: Optional[int] = None
    batch_id: Optional[str] = None
    attempts: int = 0
    original_conn: Optional[str] = None
    last_conn: Optional[str] = None
    sent_at: Optional[int] = None
    pubrec_at: Optional[int] = None
    pubrel_at: Optional[int] = None
    completed_at: Optional[int] = None

    def brief(self) -> dict[str, Any]:
        return {
            "sequence": self.sequence,
            "pid": self.pid,
            "status": self.status,
            "publication_id": self.publication_id,
            "message": self.message_ref,
            "topic": self.topic,
            "batch_id": self.batch_id,
            "attempts": self.attempts,
        }

    def detailed(self) -> dict[str, Any]:
        data = self.brief()
        data.update(
            {
                "item_id": self.item_id,
                "enqueued_at": self.enqueued_at,
                "sent_at": self.sent_at,
                "pubrec_at": self.pubrec_at,
                "pubrel_at": self.pubrel_at,
                "completed_at": self.completed_at,
                "original_conn": self.original_conn,
                "last_conn": self.last_conn,
            }
        )
        return data


class Session:
    """一个客户端身份的持久会话某一代。"""

    def __init__(self, client_id: str, generation: int, created_at: int,
                 expires_seconds: int, window: int, clean: bool) -> None:
        self.client_id = client_id
        self.generation = generation
        self.created_at = created_at
        self.last_connect_at = created_at
        self.expires_seconds = expires_seconds
        self.expires_at: Optional[int] = None
        self.window = window
        self.clean = clean
        self.current_conn_id: Optional[str] = None
        self.subscriptions: set[str] = set()

        self.ingress: dict[int, IngressHandshake] = {}
        self.completed_ingress: dict[int, IngressHandshake] = {}

        self.deliveries: dict[int, Delivery] = {}
        self.pending: list[int] = []
        self.pid_to_sequence: dict[int, int] = {}
        self.acked_sequences: set[int] = set()
        self.ack_cursor = 0
        self.next_sequence = 1
        self.next_pid = 1

        self.batches: dict[str, dict[str, Any]] = {}
        self.batch_order: list[str] = []
        self.last_resume: Optional[dict[str, Any]] = None

    @property
    def session_id(self) -> str:
        return f"{self.client_id}#gen{self.generation}"

    @property
    def id(self) -> str:
        return self.session_id

    @property
    def inflight_count(self) -> int:
        return len(self.pid_to_sequence)

    @property
    def window_full(self) -> bool:
        return self.inflight_count >= self.window

    @property
    def unacked_pids(self) -> list[int]:
        return sorted(self.pid_to_sequence)

    @property
    def pending_messages(self) -> list["Delivery"]:
        return [self.deliveries[seq] for seq in self.pending if seq in self.deliveries]

    @property
    def inflight_messages(self) -> list["Delivery"]:
        return [
            self.deliveries[seq]
            for pid, seq in sorted(self.pid_to_sequence.items())
            if seq in self.deliveries
        ]

    unacknowledged_messages = inflight_messages

    @property
    def acknowledged_through(self) -> int:
        return self.ack_cursor

    @property
    def window_size(self) -> int:
        return self.window

    def advance_ack_cursor(self) -> None:
        while self.ack_cursor + 1 in self.acked_sequences:
            self.ack_cursor += 1

    def active_batch_views(self) -> list[dict[str, Any]]:
        active_pids = set(self.pid_to_sequence)
        result = []
        for batch_id in reversed(self.batch_order):
            batch = self.batches[batch_id]
            if any(pid in active_pids for pid in batch.get("pids", [])):
                result.append(batch)
        return result

    def view(self) -> dict[str, Any]:
        inflight = [
            self.deliveries[self.pid_to_sequence[pid]].detailed()
            for pid in sorted(self.pid_to_sequence)
        ]
        pending = [
            self.deliveries[seq].brief()
            for seq in self.pending
            if seq in self.deliveries
        ]
        waiting_senders = [
            h.device_view() for h in sorted(self.ingress.values(), key=lambda x: x.pid)
        ]
        out_of_order = sorted(
            seq for seq in self.acked_sequences if seq > self.ack_cursor
        )
        active_batches = self.active_batch_views()
        return {
            "session_id": self.session_id,
            "client": self.client_id,
            "generation": self.generation,
            "current_conn": self.current_conn_id,
            "online": self.current_conn_id is not None,
            "clean_started": self.clean,
            "expires_seconds": self.expires_seconds,
            "expires_at": self.expires_at,
            "subscriptions": sorted(self.subscriptions),
            "window": {
                "limit": self.window,
                "inflight": self.inflight_count,
                "used": self.inflight_count,
                "free": max(0, self.window - self.inflight_count),
                "full": self.window_full,
                "window_full": self.window_full,
            },
            "window_full": self.window_full,
            "sender_handshakes_waiting": waiting_senders,
            "pending_sender_handshakes": waiting_senders,
            "unfinished_sender_handshakes": waiting_senders,
            "recent_completed_senders": [
                {
                    "pid": h.pid,
                    "state": h.state,
                    "publication_id": h.publication_id,
                    "publish_count": h.publish_count,
                    "release_count": h.release_count,
                }
                for h in sorted(self.completed_ingress.values(), key=lambda x: x.pid)
            ],
            "pending": pending,
            "queued_messages": pending,
            "inflight": inflight,
            "unacknowledged": inflight,
            "inflight_messages": inflight,
            "active_batches": active_batches,
            "current_batch": active_batches[0] if active_batches else None,
            "batches": active_batches,
            "acknowledgement": {
                "acked_through_sequence": self.ack_cursor,
                "acked_through": self.ack_cursor,
                "ack_cursor": self.ack_cursor,
                "ack_position": self.ack_cursor,
                "acked_sequences": sorted(self.acked_sequences),
                "out_of_order_sequences": out_of_order,
            },
            "acked_through_sequence": self.ack_cursor,
            "acked_through": self.ack_cursor,
            "ack_position": self.ack_cursor,
            "ack_cursor": self.ack_cursor,
            "received_delivery_count": len(self.deliveries),
            "next_downstream_pid": self.next_pid,
            "last_reconnect": self.last_resume,
        }

    def to_state(self) -> dict[str, Any]:
        return {
            "client_id": self.client_id,
            "generation": self.generation,
            "created_at": self.created_at,
            "last_connect_at": self.last_connect_at,
            "expires_seconds": self.expires_seconds,
            "expires_at": self.expires_at,
            "window": self.window,
            "clean": self.clean,
            "current_conn_id": self.current_conn_id,
            "subscriptions": sorted(self.subscriptions),
            "ingress": {str(pid): asdict(h) for pid, h in self.ingress.items()},
            "completed_ingress": {
                str(pid): asdict(h) for pid, h in self.completed_ingress.items()
            },
            "deliveries": {str(seq): asdict(d) for seq, d in self.deliveries.items()},
            "pending": list(self.pending),
            "pid_to_sequence": {str(pid): seq for pid, seq in self.pid_to_sequence.items()},
            "acked_sequences": sorted(self.acked_sequences),
            "ack_cursor": self.ack_cursor,
            "next_sequence": self.next_sequence,
            "next_pid": self.next_pid,
            "batches": self.batches,
            "batch_order": list(self.batch_order),
            "last_resume": self.last_resume,
        }

    @classmethod
    def from_state(cls, state: dict[str, Any]) -> "Session":
        session = cls(
            client_id=state["client_id"],
            generation=state["generation"],
            created_at=state["created_at"],
            expires_seconds=state["expires_seconds"],
            window=state["window"],
            clean=state.get("clean", False),
        )
        session.last_connect_at = state.get("last_connect_at", session.created_at)
        session.expires_at = state.get("expires_at")
        session.current_conn_id = state.get("current_conn_id")
        session.subscriptions = set(state.get("subscriptions", []))

        session.ingress = {
            int(pid): IngressHandshake(**data)
            for pid, data in state.get("ingress", {}).items()
        }
        session.completed_ingress = {
            int(pid): IngressHandshake(**data)
            for pid, data in state.get("completed_ingress", {}).items()
        }
        session.deliveries = {
            int(seq): Delivery(**data)
            for seq, data in state.get("deliveries", {}).items()
        }
        session.pending = list(state.get("pending", []))
        session.pid_to_sequence = {
            int(pid): seq
            for pid, seq in state.get("pid_to_sequence", {}).items()
        }
        session.acked_sequences = set(state.get("acked_sequences", []))
        session.ack_cursor = state.get("ack_cursor", 0)
        session.next_sequence = state.get("next_sequence", 1)
        session.next_pid = state.get("next_pid", 1)
        session.batches = dict(state.get("batches", {}))
        session.batch_order = list(state.get("batch_order", []))
        session.last_resume = state.get("last_resume")
        return session


class Broker:
    """消息级 QoS 2 代理。"""

    def __init__(self, store: Optional[StateStore] = None, *,
                 state_path: Optional[str] = None,
                 persistence_path: Optional[str] = None,
                 storage_path: Optional[str] = None,
                 path: Optional[str] = None,
                 outgoing_mode: str = "recorded",
                 **options: Any) -> None:
        state_path = state_path or persistence_path or storage_path or path
        if state_path is not None:
            from persistence import JsonFileStateStore

            store = JsonFileStateStore(state_path)
        elif store is None and options.get("persist"):
            # 没有显式路径时仍只使用内存快照；persist=True 主要是声明性参数。
            store = MemoryStateStore()
        self.store: StateStore = store if store is not None else MemoryStateStore()
        if outgoing_mode not in {"recorded", "generated"}:
            raise ValidationError("未知 outgoing_mode", outgoing_mode=outgoing_mode)
        self.outgoing_mode = outgoing_mode
        self.events: list[dict[str, Any]] = []
        self._load_state(self.store.load())

    # ------------------------------------------------------------------ state
    def _load_state(self, state: Optional[dict[str, Any]]) -> None:
        state = state or {}
        self.version = 1
        self.now = state.get("now", 0)
        self.publication_seq = state.get("publication_seq", 0)
        self.event_seq = state.get("event_seq", 0)
        self.generations: dict[str, int] = dict(state.get("generations", {}))
        self.connections = ConnectionRegistry.from_state(
            state.get("connections", {})
        )
        self.sessions: dict[str, Session] = {
            client: Session.from_state(data)
            for client, data in state.get("sessions", {}).items()
        }
        self.archives: dict[str, list[dict[str, Any]]] = {
            client: list(items)
            for client, items in state.get("archives", {}).items()
        }
        self.publications: dict[str, Publication] = {
            pid: Publication(**data)
            for pid, data in state.get("publications", {}).items()
        }
        self.fanout_ledger: set[tuple[str, str]] = {
            tuple(item) for item in state.get("fanout_ledger", [])
        }
        self.events = []
        self.last_expirations: list[dict[str, Any]] = []

    def snapshot(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "now": self.now,
            "publication_seq": self.publication_seq,
            "event_seq": self.event_seq,
            "generations": dict(self.generations),
            "connections": self.connections.to_state(),
            "sessions": {client: s.to_state() for client, s in self.sessions.items()},
            "archives": {client: list(items) for client, items in self.archives.items()},
            "publications": {pid: asdict(p) for pid, p in self.publications.items()},
            "fanout_ledger": [[pub, sid] for pub, sid in sorted(self.fanout_ledger)],
        }

    def save(self) -> None:
        self.store.save(self.snapshot())

    @property
    def fanout_queue(self) -> list[dict[str, str]]:
        """扇出幂等台账的只读列表视图。"""

        return [
            {"publication_id": publication_id, "session_id": session_id}
            for publication_id, session_id in sorted(self.fanout_ledger)
        ]

    def _save(self) -> None:
        self.save()

    def close(self) -> None:
        """优雅停止前持久化当前状态。"""

        self._save()

    def __enter__(self) -> "Broker":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def restart(self, at: Optional[int] = None) -> dict[str, Any]:
        """模拟代理进程重启：先持久化，再从 Store 重新装载。"""

        if at is not None:
            self.advance(at)
        self._save()
        loaded = self.store.load()
        if loaded is None:
            raise BrokerError("重启后没有可加载的状态")
        self._load_state(loaded)
        event = self._emit("restart")
        self._save()
        return {
            "restarted": True,
            "at": self.now,
            "event_seq": event["seq"],
            "active_sessions": sorted(self.sessions),
            "fanout_ledger_entries": len(self.fanout_ledger),
        }

    # ------------------------------------------------------------------ utils
    def _emit(self, event_type: str, **data: Any) -> dict[str, Any]:
        self.event_seq += 1
        event = {
            "seq": self.event_seq,
            "at": self.now,
            "type": event_type,
            **data,
        }
        self.events.append(event)
        return event

    def touch(self, at: Optional[int]) -> int:
        """只推进逻辑时钟；过期由 tick/connect/inspect 显式触发。"""

        if at is not None and at >= self.now:
            self.now = at
        return self.now

    def advance(self, at: Optional[int]) -> list[dict[str, Any]]:
        """推进时钟并立即执行过期检查，等价于一次逻辑 tick。"""

        self.touch(at)
        return self.expire_due()

    def expire_due(self, now: Optional[int] = None) -> list[dict[str, Any]]:
        if now is not None:
            self.now = now
        expired: list[dict[str, Any]] = []
        for client_id in list(self.sessions):
            session = self.sessions[client_id]
            # expires 是断开后的保留秒数。到 disconnect_at + expires 临界点即
            # 到期；expires=0 已在 disconnect 时立即归档。
            due = session.expires_seconds == 0 or (
                session.expires_at is not None and self.now >= session.expires_at
            )
            if session.current_conn_id is None and due:
                archive = self._archive_session(
                    session, reason="expired", at=self.now
                )
                expired.append(archive)
        self.last_expirations = expired
        if expired:
            self._save()
        return expired

    def tick(self, at: Optional[int] = None) -> dict[str, Any]:
        """推进逻辑时钟并触发会话过期。"""

        expired = self.advance(at)
        return {"tick": True, "at": self.now, "expired": expired}

    def _archive_session(self, session: Session, *, reason: str,
                         at: int) -> dict[str, Any]:
        # 关闭这一代所有仍标记 active 的连接，保留连接对象和代际用于识别迟到报文。
        for conn in self.connections.by_id.values():
            if (
                conn.client_id == session.client_id
                and conn.generation == session.generation
                and conn.active
            ):
                conn.close(at, reason)
        if self.connections.current_id_by_client.get(session.client_id):
            current_id = self.connections.current_id_by_client[session.client_id]
            current = self.connections.by_id.get(current_id)
            if current and current.generation == session.generation:
                self.connections.current_id_by_client.pop(session.client_id, None)

        inflight = [
            session.deliveries[seq].brief()
            for seq in session.pid_to_sequence.values()
            if seq in session.deliveries
        ]
        archive = {
            "session_id": session.session_id,
            "client": session.client_id,
            "generation": session.generation,
            "reason": reason,
            "archived_at": at,
            "subscriptions": sorted(session.subscriptions),
            "window": session.window,
            "ack_cursor": session.ack_cursor,
            "pending_count": len(session.pending),
            "inflight_count": len(session.pid_to_sequence),
            "pending": [
                session.deliveries[seq].brief()
                for seq in session.pending
                if seq in session.deliveries
            ],
            "inflight": inflight,
            "warning": (
                "这一代会话已清理；相同 client 的新会话是新的编号空间，"
                "旧 conn/pid 的迟到确认不得作用于新消息"
            ),
        }
        self.sessions.pop(session.client_id, None)
        self.archives.setdefault(session.client_id, []).append(archive)
        self._emit(
            "session_archived",
            client=session.client_id,
            session_id=session.session_id,
            reason=reason,
            inflight_count=len(inflight),
            pending_count=len(session.pending),
        )
        return archive

    def _active_context(self, conn_id: str) -> tuple[Any, Session]:
        connection = self.connections.require_active(conn_id)
        session = self.sessions.get(connection.client_id)
        if session is None or session.generation != connection.generation:
            current_generation = (
                self.generations.get(connection.client_id)
                if session is None
                else session.generation
            )
            raise StaleConnectionError(
                "连接所属会话代际已清理或过期",
                conn=conn_id,
                client=connection.client_id,
                connection_generation=connection.generation,
                current_generation=current_generation,
                close_reason=connection.close_reason,
            )
        if session.current_conn_id != conn_id:
            raise StaleConnectionError(
                "该连接已被同一客户端的新连接接管",
                conn=conn_id,
                client=connection.client_id,
                current_conn=session.current_conn_id,
            )
        return connection, session

    # --------------------------------------------------------------- connect
    def connect(self, client: Optional[str] = None, conn: Optional[str] = None,
                clean: Optional[bool] = None, expires: Optional[int] = None,
                window: Optional[int] = None, at: Optional[int] = None,
                record: Optional[dict] = None, **fields: Any) -> dict[str, Any]:
        data = dict(record or {})
        data.update(fields)
        client = client or data.get("client") or data.get("client_id")
        conn = conn or data.get("conn") or data.get("connection_id")
        if clean is None:
            clean = data.get("clean", data.get("clean_session", False))
        if expires is None:
            expires = data.get(
                "expires",
                data.get("session_expiry", data.get("session_expiry_interval", 3600)),
            )
        if window is None:
            window = data.get(
                "window",
                data.get("receive_maximum", data.get("receive_window", 1)),
            )
        clean = bool(clean)
        expires = require_int({"expires": expires}, "expires", minimum=0)
        window = require_int({"window": window}, "window", minimum=1)
        if not isinstance(client, str) or not client:
            raise ValidationError("client 必须是非空字符串")
        if not isinstance(conn, str) or not conn:
            raise ValidationError("conn 必须是非空字符串")
        self.touch(at if at is not None else self.now)
        # 即使演练记录省略 tick，重连时也必须按当前逻辑时间判断旧会话是否还在。
        self.expire_due()

        old_session = self.sessions.get(client)
        resumed = False
        resume_reason: str
        if clean:
            if old_session is not None:
                self._archive_session(old_session, reason="clean_start", at=self.now)
            generation = self.generations.get(client, 0) + 1
            session = Session(
                client_id=client,
                generation=generation,
                created_at=self.now,
                expires_seconds=expires,
                window=window,
                clean=True,
            )
            resume_reason = "clean_start_created_new_session"
        elif old_session is not None:
            resumed = True
            session = old_session
            generation = session.generation
            session.window = window
            session.expires_seconds = expires
            session.expires_at = None
            session.last_connect_at = self.now
            resume_reason = "existing_session_resumed"
            self.connections.takeover_or_close_current(
                client, self.now, reason="takeover"
            )
        else:
            generation = self.generations.get(client, 0) + 1
            session = Session(
                client_id=client,
                generation=generation,
                created_at=self.now,
                expires_seconds=expires,
                window=window,
                clean=False,
            )
            resume_reason = (
                "no_unexpired_session_created_new_generation"
                if client in self.archives
                else "new_client_session"
            )

        self.generations[client] = generation
        connection = self.connections.open(
            conn_id=conn,
            client_id=client,
            generation=generation,
            at=self.now,
            clean=clean,
            expires_seconds=expires,
            window=window,
        )
        self.connections.set_current(connection)
        session.current_conn_id = conn
        self.sessions[client] = session

        continued_senders = [
            {
                "pid": h.pid,
                "state": h.state,
                "publication_id": h.publication_id,
                "topic": h.topic,
            }
            for h in sorted(session.ingress.values(), key=lambda h: h.pid)
        ]
        continued_receivers = [
            session.deliveries[seq].detailed()
            for seq in sorted(session.pid_to_sequence.values())
        ]
        retransmitted: list[dict[str, Any]] = []
        for pid in sorted(session.pid_to_sequence):
            seq = session.pid_to_sequence[pid]
            delivery = session.deliveries[seq]
            delivery.attempts += 1
            delivery.last_conn = conn
            event = self._emit(
                "outgoing",
                client=client,
                conn=conn,
                session_id=session.session_id,
                pid=pid,
                sequence=delivery.sequence,
                message=delivery.message_ref,
                publication_id=delivery.publication_id,
                batch_id=delivery.batch_id,
                handshake_state=delivery.status,
                retransmit=True,
                dup=True,
            )
            retransmitted.append(event)

        pumped = self._pump(session, at=self.now, trigger="connect")
        report = {
            "client": client,
            "conn": conn,
            "accepted": True,
            "resumed": resumed,
            "session_id": session.session_id,
            "generation": generation,
            "reason": resume_reason,
            "continued_sender_handshakes": continued_senders,
            "continued_receiver_handshakes": continued_receivers,
            "retransmitted": [
                {"pid": e["pid"], "state": e["handshake_state"]}
                for e in retransmitted
            ],
            "newly_dispatched": [d.brief() for d in pumped],
            "subscriptions": sorted(session.subscriptions),
            "window": session.window,
            "at": self.now,
        }
        session.last_resume = {
            "at": self.now,
            "conn": conn,
            "resumed": resumed,
            "reason": resume_reason,
            "continued_sender_pids": [h["pid"] for h in continued_senders],
            "continued_receiver": [
                {"pid": d["pid"], "sequence": d["sequence"], "status": d["status"]}
                for d in continued_receivers
            ],
            "retransmitted_pids": [item["pid"] for item in report["retransmitted"]],
        }
        self._emit("connected", **{k: report[k] for k in (
            "client", "conn", "resumed", "session_id", "generation", "reason"
        )})
        self._save()
        return report

    def disconnect(self, conn: Optional[str] = None, at: Optional[int] = None,
                   **extra: Any) -> dict[str, Any]:
        conn = conn or extra.get("connection_id") or extra.get("conn_id")
        self.touch(at if at is not None else self.now)
        connection = self.connections.get(conn)
        was_active = connection.active
        connection.close(self.now, "disconnect")
        if self.connections.current_id_by_client.get(connection.client_id) == conn:
            self.connections.current_id_by_client.pop(connection.client_id, None)
        session = self.sessions.get(connection.client_id)
        archived: Optional[dict[str, Any]] = None
        if session and session.generation == connection.generation:
            session.current_conn_id = None
            session.expires_at = self.now + connection.expires_seconds
            if connection.expires_seconds == 0:
                archived = self._archive_session(
                    session, reason="expired_immediately", at=self.now
                )
        self._emit(
            "disconnected",
            conn=conn,
            client=connection.client_id,
            generation=connection.generation,
            active=was_active,
            expires_at=session.expires_at if session else None,
            archived=bool(archived),
        )
        self._save()
        return {
            "conn": conn,
            "client": connection.client_id,
            "closed": True,
            "already_closed": not was_active,
            "session_expires_at": session.expires_at if session else None,
            "archived": archived,
        }

    def subscribe(self, conn: Optional[str] = None, topic: Optional[str] = None,
                 at: Optional[int] = None, **extra: Any) -> dict[str, Any]:
        conn = conn or extra.get("connection_id") or extra.get("conn_id")
        if topic is None:
            topic = extra.get("topic_filter")
        self.touch(at if at is not None else self.now)
        _, session = self._active_context(conn)
        if not isinstance(topic, str) or not topic:
            raise ValidationError("topic 必须是非空字符串")
        is_new = topic not in session.subscriptions
        session.subscriptions.add(topic)
        event = self._emit(
            "subscribed", conn=conn, client=session.client_id,
            session_id=session.session_id, topic=topic, added=is_new
        )
        pumped = self._pump(session, at=self.now, trigger="subscribe")
        self._save()
        return {
            "conn": conn,
            "client": session.client_id,
            "session_id": session.session_id,
            "topic": topic,
            "new_subscription": is_new,
            "subscriptions": sorted(session.subscriptions),
            "dispatched": [d.brief() for d in pumped],
            "event_seq": event["seq"],
        }

    # --------------------------------------------------------------- publish
    def _match_sessions(self, topic: str) -> list[dict[str, Any]]:
        matches = []
        for client_id in sorted(self.sessions):
            session = self.sessions[client_id]
            if topic in session.subscriptions:
                matches.append(
                    {
                        "session_id": session.session_id,
                        "client": client_id,
                        "generation": session.generation,
                        "current_conn": session.current_conn_id,
                        "online": session.current_conn_id is not None,
                    }
                )
        return matches

    def publish(self, conn: Optional[str] = None, pid: Optional[int] = None,
                topic: Optional[str] = None, payload: Any = None,
                at: Optional[int] = None, *, dup: bool = False,
                qos: int = 2, retain: bool = False,
                message: Any = None, **extra: Any) -> dict[str, Any]:
        conn = conn or extra.get("connection_id") or extra.get("conn_id")
        pid = pid if pid is not None else extra.get("packet_id")
        if topic is None:
            topic = extra.get("topic_name")
        if payload is None and "message" in extra:
            payload = extra["message"]
        self.touch(at if at is not None else self.now)
        connection, session = self._active_context(conn)
        pid = require_int({"pid": pid}, "pid", minimum=1, maximum=65535)
        if not isinstance(topic, str) or not topic:
            raise ValidationError("topic 必须是非空字符串")
        fingerprint = publish_fingerprint(topic, payload, qos=qos, retain=retain)
        message_ref = message if message is not None else payload

        existing = session.ingress.get(pid)
        if existing is not None:
            if existing.fingerprint != fingerprint:
                raise ConflictError(
                    "同一在途发送编号收到不同字节的 PUBLISH",
                    client=session.client_id,
                    session_id=session.session_id,
                    pid=pid,
                    existing_fingerprint=existing.fingerprint[:12],
                    received_fingerprint=fingerprint[:12],
                    existing_topic=existing.topic,
                    received_topic=topic,
                )
            existing.publish_count += 1
            existing.duplicate_connections.append(conn)
            event = self._emit(
                "pubrec",
                conn=conn,
                client=session.client_id,
                pid=pid,
                publication_id=existing.publication_id,
                duplicate=True,
            )
            self._save()
            return {
                "reply": "PUBREC",
                "conn": conn,
                "client": session.client_id,
                "session_id": session.session_id,
                "pid": pid,
                "duplicate": True,
                "state": existing.state,
                "publication_id": existing.publication_id,
                "event_seq": event["seq"],
            }

        completed = session.completed_ingress.get(pid)
        if completed is not None and dup:
            if completed.fingerprint != fingerprint:
                raise ConflictError(
                    "已完成编号的 DUP 重发内容与原发布不同",
                    client=session.client_id,
                    pid=pid,
                    existing_fingerprint=completed.fingerprint[:12],
                    received_fingerprint=fingerprint[:12],
                )
            completed.publish_count += 1
            event = self._emit(
                "pubcomp",
                conn=conn,
                client=session.client_id,
                pid=pid,
                publication_id=completed.publication_id,
                duplicate=True,
            )
            self._save()
            return {
                "reply": "PUBCOMP",
                "conn": conn,
                "pid": pid,
                "duplicate": True,
                "state": "complete",
                "publication_id": completed.publication_id,
            }

        self.publication_seq += 1
        publication_id = extra.get("publication_id") or f"pub-{self.publication_seq}"
        matched = self._match_sessions(topic)
        publication = Publication(
            publication_id=publication_id,
            source_client=session.client_id,
            source_conn=conn,
            source_pid=pid,
            topic=topic,
            payload=payload,
            message_ref=message_ref,
            fingerprint=fingerprint,
            created_at=self.now,
            matched=matched,
        )
        self.publications[publication_id] = publication
        handshake = IngressHandshake(
            pid=pid,
            session_id=session.session_id,
            client_id=session.client_id,
            connection_id=conn,
            topic=topic,
            payload=payload,
            fingerprint=fingerprint,
            publication_id=publication_id,
            state="await_release",
            created_at=self.now,
            pubrec_at=self.now,
        )
        session.ingress[pid] = handshake
        event = self._emit(
            "pubrec",
            conn=conn,
            client=session.client_id,
            session_id=session.session_id,
            pid=pid,
            publication_id=publication_id,
            matched_session_ids=[m["session_id"] for m in matched],
            duplicate=False,
        )
        self._save()
        return {
            "reply": "PUBREC",
            "conn": conn,
            "client": session.client_id,
            "session_id": session.session_id,
            "pid": pid,
            "duplicate": False,
            "state": "await_release",
            "publication_id": publication_id,
            "matched_sessions": matched,
            "event_seq": event["seq"],
        }

    # ---------------------------------------------------------------- release
    def release(self, conn: Optional[str] = None, pid: Optional[int] = None,
                at: Optional[int] = None, **extra: Any) -> dict[str, Any]:
        conn = conn or extra.get("connection_id") or extra.get("conn_id")
        pid = pid if pid is not None else extra.get("packet_id")
        self.touch(at if at is not None else self.now)
        connection, session = self._active_context(conn)
        pid = require_int({"pid": pid}, "pid", minimum=1, maximum=65535)

        handshake = session.ingress.get(pid)
        if handshake is not None:
            if handshake.state != "await_release":
                raise ProtocolOrderError(
                    "当前发送握手状态不允许 release",
                    pid=pid,
                    state=handshake.state,
                )
            handshake.release_count += 1
            handshake.release_connections.append(conn)
            handshake.released_at = self.now
            self._fanout(handshake.publication_id)
            handshake.state = "complete"
            handshake.pubcomp_at = self.now
            session.ingress.pop(pid, None)
            session.completed_ingress[pid] = handshake
            event = self._emit(
                "pubcomp",
                conn=conn,
                client=session.client_id,
                pid=pid,
                publication_id=handshake.publication_id,
                duplicate=False,
            )
            self._save()
            return {
                "reply": "PUBCOMP",
                "conn": conn,
                "client": session.client_id,
                "pid": pid,
                "duplicate": False,
                "publication_id": handshake.publication_id,
                "event_seq": event["seq"],
            }

        completed = session.completed_ingress.get(pid)
        if completed is not None:
            completed.release_count += 1
            completed.release_connections.append(conn)
            event = self._emit(
                "pubcomp",
                conn=conn,
                client=session.client_id,
                pid=pid,
                publication_id=completed.publication_id,
                duplicate=True,
            )
            self._save()
            return {
                "reply": "PUBCOMP",
                "conn": conn,
                "client": session.client_id,
                "pid": pid,
                "duplicate": True,
                "publication_id": completed.publication_id,
                "event_seq": event["seq"],
            }

        raise UnknownPacketError(
            "当前会话没有可释放的在途或刚完成发送编号",
            conn=conn,
            client=session.client_id,
            pid=pid,
        )

    def _fanout(self, publication_id: str) -> list[Delivery]:
        publication = self.publications[publication_id]
        if publication.fanout_completed:
            return []
        created: list[tuple[Session, Delivery]] = []
        for match in publication.matched:
            session_id = match["session_id"]
            if (publication_id, session_id) in self.fanout_ledger:
                continue
            client_id = match["client"]
            session = self.sessions.get(client_id)
            if session is None or session.session_id != session_id:
                publication.skipped_session_ids.append(session_id)
                continue
            # 唯一台账：代理重启或重复 PUBREL 都不可能再次写该会话队列。
            self.fanout_ledger.add((publication_id, session_id))
            sequence = session.next_sequence
            session.next_sequence += 1
            delivery = Delivery(
                sequence=sequence,
                item_id=f"{publication_id}->{session_id}",
                publication_id=publication_id,
                message_ref=publication.message_ref,
                topic=publication.topic,
                payload=publication.payload,
                enqueued_at=self.now,
            )
            session.deliveries[sequence] = delivery
            session.pending.append(sequence)
            created.append((session, delivery))
            self._emit(
                "fanout_queued",
                client=client_id,
                session_id=session_id,
                sequence=sequence,
                publication_id=publication_id,
                message=publication.message_ref,
            )

        publication.released = True
        publication.released_at = self.now
        publication.fanout_completed = True
        for session, _delivery in created:
            self._pump(session, at=self.now, trigger="release")
        return [delivery for _, delivery in created]

    # -------------------------------------------------------------- downstream
    def _allocate_pid(self, session: Session) -> int:
        for _ in range(65535):
            pid = session.next_pid
            session.next_pid = pid % 65535 + 1
            if pid not in session.pid_to_sequence:
                return pid
        raise WindowFullError(
            "下游编号空间全部被在途握手占用",
            session_id=session.session_id,
        )

    def _new_batch(self, session: Session, at: int, trigger: str) -> dict[str, Any]:
        batch_id = f"{session.session_id}-batch-{len(session.batch_order) + 1}"
        batch = {
            "batch_id": batch_id,
            "created_at": at,
            "trigger": trigger,
            "pids": [],
            "sequences": [],
        }
        session.batches[batch_id] = batch
        session.batch_order.append(batch_id)
        return batch

    def _pump(self, session: Session, *, at: int,
               trigger: str) -> list[Delivery]:
        if self.outgoing_mode != "generated":
            return []
        if session.current_conn_id is None:
            return []
        sent: list[Delivery] = []
        batch: Optional[dict[str, Any]] = None
        while session.pending and session.inflight_count < session.window:
            sequence = session.pending.pop(0)
            delivery = session.deliveries[sequence]
            pid = self._allocate_pid(session)
            if batch is None:
                batch = self._new_batch(session, at, trigger)
            delivery.pid = pid
            delivery.batch_id = batch["batch_id"]
            delivery.status = "await_pubrec"
            delivery.attempts += 1
            delivery.original_conn = session.current_conn_id
            delivery.last_conn = session.current_conn_id
            delivery.sent_at = at
            session.pid_to_sequence[pid] = sequence
            batch["pids"].append(pid)
            batch["sequences"].append(sequence)
            self._emit(
                "outgoing",
                client=session.client_id,
                conn=session.current_conn_id,
                session_id=session.session_id,
                pid=pid,
                sequence=sequence,
                message=delivery.message_ref,
                publication_id=delivery.publication_id,
                batch_id=delivery.batch_id,
                dup=False,
            )
            sent.append(delivery)
        return sent

    def outgoing(self, conn: Optional[str] = None, pid: Optional[int] = None,
                 message: Any = None, at: Optional[int] = None,
                 publication_id: Optional[str] = None,
                 **extra: Any) -> dict[str, Any]:
        """登记仿真侧观察到的代理出站 PUBLISH。

        演练 JSONL 中的 outgoing 行带有脚本指定的下游 pid；在 recorded 模式下，
        它负责把一条扇出待发消息变成真实在途握手。实时 SimulationClient 也可以
        使用 generated 模式，由代理分配 pid 并产生 outgoing 事件。
        """

        conn = conn or extra.get("connection_id") or extra.get("conn_id")
        pid = pid if pid is not None else extra.get("packet_id")
        if message is None:
            message = extra.get("message_ref")
        self.touch(at if at is not None else self.now)
        connection, session = self._active_context(conn)
        pid = require_int({"pid": pid}, "pid", minimum=1, maximum=65535)

        existing_sequence = session.pid_to_sequence.get(pid)
        if existing_sequence is not None:
            delivery = session.deliveries[existing_sequence]
            if publication_id and delivery.publication_id != publication_id:
                raise ConflictError(
                    "outgoing 编号已属于另一条发布",
                    pid=pid,
                    existing=delivery.publication_id,
                    received=publication_id,
                )
            if message is not None and delivery.message_ref != message:
                raise ConflictError(
                    "outgoing 编号已在途，但 message 引用不同",
                    pid=pid,
                    existing_message=delivery.message_ref,
                    received_message=message,
                )
            return {
                "accepted": True,
                "duplicate": True,
                "conn": conn,
                "pid": pid,
                "session_id": session.session_id,
                "delivery": delivery.detailed(),
            }

        # 完成后保留的同 pid 记录只能用于幂等观察，不能阻止新编号空间分配。
        for delivery in session.deliveries.values():
            if delivery.pid == pid and delivery.status == "complete":
                if message is None or delivery.message_ref == message:
                    return {
                        "accepted": True,
                        "duplicate": True,
                        "already_complete": True,
                        "conn": conn,
                        "pid": pid,
                        "delivery": delivery.detailed(),
                    }

        # generated 模式下代理可能已分配顺序 pid；演练 outgoing 行携带脚本中的
        # 权威 pid。若它指向同一条在途消息，就把该握手改挂到脚本 pid，保证后续
        # out_rec/out_comp 能按演练编号继续。recorded 模式通常在下面直接新建。
        matching_inflight: list[tuple[int, Delivery]] = []
        for active_pid, sequence in list(session.pid_to_sequence.items()):
            delivery = session.deliveries[sequence]
            if publication_id is not None:
                matches = delivery.publication_id == publication_id
            elif message is not None:
                matches = delivery.message_ref == message or delivery.payload == message
            else:
                matches = False
            if matches:
                matching_inflight.append((active_pid, delivery))
        if len(matching_inflight) == 1:
            old_pid, delivery = matching_inflight[0]
            if old_pid != pid:
                session.pid_to_sequence.pop(old_pid, None)
                session.pid_to_sequence[pid] = delivery.sequence
                delivery.pid = pid
                if delivery.batch_id and delivery.batch_id in session.batches:
                    batch_pids = session.batches[delivery.batch_id]["pids"]
                    if old_pid in batch_pids:
                        index = batch_pids.index(old_pid)
                        batch_pids[index] = pid
                self._emit(
                    "outgoing_pid_adopted",
                    conn=conn,
                    session_id=session.session_id,
                    old_pid=old_pid,
                    pid=pid,
                    publication_id=delivery.publication_id,
                )
                self._save()
                return {
                    "accepted": True,
                    "duplicate": False,
                    "realigned_pid": True,
                    "conn": conn,
                    "pid": pid,
                    "old_pid": old_pid,
                    "session_id": session.session_id,
                    "delivery": delivery.detailed(),
                }

        if session.window_full:
            raise WindowFullError(
                "订阅窗口已满，不能再把新的 outgoing 编号计为在途握手",
                conn=conn,
                session_id=session.session_id,
                window=session.window,
                inflight=session.inflight_count,
                attempted_pid=pid,
            )

        candidates: list[Delivery] = []
        for sequence in session.pending:
            delivery = session.deliveries[sequence]
            if publication_id is not None:
                if delivery.publication_id == publication_id:
                    candidates.append(delivery)
            elif message is not None:
                if delivery.message_ref == message or delivery.payload == message:
                    candidates.append(delivery)
            elif len(session.pending) == 1:
                candidates.append(delivery)
                break
        if not candidates:
            raise UnknownPacketError(
                "没有与 outgoing 行匹配的待发扇出消息",
                conn=conn,
                pid=pid,
                message=message,
                publication_id=publication_id,
                pending=[session.deliveries[s].brief() for s in session.pending],
            )
        delivery = candidates[0]
        if pid in session.pid_to_sequence:
            raise ConflictError("下游 pid 已在途", pid=pid)

        session.pending.remove(delivery.sequence)
        batch = self._new_batch(session, self.now, trigger="outgoing_record")
        delivery.pid = pid
        delivery.batch_id = batch["batch_id"]
        delivery.status = "await_pubrec"
        delivery.attempts += 1
        delivery.original_conn = conn
        delivery.last_conn = conn
        delivery.sent_at = self.now
        session.pid_to_sequence[pid] = delivery.sequence
        batch["pids"].append(pid)
        batch["sequences"].append(delivery.sequence)
        event = self._emit(
            "outgoing",
            conn=conn,
            client=session.client_id,
            session_id=session.session_id,
            pid=pid,
            sequence=delivery.sequence,
            message=delivery.message_ref,
            publication_id=delivery.publication_id,
            batch_id=delivery.batch_id,
            recorded=True,
        )
        self._save()
        return {
            "accepted": True,
            "duplicate": False,
            "conn": conn,
            "pid": pid,
            "session_id": session.session_id,
            "delivery": delivery.detailed(),
            "event_seq": event["seq"],
        }

    def out_rec(self, conn: Optional[str] = None, pid: Optional[int] = None,
                at: Optional[int] = None, **extra: Any) -> dict[str, Any]:
        conn = conn or extra.get("connection_id") or extra.get("conn_id")
        pid = pid if pid is not None else extra.get("packet_id")
        self.touch(at if at is not None else self.now)
        _, session = self._active_context(conn)
        pid = require_int({"pid": pid}, "pid", minimum=1, maximum=65535)
        sequence = session.pid_to_sequence.get(pid)
        if sequence is None:
            raise UnknownPacketError(
                "当前订阅会话没有等待 PUBREC 的下游编号",
                conn=conn,
                session_id=session.session_id,
                pid=pid,
            )
        delivery = session.deliveries[sequence]
        duplicate = delivery.status == "await_pubcomp"
        if delivery.status == "await_pubrec":
            delivery.status = "await_pubcomp"
            delivery.pubrec_at = self.now
            delivery.pubrel_at = self.now
        elif delivery.status != "await_pubcomp":
            raise ProtocolOrderError(
                "当前下游握手状态不能处理 out_rec",
                pid=pid,
                status=delivery.status,
            )
        event = self._emit(
            "out_release",
            conn=conn,
            client=session.client_id,
            session_id=session.session_id,
            pid=pid,
            sequence=sequence,
            publication_id=delivery.publication_id,
            duplicate=duplicate,
        )
        self._save()
        return {
            "reply": "PUBREL",
            "conn": conn,
            "pid": pid,
            "session_id": session.session_id,
            "duplicate": duplicate,
            "state": delivery.status,
            "event_seq": event["seq"],
        }

    # 语义别名：仿真中“收到下游 PUBREC”。
    receive_pubrec = out_rec

    def out_comp(self, conn: Optional[str] = None, pid: Optional[int] = None,
                 at: Optional[int] = None, **extra: Any) -> dict[str, Any]:
        conn = conn or extra.get("connection_id") or extra.get("conn_id")
        pid = pid if pid is not None else extra.get("packet_id")
        self.touch(at if at is not None else self.now)
        _, session = self._active_context(conn)
        pid = require_int({"pid": pid}, "pid", minimum=1, maximum=65535)
        sequence = session.pid_to_sequence.get(pid)
        if sequence is None:
            for delivery in sorted(session.deliveries.values(), reverse=True):
                if delivery.pid == pid and delivery.status == "complete":
                    return {
                        "accepted": True,
                        "duplicate": True,
                        "conn": conn,
                        "pid": pid,
                        "session_id": session.session_id,
                        "sequence": delivery.sequence,
                    }
            raise UnknownPacketError(
                "当前订阅会话没有可完成的下游编号",
                conn=conn,
                session_id=session.session_id,
                pid=pid,
            )
        delivery = session.deliveries[sequence]
        if delivery.status == "await_pubrec":
            raise ProtocolOrderError(
                "收到 PUBCOMP 前必须先收到 out_rec 并由代理发出 PUBREL",
                conn=conn,
                pid=pid,
                status=delivery.status,
            )
        if delivery.status != "await_pubcomp":
            raise ProtocolOrderError(
                "当前状态不能完成下游握手", pid=pid, status=delivery.status
            )
        delivery.status = "complete"
        delivery.completed_at = self.now
        session.pid_to_sequence.pop(pid, None)
        session.acked_sequences.add(sequence)
        session.advance_ack_cursor()
        self._emit(
            "delivery_complete",
            conn=conn,
            client=session.client_id,
            session_id=session.session_id,
            pid=pid,
            sequence=sequence,
            publication_id=delivery.publication_id,
            acked_through=session.ack_cursor,
        )
        pumped = self._pump(session, at=self.now, trigger="out_comp")
        self._save()
        return {
            "accepted": True,
            "duplicate": False,
            "conn": conn,
            "pid": pid,
            "session_id": session.session_id,
            "sequence": sequence,
            "acked_through": session.ack_cursor,
            "dispatched": [d.brief() for d in pumped],
        }

    receive_pubcomp = out_comp

    # ------------------------------------------------------------- diagnostics
    def device_view(self, client: str) -> dict[str, Any]:
        session = self.sessions.get(client)
        connection = self.connections.current(client)
        if session is None:
            return {
                "client": client,
                "found": False,
                "connected": False,
                "current_conn": connection.conn_id if connection else None,
                "waiting_send_handshakes": [],
                "pending_sender_handshakes": [],
                "unfinished_sender_handshakes": [],
                "archives": self.archives.get(client, []),
            }
        view = session.view()
        waiting = view["sender_handshakes_waiting"]
        return {
            "client": client,
            "found": True,
            "connected": session.current_conn_id is not None,
            "current_conn": session.current_conn_id,
            "session_id": session.session_id,
            "generation": session.generation,
            "waiting_send_handshakes": waiting,
            "pending_sender_handshakes": waiting,
            "unfinished_sender_handshakes": waiting,
            "recent_completed_senders": view["recent_completed_senders"],
            "last_reconnect": session.last_resume,
            "reconnect": session.last_resume,
        }

    def get_session(self, client_id: str) -> Optional["Session"]:
        return self.sessions.get(client_id)

    def require_session(self, client_id: str) -> "Session":
        session = self.sessions.get(client_id)
        if session is None:
            raise SessionNotFoundError("没有当前会话", client=client_id)
        return session

    def window_diagnostics(self) -> list[dict[str, Any]]:
        rows = []
        for client in sorted(self.sessions):
            session = self.sessions[client]
            rows.append(
                {
                    "client": client,
                    "session_id": session.session_id,
                    "online": session.current_conn_id is not None,
                    "current_conn": session.current_conn_id,
                    "limit": session.window,
                    "inflight": session.inflight_count,
                    "free": max(0, session.window - session.inflight_count),
                    "full": session.window_full,
                    "window_full": session.window_full,
                    "is_full": session.window_full,
                    "backlog": len(session.pending),
                    "blocked_waiting": bool(session.pending and session.window_full),
                    "inflight_pids": sorted(session.pid_to_sequence),
                }
            )
        return rows

    def ops_diagnostics(self) -> dict[str, Any]:
        windows = self.window_diagnostics()
        return {
            "now": self.now,
            "active_session_count": len(self.sessions),
            "sessions": [self.sessions[c].view() for c in sorted(self.sessions)],
            "windows": windows,
            "full_windows": [row for row in windows if row["full"]],
            "blocked_windows": [row for row in windows if row["blocked_waiting"]],
            "connections": {
                cid: conn.to_dict() for cid, conn in sorted(self.connections.by_id.items())
            },
            "archives": {c: items for c, items in sorted(self.archives.items())},
            "publications": [
                self.publications[pid].trace_view()
                for pid in sorted(self.publications)
            ],
            "fanout_ledger_entries": len(self.fanout_ledger),
            "fanout_ledger": [
                {"publication_id": p, "session_id": s}
                for p, s in sorted(self.fanout_ledger)
            ],
        }

    diagnostics = ops_diagnostics
    operator_diagnostics = ops_diagnostics

    def publication_trace(self, reference: str | int | None = None, *,
                          source_client: Optional[str] = None,
                          source_pid: Optional[int] = None,
                          message: Any = None) -> list[dict[str, Any]]:
        result = []
        for publication in self.publications.values():
            if reference is not None and publication.publication_id != reference:
                continue
            if source_client is not None and publication.source_client != source_client:
                continue
            if source_pid is not None and publication.source_pid != source_pid:
                continue
            if message is not None and publication.message_ref != message:
                continue
            result.append(publication.trace_view())
        return result

    def inspect(self, client: Optional[str] = None, at: Optional[int] = None,
                **extra: Any) -> dict[str, Any]:
        self.touch(at)
        self.expire_due()
        if client is None:
            client = extra.get("client_id")
        if not client:
            return self.ops_diagnostics()
        if client not in self.sessions and client not in self.archives:
            return {
                "inspect": client,
                "at": self.now,
                "found": False,
                "device": self.device_view(client),
                "operations": {"window": None, "session": None, "expired_generations": []},
            }
        return {
            "inspect": client,
            "found": True,
            "at": self.now,
            "reconnect": self.device_view(client).get("last_reconnect"),
            "device": self.device_view(client),
            "operations": {
                "window": next(
                    (row for row in self.window_diagnostics() if row["client"] == client),
                    None,
                ),
                "session": self.sessions[client].view() if client in self.sessions else None,
                "expired_generations": self.archives.get(client, []),
            },
            "publication_traces_for_client": [
                p.trace_view()
                for p in self.publications.values()
                if p.source_client == client
                or any(match["client"] == client for match in p.matched)
            ],
        }

    # ---------------------------------------------------------- scenario API
    def _coerce_dispatch_row(self, row: Any, args: tuple[Any, ...],
                             kwargs: dict[str, Any]) -> Any:
        if isinstance(row, (str, bytes)):
            text = row.decode("utf-8") if isinstance(row, bytes) else row
            if text.lstrip().startswith("{"):
                try:
                    row = json.loads(text)
                except json.JSONDecodeError as error:
                    raise ValidationError("JSON 消息无法解析") from error
                if not isinstance(row, dict):
                    raise ValidationError("JSON 消息必须是对象")
        if isinstance(row, str):
            kind = row
            if args and isinstance(args[0], dict):
                record = dict(args[0])
                at = args[1] if len(args) > 1 else kwargs.pop("at", self.now)
            else:
                at = kwargs.pop("at", self.now)
                explicit_record = kwargs.pop("record", None)
                record = dict(explicit_record) if explicit_record is not None else dict(kwargs)
            return {"at": at, "kind": kind, "record": record}
        if row is None and args:
            return args[0]
        if row is None and kwargs:
            at = kwargs.pop("at", self.now)
            kind = kwargs.pop("kind", None)
            if kind is None:
                raise ValidationError("缺少 kind")
            record = kwargs.pop("record", None) or kwargs
            return {"at": at, "kind": kind, "record": record}
        return row

    def dispatch(self, row: Any = None, *args: Any, **kwargs: Any) -> dict[str, Any]:
        """按 JSONL 信封、``(kind, record)`` 或关键字参数执行；BrokerError 抛出。"""

        row = self._coerce_dispatch_row(row, args, kwargs)
        message = row if hasattr(row, "kind") else None
        if message is None:
            from messages import Message

            message = Message.from_row(row)  # type: ignore[arg-type]
        # 普通消息只推进时钟；JSONL 中的 tick 才显式推进过期，和输入契约一致。
        self.touch(message.at)
        record = dict(message.record)
        kind = message.kind

        if kind == "connect":
            return self.connect(at=message.at, **record)
        if kind == "disconnect":
            return self.disconnect(at=message.at, **record)
        if kind == "subscribe":
            return self.subscribe(at=message.at, **record)
        if kind == "publish":
            return self.publish(at=message.at, **record)
        if kind == "release":
            return self.release(at=message.at, **record)
        if kind == "outgoing":
            return self.outgoing(at=message.at, **record)
        if kind == "out_rec":
            return self.out_rec(at=message.at, **record)
        if kind == "out_comp":
            return self.out_comp(at=message.at, **record)
        if kind == "tick":
            return self.tick(at=message.at)
        if kind == "restart":
            return self.restart(at=message.at)
        if kind == "inspect":
            return self.inspect(at=message.at, **record)
        raise ValidationError("未支持的消息名称", kind=kind)

    def process(self, row: Any = None, *args: Any, **kwargs: Any) -> dict[str, Any]:
        """执行消息并把预期冲突转成可序列化报告，供仿真器连续运行。"""

        original_row = row
        try:
            result = self.dispatch(row, *args, **kwargs)
            return {"ok": True, "result": result}
        except BrokerError as error:
            envelope: dict[str, Any] = {"ok": False, "error": error.to_dict()}
            candidate = self._safe_row_for_report(original_row, args, kwargs)
            if isinstance(candidate, dict):
                envelope["at"] = candidate.get("at")
                envelope["kind"] = candidate.get("kind")
            elif isinstance(original_row, str):
                envelope["kind"] = original_row
            return envelope

    def _safe_row_for_report(self, row: Any, args: tuple[Any, ...],
                             kwargs: dict[str, Any]) -> Optional[dict[str, Any]]:
        if isinstance(row, dict):
            return row
        if args and isinstance(args[0], dict):
            return args[0]
        if "kind" in kwargs:
            return kwargs
        return None

    # 常见入口别名：handle 永不因可报告的协议冲突而打断仿真；若需要异常，
    # 直接调用对应领域方法或 dispatch/handle_message。
    handle = process
    handle_event = process

    def handle_message(self, row: Any = None, *args: Any, **kwargs: Any) -> dict[str, Any]:
        """处理一条信封消息并直接返回领域结果；协议错误抛出 BrokerError。"""

        return self.dispatch(row, *args, **kwargs)

    submit = process

    def handle_record(self, kind: str, record: Optional[dict[str, Any]] = None,
                      at: int = 0) -> dict[str, Any]:
        """按 ``kind`` / ``record`` / ``at`` 三参数形式提交并返回处理报告。"""

        return self.process({"at": at, "kind": kind, "record": record or {}})

    def dispatch_record(self, kind: str, record: Optional[dict[str, Any]] = None,
                         at: int = 0) -> dict[str, Any]:
        """同 :meth:`handle_record`，但协议错误直接抛出。"""

        return self.dispatch({"at": at, "kind": kind, "record": record or {}})

    # 协议术语别名。
    pubrel = release
    handle_release = release
    send_pubrec = out_rec
    receive_pub_rec = out_rec
    pubrec = out_rec
    send_pubcomp = out_comp
    receive_pub_comp = out_comp
    pubcomp = out_comp
    handle_publish = publish
    handle_connect = connect
    handle_subscribe = subscribe
    handle_disconnect = disconnect


MQTTBroker = Broker
MessageBroker = Broker
QoS2Broker = Broker
LocalMQTTBroker = Broker
