"""仿真客户端与 JSONL 演练入口。

这个模块同时提供两种证明方式：

* :class:`SimulationClient` 用项目内的连接对象和消息方法执行真实的内存仿真；
* :class:`ScriptRunner` 读取 ``examples/*.jsonl``，把 outgoing/out_rec/out_comp
  作为仿真侧观察或回执连续提交给 :class:`broker.Broker`。

命令行::

    python3 simulation_client.py examples
    python3 simulation_client.py examples/resume-before-pubrel.jsonl --json
    python3 simulation_client.py --live-demo
"""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

from broker import Broker
from connection import Connection
from errors import BrokerError
from messages import Message
from scenario_reader import iter_messages

ROOT = Path(__file__).resolve().parent
DEFAULT_TYPES = ROOT / "examples" / "message_types.json"


@dataclass
class ClientSenderState:
    """设备侧看到的一条发送握手。"""

    pid: int
    publication_id: Optional[str] = None
    published_at: Optional[int] = None
    pubrec_received: bool = False
    release_sent: bool = False
    pubcomp_received: bool = False
    state: str = "await_pubrec"
    duplicates: int = 0

    def view(self) -> dict[str, Any]:
        waiting: Optional[str]
        if self.pubcomp_received:
            self.state = "complete"
            waiting = None
        elif self.release_sent:
            self.state = "await_pubcomp"
            waiting = "PUBCOMP"
        elif self.pubrec_received:
            self.state = "await_release"
            waiting = "业务释放时机 / PUBREL"
        else:
            self.state = "await_pubrec"
            waiting = "PUBREC"
        return {
            "pid": self.pid,
            "state": self.state,
            "waiting_for": waiting,
            "publication_id": self.publication_id,
            "duplicates": self.duplicates,
        }


class SimulationClient:
    """绑定到一个 :class:`Broker` 的内存仿真客户端。

    它不是线程式网络客户端；所有调用按演练顺序同步提交。它额外保存设备自己的
    发送握手状态，因此“设备还在哪里等发送握手”不必查运维全局视图。
    """

    _conn_counter = 0

    def __init__(self, *args: Any, broker: Optional[Broker] = None,
                 client_id: Optional[str] = None,
                 conn_id: Optional[str] = None,
                 window: int = 1, expires: int = 3600, clean: bool = True,
                 at: int = 0, **options: Any) -> None:
        # 同时兼容 SimulationClient(broker, client, conn) 和
        # SimulationClient(client, conn, broker=broker) 两种常见参数顺序。
        string_args: list[str] = []
        for value in args:
            if isinstance(value, Broker):
                broker = value
            elif isinstance(value, str):
                string_args.append(value)
        if client_id is None and string_args:
            client_id = string_args[0]
        if conn_id is None and len(string_args) > 1:
            conn_id = string_args[1]
        conn_id = conn_id or options.get("connection_id")
        if broker is None:
            broker = Broker(outgoing_mode=options.get("outgoing_mode", "generated"))
        self.broker = broker
        self.client_id = client_id
        self.window = window
        self.expires = expires
        self.clean = clean
        self.connected = False
        self.connection: Optional[Connection] = None
        self.sender_states: dict[int, ClientSenderState] = {}
        self.completed_senders: dict[int, ClientSenderState] = {}
        self.received: list[dict[str, Any]] = []
        self._last_event_seq = 0
        self.connect_report: Optional[dict[str, Any]] = None
        if not client_id:
            # 无 client 身份时作为仿真运行器使用，不预先建立物理连接。
            self.conn_id = conn_id
            return
        if conn_id is None:
            SimulationClient._conn_counter += 1
            conn_id = f"{client_id}-sim-{SimulationClient._conn_counter}"
        self.conn_id = conn_id
        self.connect(at=at, clean=clean)
        self.connection = self.broker.connections.get(self.conn_id)

    def run_file(self, path: str | Path, *,
                 supported: Optional[set[str]] = None) -> ScriptRun:
        """让同一个仿真入口运行一个 JSONL 脚本。"""

        return ScriptRunner(self.broker).run_file(path, supported)

    def run_scenario(self, path: str | Path, *,
                     supported: Optional[set[str]] = None) -> ScriptRun:
        return self.run_file(path, supported=supported)

    run = run_scenario

    def connect(self, at: int = 0, clean: Optional[bool] = None,
                conn_id: Optional[str] = None) -> dict[str, Any]:
        if conn_id is not None:
            self.conn_id = conn_id
        report = self.broker.connect(
            client=self.client_id,
            conn=self.conn_id,
            clean=self.clean if clean is None else clean,
            expires=self.expires,
            window=self.window,
            at=at,
        )
        self.connected = True
        self.connect_report = report
        return report

    def reconnect(self, conn_id: str, at: int, *, clean: bool = False,
                  expires: Optional[int] = None,
                  window: Optional[int] = None) -> dict[str, Any]:
        self.conn_id = conn_id
        self.clean = clean
        if expires is not None:
            self.expires = expires
        if window is not None:
            self.window = window
        report = self.broker.connect(
            client=self.client_id,
            conn=conn_id,
            clean=clean,
            expires=self.expires,
            window=self.window,
            at=at,
        )
        self.connected = True
        self.connect_report = report
        self.connection = self.broker.connections.get(conn_id)
        return report

    def disconnect(self, at: int) -> dict[str, Any]:
        report = self.broker.disconnect(conn=self.conn_id, at=at)
        self.connected = False
        return report

    def subscribe(self, topic: str, at: int) -> dict[str, Any]:
        return self.broker.subscribe(conn=self.conn_id, topic=topic, at=at)

    def publish(self, pid: int, topic: str, payload: Any, at: int,
                *, dup: bool = False, **extra: Any) -> dict[str, Any]:
        result = self.broker.publish(
            conn=self.conn_id, pid=pid, topic=topic, payload=payload,
            at=at, dup=dup, **extra
        )
        state = self.sender_states.get(pid)
        if state is None:
            state = ClientSenderState(pid=pid, published_at=at)
            self.sender_states[pid] = state
        elif dup:
            state.duplicates += 1
        state.publication_id = result.get("publication_id", state.publication_id)
        if result.get("reply") == "PUBREC":
            state.pubrec_received = True
        elif result.get("reply") == "PUBCOMP":
            state.pubrec_received = True
            state.release_sent = True
            state.pubcomp_received = True
            self.completed_senders[pid] = state
            self.sender_states.pop(pid, None)
        return result

    def release(self, pid: int, at: int) -> dict[str, Any]:
        result = self.broker.release(conn=self.conn_id, pid=pid, at=at)
        state = self.sender_states.get(pid)
        if state is not None:
            state.pubrec_received = True
            state.release_sent = True
            if result.get("reply") == "PUBCOMP":
                state.pubcomp_received = True
                self.completed_senders[pid] = state
                self.sender_states.pop(pid, None)
        return result

    def send_pubrec(self, pid: int, at: int) -> dict[str, Any]:
        return self.broker.out_rec(conn=self.conn_id, pid=pid, at=at)

    def send_pubcomp(self, pid: int, at: int) -> dict[str, Any]:
        return self.broker.out_comp(conn=self.conn_id, pid=pid, at=at)

    # 给订阅者使用的语义别名。
    acknowledge_received = send_pubrec
    acknowledge_complete = send_pubcomp

    def drain_outgoing(self) -> list[dict[str, Any]]:
        """读取 generated 模式下代理新产生且属于本连接的 outgoing 事件。

        重启后 broker 的内存事件列表会清空，但事件序号从持久化值继续；因此用
        单调事件序号而不是列表下标作为游标。
        """

        new_events = []
        for event in self.broker.events:
            seq = event.get("seq", 0)
            if seq <= self._last_event_seq:
                continue
            self._last_event_seq = seq
            if event.get("type") == "outgoing" and event.get("conn") == self.conn_id:
                self.received.append(event)
                new_events.append(event)
        return new_events

    def settle_outgoing(self, event_or_pid: dict[str, Any] | int, at: int,
                        *, complete_at: Optional[int] = None) -> dict[str, Any]:
        """走完一个下游 QoS 2 回执：out_rec -> 代理 PUBREL -> out_comp。"""

        pid = event_or_pid["pid"] if isinstance(event_or_pid, dict) else event_or_pid
        pubrec = self.send_pubrec(pid, at)
        comp = self.send_pubcomp(pid, complete_at if complete_at is not None else at)
        return {"pubrec": pubrec, "comp": comp}

    def pending_sender_handshakes(self) -> list[dict[str, Any]]:
        return [state.view() for state in sorted(
            self.sender_states.values(), key=lambda item: item.pid
        )]

    def device_diagnostics(self) -> dict[str, Any]:
        return {
            "client": self.client_id,
            "conn": self.conn_id,
            "connected": self.connected,
            "pending_sender_handshakes": self.pending_sender_handshakes(),
            "completed_sender_count": len(self.completed_senders),
            "received_as_subscriber": list(self.received),
            "broker_view": self.broker.device_view(self.client_id),
        }


@dataclass
class ScriptRun:
    path: str
    total: int = 0
    accepted: int = 0
    rejected: int = 0
    rows: list[dict[str, Any]] = field(default_factory=list)
    inspections: list[dict[str, Any]] = field(default_factory=list)
    rejections: list[dict[str, Any]] = field(default_factory=list)

    def summary(self) -> dict[str, Any]:
        return {
            "scenario": self.path,
            "total": self.total,
            "accepted": self.accepted,
            "reported_rejections": self.rejected,
            "inspections": len(self.inspections),
            "rejection_codes": [
                item["response"]["error"]["code"] for item in self.rejections
            ],
        }


class ScriptRunner:
    def __init__(self, broker: Optional[Broker] = None, *,
                 state_path: Optional[str] = None,
                 persistence_path: Optional[str] = None,
                 outgoing_mode: str = "recorded") -> None:
        self.state_path = state_path or persistence_path
        self.broker = broker or Broker(
            state_path=self.state_path, outgoing_mode=outgoing_mode
        )
        self.runs: list[ScriptRun] = []

    def run_file(self, path: str | Path,
                 supported: Optional[set[str]] = None) -> ScriptRun:
        path = Path(path)
        if supported is None:
            supported = set(json.loads(DEFAULT_TYPES.read_text(encoding="utf-8")))
        run = ScriptRun(path=str(path))
        for row in iter_messages(path, supported):
            message = Message.from_row(row)
            run.total += 1
            outcome = self.broker.process(message)
            response = outcome.get("result") if outcome["ok"] else outcome
            item = {
                "at": message.at,
                "kind": message.kind,
                "record": message.record,
                "ok": outcome["ok"],
                "response": response,
            }
            run.rows.append(item)
            if outcome["ok"]:
                run.accepted += 1
                if message.kind == "inspect":
                    run.inspections.append(outcome["result"])
            else:
                run.rejected += 1
                run.rejections.append(item)
        self.runs.append(run)
        return run

    # 常见短方法名。
    run = run_file
    execute = run_file

    def run_directory(self, directory: str | Path) -> list[ScriptRun]:
        folder = Path(directory)
        return [self.run_file(path) for path in sorted(folder.glob("*.jsonl"))]

    def run_paths(self, paths: list[Path]) -> list[ScriptRun]:
        results = []
        for path in paths:
            if path.is_dir():
                files = sorted(path.glob("*.jsonl"))
                for scenario in files:
                    # 每个 JSONL 是独立演练，避免场景间逻辑时钟和 client 状态串扰。
                    runner = ScriptRunner(outgoing_mode=self.broker.outgoing_mode)
                    results.append(runner.run_file(scenario))
            else:
                results.append(self.run_file(path))
        return results


def run_scenario(path: str | Path, *, state_path: Optional[str] = None,
                 outgoing_mode: str = "recorded") -> ScriptRun:
    """运行单个 JSONL 演练并返回带全部响应/检查结果的 :class:`ScriptRun`。"""

    return ScriptRunner(
        state_path=state_path, outgoing_mode=outgoing_mode
    ).run_file(path)


def run_simulation(path: str | Path, **options: Any) -> ScriptRun:
    """``run_scenario`` 的可读别名。"""

    return run_scenario(path, **options)


def run(path: str | Path, **options: Any) -> ScriptRun:
    """模块级短入口。"""

    return run_scenario(path, **options)


def _resolve_paths(values: list[str]) -> list[Path]:
    if not values:
        return [ROOT / "examples"]
    paths = [Path(value) for value in values]
    return paths


def render_text(runs: list[ScriptRun], broker: Optional[Broker] = None) -> str:
    lines: list[str] = []
    for run in runs:
        lines.append(f"=== {run.path} ===")
        for item in run.rows:
            prefix = "✓" if item["ok"] else "!"
            line = f"[{item['at']:>2}] {prefix} {item['kind']}"
            record = item["record"]
            compact = json.dumps(record, ensure_ascii=False, sort_keys=True)
            if len(compact) > 100:
                compact = compact[:97] + "..."
            line += f" {compact}"
            lines.append(line)
            if not item["ok"]:
                error = item["response"]["error"]
                lines.append(
                    f"      ↳ 已报告 {error['code']}: {error.get('error', '')}"
                )
        for index, inspection in enumerate(run.inspections, 1):
            lines.append(f"--- inspect #{index} ---")
            lines.append(json.dumps(inspection, ensure_ascii=False, indent=2))
        summary = run.summary()
        lines.append(
            "汇总：{total} 条，接受 {accepted}，报告拒绝 {reported_rejections}，"
            "拒绝类型 {codes}".format(
                total=summary["total"],
                accepted=summary["accepted"],
                reported_rejections=summary["reported_rejections"],
                codes=",".join(summary["rejection_codes"]) or "无",
            )
        )
        lines.append("")
    if broker is not None:
        lines.append("=== 运维窗口视图（最后一个代理）===")
        lines.append(json.dumps(broker.window_diagnostics(), ensure_ascii=False, indent=2))
    return "\n".join(lines)


def run_live_demo() -> dict[str, Any]:
    """不依赖 JSONL outgoing 编号的端到端内存演示。"""

    with tempfile.TemporaryDirectory() as directory:
        state_path = str(Path(directory) / "broker-state.json")
        broker = Broker(state_path=state_path, outgoing_mode="generated")
        device = SimulationClient(broker, "device-1", "d1", at=0)
        watcher_a = SimulationClient(broker, "watch-a", "wa1", window=1, at=0)
        watcher_b = SimulationClient(broker, "watch-b", "wb1", window=2, at=0)
        watcher_a.subscribe("motion", at=0)
        watcher_b.subscribe("motion", at=0)

        device.publish(7, "motion", {"speed": 3}, at=1)
        device.release(7, at=2)
        first_out_a = watcher_a.drain_outgoing()
        first_out_b = watcher_b.drain_outgoing()
        assert len(first_out_a) == 1 and len(first_out_b) == 1

        # watch-a 窗口为 1，未完成前第二条必须排队；watch-b 可独立推进。
        device.publish(8, "motion", {"speed": 4}, at=3)
        device.release(8, at=4)
        assert watcher_a.drain_outgoing() == []
        second_b = watcher_b.drain_outgoing()
        assert len(second_b) == 1

        watcher_a.settle_outgoing(first_out_a[0], at=5, complete_at=6)
        after_complete_a = watcher_a.drain_outgoing()
        assert len(after_complete_a) == 1

        # 重启并从 JSON 状态恢复，重复 release 不产生第二个扇出写入。
        broker.restart(at=7)
        device.conn_id = "d2"
        broker.connect(
            client="device-1", conn="d2", clean=False,
            expires=3600, window=1, at=8
        )
        broker.release(conn="d2", pid=7, at=9)
        broker.release(conn="d2", pid=8, at=10)

        report = {
            "device_pending": device.pending_sender_handshakes(),
            "windows": broker.window_diagnostics(),
            "publications": broker.ops_diagnostics()["publications"],
            "fanout_ledger_entries": broker.ops_diagnostics()["fanout_ledger_entries"],
            "events": broker.events[-8:],
        }
        return report


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="运行 QoS 2 持久会话代理的 JSONL 仿真演练"
    )
    parser.add_argument("paths", nargs="*", help="JSONL 文件或 examples 目录")
    parser.add_argument("--state", help="可选 JSON 状态文件，用于真实落盘 restart")
    parser.add_argument("--json", action="store_true", help="输出完整 JSON 报告")
    parser.add_argument(
        "--generated", action="store_true",
        help="使用代理分配下游 pid 的实时模式（默认 recorded，以演练 outgoing 行为准）"
    )
    parser.add_argument("--live-demo", action="store_true", help="运行内置端到端演示")
    parser.add_argument(
        "--stdin", action="store_true",
        help="持续从标准输入读取 JSONL 信封，并逐行输出 JSON 处理报告"
    )
    args = parser.parse_args(argv)
    outgoing_mode = "generated" if args.generated else "recorded"

    if args.stdin:
        broker = Broker(outgoing_mode=outgoing_mode)
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            try:
                row = json.loads(line)
                report = broker.process(row)
            except json.JSONDecodeError as error:
                report = {"ok": False, "error": {"code": "invalid_json", "error": str(error)}}
            print(json.dumps(report, ensure_ascii=False, default=str), flush=True)
        return 0

    if args.live_demo:
        print(json.dumps(run_live_demo(), ensure_ascii=False, indent=2, default=str))
        return 0

    paths = _resolve_paths(args.paths)
    resolved: list[Path] = []
    for value in paths:
        if value.is_dir():
            resolved.extend(sorted(value.glob("*.jsonl")))
        elif not value.exists():
            raise SystemExit(f"路径不存在: {value}")
        else:
            resolved.append(value)

    all_runs: list[ScriptRun] = []
    last_broker: Optional[Broker] = None
    for path in resolved:
        # JSONL 演练从逻辑时间 0 开始；显式 --state 仍用于同一次运行内的
        # restart 真实落盘，但重复执行入口时先清理上一轮演练状态。
        state_path = args.state if len(resolved) == 1 else None
        if state_path:
            state_file = Path(state_path)
            if state_file.exists():
                state_file.unlink()
        runner = ScriptRunner(state_path=state_path,
                              outgoing_mode=outgoing_mode)
        all_runs.append(runner.run_file(path))
        last_broker = runner.broker

    if args.json:
        payload = {
            "runs": [
                {
                    "summary": run.summary(),
                    "rows": run.rows,
                    "inspections": run.inspections,
                }
                for run in all_runs
            ],
            "windows": last_broker.window_diagnostics() if last_broker else [],
        }
        print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))
    else:
        print(render_text(all_runs, last_broker))
    return 0


Simulation = SimulationClient
Simulator = ScriptRunner


if __name__ == "__main__":
    raise SystemExit(main())
