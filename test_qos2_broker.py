"""围绕持久会话、QoS 2 去重、窗口和重启连续性的行为测试。"""

from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from broker import Broker
from errors import (
    ConflictError,
    ProtocolOrderError,
    StaleConnectionError,
    WindowFullError,
)
from simulation_client import ScriptRunner, SimulationClient, main

ROOT = Path(__file__).resolve().parent
EXAMPLES = ROOT / "examples"


def connect(broker: Broker, client: str, conn: str, *, clean: bool = True,
            expires: int = 3600, window: int = 1, at: int = 0) -> dict:
    return broker.connect(
        client=client, conn=conn, clean=clean,
        expires=expires, window=window, at=at
    )


class Qos2IngressTests(unittest.TestCase):
    def test_duplicate_inflight_publish_returns_pubrec_without_second_publication(self):
        broker = Broker()
        connect(broker, "dev", "d1")
        first = broker.publish("d1", 4, "motion", "pulse", at=1)
        duplicate = broker.publish(
            "d1", 4, "motion", "pulse", at=2, dup=True
        )
        self.assertEqual(first["reply"], "PUBREC")
        self.assertFalse(first["duplicate"])
        self.assertTrue(duplicate["duplicate"])
        self.assertEqual(first["publication_id"], duplicate["publication_id"])
        self.assertEqual(len(broker.publications), 1)

        broker.release("d1", 4, at=3)
        repeated_release = broker.release("d1", 4, at=4)
        self.assertTrue(repeated_release["duplicate"])
        self.assertEqual(len(broker.publications), 1)

    def test_different_bytes_on_same_inflight_pid_is_conflict(self):
        broker = Broker()
        connect(broker, "dev", "d1")
        broker.publish("d1", 4, "motion", "one", at=1)
        with self.assertRaises(ConflictError) as ctx:
            broker.publish("d1", 4, "motion", "two", at=2, dup=True)
        self.assertEqual(ctx.exception.code, "conflict")
        self.assertEqual(len(broker.publications), 1)

    def test_same_pid_in_different_client_sessions_is_distinct(self):
        broker = Broker()
        connect(broker, "dev-a", "a")
        connect(broker, "dev-b", "b")
        broker.publish("a", 7, "t", "from-a", at=1)
        broker.publish("b", 7, "t", "from-b", at=1)
        self.assertEqual(len(broker.publications), 2)
        broker.release("a", 7, at=2)
        # b 的同号握手仍在途，不能被 a 的编号释放。
        self.assertIn(7, broker.sessions["dev-b"].ingress)
        broker.release("b", 7, at=2)
        self.assertEqual(len(broker.fanout_ledger), 0)  # 没有订阅者

    def test_upstream_and_downstream_pid_namespaces_do_not_collide(self):
        broker = Broker()
        connect(broker, "dev", "d")
        connect(broker, "watch", "w", window=1)
        broker.subscribe("w", "t")
        broker.publish("d", 4, "t", "same-number", at=1)
        broker.release("d", 4, at=2)
        broker.outgoing("w", 4, "same-number", at=3)

        dev = broker.sessions["dev"]
        watch = broker.sessions["watch"]
        self.assertIn(4, dev.completed_ingress)
        self.assertNotIn(4, dev.ingress)
        self.assertIn(4, watch.pid_to_sequence)
        self.assertEqual(watch.pid_to_sequence[4], 1)
        # 下游 PUBREC/PUBCOMP 不改变上游已完成 release 记录。
        broker.out_rec("w", 4, at=4)
        broker.out_comp("w", 4, at=5)
        self.assertEqual(dev.completed_ingress[4].release_count, 1)
        self.assertEqual(watch.ack_cursor, 1)

    def test_pid_can_be_reused_by_new_non_duplicate_publish_after_completion(self):
        broker = Broker()
        connect(broker, "dev", "d")
        broker.publish("d", 1, "t", "old", at=1)
        broker.release("d", 1, at=2)
        new = broker.publish("d", 1, "t", "new", at=3, dup=False)
        self.assertFalse(new["duplicate"])
        self.assertNotEqual(new["publication_id"], "pub-1")
        broker.release("d", 1, at=4)
        self.assertEqual(len(broker.publications), 2)

    def test_clean_session_and_stale_connection_separate_pid_generations(self):
        broker = Broker()
        connect(broker, "dev", "d1", clean=True)
        broker.publish("d1", 4, "t", "old", at=1)
        broker.disconnect("d1", at=2)
        connect(broker, "dev", "d2", clean=True, at=3)
        # 清理后 4 是新会话中的新编号；不同字节允许作为新发布。
        result = broker.publish("d2", 4, "t", "new", at=4)
        self.assertFalse(result["duplicate"])
        with self.assertRaises(StaleConnectionError):
            broker.release("d1", 4, at=5)
        # 旧连接的 release 不影响新连接握手。
        self.assertIn(4, broker.sessions["dev"].ingress)
        self.assertEqual(broker.sessions["dev"].generation, 2)

    def test_resume_continues_sender_and_old_connection_release_is_stale(self):
        broker = Broker()
        connect(broker, "dev", "d1", clean=False)
        broker.publish("d1", 4, "t", "pulse", at=1)
        broker.disconnect("d1", at=2)
        report = connect(broker, "dev", "d2", clean=False, at=4)
        self.assertTrue(report["resumed"])
        self.assertEqual([h["pid"] for h in report["continued_sender_handshakes"]], [4])
        dup = broker.publish("d2", 4, "t", "pulse", at=5, dup=True)
        self.assertTrue(dup["duplicate"])
        broker.release("d2", 4, at=6)
        with self.assertRaises(StaleConnectionError):
            broker.release("d1", 4, at=7)
        self.assertEqual(broker.sessions["dev"].completed_ingress[4].release_count, 1)


class FanoutAndPersistenceTests(unittest.TestCase):
    def test_release_is_gate_and_restart_or_repeat_does_not_duplicate_fanout(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "state.json")
            broker = Broker(state_path=path)
            connect(broker, "dev", "d")
            connect(broker, "watch", "w", window=2)
            broker.subscribe("w", "motion", at=0)

            pub = broker.publish("d", 8, "motion", "first", at=1)
            session = broker.sessions["watch"]
            self.assertEqual(session.pending, [])
            self.assertEqual(session.deliveries, {})
            self.assertEqual(len(pub["matched_sessions"]), 1)

            broker.release("d", 8, at=2)
            self.assertEqual(session.pending, [1])
            self.assertEqual(len(broker.fanout_ledger), 1)

            # 同一代理对象的 restart 走快照序列化/重载。
            broker.restart(at=3)
            session = broker.sessions["watch"]
            self.assertEqual(session.pending, [1])
            self.assertEqual(len(session.deliveries), 1)

            # 新 Broker 从真实 JSON 文件恢复，重复 release 仍只一条扇出。
            reloaded = Broker(state_path=path)
            repeated = reloaded.release("d", 8, at=4)
            self.assertTrue(repeated["duplicate"])
            self.assertEqual(reloaded.sessions["watch"].pending, [1])
            self.assertEqual(len(reloaded.fanout_ledger), 1)

    def test_match_snapshot_does_not_allow_late_subscriber_or_release_to_replay_history(self):
        broker = Broker()
        connect(broker, "dev", "d")
        connect(broker, "early", "e")
        connect(broker, "late", "l")
        broker.subscribe("e", "motion", at=0)
        broker.publish("d", 1, "motion", "history", at=1)

        # PUBLISH 后、PUBREL 后才订阅同主题，不能补领这条历史。
        broker.subscribe("l", "motion", at=2)
        broker.release("d", 1, at=3)
        self.assertEqual(broker.sessions["early"].pending, [1])
        self.assertEqual(broker.sessions["late"].pending, [])

        # 稍后重发 release 不重新计算匹配，也不补写 late 队列。
        broker.release("d", 1, at=4)
        self.assertEqual(broker.sessions["late"].pending, [])
        trace = broker.publication_trace(message="history")[0]
        self.assertEqual([m["client"] for m in trace["matched_sessions"]], ["early"])

        # 重新订阅/后续新发布可以正常收到以后的消息。
        broker.publish("d", 2, "motion", "future", at=5)
        broker.release("d", 2, at=6)
        self.assertEqual(len(broker.sessions["late"].pending), 1)
        self.assertEqual(broker.sessions["late"].deliveries[1].message_ref, "future")


class DownstreamWindowTests(unittest.TestCase):
    def _two_pending(self, window=1):
        broker = Broker()
        connect(broker, "dev", "d")
        connect(broker, "watch", "w", window=window)
        broker.subscribe("w", "motion")
        for pid, text in [(1, "one"), (2, "two")]:
            broker.publish("d", pid, "motion", text, at=pid)
            broker.release("d", pid, at=pid + 10)
        return broker

    def test_window_counts_only_real_inflight_handshakes(self):
        broker = self._two_pending(window=1)
        ops = {row["client"]: row for row in broker.window_diagnostics()}
        self.assertEqual(ops["watch"]["inflight"], 0)
        self.assertFalse(ops["watch"]["full"])

        broker.outgoing("w", 101, "one", at=20)
        ops = {row["client"]: row for row in broker.window_diagnostics()}
        self.assertEqual(ops["watch"]["inflight"], 1)
        self.assertTrue(ops["watch"]["full"])
        with self.assertRaises(WindowFullError):
            broker.outgoing("w", 102, "two", at=21)

        broker.out_rec("w", 101, at=22)
        # PUBREC 后代理已发 PUBREL，但未 PUBCOMP，窗口仍被真实握手占用。
        windows = {row["client"]: row for row in broker.window_diagnostics()}
        self.assertTrue(windows["watch"]["full"])
        broker.out_comp("w", 101, at=23)
        windows = {row["client"]: row for row in broker.window_diagnostics()}
        self.assertFalse(windows["watch"]["full"])
        broker.outgoing("w", 102, "two", at=24)
        self.assertEqual(broker.sessions["watch"].pid_to_sequence[102], 2)

    def test_pubcomp_before_pubrec_is_business_order_error(self):
        broker = self._two_pending()
        broker.outgoing("w", 1, "one")
        with self.assertRaises(ProtocolOrderError):
            broker.out_comp("w", 1)

    def test_persistent_reconnect_keeps_pid_and_rejects_old_connection_ack(self):
        broker = Broker()
        connect(broker, "dev", "d")
        connect(broker, "watch", "w1", clean=False, expires=20, window=1)
        broker.subscribe("w1", "motion")
        broker.publish("d", 8, "motion", "first", at=1)
        broker.release("d", 8, at=2)
        broker.outgoing("w1", 4, "first", at=3)
        broker.disconnect("w1", at=4)

        reconnect = connect(broker, "watch", "w2", clean=False, expires=20, at=5)
        self.assertTrue(reconnect["resumed"])
        self.assertEqual(reconnect["continued_receiver_handshakes"][0]["pid"], 4)
        self.assertIn(4, broker.sessions["watch"].pid_to_sequence)

        # 同一在途 pid 不能被另一条消息复用。
        with self.assertRaises(ConflictError):
            broker.outgoing("w2", 4, "different", at=6)
        # 旧物理连接的确认不能替新连接确认。
        with self.assertRaises(StaleConnectionError):
            broker.out_rec("w1", 4, at=7)
        broker.out_rec("w2", 4, at=8)
        broker.out_comp("w2", 4, at=9)
        session = broker.sessions["watch"]
        self.assertEqual(session.ack_cursor, 1)
        self.assertNotIn(4, session.pid_to_sequence)

    def test_expired_session_gets_new_pid_space_and_old_completion_does_not_ack_new(self):
        broker = Broker()
        connect(broker, "dev", "d")
        connect(broker, "watch", "w1", clean=False, expires=2, window=1)
        connect(broker, "audit", "a", clean=False, expires=20, window=1)
        broker.subscribe("w1", "motion")
        broker.subscribe("a", "motion")
        broker.publish("d", 8, "motion", "first", at=2)
        broker.release("d", 8, at=3)
        broker.outgoing("w1", 1, "first", at=4)
        broker.outgoing("a", 1, "first", at=4)
        broker.disconnect("w1", at=5)
        broker.out_rec("a", 1, at=6)
        broker.out_comp("a", 1, at=7)

        broker.tick(at=8)
        self.assertNotIn("watch", broker.sessions)
        self.assertEqual(broker.archives["watch"][0]["reason"], "expired")

        report = connect(broker, "watch", "w2", clean=False, expires=2, at=9)
        self.assertFalse(report["resumed"])
        self.assertEqual(report["generation"], 2)
        broker.subscribe("w2", "motion", at=10)
        broker.publish("d", 8, "motion", "second", at=11)
        broker.release("d", 8, at=12)
        broker.outgoing("w2", 1, "second", at=13)

        with self.assertRaises(StaleConnectionError):
            broker.out_comp("w1", 1, at=14)
        session = broker.sessions["watch"]
        self.assertEqual(session.generation, 2)
        self.assertEqual(session.inflight_count, 1)
        self.assertEqual(session.deliveries[1].message_ref, "second")
        self.assertEqual(session.ack_cursor, 0)

        # audit 会话没有被 watch 的过期积压阻塞。
        audit = broker.sessions["audit"]
        self.assertEqual(audit.ack_cursor, 1)

    def test_generated_mode_does_not_reuse_inflight_pid_after_reconnect(self):
        broker = Broker(outgoing_mode="generated")
        connect(broker, "dev", "d")
        connect(broker, "watch", "w1", clean=False, window=2)
        broker.subscribe("w1", "t")
        broker.publish("d", 1, "t", "a")
        broker.release("d", 1)
        event = [e for e in broker.events if e["type"] == "outgoing"][0]
        self.assertEqual(event["pid"], 1)
        broker.disconnect("w1", at=1)
        connect(broker, "watch", "w2", clean=False, window=2, at=2)
        session = broker.sessions["watch"]
        new_pid = broker._allocate_pid(session)
        self.assertNotEqual(new_pid, 1)
        self.assertIn(1, session.pid_to_sequence)


class SimulationEntryTests(unittest.TestCase):
    def test_bundled_examples_continuously_process_and_report_key_state(self):
        for name in [
            "resume-before-pubrel.jsonl",
            "expired-recipient-and-fresh-packet.jsonl",
        ]:
            with self.subTest(name=name):
                runner = ScriptRunner()
                run = runner.run_file(EXAMPLES / name)
                self.assertGreater(run.total, 10)
                self.assertEqual(run.rejected, 1)
                self.assertEqual(
                    run.rejections[0]["response"]["error"]["code"],
                    "stale_connection",
                )
                inspection = run.inspections[-1]
                self.assertTrue(inspection["found"])
                self.assertTrue(inspection["device"]["found"])

        resume = ScriptRunner().run_file(EXAMPLES / "resume-before-pubrel.jsonl")
        watch = resume.inspections[-1]["operations"]["session"]
        self.assertTrue(watch["last_reconnect"]["resumed"])
        self.assertEqual(watch["last_reconnect"]["continued_receiver_pids"]
                         if "continued_receiver_pids" in watch["last_reconnect"]
                         else [x["pid"] for x in watch["last_reconnect"]["continued_receiver"]],
                         [4])
        self.assertEqual(watch["acknowledgement"]["acked_through_sequence"], 1)

        expired = ScriptRunner().run_file(
            EXAMPLES / "expired-recipient-and-fresh-packet.jsonl"
        )
        ops = expired.inspections[-1]["operations"]
        self.assertTrue(ops["window"]["full"])
        self.assertEqual(ops["window"]["inflight_pids"], [1])
        self.assertEqual(ops["session"]["inflight"][0]["message"], "second")
        self.assertEqual(len(ops["expired_generations"]), 1)

    def test_simulation_client_device_and_subscriber_views(self):
        broker = Broker(outgoing_mode="generated")
        device = SimulationClient(broker, "dev", "d", at=0)
        watcher = SimulationClient(broker, "watch", "w", window=1, at=0)
        watcher.subscribe("t", at=0)
        device.publish(1, "t", "x", at=1)
        # 尚未 release：设备已收到自动 PUBREC，仍可提示需要 release。
        pending = device.pending_sender_handshakes()
        self.assertEqual(pending[0]["waiting_for"], "业务释放时机 / PUBREL")
        device.release(1, at=2)
        outgoing = watcher.drain_outgoing()
        self.assertEqual(len(outgoing), 1)
        watcher.send_pubrec(outgoing[0]["pid"], at=3)
        watcher.send_pubcomp(outgoing[0]["pid"], at=4)
        self.assertEqual(watcher.pending_sender_handshakes(), [])
        self.assertEqual(broker.sessions["watch"].ack_cursor, 1)

    def test_cli_json_entry_runs_examples_directory(self):
        buffer = io.StringIO()
        with redirect_stdout(buffer):
            code = main([str(EXAMPLES), "--json"])
        self.assertEqual(code, 0)
        payload = json.loads(buffer.getvalue())
        self.assertEqual(len(payload["runs"]), 2)
        self.assertTrue(all(run["summary"]["total"] >= 15 for run in payload["runs"]))

    def test_live_demo_entry(self):
        from simulation_client import run_live_demo

        report = run_live_demo()
        self.assertEqual(report["fanout_ledger_entries"], 4)
        windows = {row["client"]: row for row in report["windows"]}
        self.assertEqual(windows["watch-a"]["inflight"], 1)
        self.assertTrue(windows["watch-a"]["full"])


if __name__ == "__main__":
    unittest.main()
