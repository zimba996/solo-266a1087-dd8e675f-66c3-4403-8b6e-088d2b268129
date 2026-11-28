"""双跳拨号结果与地址归属的端到端测试。

真实拉起 center + 两级 relay（同一事件循环、真实 TCP），验证：

  - 正常双跳试传：三段均为“已拨通”，回执 SHA-256 一致；
  - 第二跳拨不通中心时，第一跳会话的 center_dial.ok 仍为 True，
    即便门店侧随后被拆除；
  - 并发试传：按各自首跳 sockname 归属，互不串扰；
  - 拨号失败时该段带出实际错误。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from center.server import handle_client  # noqa: E402
from common.protocol import ControlHeader  # noqa: E402
from relay.core import RelayServer, SessionRegistry  # noqa: E402
from webapp import dial  # noqa: E402
from webapp.payload import builtin_log  # noqa: E402


class TwoHopHarness:
    """center + 两级 relay，真实 TCP。"""

    def __init__(self, loop: asyncio.AbstractEventLoop,
                 center_port: int | None = None):
        self.loop = loop
        self.registry2 = SessionRegistry(loop)
        self.registry1 = SessionRegistry(loop)
        self.center_server = None
        self.center_port = center_port or 0
        self.relay2_server = None
        self.relay1_server = None
        self.relay2_port = 0
        self.relay1_port = 0

    async def start(self) -> None:
        if not self.center_port:
            self.center_server = await asyncio.start_server(
                handle_client, "127.0.0.1", 0)
            self.center_port = self.center_server.sockets[0].getsockname()[1]

        relay2 = RelayServer(self.registry2, "127.0.0.1", self.center_port)
        self.relay2_server = await self.loop.create_server(
            relay2.build_client_protocol, "127.0.0.1", 0)
        self.relay2_port = self.relay2_server.sockets[0].getsockname()[1]

        relay1 = RelayServer(self.registry1, "127.0.0.1", self.relay2_port)
        self.relay1_server = await self.loop.create_server(
            relay1.build_client_protocol, "127.0.0.1", 0)
        self.relay1_port = self.relay1_server.sockets[0].getsockname()[1]

    async def stop(self) -> None:
        for srv in (self.relay1_server, self.relay2_server, self.center_server):
            if srv is not None:
                srv.close()
        for srv in (self.relay1_server, self.relay2_server, self.center_server):
            if srv is not None:
                await srv.wait_closed()


async def run_upload(port: int, payload: bytes,
                     slow_ms: int = 0) -> tuple[bool, str, str | None]:
    """跑一次完整上传；返回 (是否拿到一致回执, 本端地址, 错误信息)。"""
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    local = "%s:%s" % writer.get_extra_info("sockname")
    writer.write(ControlHeader(len(payload), slow_ms, 0).encode())
    writer.write(payload)
    await writer.drain()
    writer.write_eof()
    receipt = None
    while True:
        line = await reader.readline()
        if not line:
            break
        msg = json.loads(line)
        if msg.get("type") == "progress":
            continue
        if msg.get("type") == "receipt":
            receipt = msg
            break
        if msg.get("type") == "error":
            break
    writer.close()
    try:
        await writer.wait_closed()
    except (ConnectionError, OSError):
        pass
    ok = bool(receipt) and receipt.get("sha256") == \
        hashlib.sha256(payload).hexdigest()
    return ok, local, None if ok else "未收到一致回执"


async def wait_until(predicate, timeout: float = 5.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        result = predicate()
        if result:
            return result
        await asyncio.sleep(0.05)
    return predicate()


def find_session(registry: SessionRegistry, client_local: str) -> dict | None:
    found = registry.find_by_client_local(client_local)
    return found[0] if found else None


def _finished_by_peer(registry: SessionRegistry,
                      client_local: str) -> "RelaySession | None":
    for session in registry.finished:
        side = session.client
        if side is not None and side.peer == client_local:
            return session
    return None


class TwoHopDialTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.h = TwoHopHarness(asyncio.get_running_loop())
        await self.h.start()

    async def asyncTearDown(self) -> None:
        await self.h.stop()

    async def test_double_hop_receipt_and_all_dialed(self) -> None:
        payload = builtin_log(200 * 1024)
        ok, local, err = await run_upload(self.h.relay1_port, payload)
        self.assertTrue(ok, err)

        s1 = await wait_until(
            lambda: find_session(self.h.registry1, local))
        self.assertIsNotNone(s1, "第一跳未找到本次门店会话")
        self.assertTrue(s1["dial"]["client"]["ok"])
        self.assertTrue(s1["dial"]["center"]["ok"], "第一跳至第二跳应已拨通")

        hop1_local = s1["dial"]["center"]["local"]
        s2 = await wait_until(
            lambda: find_session(self.h.registry2, hop1_local))
        self.assertIsNotNone(s2, "第二跳未找到对应会话")
        self.assertEqual(s2["dial"]["client"]["peer"], hop1_local)
        self.assertTrue(s2["dial"]["center"]["ok"], "第二跳至中心应已拨通")

        segments = dial.compute_segments(
            [{"type": "connected", "local": local}], "", "")
        self.assertEqual(segments[0]["state"], dial.DIALED)
        self.assertEqual(dial.hop_segment(dial.SEG_HOP1, s1)["state"],
                         dial.DIALED)
        self.assertEqual(dial.hop_segment(dial.SEG_HOP2, s2)["state"],
                         dial.DIALED)

    async def test_second_hop_failure_keeps_first_hop_dialed(self) -> None:
        # 第二跳中继的上游指向一个没人监听的端口：中心不可达。
        h = TwoHopHarness(asyncio.get_running_loop(), center_port=1)
        await h.start()
        try:
            payload = builtin_log(64 * 1024)
            ok, local, _err = await run_upload(h.relay1_port, payload)
            self.assertFalse(ok)

            # 第一跳：已经拨通第二跳，且这一事实不因随后拆连而撤销。
            s1 = await wait_until(lambda: _finished_by_peer(h.registry1, local))
            self.assertIsNotNone(s1, "第一跳会话未收尾")
            snap1 = s1.snapshot()
            self.assertTrue(snap1["dial"]["client"]["ok"])
            self.assertTrue(snap1["dial"]["center"]["ok"],
                            "第一跳至第二跳应仍记为已拨通")
            self.assertEqual(snap1["state"], "failed",
                             "第二跳拆连后第一跳会话应标记失败")
            self.assertTrue(s1.client.transport.is_closing())

            # 第二跳：向中心拨号失败，带出实际错误。
            hop1_local = snap1["dial"]["center"]["local"]
            s2 = await wait_until(
                lambda: _finished_by_peer(h.registry2, hop1_local))
            self.assertIsNotNone(s2, "第二跳会话未收尾")
            snap2 = s2.snapshot()
            self.assertTrue(snap2["dial"]["client"]["ok"])
            self.assertFalse(snap2["dial"]["center"]["ok"])
            self.assertIn("无法连接中心", snap2["dial"]["center"]["error"])

            # 地址归属仍能精确取到本链的两条会话。
            found1 = h.registry1.find_by_client_local(local)
            found2 = h.registry2.find_by_client_local(hop1_local)
            self.assertEqual(len(found1), 1)
            self.assertEqual(len(found2), 1)
            self.assertEqual(dial.hop_segment(dial.SEG_HOP1, found1[0])["state"],
                             dial.DIALED)
            hop2 = dial.hop_segment(dial.SEG_HOP2, found2[0])
            self.assertEqual(hop2["state"], dial.DIAL_FAILED)
            self.assertIn("无法连接中心", hop2["error"])
        finally:
            await h.stop()

    async def test_concurrent_uploads_attribute_own_sessions(self) -> None:
        p1 = builtin_log(160 * 1024)
        p2 = builtin_log(320 * 1024)
        results = await asyncio.gather(
            run_upload(self.h.relay1_port, p1, slow_ms=1),
            run_upload(self.h.relay1_port, p2, slow_ms=1),
        )
        self.assertTrue(results[0][0])
        self.assertTrue(results[1][0])
        local1, local2 = results[0][1], results[1][1]
        self.assertNotEqual(local1, local2)

        s1 = await wait_until(lambda: find_session(self.h.registry1, local1))
        s2 = await wait_until(lambda: find_session(self.h.registry1, local2))
        self.assertIsNotNone(s1)
        self.assertIsNotNone(s2)
        self.assertNotEqual(s1["id"], s2["id"])
        self.assertEqual(s1["dial"]["client"]["peer"], local1)
        self.assertEqual(s2["dial"]["client"]["peer"], local2)
        # 每段结果来自各自的连接链：两条会话的第二跳本地地址互不相同。
        self.assertNotEqual(s1["dial"]["center"]["local"],
                            s2["dial"]["center"]["local"])

    async def test_first_hop_unreachable_reports_failed_with_error(self) -> None:
        events = [{"type": "connecting"},
                  {"type": "error", "stage": "connect",
                   "message": "ConnectionRefusedError(111)"}]
        segments = dial.compute_segments(events, "", "")
        self.assertEqual(segments[0]["state"], dial.DIAL_FAILED)
        self.assertIn("ConnectionRefusedError", segments[0]["error"])
        self.assertEqual(segments[1]["state"], dial.NOT_STARTED)
        self.assertEqual(segments[2]["state"], dial.NOT_STARTED)

    async def test_unknown_when_observation_unreachable(self) -> None:
        events = [{"type": "connected", "local": "127.0.0.1:5555"}]
        segments = dial.compute_segments(
            events, "http://127.0.0.1:1", "http://127.0.0.1:1")
        self.assertEqual(segments[0]["state"], dial.DIALED)
        self.assertEqual(segments[1]["state"], dial.UNKNOWN)
        self.assertEqual(segments[2]["state"], dial.UNKNOWN)


if __name__ == "__main__":
    unittest.main(verbosity=2)
