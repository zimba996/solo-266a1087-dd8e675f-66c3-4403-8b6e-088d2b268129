"""三段拨号结果判定（不依赖 Flask，便于单测）。

一条双跳试传链路的三个“段”：

    门店 ──①── 第一跳中继 ──②── 第二跳中继 ──③── 中心

判定所用的地址关联（每跳都用上一跳拨号的本地地址作键）：

- 门店上传器在 ``connected`` 事件里上报自己的 ``sockname``；
  第一跳中继在 client 侧看到的 ``peername`` 与之相同。
- 第一跳中继把第二跳的 ``sockname`` 记在会话的 ``dial.center.local``；
  第二跳中继在 client 侧看到的 ``peername`` 与之相同。

因此并发试传时，每段结果都只来自本次试传自己的连接链，不会串到别的任务。

每段状态：
- ``dialed``       已拨通
- ``failed``       拨号失败（附实际错误）
- ``not_started``  未发起
- ``unknown``      无法确认（观测不可达、仍在拨号等）
"""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Optional

DIALED = "dialed"
DIAL_FAILED = "failed"
NOT_STARTED = "not_started"
UNKNOWN = "unknown"

SEG_STORE = "门店 → 第一跳中继"
SEG_HOP1 = "第一跳中继 → 第二跳中继"
SEG_HOP2 = "第二跳中继 → 中心"


def _segment(name: str, state: str, **extra: object) -> dict:
    seg = {"segment": name, "state": state}
    seg.update(extra)
    return seg


def fetch_relay_sessions(base_url: str, client_local: str,
                         since: Optional[float] = None,
                         tolerance: float = 2.0) -> Optional[list[dict]]:
    """向某级中继查询 client 对端地址为 ``client_local`` 的会话。

    ``since``（epoch 秒）用于排除源端口复用命中的旧会话：只接受
    ``created_at >= since - tolerance`` 的会话。``None`` 表示该级中继
    不可达或响应异常（无法确认）；列表可能为空（无归属本任务的会话）。
    """
    if not base_url:
        return None
    url = (f"{base_url.rstrip('/')}/session?client_local="
           + urllib.parse.quote(client_local, safe=""))
    try:
        with urllib.request.urlopen(url, timeout=2) as resp:
            payload = json.loads(resp.read().decode())
    except (urllib.error.URLError, OSError, json.JSONDecodeError):
        return None
    if not isinstance(payload, dict) or not isinstance(
            payload.get("sessions"), list):
        return None
    sessions = payload["sessions"]
    if since is not None:
        floor = since - tolerance
        sessions = [s for s in sessions
                    if isinstance(s.get("created_at"), (int, float))
                    and s["created_at"] >= floor]
    # 同一地址若命中多条（活动 + 已完成），取最新创建的那条，避免串到旧会话。
    sessions.sort(key=lambda s: s.get("created_at") or 0, reverse=True)
    return sessions


def hop_segment(name: str, session: dict) -> dict:
    """由中继会话的 ``dial.center`` 判定该级中继向下一跳的拨号结果。

    关键语义：``dial.center.ok`` 一经记录就不会因随后拆连而撤销，
    所以第二跳拨不通中心时，“第一跳 → 第二跳”仍是已拨通。
    """
    dial = session.get("dial") or {}
    center = dial.get("center")
    if center and center.get("ok"):
        return _segment(name, DIALED, target=center.get("peer"),
                        local=center.get("local"))
    if center and not center.get("ok"):
        return _segment(name, DIAL_FAILED,
                        error=center.get("error")
                        or session.get("fail_reason") or "拨号失败")
    # 拨号已发起但结果尚未落定且会话仍在连接中 → 无法确认；
    # 已发起过却始终没有结果 → 同样无法确认（不能谎称“未发起”）。
    if session.get("state") == "connecting":
        if dial.get("center_attempted"):
            return _segment(name, UNKNOWN, reason="仍在拨号，暂无法确认")
        return _segment(name, UNKNOWN, reason="拨号尚未开始，暂无法确认")
    if dial.get("center_attempted"):
        return _segment(name, UNKNOWN,
                        reason="拨号结果未落定，无法确认")
    return _segment(name, NOT_STARTED,
                    reason=session.get("fail_reason") or "第二跳未发起")


def _first_hop_segment(client_local: Optional[str], relay_stats_url: str,
                       since: Optional[float]) -> dict:
    """判定“第一跳中继 → 第二跳中继”这一段。"""
    if not client_local:
        return _segment(SEG_HOP1, UNKNOWN, reason="缺少本次试传的本地地址")
    sessions = fetch_relay_sessions(relay_stats_url, client_local, since)
    if sessions is None:
        return _segment(SEG_HOP1, UNKNOWN, reason="第一跳中继观测不可达")
    if not sessions:
        return _segment(SEG_HOP1, UNKNOWN,
                        reason="未找到本次试传对应的中继会话")
    return hop_segment(SEG_HOP1, sessions[0])


def _second_hop_segment(hop1: dict, relay2_stats_url: str,
                        since: Optional[float]) -> dict:
    """判定“第二跳中继 → 中心”这一段。"""
    hop2_local = hop1.get("local")
    if not hop2_local:
        return _segment(SEG_HOP2, UNKNOWN,
                        reason="缺少第二跳拨号的本地地址")
    if not relay2_stats_url:
        return _segment(SEG_HOP2, UNKNOWN,
                        reason="未配置第二跳中继观测地址")
    sessions = fetch_relay_sessions(relay2_stats_url, hop2_local, since)
    if sessions is None:
        return _segment(SEG_HOP2, UNKNOWN, reason="第二跳中继观测不可达")
    if not sessions:
        return _segment(SEG_HOP2, UNKNOWN,
                        reason="未找到本次试传对应的第二跳会话")
    return hop_segment(SEG_HOP2, sessions[0])


def compute_segments(events: list[dict], relay_stats_url: str,
                     relay2_stats_url: str,
                     started_at: Optional[float] = None) -> list[dict]:
    """根据上传器事件与两级中继观测，给出三段拨号结果。

    ``started_at`` 是本次试传开始时间（epoch 秒），用于排除源端口
    复用而命中的旧会话。
    """
    types = [e.get("type") for e in events]
    connected = "connected" in types
    client_local = None
    for ev in events:
        if ev.get("type") == "connected" and ev.get("local"):
            client_local = ev["local"]
            break
    connect_error = None
    connect_failed = False
    for ev in events:
        if ev.get("type") == "error" and ev.get("stage") == "connect":
            connect_failed = True
            connect_error = ev.get("message")
            break

    if connect_failed:
        first = _segment(SEG_STORE, DIAL_FAILED,
                         error=connect_error or "连接失败")
    elif connected:
        first = _segment(SEG_STORE, DIALED)
    elif "connecting" in types:
        first = _segment(SEG_STORE, UNKNOWN, reason="正在拨号，暂无法确认")
    else:
        first = _segment(SEG_STORE, NOT_STARTED)

    segments = [first]
    # 第一跳没通，后两段自然未发起；第一跳无法确认时，后两段同样无法确认。
    if first["state"] != DIALED:
        downstream = (UNKNOWN if first["state"] == UNKNOWN else NOT_STARTED)
        reason = ("上一段无法确认" if downstream == UNKNOWN else "上一段未拨通")
        segments.append(_segment(SEG_HOP1, downstream, reason=reason))
        segments.append(_segment(SEG_HOP2, downstream, reason=reason))
        return segments

    hop1 = _first_hop_segment(client_local, relay_stats_url, started_at)
    segments.append(hop1)
    if hop1["state"] != DIALED:
        downstream = (UNKNOWN if hop1["state"] == UNKNOWN else NOT_STARTED)
        reason = ("上一段无法确认" if downstream == UNKNOWN else "上一段未拨通")
        segments.append(_segment(SEG_HOP2, downstream, reason=reason))
        return segments

    segments.append(_second_hop_segment(hop1, relay2_stats_url, started_at))
    return segments
