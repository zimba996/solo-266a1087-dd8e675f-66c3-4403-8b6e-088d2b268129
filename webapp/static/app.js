"use strict";

const $ = (id) => document.getElementById(id);

const els = {
  form: $("run-form"),
  runBtn: $("run-btn"),
  jobState: $("job-state"),
  jobId: $("job-id"),
  sendFill: $("send-fill"),
  sendPct: $("send-pct"),
  sendDetail: $("send-detail"),
  ackFill: $("ack-fill"),
  ackPct: $("ack-pct"),
  ackDetail: $("ack-detail"),
  receipt: $("receipt-box"),
  rSha: $("r-sha"),
  rLocal: $("r-local"),
  rMatch: $("r-match"),
  rSize: $("r-size"),
  errorBox: $("error-box"),
  eventLog: $("event-log"),
  dialBody: $("dial-body"),
  relayState: $("relay-state"),
  totalSessions: $("total-sessions"),
  totalFailed: $("total-failed"),
  activeCount: $("active-count"),
  relayDetail: $("relay-detail"),
};

let total = 0;
let localSha = "";
let evtSource = null;
let dialTimer = null;
let dialFinalSeen = false;

function pct(value) {
  if (!total) return "0%";
  return ((value / total) * 100).toFixed(1) + "%";
}

function setBadge(text, cls) {
  els.jobState.textContent = text;
  els.jobState.className = "badge " + (cls || "");
}

function logEvent(ev) {
  const line = document.createElement("div");
  line.className = "ev-" + ev.type;
  line.textContent = `[${ev.t ?? ""}s] ${JSON.stringify(ev, null, 0)}`;
  els.eventLog.appendChild(line);
  els.eventLog.scrollTop = els.eventLog.scrollHeight;
}

function showError(message) {
  els.errorBox.textContent = message;
  els.errorBox.classList.remove("hidden");
}

function handleEvent(ev) {
  logEvent(ev);
  switch (ev.type) {
    case "prepared":
      total = ev.size;
      localSha = ev.local_sha256;
      els.sendDetail.textContent = `0 / ${total} 字节`;
      els.ackDetail.textContent = `0 / ${total} 字节`;
      break;
    case "connecting":
      setBadge("连接中继中…", "run");
      break;
    case "connected":
      setBadge("已连接，上传中…", "run");
      break;
    case "sending":
      els.sendFill.style.width = pct(ev.sent);
      els.sendPct.textContent = pct(ev.sent);
      els.sendDetail.textContent = `${ev.sent} / ${ev.total} 字节`;
      break;
    case "sent":
      els.sendFill.style.width = "100%";
      els.sendPct.textContent = "100%";
      setBadge("发送方向已 half-close，等待回执…", "run");
      break;
    case "progress":
      // 关键观测点：中心慢读导致发送停顿时，这里仍持续增长。
      els.ackFill.style.width = pct(ev.ack);
      els.ackPct.textContent = pct(ev.ack);
      els.ackDetail.textContent = `${ev.ack} / ${ev.total} 字节`;
      break;
    case "receipt":
      els.receipt.classList.remove("hidden");
      els.rSha.textContent = ev.sha256;
      els.rLocal.textContent = localSha;
      els.rSize.textContent = ev.size + " 字节";
      if (ev.digest_match) {
        els.rMatch.textContent = "✔ 一致";
        els.rMatch.className = "match-ok";
      } else {
        els.rMatch.textContent = "✘ 不一致";
        els.rMatch.className = "match-bad";
      }
      els.ackFill.style.width = "100%";
      els.ackPct.textContent = "100%";
      break;
    case "store_aborted":
      showError(`门店在发出 ${ev.at} 字节后主动 RST（模拟异常断开）`);
      break;
    case "error":
      showError(`[${ev.stage || "?"}] ${ev.message}`);
      break;
    case "done":
      if (ev.ok) {
        setBadge("成功：回执已收到且摘要一致", "ok");
      } else {
        setBadge("失败：" + (ev.reason || "连接异常，详见事件流"), "fail");
        if (els.errorBox.classList.contains("hidden")) {
          showError("任务失败，未收到有效回执（中继已释放两侧连接）");
        }
      }
      break;
  }
}

// 三段拨号结果的状态文案与样式。
const DIAL_LABEL = {
  dialed: "已拨通",
  failed: "拨号失败",
  not_started: "未发起",
  unknown: "无法确认",
};
const DIAL_CLASS = {
  dialed: "dial-ok",
  failed: "dial-fail",
  not_started: "dial-none",
  unknown: "dial-unknown",
};

function renderDialSegments(segments, params) {
  els.dialBody.innerHTML = "";
  if (!segments || !segments.length) {
    const tr = document.createElement("tr");
    tr.className = "dial-empty";
    const td = document.createElement("td");
    td.colSpan = 4;
    td.textContent = params
      ? "试传进行中，拨号结果尚未产生"
      : "尚未试传";
    tr.appendChild(td);
    els.dialBody.appendChild(tr);
    return;
  }
  for (const seg of segments) {
    const tr = document.createElement("tr");
    const name = document.createElement("td");
    name.textContent = seg.segment;
    const state = document.createElement("td");
    const badge = document.createElement("span");
    badge.className = "dial-badge " + (DIAL_CLASS[seg.state] || "dial-unknown");
    badge.textContent = DIAL_LABEL[seg.state] || seg.state;
    state.appendChild(badge);
    if (seg.reason) {
      const why = document.createElement("span");
      why.className = "dial-reason";
      why.textContent = "（" + seg.reason + "）";
      state.appendChild(why);
    }
    const addr = document.createElement("td");
    addr.className = "mono small";
    addr.textContent = seg.target || "—";
    if (seg.local && seg.local !== seg.target) {
      addr.textContent += `（本地 ${seg.local}）`;
    }
    const err = document.createElement("td");
    err.className = "mono small dial-error-text";
    err.textContent = seg.error || "—";
    tr.append(name, state, addr, err);
    els.dialBody.appendChild(tr);
  }
}

async function refreshDial(jobId, params) {
  try {
    const resp = await fetch(`/api/jobs/${jobId}/dial`);
    const body = await resp.json();
    if (!resp.ok) throw new Error(body.error || "拨号结果不可用");
    renderDialSegments(body.segments, params);
  } catch (_err) {
    // 单次刷新失败不影响主流程；任务结束时 SSE 还会再推一次最终结果。
  }
}

function resetView() {
  total = 0;
  localSha = "";
  els.eventLog.innerHTML = "";
  els.receipt.classList.add("hidden");
  els.errorBox.classList.add("hidden");
  els.sendFill.style.width = "0%";
  els.ackFill.style.width = "0%";
  els.sendPct.textContent = "0%";
  els.ackPct.textContent = "0%";
  els.dialBody.innerHTML =
    '<tr class="dial-empty"><td colspan="4">试传中…</td></tr>';
  setBadge("启动中…", "run");
}

els.form.addEventListener("submit", async (e) => {
  e.preventDefault();
  if (evtSource) {
    evtSource.close();
    evtSource = null;
  }
  if (dialTimer) {
    clearInterval(dialTimer);
    dialTimer = null;
  }
  resetView();
  els.runBtn.disabled = true;

  const data = Object.fromEntries(new FormData(els.form).entries());
  let jobId;
  let params = null;
  try {
    const resp = await fetch("/api/jobs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(data),
    });
    const body = await resp.json();
    if (!resp.ok) throw new Error(body.error || "创建任务失败");
    jobId = body.job_id;
    params = body.params;
  } catch (err) {
    showError(err.message);
    setBadge("失败", "fail");
    els.runBtn.disabled = false;
    return;
  }
  els.jobId.textContent = "job " + jobId;

  // 拨号结果在试传过程中逐步刷新，结束后由 SSE 的 dial 事件给出最终值。
  dialFinalSeen = false;
  refreshDial(jobId, params);
  dialTimer = setInterval(() => refreshDial(jobId, params), 1000);

  evtSource = new EventSource(`/api/jobs/${jobId}/stream`);
  evtSource.addEventListener("upload", (msg) => {
    handleEvent(JSON.parse(msg.data));
  });
  evtSource.addEventListener("dial", (msg) => {
    const body = JSON.parse(msg.data);
    dialFinalSeen = true;
    renderDialSegments(body.segments, params);
  });
  evtSource.addEventListener("end", () => {
    evtSource.close();
    evtSource = null;
    if (dialTimer) {
      clearInterval(dialTimer);
      dialTimer = null;
    }
    // SSE 的 dial 事件是收敛后的最终结果，优先于轮询结果。
    if (!dialFinalSeen) refreshDial(jobId, params);
    els.runBtn.disabled = false;
  });
  evtSource.onerror = () => {
    if (evtSource) {
      showError("事件流连接中断");
      evtSource.close();
      evtSource = null;
      if (dialTimer) {
        clearInterval(dialTimer);
        dialTimer = null;
      }
      els.runBtn.disabled = false;
    }
  };
});

async function pollRelayStats() {
  try {
    const resp = await fetch("/api/relay/stats");
    const stats = await resp.json();
    if (!resp.ok) throw new Error(stats.error || "stats 不可达");
    els.relayState.textContent = "在线";
    els.relayState.className = "badge ok";
    els.totalSessions.textContent = stats.total_sessions;
    els.totalFailed.textContent = stats.total_failed;
    els.activeCount.textContent = stats.active.length;
    const view = {
      buf_limit: stats.buf_limit,
      active: stats.active,
      finished: stats.finished.slice(0, 5),
    };
    els.relayDetail.textContent = JSON.stringify(view, null, 2);
  } catch (err) {
    els.relayState.textContent = "不可达";
    els.relayState.className = "badge fail";
    els.relayDetail.textContent = err.message;
  }
}
pollRelayStats();
setInterval(pollRelayStats, 1000);
