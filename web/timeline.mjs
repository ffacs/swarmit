import { nodeCaption } from "./graph.mjs";

const outcomeStyle = {
  SUCCESS: ["已完成", "done"],
  FAILURE: ["失败", "failed"],
  EXPIRED: ["租约过期", "waiting"],
  SPLIT: ["已拆分", "replaced"],
};

export function formatDuration(ms) {
  if (ms === null || !Number.isFinite(ms)) return "—";
  const clamped = Math.max(0, ms);
  if (clamped < 1000) return `${Math.round(clamped)} 毫秒`;
  const seconds = clamped / 1000;
  if (seconds < 60) return `${seconds < 10 ? seconds.toFixed(1) : Math.round(seconds)} 秒`;
  const minutes = Math.floor(seconds / 60);
  const remSec = Math.round(seconds % 60);
  if (minutes < 60) return remSec ? `${minutes} 分 ${remSec} 秒` : `${minutes} 分`;
  const hours = Math.floor(minutes / 60);
  const remMin = minutes % 60;
  return remMin ? `${hours} 小时 ${remMin} 分` : `${hours} 小时`;
}

// Compute timeline bounds, grouped task rows, and peak execution concurrency.
export function timelineModel(data, { sort = "start" } = {}) {
  const observed = Number(data.observed_at);
  const attempts = [];
  const events = [];
  let minTime = Infinity;
  let maxTime = -Infinity;

  for (const raw of data.entries) {
    const started = raw.started_at === null ? null : Number(raw.started_at);
    const ended = raw.ended_at === null ? null : Number(raw.ended_at);
    const queued = raw.queued_at === null ? null : Number(raw.queued_at);
    const expires = Number(raw.expires_at);
    const execStart = started ?? ended ?? expires;
    const execEnd = ended === null ? Math.max(execStart, observed) : Math.max(execStart, ended);
    const queueStart = queued !== null && started !== null && queued < started ? queued : null;
    const spanStart = queueStart ?? execStart;
    if (spanStart < minTime) minTime = spanStart;
    if (execEnd > maxTime) maxTime = execEnd;

    const [label, tone] = outcomeStyle[raw.outcome] || ["运行中", "running"];
    const attempt = {
      ...raw,
      queueStart,
      execStart,
      execEnd,
      queueMs: queueStart !== null ? execStart - queueStart : null,
      execMs: started !== null ? Math.max(0, execEnd - started) : null,
      running: ended === null,
      label,
      tone,
    };
    attempts.push(attempt);
    if (started !== null) {
      events.push([execStart, 1], [execEnd, -1]);
    }
  }

  events.sort((a, b) => a[0] - b[0] || a[1] - b[1]);
  let active = 0, peakConcurrency = 0;
  for (const [, delta] of events) {
    active += delta;
    if (active > peakConcurrency) peakConcurrency = active;
  }

  if (!attempts.length) {
    return {
      observed,
      minTime: observed,
      maxTime: observed,
      spanMs: 0,
      peakConcurrency: 0,
      totalAttempts: 0,
      truncated: Boolean(data.truncated),
      rows: [],
    };
  }

  const spanMs = Math.max(1, maxTime - minTime);
  const grouped = new Map();
  for (const attempt of attempts) {
    let row = grouped.get(attempt.task_id);
    if (!row) {
      row = {
        task_id: attempt.task_id,
        name: attempt.name,
        firstStart: attempt.queueStart ?? attempt.execStart,
        lastEnd: attempt.execEnd,
        attempts: [],
      };
      grouped.set(attempt.task_id, row);
    }
    if (!row.name && attempt.name) row.name = attempt.name;
    row.firstStart = Math.min(row.firstStart, attempt.queueStart ?? attempt.execStart);
    row.lastEnd = Math.max(row.lastEnd, attempt.execEnd);
    row.attempts.push(attempt);
  }

  const rows = Array.from(grouped.values());
  for (const row of rows) {
    row.attempts.sort((a, b) => a.execStart - b.execStart || a.attempt_no - b.attempt_no);
  }
  if (sort === "recent") {
    rows.sort((a, b) => b.lastEnd - a.lastEnd || a.task_id.localeCompare(b.task_id));
  } else {
    rows.sort((a, b) => a.firstStart - b.firstStart || a.task_id.localeCompare(b.task_id));
  }

  return {
    observed,
    minTime,
    maxTime,
    spanMs,
    peakConcurrency,
    totalAttempts: attempts.length,
    truncated: Boolean(data.truncated),
    rows,
  };
}

function el(tag, text, className) {
  const node = document.createElement(tag);
  if (text) node.textContent = text;
  if (className) node.className = className;
  return node;
}

function svg(tag, attrs, text) {
  const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [key, value] of Object.entries(attrs)) node.setAttribute(key, String(value));
  if (text) node.textContent = text;
  return node;
}

// Render a CSP-safe Gantt timeline (no inline style attributes) with queue and execution bars.
export function drawTimeline(model, selectedId, onSelect) {
  const root = el("div", "", "timeline");
  const axis = el("div", "", "tl-axis");
  axis.append(el("span", "任务", "tl-label-col"));
  const ticks = el("div", "", "tl-ticks");
  for (let i = 0; i <= 4; i++) {
    const offset = (model.spanMs * i) / 4;
    ticks.append(el("span", i === 0 ? "0" : "+" + formatDuration(offset), "tl-tick"));
  }
  axis.append(ticks);
  root.append(axis);

  const buttons = new Map();
  const unit = time => ((time - model.minTime) / model.spanMs) * 1000;

  for (const row of model.rows) {
    const btn = el("button", "", "tl-row");
    btn.type = "button";
    btn.setAttribute("aria-pressed", String(row.task_id === selectedId));

    const label = el("span", "", "tl-task");
    const caption = nodeCaption({ name: row.name, task_id: row.task_id });
    label.append(el("strong", caption));
    if (row.name) label.append(el("code", row.task_id));
    if (row.attempts.length > 1) {
      label.append(el("span", `${row.attempts.length} 次尝试`, "tl-retries"));
    }

    const track = svg("svg", {
      class: "tl-track",
      viewBox: "0 0 1000 20",
      preserveAspectRatio: "none",
      role: "img",
      "aria-label": `${row.name || row.task_id} 共 ${row.attempts.length} 次执行记录`,
    });
    for (const grid of [250, 500, 750]) {
      track.append(svg("line", { x1: grid, y1: 0, x2: grid, y2: 20, class: "tl-grid" }));
    }

    for (const attempt of row.attempts) {
      const tipParts = [
        row.name ? `${row.name} (${row.task_id})` : row.task_id,
        `第 ${attempt.attempt_no}/${attempt.attempt_limit} 次 · ${attempt.label}`,
        `执行者：${attempt.holder}`,
      ];
      if (attempt.queueMs !== null) tipParts.push(`排队：${formatDuration(attempt.queueMs)}`);
      if (attempt.execMs !== null) tipParts.push(`执行：${formatDuration(attempt.execMs)}`);
      const title = tipParts.join("\n");

      if (attempt.queueStart !== null) {
        const qx = unit(attempt.queueStart);
        const qw = Math.min(1000 - qx, Math.max(4, unit(attempt.execStart) - qx));
        const qRect = svg("rect", {
          x: qx.toFixed(1),
          y: 7,
          width: qw.toFixed(1),
          height: 6,
          class: "tl-bar tl-queue",
        });
        qRect.append(svg("title", {}, title));
        track.append(qRect);
      }

      const x = unit(attempt.execStart);
      const w = Math.min(1000 - x, Math.max(8, unit(attempt.execEnd) - x));
      const bar = svg("rect", {
        x: x.toFixed(1),
        y: 3,
        width: w.toFixed(1),
        height: 14,
        class: `tl-bar ${attempt.tone}${attempt.running ? " live" : ""}`,
      });
      bar.append(svg("title", {}, title));
      track.append(bar);
    }

    btn.append(label, track);
    btn.onclick = () => onSelect(row.task_id, btn);
    buttons.set(row.task_id, btn);
    root.append(btn);
  }

  return { root, buttons };
}
