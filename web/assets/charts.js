import { escapeHtml, msNumber, percentile } from "./format.js";

function finiteValues(values) {
  return (values || []).map(Number).filter(Number.isFinite);
}

/**
 * Render an interactive single-series latency sparkline with p50 and p95 reference lines.
 */
export function sparkline(values, { width = 640, height = 160, label = "Latency trend", items = null } = {}) {
  const nums = finiteValues(values);
  if (nums.length === 0) {
    return `<svg viewBox="0 0 ${width} ${height}" role="img" aria-label="${escapeHtml(label)}: no samples yet">
      <line class="spark-empty" x1="10" y1="${height - 18}" x2="${width - 10}" y2="${height - 18}"></line>
      <text class="spark-label" x="10" y="24">waiting for samples</text>
    </svg>`;
  }

  const padL = 38;
  const padR = 12;
  const padTop = 18;
  const padBottom = 22;
  const rawMin = Math.min(...nums);
  const rawMax = Math.max(...nums);
  const padding = Math.max((rawMax - rawMin) * 0.15, rawMax * 0.1, 1);
  const max = rawMax + padding;
  const min = Math.max(0, rawMin - padding);
  const span = max - min || 1;
  const plotW = width - padL - padR;
  const plotH = height - padTop - padBottom;
  const stepX = nums.length > 1 ? plotW / (nums.length - 1) : 0;
  const xFor = (i) => (nums.length === 1 ? padL + plotW / 2 : padL + i * stepX);
  const yFor = (value) => height - padBottom - ((value - min) / span) * plotH;

  const points = nums.map((value, i) => [xFor(i), yFor(value)]);
  const line = points.map(([x, y], i) => `${i === 0 ? "M" : "L"}${x.toFixed(1)},${y.toFixed(1)}`).join(" ");
  const area = `${line} L${points[points.length - 1][0].toFixed(1)},${height - padBottom} L${points[0][0].toFixed(1)},${height - padBottom} Z`;
  const p50 = percentile(nums, 50);
  const p95 = percentile(nums, 95);
  const p50Y = p50 == null ? null : yFor(p50);
  const p95Y = p95 == null ? null : yFor(p95);
  const last = nums[nums.length - 1];
  const lastPoint = points[points.length - 1];
  const gradId = `sparkFill-${Math.abs(Math.round(rawMax * 100))}-${nums.length}`;

  const grid = [0, 0.5, 1]
    .map((ratio) => {
      const y = padTop + plotH * ratio;
      const val = max - ratio * span;
      return `<line class="spark-grid" x1="${padL}" y1="${y.toFixed(1)}" x2="${width - padR}" y2="${y.toFixed(1)}"></line>
      <text class="spark-label" x="${padL - 5}" y="${(y + 3).toFixed(1)}" text-anchor="end">${msNumber(val, 0)}</text>`;
    })
    .join("");

  const dots = points
    .map(([x, y], i) => {
      const meta = items?.[i];
      const tip = meta?.tip || `Sample #${i + 1}: ${msNumber(nums[i])} ms`;
      const fill = meta?.ok === false ? "var(--red)" : "currentColor";
      return `<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="${i === points.length - 1 ? 3.5 : 2.3}" fill="${fill}"><title>${escapeHtml(tip)}</title></circle>`;
    })
    .join("");

  return `<svg viewBox="0 0 ${width} ${height}" role="img" aria-label="${escapeHtml(label)}: ${nums.length} samples, latest ${msNumber(last)} milliseconds">
    <defs>
      <linearGradient id="${gradId}" x1="0" y1="0" x2="0" y2="1">
        <stop offset="0%" stop-color="currentColor" stop-opacity="0.20"></stop>
        <stop offset="100%" stop-color="currentColor" stop-opacity="0.01"></stop>
      </linearGradient>
    </defs>
    ${grid}
    <path d="${area}" fill="url(#${gradId})"></path>
    <path d="${line}" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linejoin="round" stroke-linecap="round" vector-effect="non-scaling-stroke"></path>
    ${p95Y == null || nums.length < 3 ? "" : `<line class="spark-p95" x1="${padL}" y1="${p95Y.toFixed(1)}" x2="${width - padR}" y2="${p95Y.toFixed(1)}"></line>
    <text class="spark-label" x="${width - padR}" y="${Math.max(12, p95Y - 4).toFixed(1)}" text-anchor="end">p95 ${msNumber(p95)} ms</text>`}
    ${p50Y == null ? "" : `<line class="spark-p50" x1="${padL}" y1="${p50Y.toFixed(1)}" x2="${width - padR}" y2="${p50Y.toFixed(1)}"></line>
    <text class="spark-label" x="${padL + 4}" y="${Math.max(12, p50Y - 4).toFixed(1)}">p50 ${msNumber(p50)} ms</text>`}
    ${dots}
    <circle cx="${lastPoint[0].toFixed(1)}" cy="${lastPoint[1].toFixed(1)}" r="4.5" fill="none" stroke="currentColor" stroke-opacity="0.35"></circle>
  </svg>`;
}

function niceMax(val, floor = 1) {
  if (!Number.isFinite(val) || val <= 0) return floor;
  if (val <= floor) return floor;
  const pow = 10 ** Math.floor(Math.log10(val));
  const scaled = val / pow;
  const step = scaled <= 1.2 ? 1.2 : scaled <= 2 ? 2 : scaled <= 2.5 ? 2.5 : scaled <= 5 ? 5 : 10;
  return step * pow;
}

/**
 * Render a Grafana-style multi-series SVG chart with optional dual Y-axes,
 * SLO threshold lines, log scale support, and interactive hover readouts.
 */
export function timeSeriesChart({
  labels = [],
  series = [],
  tooltips = [],
  leftAxis = { label: "", min: 0, max: null, unit: "", log: false },
  rightAxis = null,
  thresholds = [],
  width = 760,
  height = 248,
  emptyText = "Waiting for telemetry samples.",
} = {}) {
  const count = labels.length;
  const activeSeries = series.filter((s) => (s.values || []).some((v) => v != null && Number.isFinite(Number(v))));
  if (!count || !activeSeries.length) {
    return `<p class="empty-inline">${escapeHtml(emptyText)}</p>`;
  }

  const hasRight = Boolean(rightAxis && activeSeries.some((s) => s.axis === "right"));
  const padL = 48;
  const padR = hasRight ? 54 : 18;
  const padT = 24;
  const padB = 34;
  const plotW = width - padL - padR;
  const plotH = height - padT - padB;
  const xFor = (i) => padL + (count === 1 ? plotW / 2 : (i * plotW) / (count - 1));

  const leftSeries = activeSeries.filter((s) => s.axis !== "right");
  const rightSeries = activeSeries.filter((s) => s.axis === "right");

  const calcBounds = (list, cfg) => {
    const vals = list.flatMap((s) => (s.values || []).map(Number).filter(Number.isFinite));
    const thrVals = thresholds
      .filter((t) => (t.axis || "left") === (cfg === rightAxis ? "right" : "left"))
      .map((t) => Number(t.value))
      .filter(Number.isFinite);
    const all = vals.concat(thrVals);
    const rawMax = all.length ? Math.max(...all) : 1;
    const min = cfg?.min ?? 0;
    const max = cfg?.max != null ? cfg.max : niceMax(rawMax * 1.08, 1);
    return { min, max: max <= min ? min + 1 : max, log: Boolean(cfg?.log) };
  };

  const leftB = calcBounds(leftSeries, leftAxis);
  const rightB = hasRight ? calcBounds(rightSeries, rightAxis) : null;

  const mapY = (val, b) => {
    const n = Number(val);
    if (!Number.isFinite(n)) return null;
    if (b.log) {
      const clamped = Math.max(0.1, n);
      const lMin = Math.log10(Math.max(0.1, b.min || 0.5));
      const lMax = Math.log10(Math.max(1, b.max));
      const ratio = (Math.log10(clamped) - lMin) / Math.max(0.001, lMax - lMin);
      return padT + (1 - Math.min(1, Math.max(0, ratio))) * plotH;
    }
    const ratio = (n - b.min) / Math.max(1e-9, b.max - b.min);
    return padT + (1 - Math.min(1, Math.max(0, ratio))) * plotH;
  };

  const fmtAxisVal = (v, unit) => {
    const n = Math.round(v * 10) / 10;
    const txt = n >= 1000 ? `${(n / 1000).toFixed(n % 1000 === 0 ? 0 : 1)}k` : String(Math.round(n * 10) / 10);
    return `${txt}${unit || ""}`;
  };

  const gridRatios = [0, 0.25, 0.5, 0.75, 1];
  const gridSvg = gridRatios
    .map((r) => {
      const y = padT + (1 - r) * plotH;
      const lv = leftB.log
        ? 10 ** (Math.log10(Math.max(0.1, leftB.min || 0.5)) + r * (Math.log10(Math.max(1, leftB.max)) - Math.log10(Math.max(0.1, leftB.min || 0.5))))
        : leftB.min + r * (leftB.max - leftB.min);
      const rv = rightB ? rightB.min + r * (rightB.max - rightB.min) : null;
      return `
        <line x1="${padL}" y1="${y.toFixed(1)}" x2="${width - padR}" y2="${y.toFixed(1)}" stroke="var(--line)" stroke-dasharray="2 4"/>
        <text x="${padL - 6}" y="${(y + 3).toFixed(1)}" text-anchor="end" font-size="10" font-family="var(--mono)" fill="var(--muted)">${escapeHtml(fmtAxisVal(lv, leftAxis.unit))}</text>
        ${rightB ? `<text x="${width - padR + 6}" y="${(y + 3).toFixed(1)}" text-anchor="start" font-size="10" font-family="var(--mono)" fill="var(--muted)">${escapeHtml(fmtAxisVal(rv, rightAxis.unit))}</text>` : ""}`;
    })
    .join("");

  const threshSvg = thresholds
    .map((t) => {
      const b = t.axis === "right" && rightB ? rightB : leftB;
      const y = mapY(t.value, b);
      if (y == null || y < padT - 4 || y > padT + plotH + 4) return "";
      const color = t.color || "var(--amber)";
      return `
        <line x1="${padL}" y1="${y.toFixed(1)}" x2="${width - padR}" y2="${y.toFixed(1)}" stroke="${color}" stroke-width="1.2" stroke-dasharray="5 4" stroke-opacity="0.8"/>
        <text x="${width - padR - 4}" y="${(y - 4).toFixed(1)}" text-anchor="end" font-size="9.5" font-family="var(--mono)" fill="${color}">${escapeHtml(t.label || "")}</text>`;
    })
    .join("");

  const labelStep = Math.max(1, Math.ceil(count / 6));
  const xLabelsSvg = labels
    .map((lbl, i) => {
      const isLast = i === count - 1;
      const tooCloseToLast = !isLast && count > 2 && (count - 1 - i) < labelStep * 0.65;
      if (!isLast && (tooCloseToLast || (i !== 0 && i % labelStep !== 0))) return "";
      return `<text x="${xFor(i).toFixed(1)}" y="${height - 10}" text-anchor="middle" font-size="10" font-family="var(--mono)" fill="var(--muted)">${escapeHtml(lbl)}</text>`;
    })
    .join("");

  const seriesSvg = activeSeries
    .map((s) => {
      const b = s.axis === "right" && rightB ? rightB : leftB;
      const segments = [];
      let cur = [];
      for (let i = 0; i < count; i += 1) {
        const y = s.values[i] == null ? null : mapY(s.values[i], b);
        if (y == null) {
          if (cur.length) { segments.push(cur); cur = []; }
        } else {
          cur.push([xFor(i), y, s.values[i], i]);
        }
      }
      if (cur.length) segments.push(cur);

      const dash = s.dashed ? 'stroke-dasharray="5 3"' : "";
      const widthPx = s.width || 2;
      const paths = segments
        .map((seg) => {
          const d = seg.map(([x, y], idx) => `${idx === 0 ? "M" : "L"}${x.toFixed(1)},${y.toFixed(1)}`).join(" ");
          const area = s.fill
            ? `<path d="${d} L${seg[seg.length - 1][0].toFixed(1)},${(padT + plotH).toFixed(1)} L${seg[0][0].toFixed(1)},${(padT + plotH).toFixed(1)} Z" fill="${s.color}" fill-opacity="0.10"/>`
            : "";
          return `${area}<path d="${d}" fill="none" stroke="${s.color}" stroke-width="${widthPx}" ${dash} stroke-linejoin="round" stroke-linecap="round"/>`;
        })
        .join("");

      const points = count <= 90
        ? segments
            .flat()
            .map(([x, y, val, idx]) => {
              const pointColor = s.pointColor ? s.pointColor(idx, val) : s.color;
              const tip = tooltips[idx] || `${labels[idx]} · ${s.name}: ${val}`;
              return `<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="2.8" fill="${pointColor}"><title>${escapeHtml(tip)}</title></circle>`;
            })
            .join("")
        : "";
      return paths + points;
    })
    .join("");

  const hoverCols = count <= 140
    ? labels
        .map((_, i) => {
          const colW = count === 1 ? plotW : plotW / count;
          const x = Math.max(padL, xFor(i) - colW / 2);
          const tip = tooltips[i] || labels[i];
          return `<rect class="gf-hover-col" x="${x.toFixed(1)}" y="${padT}" width="${colW.toFixed(1)}" height="${plotH}" fill="transparent" data-idx="${i}"><title>${escapeHtml(tip)}</title></rect>`;
        })
        .join("")
    : "";

  const legend = activeSeries
    .map(
      (s) => `<span class="gf-leg-item"><i class="gf-leg-swatch${s.dashed ? " is-dashed" : ""}" style="--sw:${s.color}"></i>${escapeHtml(s.name)}</span>`
    )
    .join("");

  return `
    <div class="gf-chart-wrap">
      <div class="gf-legend">${legend}</div>
      <svg viewBox="0 0 ${width} ${height}" class="gf-svg" role="img" aria-label="Time series chart">
        ${gridSvg}
        ${threshSvg}
        ${seriesSvg}
        ${xLabelsSvg}
        ${hoverCols}
      </svg>
    </div>`;
}

/**
 * Render a clean horizontal bar chart for histograms,
 * HTTP status mixes, suite scorecards, and fault TTR comparisons.
 */
export function barChart({
  items = [],
  unit = "",
  max = null,
  emptyText = "No data yet.",
} = {}) {
  if (!items.length) return `<p class="empty-inline">${escapeHtml(emptyText)}</p>`;
  const peak = max != null ? max : Math.max(1, ...items.map((it) => Math.max(Number(it.value) || 0, Number(it.limit) || 0)));

  return `<div class="gf-bars">
    ${items
      .map((it) => {
        const val = Number(it.value) || 0;
        const pctW = Math.min(100, Math.max(0, (val / peak) * 100));
        const limitPct = it.limit != null ? Math.min(100, Math.max(0, (Number(it.limit) / peak) * 100)) : null;
        const tone = it.tone || "blue";
        return `<div class="gf-bar-row" title="${escapeHtml(it.tip || `${it.label}: ${it.display || val}`)}">
          <div class="gf-bar-label mono">${escapeHtml(it.label)}</div>
          <div class="gf-bar-track">
            <div class="gf-bar-fill tone-${tone}" style="width:${pctW.toFixed(1)}%"></div>
            ${limitPct != null ? `<span class="gf-bar-limit" style="left:${limitPct.toFixed(1)}%" title="Budget ${escapeHtml(String(it.limit))}${escapeHtml(unit)}"></span>` : ""}
          </div>
          <div class="gf-bar-val mono">${escapeHtml(it.display ?? `${val}${unit}`)}</div>
        </div>`;
      })
      .join("")}
  </div>`;
}

/**
 * Render a compact segmented proportion bar (e.g., PASS/FAIL/INVALID or HTTP 2xx/4xx/5xx).
 */
export function segmentedBar(segments = [], { showLegend = true } = {}) {
  const total = segments.reduce((acc, s) => acc + (Number(s.value) || 0), 0);
  if (!total) return showLegend ? `<div class="gf-seg-empty empty-inline">No samples</div>` : `<div class="gf-seg-empty"></div>`;

  const bars = segments
    .filter((s) => Number(s.value) > 0)
    .map((s) => {
      const pct = ((Number(s.value) / total) * 100).toFixed(2);
      return `<span class="gf-seg tone-${s.tone || "muted"}" style="width:${pct}%" title="${escapeHtml(s.label)}: ${Number(s.value).toLocaleString()} (${Number(pct).toFixed(1)}%)"></span>`;
    })
    .join("");

  if (!showLegend) {
    return `<div class="gf-seg-wrap gf-seg-compact"><div class="gf-seg-track">${bars}</div></div>`;
  }

  const legend = segments
    .filter((s) => Number(s.value) > 0 || s.showZero)
    .map(
      (s) => `<span class="gf-seg-item"><i class="gf-seg-dot tone-${s.tone || "muted"}"></i><span class="mono">${escapeHtml(s.label)}</span> <strong>${Number(s.value).toLocaleString()}</strong></span>`
    )
    .join("");

  return `<div class="gf-seg-wrap">
    <div class="gf-seg-track">${bars}</div>
    <div class="gf-seg-legend">${legend}</div>
  </div>`;
}
