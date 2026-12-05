import { msNumber, percentile } from "./format.js";

export function sparkline(values, { width = 640, height = 150, label = "Latency trend" } = {}) {
  const nums = (values || []).map(Number).filter(Number.isFinite);
  if (nums.length === 0) {
    return `<svg viewBox="0 0 ${width} ${height}" role="img" aria-label="${label}: no samples yet">
      <line class="spark-empty" x1="10" y1="${height - 18}" x2="${width - 10}" y2="${height - 18}"></line>
      <text class="spark-label" x="10" y="24">waiting for samples</text>
    </svg>`;
  }

  const padX = 10;
  const padTop = 18;
  const padBottom = 18;
  const rawMin = Math.min(...nums);
  const rawMax = Math.max(...nums);
  const padding = Math.max((rawMax - rawMin) * 0.15, rawMax * 0.1, 1);
  const max = rawMax + padding;
  const min = Math.max(0, rawMin - padding);
  const span = max - min || 1;
  const stepX = nums.length > 1 ? (width - padX * 2) / (nums.length - 1) : 0;
  const yFor = (value) => height - padBottom - ((value - min) / span) * (height - padTop - padBottom);
  const points = nums.map((value, i) => [padX + i * stepX, yFor(value)]);
  const line = points.map(([x, y], i) => `${i === 0 ? "M" : "L"}${x.toFixed(1)},${y.toFixed(1)}`).join(" ");
  const area = `${line} L${points[points.length - 1][0].toFixed(1)},${height - padBottom} L${points[0][0].toFixed(1)},${height - padBottom} Z`;
  const p50 = percentile(nums, 50);
  const p50Y = p50 == null ? null : yFor(p50);
  const last = nums[nums.length - 1];
  const lastPoint = points[points.length - 1];

  const grid = [0.25, 0.5, 0.75]
    .map((ratio) => {
      const y = padTop + (height - padTop - padBottom) * ratio;
      return `<line class="spark-grid" x1="${padX}" y1="${y.toFixed(1)}" x2="${width - padX}" y2="${y.toFixed(1)}"></line>`;
    })
    .join("");

  return `<svg viewBox="0 0 ${width} ${height}" role="img" aria-label="${label}: ${nums.length} samples, latest ${msNumber(last)} milliseconds">
    <defs>
      <linearGradient id="sparkFill" x1="0" y1="0" x2="0" y2="1">
        <stop offset="0%" stop-color="currentColor" stop-opacity="0.18"></stop>
        <stop offset="100%" stop-color="currentColor" stop-opacity="0"></stop>
      </linearGradient>
    </defs>
    ${grid}
    <path d="${area}" fill="url(#sparkFill)"></path>
    <path d="${line}" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linejoin="round" stroke-linecap="round" vector-effect="non-scaling-stroke"></path>
    ${p50Y == null ? "" : `<line class="spark-p50" x1="${padX}" y1="${p50Y.toFixed(1)}" x2="${width - padX}" y2="${p50Y.toFixed(1)}"></line>
    <text class="spark-label" x="${padX}" y="${Math.max(12, p50Y - 5).toFixed(1)}">p50 ${msNumber(p50)} ms</text>`}
    <circle cx="${lastPoint[0].toFixed(1)}" cy="${lastPoint[1].toFixed(1)}" r="3" fill="currentColor"></circle>
  </svg>`;
}
