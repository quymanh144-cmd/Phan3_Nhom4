const chart = byId("chart");
const priceFormat = new Intl.NumberFormat("en-US", {
  minimumFractionDigits: 2, maximumFractionDigits: 4
});
let pointerX = null;
let pointerY = null;
let drag = null;
let previousRows = [];
let visibleCount = null;
let offsetFromLatest = 0;

function resetZoom() {
  previousRows = [];
  pointerY = null;
  drag = null;
  pointerX = null;
  visibleCount = null;
  offsetFromLatest = 0;
}

function chartWindow(width, length) {
  const left = 6, right = Math.max(width - 78, 30);
  const defaultCount = Math.max(1, Math.floor((right - left) / (period === "tick" ? 3 : 9)));
  const count = Math.min(length, visibleCount ?? defaultCount);
  const end = length - Math.min(offsetFromLatest, length - count);
  return { left, right, count, end };
}

function draw(rows) {
  // Anchor the viewed candle when new rows push older rows out of the window.
  if (rows !== previousRows && offsetFromLatest > 0 && previousRows.length) {
    const anchor = previousRows[previousRows.length - offsetFromLatest - 1];
    const index = rows.findIndex(row => row.timestamp_ms === anchor?.timestamp_ms &&
      row.trade_id === anchor.trade_id && row.venue === anchor.venue);
    offsetFromLatest = index < 0 ? Math.max(0, rows.length - 1) : rows.length - index - 1;
  }
  previousRows = rows;
  const {width, height} = chart.getBoundingClientRect();
  const ratio = window.devicePixelRatio || 1;
  chart.width = width * ratio;
  chart.height = height * ratio;
  const ctx = chart.getContext("2d");
  ctx.scale(ratio, ratio);
  ctx.font = "12px Segoe UI";
  ctx.fillStyle = "#a9b5cb";
  const details = byId("candle-details");
  if (!rows.length) {
    details.textContent = "";
    ctx.fillText("Đang chờ dữ liệu giá", 12, 28);
    return;
  }

  // Use one slot per traded interval so quiet periods do not squeeze the candles.
  const {left, right, count, end} = chartWindow(width, rows.length);
  const bottom = height - 28, priceBottom = bottom - 58, top = 12;
  const tick = period === "tick";
  const bars = rows.slice(end - count, end);
  const step = (right - left) / count;
  const bodyWidth = Math.min(46, Math.max(1, Math.floor(step * 0.7)));
  const x = index => right - (bars.length - index - 0.5) * step;
  const low = Math.min(...bars.map(bar => tick ? bar.close_price : bar.low_price));
  const high = Math.max(...bars.map(bar => tick ? bar.close_price : bar.high_price));
  const padding = Math.max((high - low) * 0.08, 0.005);
  const y = price => top + (priceBottom - top) * (high + padding - price) / (high - low + 2 * padding);
  const volumeMax = Math.max(1, ...bars.map(bar => bar.volume));
  const theme = getComputedStyle(chart);
  const up = theme.getPropertyValue("--up").trim();
  const down = theme.getPropertyValue("--down").trim();
  const flat = theme.getPropertyValue("--cyan").trim();
  ctx.strokeStyle = "#28304a";
  for (let i = 0; i <= 4; i++) {
    const value = high + padding - i * (high - low + 2 * padding) / 4;
    const at = y(value);
    ctx.beginPath();
    ctx.moveTo(left, at);
    ctx.lineTo(right, at);
    ctx.stroke();
    ctx.fillText(priceFormat.format(value), right + 6, at + 4);
  }
  const labelStep = Math.max(1, Math.ceil(95 / step));
  for (let i = bars.length - 1; i >= 0; i -= labelStep) {
    ctx.fillText((period === "1d" ? dayLabel : clock).format(bars[i].timestamp_ms), Math.max(left, x(i) - 25), height - 6);
  }

  if (tick) {
    ctx.strokeStyle = flat;
    ctx.lineWidth = 1.7;
    ctx.beginPath();
    bars.forEach((bar, i) => ctx.lineTo(x(i), y(bar.close_price)));
    ctx.stroke();
  }
  bars.forEach((bar, index) => {
    const center = Math.round(x(index));
    if (tick) {
      ctx.fillStyle = flat;
      ctx.fillRect(center - 1, y(bar.close_price) - 1, 3, 3);
    } else {
      const open = y(bar.open_price), close = y(bar.close_price);
      const wickTop = y(bar.high_price), wickBottom = y(bar.low_price);
      ctx.fillStyle = bar.close_price > bar.open_price ? up : bar.close_price < bar.open_price ? down : flat;
      ctx.fillRect(center, wickTop, 1, Math.max(1, wickBottom - wickTop));
      ctx.fillRect(center - Math.floor(bodyWidth / 2), Math.min(open, close), bodyWidth, Math.max(2, Math.abs(close - open)));
    }
    const volumeHeight = 44 * bar.volume / volumeMax;
    ctx.globalAlpha = 0.4;
    ctx.fillRect(center - Math.floor(bodyWidth / 2), bottom - volumeHeight, bodyWidth, volumeHeight);
    ctx.globalAlpha = 1;
  });
  let index = bars.length - 1;
  if (pointerX !== null) {
    index = Math.max(0, Math.min(index, Math.round((pointerX - x(0)) / step)));
    ctx.fillStyle = "rgba(168,85,247,0.2)";
    ctx.fillRect(x(index) - step / 2, top, step, bottom - top);
  }
  if (pointerX !== null && pointerY !== null) {
    const at = Math.max(top, Math.min(priceBottom, pointerY));
    ctx.save();
    ctx.setLineDash([4, 4]);
    ctx.strokeStyle = "#a9b5cb";
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(x(index), top);
    ctx.lineTo(x(index), bottom);
    ctx.moveTo(left, at);
    ctx.lineTo(right, at);
    ctx.stroke();
    ctx.fillStyle = "#7c3aed";
    ctx.fillRect(right, at - 10, 78, 20);
    const value = high + padding - (at - top) * (high - low + 2 * padding) / (priceBottom - top);
    ctx.fillStyle = "white";
    ctx.fillText(priceFormat.format(value), right + 5, at + 4);
    ctx.restore();
  }
  const bar = bars[index];
  details.textContent = tick ? [
    date.format(bar.timestamp_ms) + "." + String(bar.timestamp_ms % 1000).padStart(3, "0"),
    "Giá " + priceFormat.format(bar.close_price),
    "Khối lượng " + bar.volume.toLocaleString("vi-VN"),
    "Giao dịch " + bar.trade_id
  ].join(" · ") : [
    (period === "1d" ? dayLabel : date).format(bar.timestamp_ms),
    "Mở " + priceFormat.format(bar.open_price),
    "Cao " + priceFormat.format(bar.high_price),
    "Thấp " + priceFormat.format(bar.low_price),
    "Đóng " + priceFormat.format(bar.close_price),
    "Khối lượng " + bar.volume.toLocaleString("vi-VN")
  ].join("   ·   ");
  chart.setAttribute("aria-label", periods[period] + " · " + symbol + " · " + details.textContent);
}

chart.addEventListener("wheel", event => {
  const length = data?.chart.length ?? 0;
  if (length < 2 || !event.deltaY || event.ctrlKey || event.metaKey) return;
  event.preventDefault();
  const bounds = chart.getBoundingClientRect();
  const {left, right, count, end} = chartWindow(bounds.width, length);
  pointerX = event.clientX - bounds.left;
  pointerY = event.clientY - bounds.top;
  const fraction = Math.max(0, Math.min(1, (pointerX - left) / (right - left)));
  const delta = event.deltaMode === 0 ? event.deltaY : Math.sign(event.deltaY) * 100;
  const scale = Math.exp(Math.max(-0.35, Math.min(0.35, delta * 0.002)));
  const nextCount = Math.min(length, Math.max(5, Math.round(count * scale)));
  if (nextCount === count) return;

  // Keep the same trade or candle under the cursor after changing the scale.
  const oldIndex = Math.min(count - 1, Math.floor(fraction * count));
  const newIndex = Math.min(nextCount - 1, Math.floor(fraction * nextCount));
  const start = Math.max(0, Math.min(length - nextCount, end - count + oldIndex - newIndex));
  visibleCount = nextCount;
  offsetFromLatest = length - start - nextCount;
  draw(data.chart);
}, {passive: false});

chart.addEventListener("dblclick", () => {
  resetZoom();
  draw(data?.chart || []);
});

chart.style.touchAction = "pan-y";
chart.style.cursor = "crosshair";
chart.addEventListener("pointerdown", event => {
  if (event.button !== 0 || !data?.chart.length) return;
  chart.setPointerCapture(event.pointerId);
  drag = {x: event.clientX, id: event.pointerId};
  chart.style.cursor = "grabbing";
});
chart.addEventListener("pointermove", event => {
  const bounds = chart.getBoundingClientRect();
  pointerX = event.clientX - bounds.left;
  pointerY = event.clientY - bounds.top;
  const rows = data?.chart || [];
  if (drag?.id === event.pointerId && rows.length) {
    const {left, right, count, end} = chartWindow(bounds.width, rows.length);
    const step = (right - left) / count;
    const shift = Math.round((event.clientX - drag.x) / step);
    offsetFromLatest = Math.max(0, Math.min(rows.length - count, rows.length - end + shift));
    drag.x += shift * step;
  }
  draw(rows);
});
chart.addEventListener("lostpointercapture", () => {
  drag = null;
  chart.style.cursor = "crosshair";
});
chart.addEventListener("pointerleave", () => {
  pointerX = null;
  pointerY = null;
  draw(data?.chart || []);
});
