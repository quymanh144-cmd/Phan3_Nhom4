const symbols = {AAPL:"Apple", MSFT:"Microsoft", NVDA:"NVIDIA", AMZN:"Amazon", TSLA:"Tesla"};
const labels = {positive:"Tích cực", neutral:"Trung tính", negative:"Tiêu cực"};
const color = {positive:"up", negative:"down", neutral:""};
const byId = id => document.getElementById(id);
const money = new Intl.NumberFormat("en-US", {minimumFractionDigits:2, maximumFractionDigits:2});
const date = new Intl.DateTimeFormat("vi-VN", {timeZone:"Asia/Ho_Chi_Minh", day:"2-digit", month:"2-digit", hour:"2-digit", minute:"2-digit", second:"2-digit"});
const clock = new Intl.DateTimeFormat("vi-VN", {timeZone:"Asia/Ho_Chi_Minh", hour:"2-digit", minute:"2-digit", second:"2-digit"});
const fmt = value => Number.isFinite(value) ? money.format(value) : "—";
const node = (tag, text, cls) => {
  const el = document.createElement(tag);
  if (text != null) el.textContent = text;
  if (cls) el.className = cls;
  return el;
};
let symbol = "AAPL", data, busy = false;
let period = "1s";
const periods = { tick: "Từng giao dịch", "1s": "Nến 1 giây", "1m": "Nến 1 phút", "5m": "Nến 5 phút", "1d": "Nến ngày" };
const dayLabel = new Intl.DateTimeFormat("vi-VN", { timeZone: "America/New_York", day: "2-digit", month: "2-digit", year: "numeric" });
const periodButtons = document.querySelectorAll("#periods button");
for (const button of periodButtons) {
  button.setAttribute("aria-pressed", button.dataset.period === period);
  button.addEventListener("click", () => {
    if (period === button.dataset.period) return;
    period = button.dataset.period;
    for (const item of periodButtons) item.setAttribute("aria-pressed", item === button);
    resetZoom();
    data = undefined;
    byId("chart-title").textContent = symbol + " · " + periods[period];
    byId("chart-time").textContent = "";
    byId("legend").hidden = period === "tick";
    draw([]);
    refresh();
  });
}
const cards = {};
for (const [ticker, company] of Object.entries(symbols)) {
  const button = node("button");
  button.append(node("span", ticker + " · " + company), node("strong", "—"), node("span", "—"));
  button.onclick = () => {
    if (ticker === symbol) return;
    symbol = ticker;
    data = undefined;
    for (const [item, card] of Object.entries(cards)) card.setAttribute("aria-pressed", item === ticker);
    resetZoom();
    byId("chart-time").textContent = "";
    draw([]);
    renderNews([]);
    byId("chart-title").textContent = ticker + " · Đang tải";
    refresh();
  };
  button.setAttribute("aria-pressed", ticker === symbol);
  cards[ticker] = button;
  byId("cards").append(button);
}

function renderNews(articles) {
  const filter = byId("filter").value;
  byId("news-title").textContent = "Tin tức · " + symbol;
  const list = articles.filter(row => !filter || row.sentiment_label === filter).slice(0,10);
  byId("news").replaceChildren(...list.map(row => {
    const item = node("li"), label = row.sentiment_label;
    const title = node("span", row.headline || "Bản tin tài chính");
    try {
      const url = new URL(row.url);
      if (["https:", "http:"].includes(url.protocol)) {
        const link = node("a", title.textContent);
        link.href = url.href; link.target = "_blank"; link.rel = "noopener noreferrer";
        title.replaceChildren(link);
      }
    } catch {}
    item.append(node("strong", (labels[label] || "Chưa phân loại") + " " + row.sentiment.toFixed(2) + " · ", color[label]),
                title, node("small", (row.source || "Alpaca") + " · " + date.format(row.timestamp_ms)));
    return item;
  }));
  if (!list.length) byId("news").append(node("li","Chưa có tin phù hợp."));
  const summary = byId("sentiment");
  summary.replaceChildren();
  if (!articles.length) { summary.append(node("p","Chưa có dữ liệu cảm xúc.")); return; }
  for (const [key, label] of Object.entries(labels)) {
    const count = articles.filter(row => row.sentiment_label === key).length;
    const group = node("div", null, "sentiment-row");
    const progress = node("progress");
    progress.max = articles.length; progress.value = count;
    progress.setAttribute("aria-label", label);
    group.append(node("strong", label + " · " + count + "/" + articles.length, color[key]),progress);
    summary.append(group);
  }
}
function render(snapshot) {
  const rows = snapshot.table.map(({symbol:ticker,bar,period,previous}) => {
    const change = previous ? (bar.close_price/previous-1)*100 : null;
    const delta = change == null ? "—" : (change>0?"+":"") + change.toFixed(3) + "%";
    const cls = change > 0 ? "up" : change < 0 ? "down" : "";
    const [,price,sub] = cards[ticker].children;
    price.textContent = fmt(bar.close_price);
    sub.className = cls;
    sub.textContent = delta + (bar.timestamp_ms ? " · " + period : "");
    const row = node("tr");
    row.append(node("th",ticker),node("td",fmt(bar.close_price)),node("td",delta,cls),
      node("td",period === "1s" ? fmt(bar.sma20) : "—"),node("td",period === "1s" ? fmt(bar.sma50) : "—"),
      node("td",bar.volume?.toLocaleString("vi-VN") ?? "—"),node("td",bar.timestamp_ms ? date.format(bar.timestamp_ms)+" · "+period : "—"));
    row.firstChild.scope = "row";
    return row;
  });
  byId("quotes").replaceChildren(...rows);
  const latest = snapshot.chart.at(-1);
  byId("chart-title").textContent = symbol + " · " + symbols[symbol] + " · " + periods[period];
  byId("chart-time").textContent = latest
    ? (period === "1d" ? "Ngày giao dịch tại Mỹ " + dayLabel.format(latest.timestamp_ms) : "Giá lúc " + date.format(latest.timestamp_ms))
    : "Chưa có dữ liệu cho khung này";
  draw(snapshot.chart);
  renderNews(snapshot.news);
}
async function refresh() {
  if (busy) return;
  busy = true;
  const selected = symbol, requestedPeriod = period;
  try {
    const response = await fetch("/api/market?symbol=" + selected + "&period=" + requestedPeriod, {signal:AbortSignal.timeout(3000)});
    if (!response.ok) throw new Error(response.status);
    const snapshot = await response.json();
    if (selected !== symbol || requestedPeriod !== period) return;
    byId("status").textContent = snapshot.table.some(row => row.bar.timestamp_ms) ? "Tự cập nhật mỗi giây" : "Đang chờ dữ liệu Flink";
    if (JSON.stringify(snapshot) !== JSON.stringify(data)) { data = snapshot; render(data); }
  } catch { byId("status").textContent = "Mất kết nối · Đang thử lại"; }
  finally { busy = false; if (selected !== symbol || requestedPeriod !== period) refresh(); }
}
byId("filter").onchange = () => renderNews(data?.news || []);
window.addEventListener("resize", () => draw(data?.chart || []));
refresh();
setInterval(refresh,1000);
