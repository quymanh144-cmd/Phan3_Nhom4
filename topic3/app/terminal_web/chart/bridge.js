const byId = id => document.getElementById(id);
const date = new Intl.DateTimeFormat("vi-VN", {timeZone:"Asia/Ho_Chi_Minh", day:"2-digit", month:"2-digit", hour:"2-digit", minute:"2-digit", second:"2-digit"});
const clock = new Intl.DateTimeFormat("vi-VN", {timeZone:"Asia/Ho_Chi_Minh", hour:"2-digit", minute:"2-digit", second:"2-digit"});
const periods = { tick: "Từng giao dịch", "1s": "Nến 1 giây", "5s": "Nến 5 giây", "1m": "Nến 1 phút", "5m": "Nến 5 phút", "1d": "Nến ngày" };
const dayLabel = new Intl.DateTimeFormat("vi-VN", { timeZone: "America/New_York", day: "2-digit", month: "2-digit", year: "numeric" });
let data, symbol, period;

function send(type, values) {
  window.parent.postMessage({isStreamlitMessage: true, type, ...values}, "*");
}
window.addEventListener("message", event => {
  if (event.source !== window.parent || event.data.type !== "streamlit:render") return;
  const args = event.data.args;
  if (symbol !== args.symbol || period !== args.period) resetZoom();
  symbol = args.symbol;
  period = args.period;
  data = args;
  draw(data.chart);
});
window.addEventListener("load", () => {
  send("streamlit:componentReady", {apiVersion: 1});
  new ResizeObserver(() => {
    send("streamlit:setFrameHeight", {height: document.body.offsetHeight + 2});
    draw(data?.chart || []);
  }).observe(document.body);
});
