"""Streamlit market view with a persistent interactive chart."""
from datetime import datetime
from html import escape
from pathlib import Path
from threading import Thread
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

import streamlit as st
import streamlit.components.v1 as components

from app.terminal import SYMBOLS, US_EASTERN, consume, snapshot

PAGE_TITLE = "Hệ thống theo dõi giá cổ phiếu và phân tích cảm xúc tin tức tài chính"
st.set_page_config(page_title=PAGE_TITLE, layout="wide")
chart = components.declare_component("nebula_chart", path=str(Path(__file__).parent / "terminal_web/chart"))
companies = dict(zip(SYMBOLS, ("Apple", "Microsoft", "NVIDIA", "Amazon", "Tesla")))
labels = {"positive": "Tích cực", "neutral": "Trung tính", "negative": "Tiêu cực"}
colors = {"positive": "#34d399", "neutral": "#a9b5cb", "negative": "#fb7185"}
local = ZoneInfo("Asia/Ho_Chi_Minh")


@st.cache_resource
def reader():
    worker = Thread(target=consume, daemon=True)
    worker.start()
    return worker


def timestamp(ms):
    return datetime.fromtimestamp(ms / 1000, local).strftime("%H:%M:%S %d/%m") if ms else "—"


def number(value):
    return f"{value:,.2f}" if value is not None else "—"


def select_symbol(ticker):
    st.session_state.symbol = ticker
    st.session_state.limit = 10
    st.session_state.filter = "all"


def reset_limit():
    st.session_state.limit = 10


def show_more():
    st.session_state.limit += 10


def market_status(result):
    current = datetime.fromtimestamp(result["now"] / 1000, US_EASTERN)
    day = current.date().isoformat()
    sessions = result["sessions"]
    if not sessions or not sessions[0]["date"] <= day <= sessions[-1]["date"]:
        return "Chưa có lịch phiên Mỹ"
    session = next((row for row in sessions if row["date"] == day), None)
    if session and session["open"] <= current.strftime("%H:%M") < session["close"]:
        return "Phiên chính Mỹ đang mở"
    return "Ngoài phiên chính Mỹ"


def render_news(result, ticker):
    articles = result["news"]
    left, right = st.columns([1.6, 1])
    with left.container(border=True, key="news_list"):
        st.subheader(f"Tin tài chính · {ticker}")
        choice = st.selectbox("Sắc thái", ["all", *labels], format_func=lambda key: labels.get(key, "Tất cả"),
                              label_visibility="collapsed", key="filter", on_change=reset_limit)
        selected = [item for item in articles if choice == "all" or item["sentiment_label"] == choice]
        limit = st.session_state.limit
        if not selected:
            st.caption("Chưa có tin phù hợp trong 7 ngày qua.")
        else:
            st.caption(f"Đang xem {min(limit, len(selected))}/{len(selected)} bài · Mới nhất trước")
        for item in selected[:limit]:
            label = item["sentiment_label"]
            title = escape(item.get("headline") or "Tin tài chính")
            url = item.get("url") or ""
            try:
                parsed = urlsplit(url)
                if parsed.scheme in ("http", "https") and parsed.hostname:
                    title = f'<a href="{escape(url)}" target="_blank" rel="noopener noreferrer">{title}</a>'
            except ValueError:
                pass
            st.markdown(f'<b style="color:{colors[label]}">{labels[label]} {item["sentiment"]:+.3f}</b> · {title}',
                        unsafe_allow_html=True)
            st.caption(f'{item.get("source") or "Alpaca"} · {timestamp(item["timestamp_ms"])}')
        if len(selected) > limit:
            st.button("Xem thêm", on_click=show_more, key="more")
    with right.container(border=True, key="news_stats"):
        st.subheader(f"Cảm xúc 7 ngày · {ticker}")
        st.caption(f'{timestamp(result["since"])} – {timestamp(result["now"])} · Giờ Việt Nam')
        total = len(articles)
        count_col, avg_col = st.columns(2)
        count_col.metric("Tổng số bài", total)
        mean = sum(row["sentiment"] for row in articles) / total if total else None
        avg_col.metric("VADER trung bình", f"{mean:+.3f}" if total else "—")
        if not total:
            st.caption("Chưa có bài trong khoảng này.")
            return
        for key, name in labels.items():
            count = sum(row["sentiment_label"] == key for row in articles)
            share = 100 * count / total
            st.markdown(f'<div class="stat-label">{name}<strong>{count} bài · {share:.1f}%</strong></div>'
                        f'<div class="track"><div style="background:{colors[key]};width:{share}%"></div></div>',
                        unsafe_allow_html=True)
        st.caption("Tính trên toàn bộ bài của mã này trong 7 ngày, kể cả khi lọc danh sách. "
                   "VADER chấm tiêu đề và tóm tắt tiếng Anh từ −1 đến +1.")


st.markdown("""<style>
[data-testid="stMainBlockContainer"] {
  max-width: 1550px;
  margin-inline: auto;
  padding: 3.6rem clamp(14px, 3vw, 44px) 2rem;
}
[data-testid="stMainBlockContainer"] h1 {
  font-size: clamp(1.55rem, 2.25vw, 2.15rem);
  line-height: 1.25;
  padding: .4rem 0 .15rem;
  text-wrap: balance;
}
[data-testid="stVerticalBlock"] {gap: .8rem}
[data-testid="stVerticalBlockBorderWrapper"]:has(> div > .st-key-price_chart),
[data-testid="stVerticalBlockBorderWrapper"]:has(> div > .st-key-news_list),
[data-testid="stVerticalBlockBorderWrapper"]:has(> div > .st-key-news_stats) {
  background: #11152b;
  border: 1px solid #29304a;
  border-radius: 18px;
  padding: clamp(12px, 1.35vw, 20px);
}
.st-key-quotes [data-testid="stHorizontalBlock"] {
  display: grid;
  grid-template-columns: repeat(5, minmax(0, 1fr));
  gap: clamp(8px, 1vw, 16px);
}
.st-key-quotes [data-testid="stColumn"],
.st-key-quotes [data-testid="stTooltipHoverTarget"] {
  width: 100% !important;
  min-width: 0 !important;
}
.st-key-quotes button {
  width: 100%;
  height: 104px;
  padding: 10px 5px;
  border: 1px solid #303955;
  border-radius: 16px;
  background: #11152b;
}
.st-key-quotes button[kind="primary"] {
  background: #241940;
  border-color: #a855f7;
  color: white;
}
.st-key-quotes button:hover {border-color: #b479ff}
.st-key-quotes button p {
  font-size: clamp(13px, 1.08vw, 16px);
  line-height: 1.65;
  font-variant-numeric: tabular-nums;
}
.st-key-price_chart [data-testid="stHorizontalBlock"]:has(.st-key-period) {
  display: grid;
  grid-template-columns: minmax(0, 1fr) auto;
  align-items: center;
  gap: 10px;
}
.st-key-price_chart [data-testid="stColumn"] {width: 100% !important; min-width: 0 !important}
[data-testid="stHeading"] [data-testid="stMarkdownContainer"] {margin-bottom: 0}
.st-key-price_chart h3 {padding: 0; line-height: 1.3}
.st-key-period [data-testid="stButtonGroup"] {display: flex; justify-content: flex-end}
.st-key-period [data-testid="stButtonGroup"] > div:has(button) {
  display: flex;
  justify-content: flex-end;
  align-items: center;
  flex-wrap: nowrap;
  max-width: 100%;
  padding: 4px;
  margin: 0;
  gap: 3px;
  border-radius: 999px;
  background: #090e21;
  border: 1px solid #313957;
}
.st-key-period [data-testid="stButtonGroup"] button {
  border: 1px solid transparent !important;
  border-radius: 999px !important;
  min-width: 0;
  min-height: 30px;
  margin: 0 !important;
  padding: 4px clamp(9px, 1vw, 16px);
  background: transparent;
  color: #bac4da;
}
.st-key-period [data-testid="stButtonGroup"] button:hover {background: #282043; color: white}
.st-key-period [data-testid="stButtonGroup"] button:is([aria-pressed="true"],[aria-selected="true"],[kind*="Active"],[data-testid*="Active"]) {
  background: #7135c3;
  border-color: #aa72f6 !important;
  color: white;
}
@media (max-width: 900px) {
  .st-key-quotes [data-testid="stHorizontalBlock"] {grid-template-columns: repeat(6, minmax(0, 1fr))}
  .st-key-quotes [data-testid="stColumn"] {grid-column: span 2}
  .st-key-quotes [data-testid="stColumn"]:nth-child(n+4) {grid-column: span 3}
}
@media (max-width: 670px) {
  .st-key-price_chart [data-testid="stHorizontalBlock"]:has(.st-key-period) {grid-template-columns: minmax(0, 1fr)}
  .st-key-period [data-testid="stButtonGroup"] button {padding: 3px clamp(5px, 1.8vw, 10px)}
  .st-key-quotes [data-testid="stHorizontalBlock"] {grid-template-columns: repeat(2, minmax(0, 1fr))}
  .st-key-quotes [data-testid="stColumn"]:nth-child(n) {grid-column: span 1}
  .st-key-quotes [data-testid="stColumn"]:last-child {grid-column: span 2}
  .st-key-quotes button {height: 90px}
}
a {color:#dbeafe!important}
.track {height:11px;background:#28304a;border-radius:8px;overflow:hidden;margin:6px 0 12px}
.track div {height:100%;border-radius:8px}
.stat-label {display:flex;justify-content:space-between;gap:6px;flex-wrap:wrap}
.st-key-more button {min-height:40px}
</style>""", unsafe_allow_html=True)
st.session_state.setdefault("symbol", "AAPL")
st.session_state.setdefault("limit", 10)
st.title(PAGE_TITLE)
st.caption("Alpaca · Giờ Việt Nam · Giao diện làm mới mỗi giây. Độ trễ phụ thuộc nguồn và quá trình xử lý.")
worker = reader()


@st.fragment(run_every="1s")
def market():
    if not worker.is_alive():
        st.error("Luồng dữ liệu đã dừng. Hãy tải lại ứng dụng sau khi kết nối lại.")
        return
    ticker = st.session_state.symbol
    status = st.empty()
    cards = st.container(key="quotes")
    with st.container(border=True, key="price_chart"):
        heading, controls = st.columns([1.5, 1])
        heading.subheader(f"{ticker} · {companies[ticker]}")
        period = controls.segmented_control("Khung thời gian", ["Tick", "1s", "5s", "1m", "5m", "1D"],
                                            default="1s", key="period", label_visibility="collapsed") or "1s"
        result = snapshot(ticker, period.lower())
        chart(chart=result["chart"], symbol=ticker, period=period.lower(), key="stock-chart")
        st.caption("Rê chuột để xem giá và khối lượng · Giữ chuột trái và kéo ngang để xem lịch sử · "
                   "Cuộn để thu phóng · Nhấp đúp để về giá mới nhất")
    status.caption(f"{market_status(result)} · % thay đổi so với giá đóng cửa phiên chính trước ngày ghi nhận giá.")
    for col, quote in zip(cards.columns(5), result["table"]):
        bar, name = quote["bar"], quote["symbol"]
        price = number(bar.get("close_price"))
        previous = quote["previous"]
        change = f'{(bar["close_price"] / previous - 1) * 100:+.2f}%' if previous else "—"
        reference = f'{number(previous)} USD · {quote["prior_date"]}' if previous else "—"
        col.button(f"**{name} · {companies[name]}**  \n{price} USD · {change}  \n{timestamp(bar.get('timestamp_ms'))}",
                   key=name, use_container_width=True, type="primary" if ticker == name else "secondary", on_click=select_symbol,
                   args=(name,), help=f"Đóng cửa phiên trước · {reference}")
    render_news(result, ticker)


market()
