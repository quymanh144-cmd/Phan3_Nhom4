"""Galaxy UI: one read-only portal for market, news and infrastructure monitoring."""
import html
import json
import os
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import urlopen
import uuid

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from confluent_kafka import Consumer, KafkaException
from confluent_kafka.admin import AdminClient

SYMBOLS = ("AAPL", "MSFT", "NVDA", "AMZN", "TSLA")
COMPANIES = {"AAPL": "Apple", "MSFT": "Microsoft", "NVDA": "NVIDIA", "AMZN": "Amazon", "TSLA": "Tesla"}
TOPICS = ["price-analytics", "price-sma50", "news-analytics"]
ALL_TOPICS = ["stock-prices", "market-news", *TOPICS]
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
FLINK_REST = os.getenv("FLINK_REST_URL", "http://jobmanager:8081").rstrip("/")
COLORS = {"positive": "#34D399", "neutral": "#94A3B8", "negative": "#FB7185"}
LABELS = {"positive": "Tích cực", "neutral": "Trung tính", "negative": "Tiêu cực"}
FONT = "Inter, Segoe UI, Arial, sans-serif"

st.set_page_config(page_title="Nebula · Cổ phiếu & Tin tức", page_icon=":material/monitoring:", layout="wide")
st.markdown(f"<style>{Path(__file__).with_name('galaxy.css').read_text(encoding='utf-8')}</style>", unsafe_allow_html=True)


def esc(value):
    return html.escape(str(value), quote=True)


def markup(value):
    st.markdown(value, unsafe_allow_html=True)


def heading(title, subtitle, tag=""):
    markup(f'<div class="panel-head"><div><h3>{esc(title)}</h3><p>{esc(subtitle)}</p></div>'
           + (f'<span class="panel-tag">{esc(tag)}</span>' if tag else "") + "</div>")


def blank(title, description, big=False):
    markup(f'<div class="empty{" big" if big else ""}"><div class="empty-icon">◇</div>'
           f'<strong>{esc(title)}</strong><span>{esc(description)}</span></div>')


def format_value(value, fmt="{:,.0f}"):
    if value is None or pd.isna(value):
        return "—"
    return fmt.format(value)


def connect():
    # Preserve the v0.1 reader: independent per browser session, earliest offset, no commits.
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": f"streamlit-{uuid.uuid4().hex}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "allow.auto.create.topics": False,
    })
    consumer.subscribe(TOPICS)
    return consumer


if "consumer" not in st.session_state:
    st.session_state.consumer = connect()
    st.session_state.records = {t: {} for t in TOPICS}


def upsert(topic, row):
    if not all(k in row for k in ("symbol", "run_id", "mode")):
        return
    key = (row["run_id"], row["symbol"], row.get("article_id") if topic == "news-analytics" else row.get("timestamp_ms"))
    store = st.session_state.records[topic]
    store[key] = row
    if len(store) > 20000:
        store.pop(next(iter(store)))


def poll_records():
    errors = []
    try:
        for msg in st.session_state.consumer.consume(num_messages=20000, timeout=0.5):
            if msg.error():
                errors.append(f"Kafka: {msg.error()}")
                continue
            try:
                upsert(msg.topic(), json.loads(msg.value()))
            except (ValueError, TypeError, AttributeError, KeyError):
                errors.append("Đã bỏ qua một bản tin JSON không hợp lệ.")
    except KafkaException as exc:
        errors.append(f"Chưa đọc được broker: {exc}")
    return list(dict.fromkeys(errors))


def table(topic, mode):
    return pd.DataFrame([x for x in st.session_state.records[topic].values() if x["mode"] == mode])


def select_run(mode, choose_run):
    prices, sma50, news = (table(t, mode) for t in TOPICS)
    frames = [x for x in (prices, sma50, news) if not x.empty]
    if not frames:
        return None, prices, news
    candidates = prices if not prices.empty else news if not news.empty else sma50
    recency = "ingested_ms" if "ingested_ms" in candidates else "timestamp_ms"
    runs = candidates.groupby("run_id")[recency].max().sort_values(ascending=False)
    selected = runs.index[0]
    if choose_run:
        selected = st.selectbox("Phiên dữ liệu", runs.index.tolist(), key=f"run-select-{mode}")
    prices = prices[prices.run_id == selected].copy() if not prices.empty else prices
    sma50 = sma50[sma50.run_id == selected].copy() if not sma50.empty else sma50
    news = news[news.run_id == selected].copy() if not news.empty else news
    if not prices.empty:
        if not sma50.empty:
            cols = ["symbol", "run_id", "timestamp_ms", "samples50", "sma50"]
            prices = prices.merge(sma50[cols], how="left", on=["symbol", "run_id", "timestamp_ms"])
        prices["time"] = pd.to_datetime(prices.timestamp_ms, unit="ms", utc=True).dt.tz_convert("Asia/Ho_Chi_Minh")
        prices.sort_values("timestamp_ms", inplace=True)
    if not news.empty:
        news.sort_values("ingested_ms", inplace=True)
        news["published"] = pd.to_datetime(news.timestamp_ms, unit="ms", utc=True).dt.tz_convert("Asia/Ho_Chi_Minh")
        news["received"] = pd.to_datetime(news.ingested_ms, unit="ms", utc=True).dt.tz_convert("Asia/Ho_Chi_Minh")
    return selected, prices, news


def read_flink(path):
    # Read-only GET, confined to Flink's service DNS in Docker; overridable for local development.
    with urlopen(FLINK_REST + path, timeout=1.5) as response:
        return json.load(response)


@st.cache_data(ttl=10, show_spinner=False)
def infrastructure():
    """Sample independently; no topic creation, message writes or job mutations."""
    result = {"broker_ok": False, "broker_error": None, "topics": [], "broker_count": None,
              "flink_ok": False, "flink_error": None, "jobs_error": None, "overview": {}, "jobs": None}
    try:
        meta = AdminClient({"bootstrap.servers": BOOTSTRAP, "allow.auto.create.topics": False,
                            "socket.timeout.ms": 1500}).list_topics(timeout=1.5)
        result["broker_ok"] = True
        result["broker_count"] = len(meta.brokers)
        for topic in ALL_TOPICS:
            info = meta.topics.get(topic)
            valid = info is not None and info.error is None
            result["topics"].append({"Topic": topic, "Phân vùng": len(info.partitions) if valid else None,
                                     "Trạng thái": "Có sẵn" if valid else "Chưa tìm thấy"})
    except Exception as exc:
        result["broker_error"] = str(exc)
    try:
        result["overview"] = read_flink("/overview")
        result["flink_ok"] = True
        try:
            result["jobs"] = read_flink("/jobs/overview").get("jobs", [])
        except Exception as exc:
            result["jobs_error"] = str(exc)
    except Exception as exc:
        result["flink_error"] = str(exc)
    return result


def market_summary(prices, news):
    rows = []
    for symbol in SYMBOLS:
        quotes = prices[prices.symbol == symbol] if not prices.empty else prices
        articles = news[news.symbol == symbol] if not news.empty else news
        row = {"Mã": symbol, "Công ty": COMPANIES[symbol], "Giá": None, "Thay đổi": None,
               "Thấp": None, "Cao": None, "Khối lượng": None, "Giờ giá": "—",
               "Tin tích cực": 0, "Tin trung tính": 0, "Tin tiêu cực": 0}
        if not quotes.empty:
            last = quotes.iloc[-1]
            market_days = quotes.time.dt.tz_convert("America/New_York").dt.date
            latest_day = market_days.iloc[-1]
            day = quotes[market_days == latest_day]
            prior_day = quotes[market_days < latest_day]
            change = (last.close_price / prior_day.iloc[-1].close_price - 1) * 100 if not prior_day.empty else None
            row.update({"Giá": last.close_price, "Thay đổi": change,
                        "Thấp": day.low_price.min(), "Cao": day.high_price.max(),
                        "Khối lượng": int(day.volume.sum()), "Giờ giá": last.time.strftime("%H:%M %d/%m")})
        if not articles.empty:
            counts = articles.sentiment_label.value_counts()
            row.update({f"Tin {title.lower()}": int(counts.get(label, 0)) for label, title in LABELS.items()})
        rows.append(row)
    st.subheader("Bảng giá 5 cổ phiếu")
    st.dataframe(pd.DataFrame(rows), hide_index=True, use_container_width=True, column_config={
        "Giá": st.column_config.NumberColumn("Giá gần nhất", format="$%.2f"),
        "Thay đổi": st.column_config.NumberColumn("So với ngày trước", format="%+.2f%%"),
        "Thấp": st.column_config.NumberColumn("Thấp nhất", format="$%.2f"),
        "Cao": st.column_config.NumberColumn("Cao nhất", format="$%.2f"),
        "Khối lượng": st.column_config.NumberColumn("Khối lượng (CP)", format="%d"),
    })
    st.caption("So sánh với giá cuối ngày giao dịch trước có dữ liệu. Cao, thấp và khối lượng "
               "tính trên các phút đã nhận trong ngày giao dịch gần nhất theo giờ New York.")


def chart_style(fig, height, *, legend=False):
    fig.update_layout(
        height=height, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family=FONT, size=11, color="#A9B5CB"),
        margin=dict(l=62 if legend else 48, r=20, t=38 if legend else 14, b=37),
        showlegend=legend,
        legend=dict(orientation="h", x=0, y=1.02, xanchor="left", yanchor="bottom", font=dict(size=11)),
        hoverlabel=dict(bgcolor="#171D36", bordercolor="#7C3AED", font=dict(color="#E2E8F0", family=FONT)),
        xaxis=dict(automargin=True, gridcolor="rgba(148,163,184,.10)", linecolor="rgba(148,163,184,.15)", zeroline=False),
        yaxis=dict(automargin=True, gridcolor="rgba(148,163,184,.10)", linecolor="rgba(148,163,184,.15)", zeroline=False),
    )
    return fig


def plot(fig, key):
    st.plotly_chart(fig, use_container_width=True, key=key, theme=None,
                    config={"displaylogo": False, "responsive": True, "displayModeBar": False})


def render_price(p, symbol, mode, run, detailed):
    with st.container(border=True, key="price-panel"):
        heading(f"{COMPANIES[symbol]} · {symbol}", "Giá cổ phiếu (USD) · Mỗi điểm là giá cuối một phút")
        if p.empty:
            blank("Chưa có giá", "Giá sẽ xuất hiện khi có dữ liệu cho cổ phiếu này.", True)
            return
        fig = go.Figure()
        if detailed:
            fig.add_trace(go.Candlestick(x=p.time, open=p.open_price, high=p.high_price,
                                         low=p.low_price, close=p.close_price, name="Giá theo phút"))
            for field, color in (("sma20", "#A855F7"), ("sma50", "#22D3EE")):
                if field in p and p[field].notna().any():
                    fig.add_scatter(x=p.time, y=p[field], name=field.upper(), line=dict(color=color))
        else:
            fig.add_scatter(x=p.time, y=p.close_price, mode="lines+markers", name="Giá",
                            line=dict(color="#22D3EE", width=2.5), marker=dict(size=4),
                            hovertemplate="$%{y:,.2f}<extra></extra>")
        chart_style(fig, 340, legend=detailed)
        fig.update_layout(xaxis_rangeslider_visible=False, yaxis_tickprefix="$",
                          hovermode="x unified", uirevision=f"price-{symbol}-{run}-{detailed}")
        plot(fig, "price-chart")
        last = p.iloc[-1]
        st.caption(f"Giá lúc {last.time:%H:%M %d/%m/%Y} (giờ Việt Nam) · "
                   f"Khối lượng phút gần nhất: {format_value(last.volume)} cổ phiếu")
        if detailed:
            vol = go.Figure(go.Bar(x=p.time, y=p.volume, marker_color="#22D3EE"))
            plot(chart_style(vol, 140).update_layout(yaxis_title="Khối lượng"), "volume-chart")
            st.download_button("Tải dữ liệu giá (CSV)", p.to_csv(index=False).encode("utf-8-sig"),
                               file_name=f"{mode}-{symbol}-{run}-prices.csv", mime="text/csv")


def render_sentiment(n):
    with st.container(border=True, key="sentiment-panel"):
        heading("Sắc thái tin tức", "Phân loại theo nội dung tin tiếng Anh")
        if n.empty:
            blank("Chưa có tin", "Khi có tin về cổ phiếu này, kết quả sẽ xuất hiện tại đây.")
            return
        latest = n.sort_values("published").iloc[-1]
        st.metric("Tin mới nhất", LABELS.get(latest.sentiment_label, "Chưa phân loại"))
        counts = n.sentiment_label.value_counts()
        for label, title in LABELS.items():
            count = int(counts.get(label, 0))
            st.write(f"**{title}** · {count} tin")
            st.progress(count / len(n))
        st.caption(f"Tổng cộng {len(n)} tin về cổ phiếu này. Điểm VADER từ −1 đến +1 "
                   "phản ánh sắc thái nội dung tiếng Anh.")


def render_news(n, symbol, mode, run):
    with st.container(border=True, key="news-panel"):
        heading("Tin tức tài chính", f"Các bài viết liên quan đến {COMPANIES[symbol]}")
        if n.empty:
            blank("Chưa có bản tin", "Bạn có thể chọn cổ phiếu khác để xem tin.")
            return
        sentiment = st.selectbox("Lọc theo sắc thái", ["all", *LABELS],
                                 format_func=lambda value: LABELS.get(value, "Tất cả"))
        display = n.sort_values("published", ascending=False)
        if sentiment != "all":
            display = display[display.sentiment_label == sentiment]
        if display.empty:
            st.caption("Chưa có bản tin thuộc nhóm này.")
            return
        limit = st.selectbox("Số tin hiển thị", [5, 10, 20])
        for row in display.head(limit).itertuples(index=False):
            label = LABELS.get(row.sentiment_label, "Chưa phân loại")
            published = row.published.strftime("%H:%M %d/%m/%Y") if pd.notna(row.published) else "Chưa rõ giờ đăng"
            markup(f'<h4>{esc(row.headline or "Bản tin tài chính")}</h4>'
                   f'<p>{esc(row.source or "Chưa rõ nguồn")} · {esc(published)} · '
                   f'<b style="color:{COLORS.get(row.sentiment_label, "#94A3B8")}">{esc(label)}</b>'
                   f' · Điểm {format_value(row.sentiment, "{:+.2f}")}</p>')
            url = getattr(row, "url", "")
            url = url if isinstance(url, str) else ""
            try:
                parsed = urlsplit(url)
                is_article_url = parsed.scheme in ("http", "https") and bool(parsed.hostname)
            except ValueError:
                is_article_url = False
            if mode == "live" and is_article_url:
                st.link_button("Đọc bài gốc", url)
            st.divider()
        st.download_button("Tải danh sách tin (CSV)", display.to_csv(index=False).encode("utf-8-sig"),
                           file_name=f"{mode}-{symbol}-{run}-news.csv", mime="text/csv")


def hero(title, description, status, state="wait"):
    markup(f'<div class="hero"><div><div class="eyebrow">Nebula / Stock &amp; News</div>'
           f'<h1>{esc(title)}</h1><p>{esc(description)}</p></div>'
           f'<div class="status-pill"><span class="status-dot {state}"></span>{esc(status)}</div></div>')


def render_system():
    data = infrastructure()
    overview = data["overview"]
    running = overview.get("jobs-running")
    hero("Giám sát hệ thống", "Theo dõi broker, topic Kafka và tác vụ Flink trong một giao diện.",
         "Broker & Flink kết nối" if data["broker_ok"] and data["flink_ok"] else "Cần kiểm tra kết nối",
         "ok" if data["broker_ok"] and data["flink_ok"] else "wait")
    for col, label, value in zip(st.columns(4), ["Kafka topics", "Flink jobs RUNNING", "TaskManagers", "Slots khả dụng"],
                                [f"{sum(t['Trạng thái'] == 'Có sẵn' for t in data['topics'])}/{len(ALL_TOPICS)}" if data["broker_ok"] else "—",
                                 format_value(running), format_value(overview.get("taskmanagers")),
                                 (f"{overview.get('slots-available')}/{overview.get('slots-total')}" if overview.get("slots-available") is not None and overview.get("slots-total") is not None else "—")]):
        col.metric(label, value)
    with st.container(border=True, key="flow-panel"):
        heading("Luồng xử lý", "Kiến trúc kết nối; trạng thái lấy trực tiếp từ Kafka và Flink")
        stages = [("01", "Producer", "Alpaca / demo · không giám sát tiến trình riêng"),
                  ("02", "Redpanda", "Broker kết nối" if data["broker_ok"] else "Chưa kết nối broker"),
                  ("03", "Apache Flink", f"{running} job RUNNING" if running is not None else "Chưa đọc trạng thái"),
                  ("04", "Nebula", "Dashboard · đọc output Kafka")]
        markup('<div class="pipeline">' + "".join(f'<div class="stage"><i>{esc(num)}</i><strong>{esc(name)}</strong><p>{esc(desc)}</p></div>' for num, name, desc in stages) + '</div>')
    left, right = st.columns([1, 1.15])
    with left:
        with st.container(border=True, key="broker-panel"):
            heading("Redpanda · Kafka", "Danh sách 5 topic của pipeline", f"{data['broker_count']} broker" if data["broker_ok"] else "Chưa kết nối")
            if data["broker_ok"]:
                st.dataframe(pd.DataFrame(data["topics"]), hide_index=True, use_container_width=True,
                             column_config={"Phân vùng": st.column_config.NumberColumn("Phân vùng", format="%d")})
            else:
                blank("Không đọc được metadata", "Kiểm tra broker và kết nối mạng nội bộ.")
                if data["broker_error"]:
                    st.caption(data["broker_error"])
    with right:
        with st.container(border=True, key="flink-panel"):
            heading("Apache Flink", "Tác vụ xử lý streaming · REST API", str(overview.get("flink-version") or "Kết nối") if data["flink_ok"] else "Chưa kết nối")
            if not data["flink_ok"]:
                blank("Không đọc được Flink", "Kiểm tra JobManager.")
                if data["flink_error"]:
                    st.caption(data["flink_error"])
            elif data["jobs_error"]:
                st.warning("Đã kết nối Flink, nhưng chưa đọc được danh sách job.")
                st.caption(data["jobs_error"])
            elif data["jobs"]:
                jobs = [{"Tên job": j.get("name"), "Trạng thái": j.get("state"), "Job ID": j.get("jid")} for j in data["jobs"]]
                st.dataframe(pd.DataFrame(jobs), hide_index=True, use_container_width=True)
            else:
                blank("Chưa có tác vụ Flink", "Gửi SQL job một lần sau khi đã khởi tạo topic.")
    with st.expander("Kiểm tra và vận hành nâng cao"):
        st.caption("Dashboard giám sát chỉ đọc. Khi cần quản trị chi tiết, vẫn có thể mở công cụ gốc.")
        st.markdown("[Redpanda Console](http://localhost:8080) · [Flink Web UI](http://localhost:8081)")
        st.caption("Trạng thái làm mới tối đa mỗi 10 giây. Không tự khởi động, hủy job hoặc thay đổi topic.")


with st.sidebar:
    st.header("Nebula")
    mode = st.radio("Nguồn dữ liệu", ["live", "demo"],
                    format_func=lambda value: "Thị trường · Alpaca" if value == "live" else "Dữ liệu minh họa")
    with st.expander("Tùy chọn nâng cao"):
        show_system = st.checkbox("Xem trạng thái kỹ thuật")
        detailed = st.checkbox("Xem biểu đồ nến và đường trung bình")
        choose_run = st.checkbox("Chọn phiên dữ liệu")


@st.fragment(run_every="2s")
def render():
    if show_system:
        render_system()
        return
    errors = poll_records()
    hero("Cổ phiếu & tin tức", "Theo dõi giá và sắc thái tin tức của 5 cổ phiếu Mỹ.",
         "Dữ liệu Alpaca" if mode == "live" else "Dữ liệu minh họa",
         "ok" if not errors else "wait")
    if mode == "demo":
        st.info("Giá và tin tức dưới đây là dữ liệu mô phỏng.")
    else:
        st.caption("Dữ liệu lịch sử và cập nhật theo phút từ Alpaca. Ngoài giờ giao dịch, giá có thể giữ nguyên.")
    selected, prices, news = select_run(mode, choose_run)
    if selected is None:
        message = "Đang chờ giá và tin tức." if not errors else "Nguồn dữ liệu hiện chưa kết nối được."
        st.info(message)
    if errors:
        with st.expander("Chi tiết kết nối"):
            for message in errors:
                st.caption(message)
    market_summary(prices, news)
    symbol = st.selectbox("Xem chi tiết cổ phiếu", SYMBOLS,
                          format_func=lambda value: f"{COMPANIES[value]} · {value}")
    p = prices[prices.symbol == symbol] if not prices.empty else prices
    n = news[news.symbol == symbol] if not news.empty else news
    left, right = st.columns([2.2, 1])
    with left:
        render_price(p, symbol, mode, selected, detailed)
    with right:
        render_sentiment(n)
    render_news(n, symbol, mode, selected)
    st.caption("Mọi thời điểm hiển thị theo giờ Việt Nam.")


render()
