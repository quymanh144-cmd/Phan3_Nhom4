"""Local stock terminal served from Flink output topics."""
import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock, Thread
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

from confluent_kafka import Consumer
from app.core import SYMBOLS, now_ms

TOPICS = ("second-analytics", "price-analytics", "news-analytics", "second-sma50", "chart-analytics")
records = {topic: {symbol: {} for symbol in SYMBOLS} for topic in TOPICS}
US_EASTERN = ZoneInfo("America/New_York")
for period in ("tick", "1d"):
    records[period] = {symbol: {} for symbol in SYMBOLS}
lock = Lock()
assets = Path(__file__).with_name("terminal_web")


def consume():
    consumer = Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "localhost:19092"),
        "group.id": f"stock-terminal-{uuid4().hex}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe(list(TOPICS))
    while True:
        batch = consumer.consume(3000, timeout=0.25)
        with lock:
            for message in batch:
                if message.error():
                    continue
                topic = message.topic()
                try:
                    row = json.loads(message.value())
                except (ValueError, TypeError):
                    continue
                if topic in ("price-analytics", "news-analytics") and row.get("mode") != "live":
                    continue
                if row.get("mode", "live") != "live" or row.get("feed") == "synthetic":
                    continue
                if row.get("source") == "synthetic" or row.get("symbol") not in SYMBOLS:
                    continue
                kind = row.get("kind") if topic == "chart-analytics" else topic
                if kind not in records:
                    continue
                store = records[kind][row["symbol"]]
                key = row["timestamp_ms"]
                if kind == "news-analytics":
                    key = row["article_id"]
                elif kind == "tick":
                    key = (row["timestamp_ms"] // 1000, row["venue"], row["trade_id"])
                elif kind == "1d":
                    key = datetime.fromtimestamp(key / 1000, US_EASTERN).date()
                if key not in store or row["ingested_ms"] >= store[key]["ingested_ms"]:
                    store[key] = row
                if kind != "news-analytics" and len(store) > 4000:
                    for old_key in sorted(store, key=lambda item: store[item]["timestamp_ms"])[:1000]:
                        del store[old_key]


def aggregate(rows, duration_ms):
    # snapshot passes the timestamp-keyed store in increasing event-time order.
    candles = []
    for bar in rows:
        start = bar["timestamp_ms"] // duration_ms * duration_ms
        if not candles or candles[-1]["timestamp_ms"] != start:
            candles.append(dict(timestamp_ms=start, open_price=bar["open_price"],
                                high_price=bar["high_price"], low_price=bar["low_price"],
                                close_price=bar["close_price"], volume=bar["volume"]))
        else:
            candle = candles[-1]
            candle["high_price"] = max(candle["high_price"], bar["high_price"])
            candle["low_price"] = min(candle["low_price"], bar["low_price"])
            candle["close_price"] = bar["close_price"]
            candle["volume"] += bar["volume"]
    return candles


WEEK_MS = 7 * 86400 * 1000


def calendar_sessions():
    try:
        return json.loads(Path("/calendar/sessions.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []


def reference(bar, sessions, days):
    if not bar:
        return None, None
    session_date = datetime.fromtimestamp(bar["timestamp_ms"] / 1000, US_EASTERN).date()
    dates = [row["date"] for row in sessions]
    if session_date.isoformat() not in dates:
        return None, None
    index = dates.index(session_date.isoformat())
    if index == 0:
        return None, None
    prior = datetime.fromisoformat(dates[index - 1]).date()
    value = days.get(prior, {}).get("close_price")
    return (value if value and value > 0 else None), prior.isoformat()


def snapshot(symbol, period=None):
    now = now_ms()
    sessions = calendar_sessions()
    with lock:
        seconds, minutes = (
            {ticker: sorted(rows.values(), key=lambda row: row["timestamp_ms"])
             for ticker, rows in records[topic].items()} for topic in TOPICS[:2]
        )
        daily = {ticker: items.copy() for ticker, items in records["1d"].items()}
        latest_ticks = {ticker: max(rows.values(), key=tick_time, default=None)
                        for ticker, rows in records["tick"].items()}
        if period == "tick":
            selected = sorted(records["tick"][symbol].values(), key=tick_time)
        elif period == "1d":
            selected = [daily[symbol][day] for day in sorted(daily[symbol])]
        for items in records["news-analytics"].values():
            expired = [key for key, row in items.items() if row["timestamp_ms"] < now - WEEK_MS]
            for key in expired:
                del items[key]
        articles = sorted((row for row in records["news-analytics"][symbol].values()
                           if row["timestamp_ms"] <= now), key=lambda row: row["timestamp_ms"], reverse=True)
    table = []
    for ticker in SYMBOLS:
        short, long = seconds[ticker], minutes[ticker]
        candidates = [(latest_ticks[ticker], "tick"), (short[-1] if short else None, "1s"),
                      (long[-1] if long else None, "1m")]
        bar, frame = max(candidates, key=lambda pair: (pair[0] or {}).get("timestamp_ms", -1))
        bar = bar or {}
        previous, prior_date = reference(bar, sessions, daily[ticker])
        table.append(dict(symbol=ticker, bar=bar, period=frame, previous=previous, prior_date=prior_date))
    if period is None:
        period = "1s" if seconds[symbol] else "1m"
    if period == "1s":
        selected = seconds[symbol]
    elif period == "5s":
        selected = aggregate(seconds[symbol], 5000)
    elif period == "1m":
        selected = minutes[symbol]
    elif period == "5m":
        selected = aggregate(minutes[symbol], 300000)
    return dict(table=table, chart=selected[-360:], period=period, news=articles,
                now=now, since=now - WEEK_MS, sessions=sessions)


def tick_time(row):
    fraction = row["event_time"].removesuffix("Z").partition(".")[2]
    return row["timestamp_ms"], fraction.ljust(9, "0"), int(row["trade_id"])


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        url = urlsplit(self.path)
        if url.path == "/api/market":
            symbol = parse_qs(url.query).get("symbol", [SYMBOLS[0]])[0]
            period = parse_qs(url.query).get("period", [None])[0]
            if symbol not in SYMBOLS or period not in (None, "tick", "1s", "5s", "1m", "5m", "1d"):
                self.send_error(400)
                return
            self.respond(json.dumps(snapshot(symbol, period), allow_nan=False).encode(), "application/json")
            return
        paths = {"/": ("index.html", "text/html"), "/terminal.css": ("terminal.css", "text/css"),
                 "/terminal.js": ("terminal.js", "text/javascript"),
                 "/chart/chart.js": ("chart/chart.js", "text/javascript")}
        if url.path not in paths:
            self.send_error(404)
            return
        filename, mime = paths[url.path]
        self.respond((assets / filename).read_bytes(), mime)

    def respond(self, body, mime):
        self.send_response(200)
        self.send_header("Content-Type", f"{mime}; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        if not self.path.startswith("/api/market"):
            super().log_message(format, *args)


if __name__ == "__main__":
    Thread(target=consume, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", 8501), Handler).serve_forever()
