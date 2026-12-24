"""Chuẩn hóa dữ liệu. Hàm thuần giúp kiểm thử mà không cần broker hay API key."""
from datetime import datetime, timezone
import math
import time

SYMBOLS = ("AAPL", "MSFT", "NVDA", "AMZN", "TSLA")

def now_ms():
    return int(time.time() * 1000)

def timestamp_ms(value):
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("Timestamp must carry timezone")
    return int(dt.timestamp() * 1000)

def utc_text(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat()

def label(score):
    if score >= 0.05:
        return "positive"
    if score <= -0.05:
        return "negative"
    return "neutral"

def normalize_bar(msg, run_id, mode="live", feed="iex", received_ms=None):
    symbol = msg["S"]
    if symbol not in SYMBOLS:
        raise ValueError("Unknown symbol")
    numbers = {k: float(msg[v]) for k, v in
               {"open_price":"o", "high_price":"h", "low_price":"l",
                "close_price":"c", "volume":"v"}.items()}
    if not all(math.isfinite(v) for v in numbers.values()):
        raise ValueError("Non-finite value")
    o, h, l, c, v = (numbers[k] for k in
                    ("open_price","high_price","low_price","close_price","volume"))
    if not (0 < l <= min(o,c) <= max(o,c) <= h and v >= 0):
        raise ValueError("Invalid bar")
    return dict(symbol=symbol, timestamp_ms=timestamp_ms(msg["t"]),
                ingested_ms=now_ms() if received_ms is None else received_ms,
                run_id=run_id, mode=mode, feed=feed, **numbers)

def normalize_news(msg, score_fn, run_id, mode="live", received_ms=None):
    headline = (msg.get("headline") or "").strip()
    summary = (msg.get("summary") or "").strip()
    text = " ".join(x for x in (headline,summary) if x)
    if not text:
        return []
    score = float(score_fn(text))
    if not math.isfinite(score) or not -1 <= score <= 1:
        raise ValueError("Invalid sentiment score")
    available = now_ms() if received_ms is None else received_ms
    return [dict(article_id=str(msg["id"]), symbol=symbol, headline=headline,
                 source=msg.get("source") or "", url=msg.get("url") or "",
                 timestamp_ms=timestamp_ms(msg["created_at"]),
                 ingested_ms=available, sentiment=score,
                 mode=mode, run_id=run_id)
            for symbol in SYMBOLS if symbol in (msg.get("symbols") or [])]

class Deduplicator:
    """Bỏ trùng và bỏ bar cũ hơn bar đã nhận trong cùng phiên producer."""
    def __init__(self):
        self.last_bar = {}
        self.news = set()
    def accept_bar(self, record):
        symbol = record["symbol"]
        ms = record["timestamp_ms"]
        if ms <= self.last_bar.get(symbol, -1):
            return False
        self.last_bar[symbol] = ms
        return True
    def accept_news(self, record):
        key = record["article_id"], record["symbol"]
        if key in self.news:
            return False
        self.news.add(key)
        return True
