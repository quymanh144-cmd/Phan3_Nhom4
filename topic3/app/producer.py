"""Live Alpaca WebSockets hoặc fixture demo. Không gọi Trading API, không đặt lệnh."""
import argparse
import json
import logging
import os
import random
from pathlib import Path
import threading
import time
import uuid
from zoneinfo import ZoneInfo
from datetime import datetime, timedelta, timezone
from ssl import SSLError
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from confluent_kafka import Producer
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
import websocket

from app.core import SYMBOLS, Deduplicator, normalize_bar, normalize_news, now_ms, timestamp_ms, utc_text

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("producer")

def make_publisher():
    p = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "localhost:19092"),
                  "enable.idempotence": True, "message.timeout.ms": 15000})
    errors = []
    lock = threading.Lock()
    def delivered(err, msg):
        if err is not None:
            errors.append(str(err))
    def publish_batch(topic, rows):
        with lock:
            errors.clear()
            for row in rows:
                data = json.dumps(row, ensure_ascii=False, allow_nan=False).encode("utf-8")
                p.produce(topic, key=row["symbol"], value=data, on_delivery=delivered)
                p.poll(0)
            pending = p.flush(16)
            if pending or errors:
                raise RuntimeError(f"Kafka delivery failed: pending={pending}, errors={errors}")

    def publish(topic, row):
        publish_batch(topic, [row])
        log.info("%s | %s | %s", topic, row["symbol"], row["mode"])

    return publish, publish_batch


def alpaca_pages(path, params, key, secret):
    query = dict(params)
    headers = {"APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": secret}
    while True:
        request = Request(f"https://data.alpaca.markets{path}?{urlencode(query)}", headers=headers)
        for attempt in range(4):
            try:
                with urlopen(request, timeout=20) as response:
                    page = json.load(response)
                break
            except HTTPError as exc:
                if (exc.code != 429 and exc.code < 500) or attempt == 3:
                    raise
            except (URLError, TimeoutError):
                if attempt == 3:
                    raise
            time.sleep(2 ** attempt)
        yield page
        token = page.get("next_page_token")
        if not token:
            return
        query["page_token"] = token


def refresh_calendar(key, secret):
    directory = Path("/calendar")
    if not directory.is_dir():
        return
    today = datetime.now(ZoneInfo("America/New_York")).date()
    params = {"start": today - timedelta(days=45), "end": today + timedelta(days=14)}
    host = "paper-api" if key.startswith("PK") else "api"
    request = Request(f"https://{host}.alpaca.markets/v2/calendar?{urlencode(params)}",
                      headers={"APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": secret})
    with urlopen(request, timeout=10) as response:
        sessions = json.load(response)
    if not sessions or not all({"date", "open", "close"} <= row.keys() for row in sessions):
        raise ValueError("Invalid market calendar")
    temporary = directory / f"{uuid.uuid4().hex}.tmp"
    temporary.write_text(json.dumps(sessions), encoding="utf-8")
    temporary.replace(directory / "sessions.json")
    log.info("US calendar: %s sessions", len(sessions))


def history_bars(start, end, key, secret, feed, run_id, timeframe="1Min"):
    params = dict(symbols=",".join(SYMBOLS), timeframe=timeframe, start=start.isoformat(),
                  end=end.isoformat(), feed="sip" if feed == "delayed_sip" else feed,
                  adjustment="raw", limit=10000)
    grouped = {symbol: [] for symbol in SYMBOLS}
    for page in alpaca_pages("/v2/stocks/bars", params, key, secret):
        for symbol, bars in (page.get("bars") or {}).items():
            grouped[symbol].extend(normalize_bar(dict(bar, S=symbol), run_id, feed=feed) for bar in bars)
    return sorted((row for bars in grouped.values() for row in bars[-1500:]),
                  key=lambda row: row["timestamp_ms"])


def history_news(start, key, secret, score, run_id):
    params = dict(symbols=",".join(SYMBOLS), start=start.isoformat(), sort="asc", limit=50)
    rows = []
    for page in alpaca_pages("/v1beta1/news", params, key, secret):
        for article in page.get("news") or []:
            rows.extend(normalize_news(article, score, run_id))
    return sorted(rows, key=lambda row: row["timestamp_ms"])


def publish_history(publish_batch, topic, rows, accept):
    accepted = [row for row in rows if accept(row)]
    for offset in range(0, len(accepted), 500):
        publish_batch(topic, accepted[offset:offset + 500])
    if accepted:
        totals = {symbol: sum(row["symbol"] == symbol for row in accepted) for symbol in SYMBOLS}
        log.info("Alpaca REST -> %s: %s", topic, totals)


def trade_order(trade):
    # Alpaca timestamps are UTC with variable precision up to nanoseconds.
    whole, _, fraction = trade["t"].removesuffix("Z").partition(".")
    return whole, fraction.ljust(9, "0"), int(trade["i"])


class SecondBars:
    def __init__(self, run_id, feed):
        self.run_id, self.feed = run_id, feed
        self.pending = {}
        self.published = {}

    def add(self, symbol, trade):
        second = timestamp_ms(trade["t"]) // 1000 * 1000
        if second <= self.published.get(symbol, -1):
            return
        key = (symbol, second)
        identity = (trade.get("x"), str(trade["i"]))
        self.pending.setdefault(key, {})[identity] = trade

    def drain(self, cutoff):
        keys = sorted((key for key in self.pending if key[1] < cutoff), key=lambda key: key[1])
        rows = []
        for symbol, second in keys:
            trades = sorted(self.pending.pop((symbol, second)).values(), key=trade_order)
            prices = [trade["p"] for trade in trades]
            bar = dict(S=symbol, t=utc_text(second), o=prices[0], c=prices[-1], h=max(prices),
                       l=min(prices), v=sum(trade["s"] for trade in trades))
            rows.append(normalize_bar(bar, self.run_id, feed=self.feed))
            self.published[symbol] = second
        return rows


def tick_record(symbol, trade):
    return dict(symbol=symbol, kind="tick", timestamp_ms=timestamp_ms(trade["t"]),
                event_time=trade["t"], trade_id=str(trade["i"]), venue=trade.get("x", ""),
                close_price=trade["p"], volume=trade["s"], ingested_ms=now_ms())


def load_trade_history(seconds, last_bars, end, key, secret):
    if not last_bars:
        return [], []
    end = end.replace(microsecond=0)
    # Include a regular-session segment even if the latest bar was after hours.
    ny = ZoneInfo("America/New_York")
    regular_last = end
    for bar in reversed(last_bars):
        instant = datetime.fromtimestamp(bar["timestamp_ms"] / 1000, timezone.utc)
        local = instant.astimezone(ny)
        if 570 <= local.hour * 60 + local.minute < 960:
            regular_last = instant
            break
    params = dict(symbols=",".join(SYMBOLS), start=(regular_last - timedelta(minutes=45)).isoformat(),
                  end=end.isoformat(), limit=10000,
                  feed="sip" if seconds.feed == "delayed_sip" else seconds.feed)
    history = SecondBars(seconds.run_id, seconds.feed)
    ticks = {symbol: [] for symbol in SYMBOLS}
    for page in alpaca_pages("/v2/stocks/trades", params, key, secret):
        for symbol, trades in (page.get("trades") or {}).items():
            for trade in trades:
                if timestamp_ms(trade["t"]) < int(end.timestamp()) * 1000:
                    history.add(symbol, trade)
                    ticks[symbol].append(tick_record(symbol, trade))
    rows = history.drain(int(end.timestamp()) * 1000)
    seconds.published.update(history.published)
    return rows, [tick for group in ticks.values() for tick in group[-500:]]


def demo(publish, score, run_id, bars=65):
    rng = random.Random(42)
    prices = dict(zip(SYMBOLS, (180, 420, 130, 200, 260)))
    base = (now_ms() // 60000 - bars - 1) * 60000
    sleep = float(os.getenv("DEMO_SLEEP_SECONDS", "0.5"))
    for i in range(bars):
        t = base + i * 60000
        for s in SYMBOLS:
            o = prices[s]
            c = round(o * (1 + rng.uniform(-0.004,0.004)), 2)
            prices[s] = c
            msg = dict(S=s,t=utc_text(t), o=o,c=c,
                       h=round(max(o,c)*1.001,3),l=round(min(o,c)*0.999,3),
                       v=rng.randint(100, 10000))
            publish("stock-prices", normalize_bar(msg,run_id,"demo","synthetic"))
        if i % 5 == 0:
            for j,s in enumerate(SYMBOLS):
                title = (
                    f"{s} reports excellent growth and strong profits",
                    f"{s} faces disappointing losses and weak demand",
                    f"{s} schedules a quarterly conference call"
                )[(i//5+j)%3]
                msg = dict(id=f"demo-{i}-{s}", headline=title,
                           created_at=utc_text(t+15000), symbols=[s], source="synthetic", url="")
                for row in normalize_news(msg,score,run_id,"demo"):
                    publish("market-news", row)
        time.sleep(max(0,sleep))
    log.info("Demo finished: %d bars and %d synthetic articles per symbol.", bars, (bars+4)//5)

def live(publish, publish_batch, score, run_id):
    key = os.getenv("APCA_API_KEY_ID", "").strip()
    secret = os.getenv("APCA_API_SECRET_KEY", "").strip()
    feed = os.getenv("ALPACA_FEED","iex").strip()
    if not key or not secret:
        raise SystemExit("Missing APCA_API_KEY_ID / APCA_API_SECRET_KEY. Copy .env.example to .env.")
    if feed not in ("iex","sip","delayed_sip"):
        raise SystemExit("ALPACA_FEED must be iex, sip or delayed_sip.")
    seen = Deduplicator()
    stop = threading.Event()
    fatal = []
    startup = datetime.now(timezone.utc)
    start = startup - timedelta(days=7)

    def calendar_worker():
        while not stop.is_set():
            try:
                refresh_calendar(key, secret)
                stop.wait(6 * 3600)
            except (OSError, ValueError) as exc:
                log.warning("Calendar unavailable: %s", type(exc).__name__)
                stop.wait(300)

    threading.Thread(target=calendar_worker, daemon=True).start()
    lag = timedelta(minutes=16 if feed == "delayed_sip" else 1)
    bars = history_bars(start, (startup - lag).replace(second=0, microsecond=0), key, secret, feed, run_id)
    publish_history(publish_batch, "stock-prices", bars, seen.accept_bar)
    seconds = SecondBars(run_id, feed)
    try:
        trades, ticks = load_trade_history(seconds, bars, startup - lag, key, secret)
        publish_history(publish_batch, "stock-seconds", trades, lambda row: True)
        publish_history(publish_batch, "chart-events", ticks, lambda row: True)
    except (HTTPError, URLError, TimeoutError) as exc:
        log.warning("Alpaca trade history unavailable (%s).", getattr(exc, "code", type(exc).__name__))
    news_lock = threading.Lock()

    def send_news(rows):
        with news_lock:
            publish_history(publish_batch, "market-news", rows, seen.accept_news)

    def news_worker():
        since = start
        while not stop.is_set():
            now = datetime.now(timezone.utc)
            try:
                since = max(since, now - timedelta(days=7))
                rows = history_news(since, key, secret, score, run_id)
                cutoff = int((now - timedelta(days=7)).timestamp() * 1000)
                send_news(row for row in rows if row["timestamp_ms"] >= cutoff)
                since = now - timedelta(minutes=20)
            except (OSError, ValueError) as exc:
                log.warning("News history unavailable: %s", type(exc).__name__)
            except Exception:
                log.exception("News publication failed")
                fatal.append("News publication failed")
                stop.set()
                return
            stop.wait(120)

    threading.Thread(target=news_worker, daemon=True).start()

    def daily_worker():
        lookback = 365
        while not stop.is_set():
            now = datetime.now(timezone.utc)
            try:
                days = history_bars(now - timedelta(days=lookback), now - lag, key, secret, feed, run_id, "1Day")
                # Only a completed US date may supersede an intraday WebSocket daily bar.
                if lookback != 365:
                    ny = ZoneInfo("America/New_York")
                    today = now.astimezone(ny).date()
                    days = [row for row in days if datetime.fromtimestamp(row["timestamp_ms"] / 1000, ny).date() < today]
                publish_history(publish_batch, "chart-events", [dict(day, kind="1d") for day in days], lambda row: True)
                lookback = 10
            except (OSError, ValueError) as exc:
                log.warning("Daily bars unavailable: %s", type(exc).__name__)
            except Exception:
                log.exception("Daily publication failed")
                fatal.append("Daily publication failed")
                stop.set()
                return
            stop.wait(3600 if lookback == 10 else 120)

    threading.Thread(target=daily_worker, daemon=True).start()

    # Reconcile the startup/reconnect gap after subscribing, while the socket buffers live data.
    trade_cursor = (startup - lag).replace(microsecond=0)

    def catch_up_trades():
        nonlocal trade_cursor
        delay = timedelta(minutes=15) if feed == "delayed_sip" else timedelta()
        end = (datetime.now(timezone.utc) - delay - timedelta(seconds=2)).replace(microsecond=0)
        if end <= trade_cursor:
            return
        params = dict(symbols=",".join(SYMBOLS), start=trade_cursor.isoformat(), end=end.isoformat(),
                      limit=10000, feed="sip" if feed == "delayed_sip" else feed)
        cutoff = int(end.timestamp()) * 1000
        for page in alpaca_pages("/v2/stocks/trades", params, key, secret):
            ticks = []
            for symbol, trades in (page.get("trades") or {}).items():
                for trade in trades:
                    if timestamp_ms(trade["t"]) < cutoff:
                        seconds.add(symbol, trade)
                        ticks.append(tick_record(symbol, trade))
            if ticks:
                publish_batch("chart-events", ticks)
        rows = seconds.drain(cutoff)
        if rows:
            publish_batch("stock-seconds", rows)
        trade_cursor = end

    def read_stream(channel,url):
        nonlocal trade_cursor
        delay = 2
        while not stop.is_set():
            ws = None
            try:
                ws = websocket.create_connection(url,timeout=30)
                ws.send(json.dumps({"action":"auth","key":key,"secret":secret}))
                authenticated = False
                subscribed = False
                ping_at = time.monotonic() + 20
                ws.settimeout(1)
                while not stop.is_set():
                    if channel == "bars" and subscribed:
                        cutoff = now_ms() - (15 * 60_000 if feed == "delayed_sip" else 0) - 1500
                        rows = seconds.drain(cutoff // 1000 * 1000)
                        if rows:
                            publish_batch("stock-seconds", rows)
                            trade_cursor = datetime.fromtimestamp(rows[-1]["timestamp_ms"] / 1000, timezone.utc)
                    try:
                        payload = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        if time.monotonic() >= ping_at:
                            ws.ping()
                            ping_at = time.monotonic() + 20
                        continue
                    if not payload:
                        raise ConnectionError("WebSocket closed")
                    events = []
                    for msg in json.loads(payload):
                        kind = msg.get("T")
                        if kind == "error":
                            # Log code, never log auth payload or full credentials.
                            raise PermissionError(f"Alpaca error code={msg.get('code')} message={msg.get('msg')}")
                        if kind == "success" and msg.get("msg") == "authenticated":
                            authenticated = True
                            delay = 2
                            subscription = {"action": "subscribe", channel: list(SYMBOLS)}
                            if channel == "bars":
                                subscription["trades"] = list(SYMBOLS)
                                subscription["dailyBars"] = list(SYMBOLS)
                            ws.send(json.dumps(subscription))
                        elif kind == "subscription":
                            log.info("%s subscribed: %s; trades=%s", channel, msg.get(channel), msg.get("trades"))
                            if channel == "bars":
                                try:
                                    catch_up_trades()
                                except (OSError, ValueError) as exc:
                                    log.warning("Trade catch-up unavailable: %s", type(exc).__name__)
                                subscribed = True
                                last = min(seen.last_bar.values(), default=int(startup.timestamp() * 1000))
                                catchup_start = max(start, datetime.fromtimestamp(last / 1000, timezone.utc))
                                catchup_end = (datetime.now(timezone.utc) - lag).replace(second=0, microsecond=0)
                                if catchup_start < catchup_end:
                                    rows = history_bars(catchup_start, catchup_end, key, secret, feed, run_id)
                                    publish_history(publish_batch, "stock-prices", rows, seen.accept_bar)
                        elif authenticated and channel == "bars" and kind == "t":
                            seconds.add(msg["S"], msg)
                            events.append(tick_record(msg["S"], msg))
                        elif authenticated and channel == "bars" and kind == "d":
                            events.append(dict(normalize_bar(msg, run_id, feed=feed), kind="1d"))
                        elif authenticated and channel == "bars" and kind == "b":
                            row = normalize_bar(msg,run_id,feed=feed)
                            if seen.accept_bar(row):
                                publish("stock-prices",row)
                        elif authenticated and channel == "news" and kind == "n":
                            send_news(normalize_news(msg, score, run_id))
                    if events:
                        publish_batch("chart-events", events)
            except PermissionError as e:
                log.error("%s stopped: %s. Check keys, subscription and connection limit.",channel,e)
                if channel == "bars" and "code=406" not in str(e):
                    fatal.append(str(e))
                    stop.set()
                    return
                stop.wait(60)
            except (ConnectionError, OSError, websocket.WebSocketException, SSLError) as e:
                log.warning("%s disconnected (%s); retry in %ds",channel,type(e).__name__,delay)
                stop.wait(delay)
                delay = min(delay * 2,60)
            except Exception:
                log.exception("%s failed. Stop rather than silently lose records.",channel)
                fatal.append(f"{channel} failed")
                stop.set()
            finally:
                if ws is not None:
                    ws.close()
    threads = [
        threading.Thread(target=read_stream,args=("bars",f"wss://stream.data.alpaca.markets/v2/{feed}"),daemon=True),
        threading.Thread(target=read_stream,args=("news","wss://stream.data.alpaca.markets/v1beta1/news"),daemon=True)
    ]
    for thread in threads:
        thread.start()
    try:
        while not stop.wait(1):
            pass
    except KeyboardInterrupt:
        stop.set()
    if fatal:
        raise SystemExit("Live producer terminated: " + "; ".join(fatal))

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["live","demo"])
    parser.add_argument("--bars",type=int,default=65)
    args = parser.parse_args()
    if args.bars < 1:
        parser.error("--bars must be positive")
    model = SentimentIntensityAnalyzer()
    score = lambda text: model.polarity_scores(text)["compound"]
    run_id = uuid.uuid4().hex[:12]
    log.info("Run ID=%s mode=%s symbols=%s",run_id,args.mode,",".join(SYMBOLS))
    publish, publish_batch = make_publisher()
    if args.mode == "live":
        live(publish,publish_batch,score,run_id)
    else:
        demo(publish,score,run_id,args.bars)

if __name__ == "__main__":
    main()
