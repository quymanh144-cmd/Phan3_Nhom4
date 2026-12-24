"""Kiểm chứng đầu ra thật của luồng demo sau khi Docker và Flink chạy xong."""
import argparse
import json
import math
import os
import time
import uuid

from confluent_kafka import Consumer, KafkaError
from app.core import SYMBOLS, label

TOPICS = ("stock-prices","market-news","price-analytics","price-sma50","news-analytics")

def read_topics():
    c = Consumer({"bootstrap.servers":os.getenv("KAFKA_BOOTSTRAP","localhost:19092"),
                  "group.id":"verify-"+uuid.uuid4().hex,
                  "auto.offset.reset":"earliest",
                  "enable.auto.commit":False,
                  "enable.partition.eof":True,
                  "allow.auto.create.topics":False})
    result = {t:[] for t in TOPICS}
    c.subscribe(list(TOPICS))
    deadline=time.monotonic()+60
    eof=set()
    try:
        while time.monotonic()<deadline:
            msg=c.poll(1)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code()==KafkaError._PARTITION_EOF:
                    eof.add(msg.topic())
                    if eof==set(TOPICS):
                        return result
                    continue
                raise RuntimeError(msg.error())
            result[msg.topic()].append(json.loads(msg.value()))
    finally:
        c.close()
    raise RuntimeError("Không đọc hết 5 topic trong 60 giây. Kiểm tra broker và topic.")

def check(run_id, data, bars):
    failures=[]
    def require(ok, description):
        if not ok:
            failures.append(description)
    def rows(topic,symbol,key):
        return sorted((r for r in data[topic] if r["mode"]=="demo" and
                       r["run_id"]==run_id and r["symbol"]==symbol),key=lambda r:r[key])
    expected_news=(bars+4)//5
    for s in SYMBOLS:
        raw=rows("stock-prices",s,"timestamp_ms")
        p20=rows("price-analytics",s,"timestamp_ms")
        p50=rows("price-sma50",s,"timestamp_ms")
        news=rows("market-news",s,"timestamp_ms")
        out=rows("news-analytics",s,"timestamp_ms")
        require(len(raw)==len(p20)==len(p50)==bars,f"{s}: số nến raw/sma20/sma50 không khớp ({len(raw)}/{len(p20)}/{len(p50)}, expected {bars})")
        require(len(news)==len(out)==expected_news,f"{s}: số tin raw/processed không khớp ({len(news)}/{len(out)}, expected {expected_news})")
        for width,processed in ((20,p20),(50,p50)):
            for i,r in enumerate(processed[:len(raw)]):
                require(r["timestamp_ms"]==raw[i]["timestamp_ms"],f"{s} SMA{width}: timestamp {i}")
                require(r[f"samples{width}"]==min(i+1,width),f"{s} SMA{width}: sample count {i}")
                value=r.get(f"sma{width}")
                if i+1<width:
                    require(value is None,f"{s} SMA{width}: phải null khi thiếu dữ liệu")
                else:
                    mean=sum(x["close_price"] for x in raw[i-width+1:i+1])/width
                    require(value is not None and math.isclose(value,mean,rel_tol=1e-9),f"{s} SMA{width}: giá trị {i}")
        for i,r in enumerate(out[:len(news)]):
            require(r["article_id"]==news[i]["article_id"],f"{s}: article id {i}")
            expected=sum(float(x["sentiment"]) for x in news[max(0,i-9):i+1])/min(i+1,10)
            require(math.isclose(r["avg_sentiment_10"],expected,abs_tol=1e-9),f"{s}: điểm trung bình tin {i}")
            require(r["samples10"]==min(i+1,10),f"{s}: samples10 {i}")
            require(r["sentiment_label"]==label(news[i]["sentiment"]),f"{s}: sentiment label {i}")
        print(f"{s}: raw={len(raw)}, SMA20={len(p20)}, SMA50={len(p50)}, news={len(news)}, processed news={len(out)}")
    return failures

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--run-id")
    p.add_argument("--bars",type=int,default=65)
    args=p.parse_args()
    data=read_topics()
    raw=[r for r in data["stock-prices"] if r["mode"]=="demo"]
    if not raw:
        raise SystemExit("Chưa có phiên demo.")
    run_id=args.run_id or max(raw,key=lambda r:r["ingested_ms"])["run_id"]
    print("Verifying demo run:",run_id)
    errors=check(run_id,data,args.bars)
    if errors:
        print("FAIL:",len(errors),"mismatches")
        print("\n".join(errors[:25]))
        raise SystemExit(1)
    print("PASS: All expected counts, SMA20/SMA50, sentiment labels and rolling sentiment verified.")
if __name__=="__main__":
    main()
