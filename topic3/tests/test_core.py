import unittest
from app.core import SYMBOLS, Deduplicator, label, normalize_bar, normalize_news, timestamp_ms, utc_text

class CoreTest(unittest.TestCase):
    def bar(self,t="2025-01-02T15:30:00Z"):
        return dict(S="AAPL",t=t,o=100,h=103,l=99,c=102,v=200)
    def news(self):
        return dict(id=42,headline="Strong profits",summary="Growth",symbols=["AAPL","MSFT","OTHER","AAPL"],
                    created_at="2025-01-02T15:30:00Z",source="fixture")
    def test_timestamp_round_trip(self):
        t=timestamp_ms("2025-01-02T15:30:00Z")
        self.assertEqual(timestamp_ms(utc_text(t)),t)
    def test_reject_timezone_naive(self):
        with self.assertRaises(ValueError):
            timestamp_ms("2025-01-02T15:30:00")
    def test_valid_bar(self):
        r=normalize_bar(self.bar(),"r1",received_ms=99)
        self.assertEqual((r["symbol"],r["close_price"],r["volume"],r["ingested_ms"],r["mode"]),("AAPL",102,200,99,"live"))
    def test_bad_ohlc(self):
        with self.assertRaises(ValueError):
            normalize_bar({**self.bar(),"h":99},"r1")
    def test_invalid_number(self):
        with self.assertRaises(ValueError):
            normalize_bar({**self.bar(),"v":float("nan")},"r1")
    def test_unknown_symbol(self):
        with self.assertRaises(ValueError):
            normalize_bar({**self.bar(),"S":"XYZ"},"r1")
    def test_article_fans_out_once_per_tracked_symbol(self):
        r=normalize_news(self.news(),lambda x:0.6,"r1",received_ms=99)
        self.assertEqual([a["symbol"] for a in r],["AAPL","MSFT"])
        self.assertEqual(r[0]["article_id"],"42")
        self.assertEqual(r[0]["ingested_ms"],99)
    def test_news_empty(self):
        self.assertEqual(normalize_news({**self.news(),"headline":"","summary":""},lambda x:1,"r1"),[])
    def test_invalid_sentiment(self):
        with self.assertRaises(ValueError):
            normalize_news(self.news(),lambda x:2,"r1")
    def test_labels_at_threshold(self):
        self.assertEqual([label(x) for x in [0.05,0.049,-0.05,-0.049,0]],["positive","neutral","negative","neutral","neutral"])
    def test_dedup_bar(self):
        d = Deduplicator()
        r=normalize_bar(self.bar(),"r1")
        self.assertTrue(d.accept_bar(r))
        self.assertFalse(d.accept_bar(r))
        old=normalize_bar(self.bar("2025-01-02T15:29:00Z"),"r1")
        self.assertFalse(d.accept_bar(old))
        self.assertTrue(d.accept_bar(normalize_bar(self.bar("2025-01-02T15:31:00Z"),"r1")))
    def test_dedup_news_per_symbol(self):
        d=Deduplicator()
        a,b=normalize_news(self.news(),lambda x:-0.9,"r1")
        self.assertTrue(d.accept_news(a))
        self.assertTrue(d.accept_news(b))
        self.assertFalse(d.accept_news(a))
    def test_exactly_five_symbols(self):
        self.assertEqual(len(set(SYMBOLS)),5)

if __name__ == "__main__":
    unittest.main()
