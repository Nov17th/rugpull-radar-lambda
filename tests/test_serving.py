"""Serving index (step 1b-5): one Elasticsearch document per mint holds the batch part (label, exclusion, creator
history) and the stream part (latest score per checkpoint). Neither writer may erase the other's fields, in either
order, and a late lower checkpoint must not replace the latest score.

Needs a running Elasticsearch (ES_URL, default http://elasticsearch:9200); skipped otherwise. Uses a temporary
index that is deleted at the end.
"""
import os
import time
import unittest
import urllib.error

from serving import es

URL = os.environ.get("ES_URL", "http://elasticsearch:9200")


def reachable():
    try:
        es.req(URL, "GET", "/")
        return True
    except Exception:
        return False


@unittest.skipUnless(reachable(), "Elasticsearch not reachable")
class ServingIndex(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.idx = f"test_tokens_{int(time.time() * 1000)}"
        es.req(URL, "PUT", f"/{cls.idx}", es.TOKENS_MAPPING)
        s = lambda cp, score, n: {"mint": "A", "checkpoint": cp, "score": score, "open_t": 1, "n_trades": n,
                                  "n_wallets": 2, "buy_sol": 1.0, "sell_sol": 0.0, "real_sol_now": 1.0,
                                  "real_sol_max": 1.0, "due_ts": 100 + cp, "processed_ms": 5}
        es.bulk(URL, cls.idx, es.speed_actions([s(30, 0.25, 3)]))                       # stream before batch
        es.bulk(URL, cls.idx, es.batch_actions([
            {"mint": "A", "name": "Pepe Rocket", "creator": "cr1", "label": 1, "exclude": False, "cr_prev_n": 4,
             "cr_prev_known": 2, "cr_prev_surv": 1, "created_ts": 70},
            {"mint": "B", "name": "Pepe Moon", "creator": "cr2", "label": 0, "exclude": False, "cr_prev_n": 0,
             "cr_prev_known": 0, "cr_prev_surv": 0, "created_ts": 80}]))
        es.bulk(URL, cls.idx, es.speed_actions([s(60, 0.75, 6)]))
        es.bulk(URL, cls.idx, es.speed_actions([s(30, 0.10, 3)]))                       # late, lower checkpoint
        es.req(URL, "POST", f"/{cls.idx}/_refresh")

    @classmethod
    def tearDownClass(cls):
        try:
            es.req(URL, "DELETE", f"/{cls.idx}")
        except urllib.error.HTTPError:
            pass

    def test_document_has_both_parts(self):
        d = es.req(URL, "GET", f"/{self.idx}/_doc/A")["_source"]
        self.assertEqual((d["label"], d["cr_prev_n"], d["cr_prev_surv"]), (1, 4, 1))
        self.assertAlmostEqual(d["speed"]["s30"]["score"], 0.10)
        self.assertAlmostEqual(d["speed"]["s60"]["score"], 0.75)
        self.assertEqual(d["latest_checkpoint"], 60)
        self.assertAlmostEqual(d["latest_score"], 0.75)

    def test_batch_rewrite_keeps_stream_part(self):
        es.bulk(URL, self.idx, es.batch_actions([{"mint": "A", "name": "Pepe Rocket", "label": 0}]))
        es.req(URL, "POST", f"/{self.idx}/_refresh")
        d = es.req(URL, "GET", f"/{self.idx}/_doc/A")["_source"]
        self.assertEqual(d["label"], 0)
        self.assertAlmostEqual(d["latest_score"], 0.75)
        es.bulk(URL, self.idx, es.batch_actions([{"mint": "A", "label": 1}]))
        es.req(URL, "POST", f"/{self.idx}/_refresh")

    def test_query_combines_text_history_and_score(self):
        q = {"query": {"bool": {"must": [{"match": {"name": "pepe"}}],
                                "filter": [{"range": {"latest_score": {"gte": 0.5}}},
                                           {"range": {"cr_prev_n": {"gte": 1}}}]}}}
        hits = es.req(URL, "POST", f"/{self.idx}/_search", q)["hits"]["hits"]
        self.assertEqual([h["_id"] for h in hits], ["A"])
        b = es.req(URL, "GET", f"/{self.idx}/_doc/B")["_source"]
        self.assertNotIn("speed", b)


if __name__ == "__main__":
    unittest.main()
