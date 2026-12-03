import json, os, sys, tempfile, unittest
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from lakepipe import LakePipe, load_csv, validate

GOOD = [
    {"policy_id": "P1", "event_date": "2026-11-01", "premium_cents": "12000", "status": "active"},
    {"policy_id": "P2", "event_date": "2026-11-01", "premium_cents": "8500", "status": "paid"},
    {"policy_id": "P3", "event_date": "2026-11-02", "premium_cents": "9900", "status": "active"},
]
BAD = [
    {"policy_id": "P4", "event_date": "2026-13-40", "premium_cents": "100", "status": "active"},
    {"policy_id": "P5", "event_date": "2026-11-02", "premium_cents": "-5", "status": "active"},
    {"policy_id": "P6", "event_date": "2026-11-02", "premium_cents": "100", "status": "unknown"},
    {"policy_id": "", "event_date": "2026-11-02", "premium_cents": "100", "status": "active"},
]

class TestLakePipe(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.pipe = LakePipe(os.path.join(self.tmp, "lake"))

    def test_validate_good(self):
        for r in GOOD: self.assertEqual(validate(r), [])

    def test_ingest_counts(self):
        s = self.pipe.ingest(GOOD + BAD)
        self.assertEqual(s, {"accepted": 3, "duplicates": 0, "quarantined": 4})

    def test_idempotent_reingest(self):
        self.pipe.ingest(GOOD)
        s2 = self.pipe.ingest(GOOD)
        self.assertEqual(s2, {"accepted": 0, "duplicates": 3, "quarantined": 0})
        agg = self.pipe.aggregate()
        self.assertEqual(agg["active"]["count"], 2)

    def test_quarantine_not_double_counted(self):
        self.pipe.ingest(BAD)
        s = self.pipe.ingest(BAD)
        self.assertEqual(s["quarantined"], 0)
        self.assertEqual(len(self.pipe.quarantine_report()), 4)

    def test_publish_partitions(self):
        self.pipe.ingest(GOOD)
        n = self.pipe.publish()
        self.assertEqual(n, 2)
        p = os.path.join(self.tmp, "lake", "dt=2026-11-01", "part-000.jsonl")
        lines = open(p).read().strip().split("\n")
        self.assertEqual(len(lines), 2)
        self.assertEqual(json.loads(lines[0])["policy_id"], "P1")

    def test_publish_deterministic(self):
        self.pipe.ingest(GOOD); self.pipe.publish()
        first = open(os.path.join(self.tmp, "lake", "dt=2026-11-02", "part-000.jsonl")).read()
        self.pipe.publish()
        second = open(os.path.join(self.tmp, "lake", "dt=2026-11-02", "part-000.jsonl")).read()
        self.assertEqual(first, second)

    def test_aggregate_exact(self):
        self.pipe.ingest(GOOD)
        agg = self.pipe.aggregate()
        self.assertEqual(agg["active"], {"count": 2, "premium_cents": 21900})
        self.assertEqual(agg["paid"], {"count": 1, "premium_cents": 8500})

    def test_csv_loading(self):
        rows = load_csv("policy_id,event_date,premium_cents,status\nP9,2026-11-03,100,active\n")
        s = self.pipe.ingest(rows)
        self.assertEqual(s["accepted"], 1)

    def test_quarantine_errors_recorded(self):
        self.pipe.ingest(BAD)
        rep = dict((r[0], r[1]) for r in self.pipe.quarantine_report())
        self.assertTrue(any("bad:event_date" in v for v in rep.values()))
        self.assertTrue(any("bad:status" in v for v in rep.values()))

if __name__ == "__main__":
    unittest.main()
