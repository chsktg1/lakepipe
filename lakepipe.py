"""LakePipe: idempotent batch data pipeline with schema validation, quarantine,
date-partitioned lake output (S3-style), and SQL aggregation over SQLite.
Python 3 standard library only."""
import csv, hashlib, io, json, os, sqlite3, sys
from datetime import datetime

REQUIRED = ["policy_id", "event_date", "premium_cents", "status"]
VALID_STATUS = {"active", "lapsed", "paid", "cancelled"}

def validate(row):
    errs = []
    for f in REQUIRED:
        if f not in row or str(row[f]).strip() == "":
            errs.append(f"missing:{f}")
    if errs: return errs
    try:
        datetime.strptime(row["event_date"], "%Y-%m-%d")
    except ValueError:
        errs.append("bad:event_date")
    try:
        v = int(row["premium_cents"])
        if v < 0: errs.append("negative:premium_cents")
    except (ValueError, TypeError):
        errs.append("bad:premium_cents")
    if row["status"] not in VALID_STATUS:
        errs.append("bad:status")
    return errs

def record_hash(row):
    key = "|".join(str(row[f]) for f in REQUIRED)
    return hashlib.sha256(key.encode()).hexdigest()[:16]

class LakePipe:
    def __init__(self, lake_dir, db_path=":memory:"):
        self.lake_dir = lake_dir
        self.db = sqlite3.connect(db_path)
        self.db.execute("""CREATE TABLE IF NOT EXISTS events(
            hash TEXT PRIMARY KEY, policy_id TEXT, event_date TEXT,
            premium_cents INTEGER, status TEXT)""")
        self.db.execute("""CREATE TABLE IF NOT EXISTS quarantine(
            hash TEXT PRIMARY KEY, raw TEXT, errors TEXT)""")

    def ingest(self, rows):
        """Returns dict with accepted/duplicates/quarantined counts. Idempotent:
        re-ingesting the same rows changes nothing."""
        stats = {"accepted": 0, "duplicates": 0, "quarantined": 0}
        for row in rows:
            h = record_hash(row)
            errs = validate(row)
            if errs:
                cur = self.db.execute("INSERT OR IGNORE INTO quarantine VALUES (?,?,?)",
                                      (h, json.dumps(row, sort_keys=True), ",".join(errs)))
                stats["quarantined" if cur.rowcount else "duplicates"] += 1
                continue
            cur = self.db.execute("INSERT OR IGNORE INTO events VALUES (?,?,?,?,?)",
                                  (h, row["policy_id"], row["event_date"],
                                   int(row["premium_cents"]), row["status"]))
            if cur.rowcount: stats["accepted"] += 1
            else: stats["duplicates"] += 1
        self.db.commit()
        return stats

    def publish(self):
        """Write date-partitioned JSONL files: lake/dt=YYYY-MM-DD/part-000.jsonl
        Returns number of partitions written. Deterministic ordering."""
        dates = [r[0] for r in self.db.execute("SELECT DISTINCT event_date FROM events ORDER BY 1")]
        for d in dates:
            part_dir = os.path.join(self.lake_dir, f"dt={d}")
            os.makedirs(part_dir, exist_ok=True)
            rows = self.db.execute(
                "SELECT policy_id,event_date,premium_cents,status FROM events WHERE event_date=? ORDER BY policy_id",
                (d,)).fetchall()
            with open(os.path.join(part_dir, "part-000.jsonl"), "w") as f:
                for r in rows:
                    f.write(json.dumps({"policy_id": r[0], "event_date": r[1],
                                        "premium_cents": r[2], "status": r[3]}) + "\n")
        return len(dates)

    def aggregate(self):
        """SQL aggregation: total premium and count by status."""
        return {r[0]: {"count": r[1], "premium_cents": r[2]} for r in self.db.execute(
            "SELECT status, COUNT(*), SUM(premium_cents) FROM events GROUP BY status")}

    def quarantine_report(self):
        return [(r[0], r[1]) for r in self.db.execute("SELECT raw, errors FROM quarantine ORDER BY hash")]

def load_csv(text):
    return list(csv.DictReader(io.StringIO(text)))

def load_json(text):
    return json.loads(text)
