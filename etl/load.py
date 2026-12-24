"""L: save the clean batch on three Python nodes. Populate SQL from a verified read."""
import csv
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
from storage.demo import Lab
from storage.disk import atomic_file

SQL = Path(__file__).resolve().parents[1] / "sql" / "daily.sql"


def load(args, folder):
    body = (folder / "clean.jsonl").read_bytes()
    key = hashlib.sha256(body).hexdigest()
    with tempfile.TemporaryDirectory() as tmp, Lab(folder.parent / "nodes") as lab:
        source = Path(tmp) / (key + ".jsonl")
        source.write_bytes(body)
        if source.name not in lab.store.load():
            lab.store.put(source, size=65536)
        if args.source == "demo":
            lab.stop("B")  # Demonstrate that SQL loads even with one node offline.
        copy = Path(tmp) / "readback.jsonl"
        lab.store.get(source.name, copy)
        if copy.read_bytes() != body:
            raise RuntimeError("Storage mismatch")
        rows = [json.loads(line) for line in copy.read_text().splitlines()]

    db = sqlite3.connect(folder.parent / "market.db", timeout=15)
    db.row_factory = sqlite3.Row
    try:
        with db:
            db.execute("""CREATE TABLE IF NOT EXISTS candles(
                       time_ms INTEGER PRIMARY KEY, open REAL, high REAL,
                       low REAL, close REAL, volume REAL)""")
            db.executemany("""INSERT INTO candles VALUES
                  (:time_ms,:open,:high,:low,:close,:volume)
                  ON CONFLICT(time_ms) DO UPDATE SET open=excluded.open,
                  high=excluded.high, low=excluded.low, close=excluded.close,
                  volume=excluded.volume""", rows)
            db.execute("CREATE TABLE IF NOT EXISTS batches(digest TEXT PRIMARY KEY, n INTEGER)")
            db.execute("INSERT OR IGNORE INTO batches VALUES (?,?)", (key, len(rows)))
            slots = 24 if args.source == "demo" else 1440
            days = db.execute(SQL.read_text(), {"slots": slots}).fetchall()
            count = db.execute("SELECT count(*) FROM candles").fetchone()[0]
    finally:
        db.close()
    with atomic_file(folder.parent / "daily.csv") as f:
        import io
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(["day", "high", "low", "daily_range", "volume", "candles"])
        writer.writerows(days)
        f.write(buf.getvalue().encode())
    print(f"LOAD      storage verified, {count:,} SQLite rows, {len(days)} complete days")
    if args.source == "demo":
        print("          The read succeeded with storage node B offline.")
