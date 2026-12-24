"""T: check values, remove repeated minutes, and put records in UTC order."""
from datetime import datetime, timezone
import json
import math
import os
import sys

from etl.extract import FIELDS
from storage.disk import atomic_file


def python_clean(rows):
    by_time = {}
    for row in rows:
        t, o, h, low, c, v = row
        if not (0 < low <= min(o, c) <= max(o, c) <= h and v >= 0):
            raise ValueError(f"Impossible prices or volume at {t}")
        if t in by_time and row != by_time[t]:
            raise ValueError(f"Conflicting values at {t}")
        by_time[t] = row
    return sorted(by_time.values())


def spark_clean(rows):
    from pyspark.sql import SparkSession
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    spark = (SparkSession.builder.master("local[2]").appName("QuanFlow")
             .config("spark.driver.host", "127.0.0.1")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    try:
        spark.sparkContext.setLogLevel("ERROR")
        df = spark.createDataFrame(rows, list(FIELDS))
        df.createOrReplaceTempView("raw_candles")
        valid = spark.sql("""
            SELECT DISTINCT * FROM raw_candles
            WHERE low > 0 AND low <= least(open, close)
              AND high >= greatest(open, close) AND volume >= 0
            ORDER BY time_ms
        """)
        output = [tuple(r) for r in valid.collect()]
        # Refuse to discard invalid data silently. Cross-check this small lab.
        if output != python_clean(rows):
            raise ValueError("Spark and Python checks disagree")
        return output
    finally:
        spark.stop()


def transform(args, folder):
    rows = []
    for line in (folder / "raw.jsonl").read_text().splitlines():
        obj = json.loads(line)
        if type(obj["time_ms"]) is not int:
            raise ValueError("Expected an integer timestamp")
        prices = [float(obj[k]) for k in FIELDS[1:]]
        if not all(map(math.isfinite, prices)):
            raise ValueError("Non-finite number")
        rows.append((obj["time_ms"], *prices))
    clean = spark_clean(rows) if args.spark else python_clean(rows)
    step = 3600000 if args.source == "demo" else 60000
    expected = args.count if args.source == "live" else 1440
    if len(clean) != expected or any(r[0] % step for r in clean):
        raise ValueError("Missing, off-grid or unexpected time slots")
    if any(b[0] - a[0] != step for a, b in zip(clean, clean[1:])):
        raise ValueError("Time gap in batch")
    if args.source == "archive":
        if any(datetime.fromtimestamp(r[0]/1000, timezone.utc).date() != args.day for r in clean):
            raise ValueError("Wrong UTC day")
    with atomic_file(folder / "clean.jsonl") as target:
        for row in clean:
            target.write((json.dumps(dict(zip(FIELDS, row))) + "\n").encode())
    print(f"TRANSFORM {len(clean):,} clean rows, {len(rows)-len(clean)} duplicates removed",
          "with Spark SQL" if args.spark else "with Python")
