"""E: read a stream of raw candles. Keep synthetic and real feeds separate."""
import csv
import hashlib
import io
import json
import random
from datetime import date, datetime, timezone
from urllib.request import urlopen
from zipfile import ZipFile

from storage.disk import atomic_file

BASE = "https://data.binance.vision/data/spot/daily/klines/BTCUSDT/1m"
FIELDS = ("time_ms", "open", "high", "low", "close", "volume")


def practice():
    # Reproducible hourly sample. One deliberate duplicate tests the transform.
    rng = random.Random(17)
    price = 100.0
    for i in range(60 * 24):
        end = round(price * (1 + rng.uniform(-.012, .012)), 2)
        row = [1735689600000 + i * 3600000, price, max(price, end) + 1,
               min(price, end) - 1, end, rng.randint(10, 250)]
        yield row
        if i == 0:
            yield row
        price = end


def archive(day):
    if not date(2025, 1, 1) <= day < datetime.now(timezone.utc).date():
        raise ValueError("Choose a complete UTC day from 2025 onwards.")
    url = f"{BASE}/BTCUSDT-1m-{day}.zip"
    with urlopen(url, timeout=45) as response:
        body = response.read()
    with urlopen(url + ".CHECKSUM", timeout=45) as response:
        expected = response.read().decode().split()[0]
    if hashlib.sha256(body).hexdigest() != expected:
        raise ValueError("Archive checksum failed")
    with ZipFile(io.BytesIO(body)) as source:
        with source.open(f"BTCUSDT-1m-{day}.csv") as data:
            for row in csv.reader(io.TextIOWrapper(data)):
                # Spot archives from 2025 use microseconds, streams use milliseconds.
                if len(row) != 12 or int(row[0]) % 1000:
                    raise ValueError("Unexpected archive format")
                yield [int(row[0]) // 1000, *row[1:6]]


def closed_event(event):
    k = event["k"]
    if not k["x"] or k["s"] != "BTCUSDT" or k["i"] != "1m":
        return None
    return [k["t"], k["o"], k["h"], k["l"], k["c"], k["v"]]


def live(count):
    from websockets.sync.client import connect
    url = "wss://data-stream.binance.vision:443/ws/btcusdt@kline_1m"
    with connect(url, open_timeout=15) as socket:
        seen = set()
        while len(seen) < count:
            row = closed_event(json.loads(socket.recv(timeout=90)))
            if row and row[0] not in seen:
                print("Closed minute received:", row[0], flush=True)
                seen.add(row[0])
                yield row


def extract(args, folder):
    if args.source == "demo":
        rows = practice()
    elif args.source == "archive":
        rows = archive(args.day)
    else:
        rows = live(args.count)
    if args.kafka:
        from streaming.events import through_kafka
        rows = through_kafka(rows, args.source)
    with atomic_file(folder / "raw.jsonl") as output:
        count = 0
        for row in rows:
            output.write((json.dumps(dict(zip(FIELDS, row))) + "\n").encode())
            count += 1
    print(f"EXTRACT   {count:,} events via", "Kafka" if args.kafka else "direct input")
