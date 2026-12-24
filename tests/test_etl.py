import csv
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from etl.extract import closed_event
from etl.transform import python_clean
from ml.forecast import predict


class PipelineTest(unittest.TestCase):
    def test_repeated_batch(self):
        with tempfile.TemporaryDirectory() as folder:
            for _ in range(2):
                subprocess.run([sys.executable, "run.py"], check=True,
                    env=dict(os.environ, QF_OUTPUT=folder), capture_output=True)
            root = Path(folder) / "demo"
            with sqlite3.connect(root / "market.db") as db:
                self.assertEqual(db.execute("SELECT count(*) FROM candles").fetchone()[0], 1440)
                self.assertEqual(db.execute("SELECT count(*) FROM batches").fetchone()[0], 1)
            with (root / "daily.csv").open() as f:
                self.assertEqual(len(list(csv.DictReader(f))), 60)
            model = json.loads((root / "forecast.json").read_text())
            self.assertEqual(model["test_days"], 14)
            self.assertEqual(len(json.loads((root/"nodes/client/index.json").read_text())), 1)

    def test_duplicates(self):
        row = (100, 11, 12, 10, 11, 5)
        self.assertEqual(python_clean([row, row]), [row])
        with self.assertRaises(ValueError):
            python_clean([row, (100, 11, 12, 10, 11, 6)])
        with self.assertRaises(ValueError):
            python_clean([(100, 11, 10, 12, 11, 5)])

    def test_live_event(self):
        event = {"k": dict(x=False, s="BTCUSDT", i="1m", t=0, o="1", h="2",
                           l="1", c="2", v="5")}
        self.assertIsNone(closed_event(event))
        event["k"]["x"] = True
        self.assertEqual(closed_event(event), [0,"1","2","1","2","5"])

    def test_flat_prices(self):
        self.assertEqual(predict([dict(low=50, high=50)]*10), {"low":50, "high":50})
