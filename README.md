# QuanFlow

**One question to start with. Can I trust the trading data I saved?**

This project takes market records through one ETL pipeline. You can stop after each step, open the output and see what changed. The model comes after the data is saved.

## Start here on your Mac

Unzip the download. Open Terminal. With Python 3.11 or 3.12, run these commands.

```bash
cd ~/Downloads/QuanFlow_Platform
python3 run.py
```

This first run needs no downloads or extra packages. It creates 60 days of **made-up hourly data**, plus one deliberate duplicate. It starts three Python storage servers, stops B during the read, then closes the remaining servers. The files stay on your Mac.

| Open this file | What to look for |
|---|---|
| `var/demo/batch/raw.jsonl` | The first candle appears twice. |
| `var/demo/batch/clean.jsonl` | Each hour appears once. There are 1,440 rows. |
| `var/demo/nodes/client/index.json` | Every chunk has two locations among A, B and C. |
| `var/demo/daily.csv` | SQL turns the 1,440 hourly candles into 60 complete days. |
| `var/demo/forecast.json` | Compare the model’s errors with using yesterday’s prices. Smaller errors are better. |

**Try this.** Run `python3 run.py` again. Why are there still 1,440 rows? Look at the primary key and the conflict rule in [load.py](etl/load.py).

## Follow one record through the project

| Step | Read the code | What happens |
|---|---|---|
| Extract | [extract.py](etl/extract.py) and [events.py](streaming/events.py) | Get a practice candle, an archived minute or a closed live minute. Kafka carries the events in the full setup. |
| Transform | [transform.py](etl/transform.py) | Check price ranges, remove duplicates and catch gaps. Spark SQL does the full run. Plain Python handles the first exercise. |
| Load | [load.py](etl/load.py) and [manager.py](storage/manager.py) | Save clean data twice across three nodes. Read the file back and verify it before loading SQLite. |
| Analyze | [daily.sql](sql/daily.sql) | Group the candles into UTC days and calculate each high, low, range and volume. |
| Predict | [forecast.py](ml/forecast.py) | Use the five closest historical daily ranges to estimate the next high and low. Compare against yesterday’s values. |
| Schedule | [quanflow.py](dags/quanflow.py) | Airflow runs Extract, Transform, Load and Model in order. A failed task blocks the next one. |

## Try a real Bitcoin day

```bash
python3 run.py archive --day 2025-01-01
cat var/archive/daily.csv
```

This command uses the public Binance spot archive and needs an internet connection. Check the result for January 1, 2025 UTC. The high was 95,151.15 USDT. The low was 92,888.00. Their difference was **2,263.15 USDT**. Here the 1,440 rows are minutes in one real day.

The real model waits for at least 21 consecutive complete days. To practice collecting those days, run this optional loop. It makes one ZIP request and one checksum request per day. The loop stops at the first failed date. Repeat the same loop after fixing the problem.

```bash
for d in {01..21}; do
  python3 run.py archive --day "2025-01-$d" || break
done
```

## Learn one part at a time

Run each command separately to see the same steps that Airflow calls.

```bash
python3 run.py demo --stage extract
python3 run.py demo --stage transform
python3 run.py demo --stage load
python3 run.py demo --stage model
```

Run `python3 -m storage.demo` to watch the bytes move when one server fails. Open [the storage lesson](storage/README.md) to study the repair code. Run `python3 -m unittest discover -v` for the 14 offline tests.

When you are ready, follow [SETUP.md](SETUP.md) to use **Airflow, Kafka and Spark together**. On a Mac with 8 GB RAM, close other heavy apps first.

## What this version proves

This is a single-machine learning project. It uses real HTTP processes with two copies per chunk. The metadata index lives on one computer. Keep backups of important files. The demo, archive and live paths each have their own storage and SQL database. Avoid running parallel jobs on the same feed.

Live mode captures a fixed number of closed minutes. A dropped connection or a time gap fails the batch. It has no automatic gap recovery. The database keeps valid historic rows across runs. Repeated calculations on a demo dataset are software tests, not evidence of trading performance.
