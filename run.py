"""Single entry point used by the terminal and Apache Airflow."""
import argparse
from datetime import date
from pathlib import Path
import os
import fcntl

from etl.extract import extract
from etl.transform import transform
from etl.load import load
from ml.forecast import forecast

STEPS = {"extract": extract, "transform": transform, "load": load, "model": forecast}
ROOT = Path(__file__).resolve().parent


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("source", choices=["demo", "archive", "live"], default="demo", nargs="?")
    cli.add_argument("--day", type=date.fromisoformat, help="UTC date for archive mode")
    cli.add_argument("--count", type=int, default=3, help="Number of live minutes")
    cli.add_argument("--stage", choices=STEPS, help="Run just one step")
    cli.add_argument("--spark", action="store_true")
    cli.add_argument("--kafka", action="store_true")
    args = cli.parse_args()
    if args.source == "archive" and args.day is None:
        cli.error("Use archive --day YYYY-MM-DD")
    if args.source != "archive" and args.day:
        cli.error("--day is for archive mode")
    if not 1 <= args.count <= 1440:
        cli.error("Use 1 to 1440 minutes")
    if args.source == "live":
        args.kafka = True
    folder = Path(os.environ.get("QF_OUTPUT", ROOT / "var")) / args.source / str(args.day or "batch")
    folder.mkdir(parents=True, exist_ok=True)
    print("Source:", "SYNTHETIC HOURLY EXERCISE" if args.source=="demo" else "BTCUSDT " + args.source)
    with (folder.parent / ".run.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        for name, job in STEPS.items():
            if args.stage is None or args.stage == name:
                job(args, folder)
    print("Output:", folder.parent)


if __name__ == "__main__":
    main()
