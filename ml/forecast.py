"""A tiny k-nearest-neighbors regression, implemented with Python lists."""
import csv
from datetime import date, timedelta
from statistics import mean
import json
from storage.disk import atomic_file


def predict(history):
    # At the end of today, look for five past days with a similar range.
    # For each past match, we already know the high and low of the following day.
    today = history[-1]
    def width(day):
        return (day["high"] - day["low"]) / day["low"]
    pairs = list(zip(history, history[1:]))
    nearest = sorted(pairs, key=lambda pair: abs(width(pair[0])-width(today)))[:5]
    return {k: today[k] * mean(b[k] / a[k] for a, b in nearest)
            for k in ("high", "low")}


def forecast(args, folder):
    with (folder.parent / "daily.csv").open() as f:
        data = [{"day": date.fromisoformat(r["day"]), "low": float(r["low"]),
                 "high": float(r["high"])} for r in csv.DictReader(f)]
    # Only use the latest stretch with no missing calendar days.
    history = []
    for day in data:
        if history and day["day"] - history[-1]["day"] != timedelta(days=1):
            history = []
        history.append(day)
    report = {"source": args.source, "consecutive_days": len(history)}
    if len(history) < 21:
        report["status"] = "Need at least 21 complete consecutive days to train and score"
    else:
        report["target_day"] = str(history[-1]["day"] + timedelta(days=1))
        report["forecast"] = predict(history)
        if report["forecast"]["high"] < report["forecast"]["low"]:
            report["status"] = "Crossed estimates. Forecast withheld."
            del report["forecast"]
        # Walk forward: make every prediction using only preceding days.
        test = range(max(14, len(history)-14), len(history))
        estimates = [predict(history[:i]) for i in test]
        report["test_days"] = len(test)
        for key in ("high", "low"):
            report[key + "_mae"] = {
                "model": round(mean(abs(p[key]-history[i][key]) for i,p in zip(test,estimates)), 4),
                "yesterday": round(mean(abs(history[i-1][key]-history[i][key]) for i in test), 4)}
    with atomic_file(folder.parent / "forecast.json") as out:
        out.write((json.dumps(report, indent=2)+"\n").encode())
    print("MODEL    ", report.get("status", "See forecast.json for the baseline comparison"))
