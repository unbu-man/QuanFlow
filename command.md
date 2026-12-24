# QuanFlow on a Mac

Use **two Terminal tabs** for the main test. Start in tab A and paste one block at a time. Check the result before moving on. If any command fails, stop there and see [Fix a problem](#fix-a-problem).

| Tab | What it does |
|---|---|
| **A** | Install the tools once. Start Kafka and leave it running. |
| **B** | Run the pipeline, check SQL and start Airflow. |
| **C** | Optional. Check the Airflow web page while B is busy. |

The first test uses made-up prices. The next one uses **real BTC/USDT data**. No trading account, API key, Docker or separate Hadoop installation is needed. The three Python storage servers start automatically when a job saves data.

[Install](#1-install-python-and-java) · [Storage](#4-test-the-storage-servers) · [Kafka](#5-install-and-start-kafka) · [Real data](#7-run-a-real-day) · [Live feed](#8-capture-a-live-minute) · [Airflow](#9-run-airflow) · [Restart](#next-time)

## 1. Install Python and Java

**Tab A.** Use the default Mac Terminal shell, zsh. Check for Homebrew.

```bash
brew --version
```

If you see `command not found`, install Homebrew from [brew.sh](https://brew.sh/). Run the installer’s **Next steps** for your shell, reopen Terminal and check again. Then run this block.

```bash
brew install git python@3.12 openjdk@21
export JAVA_HOME="$(brew --prefix openjdk@21)/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
python3.12 --version
java -version
git --version
```

**Check** that Python says `3.12` and Java says `21`. The project uses PySpark, so you’ll install Spark with Python in step 3.

## 2. Get the project

Choose **one** block. The rest of the guide assumes the folder is `~/Desktop/QuanFlow`. If your folder is elsewhere, use your path in every tab.

**First download**

```bash
cd ~/Desktop
git clone https://github.com/unbu-man/QuanFlow.git
cd QuanFlow
```

**Already cloned the repository**

```bash
cd ~/Desktop/QuanFlow
git status --short
git pull --ff-only origin main
```

If Git reports a conflict, keep your local work and resolve it before continuing. Run `ls` and look for `run.py`, `requirements.txt`, `kafka-local.sh` and `airflow-local.sh`.

## 3. Install the Python packages

**Tab A.** We keep the project and Airflow in separate folders so their packages can have different versions. You don’t need to run `activate`. Each command names the right Python.

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m pip check
.venv/bin/python -c 'import kafka, pyspark, websockets; print(kafka.__version__, pyspark.__version__, websockets.__version__)'
```

**Expected** — `2.2.15 4.0.1 15.0.1`. The first number is the Kafka Python client. We install the Kafka server separately in step 5.

```bash
python3.12 -m venv .venv-air
.venv-air/bin/python -m pip install "apache-airflow==3.1.5"
.venv-air/bin/python -m pip check
.venv-air/bin/python -c 'import airflow; print(airflow.__version__)'
```

**Expected** — Airflow `3.1.5`. These installs can take several minutes. Keep both environment folders.

## 4. Test the storage servers

**Tab A.** Start with the smallest test. It uses ten bytes, three independent Python processes and two copies per chunk.

```bash
.venv/bin/python -m storage.demo
.venv/bin/python -m unittest discover -v
```

**Check** for three `PASS` messages, then `Ran 14 tests` and `OK`. Server B stops on purpose. The client recovers the file, repairs two missing copies, then proves C has the complete file. The test servers close on their own.

Now run the complete practice pipeline once without Kafka or Spark.

```bash
.venv/bin/python run.py demo
head -3 var/demo/daily.csv
```

**Expected** — 1,441 input events, one duplicate removed, 1,440 hourly rows and 60 complete days. To start each server yourself, try the [optional failure drill](#optional-failure-drill) after the main run. All three processes share one Mac. A separate-machine outage needs a separate test.

## 5. Install and start Kafka

**Tab A.** Download the Apache Kafka 4.0.0 binary into the project’s ignored `var/` folder. The checksum below comes from [Apache’s SHA-512 file](https://archive.apache.org/dist/kafka/4.0.0/kafka_2.13-4.0.0.tgz.sha512).

```bash
mkdir -p var/tools
file=kafka_2.13-4.0.0.tgz
curl -fL --retry 3 "https://archive.apache.org/dist/kafka/4.0.0/$file" -o "var/tools/$file"
expected=00722ab0a6b954e0006994b8d589dcd8f26e1827c47f70b6e820fb45aa35945c19163b0f188caf0caf976c11f7ab005fd368c54e5851e899d2de687a804a5eb9
printf '%s  %s\n' "$expected" "var/tools/$file" | shasum -a 512 -c -
```

Continue only when you see **OK**. Extract the archive once and start the broker.

```bash
tar -xzf "var/tools/$file" -C var/tools
export KAFKA_HOME="$PWD/var/tools/kafka_2.13-4.0.0"
bash kafka-local.sh
```

Wait for **Kafka Server started**. The terminal stays busy. Leave it open. This is one local broker on ports 9092 and 9093. The script handles Kafka storage initialization. You do not need to format anything manually.

## 6. Check Kafka and Spark

Open **tab B** with **Command + T**. A new tab needs the folder path and Java settings again.

```bash
cd ~/Desktop/QuanFlow
export JAVA_HOME="$(brew --prefix openjdk@21)/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
export KAFKA_HOME="$PWD/var/tools/kafka_2.13-4.0.0"
"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 --list
```

An empty list is fine before the first message. A connection error means tab A needs attention.

```bash
.venv/bin/python run.py demo --kafka --spark
"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 --list
```

**Check** for `via Kafka`, `with Spark SQL`, `storage verified` and the topic `quanflow.demo`. This is the same exercise as step 4, now using Kafka and Spark. Spark starts for this job and then exits.

## 7. Run a real day

**Tab B.** Download January 1, 2025 from Binance, send the minute records through Kafka, validate them in Spark and read the saved bytes back into SQLite.

```bash
.venv/bin/python run.py archive --day 2025-01-01 --kafka --spark
"$KAFKA_HOME/bin/kafka-get-offsets.sh" --bootstrap-server 127.0.0.1:9092 --topic quanflow.archive
```

The offset should advance. Now check the database directly.

```bash
.venv/bin/python - <<'PY'
import sqlite3
db = sqlite3.connect("file:var/archive/market.db?mode=ro", uri=True)
result = db.execute("""
  SELECT count(*), max(high), min(low), round(max(high)-min(low), 2)
  FROM candles
  WHERE date(time_ms/1000, 'unixepoch') = '2025-01-01'
""").fetchone()
print("Minutes, high, low, range:", result)
assert result == (1440, 95151.15, 92888.00, 2263.15), "Check the source day and data"
print("PASS")
PY
```

**Expected** — 1,440 minutes and a range of 2,263.15 USDT. The model needs 21 consecutive days, so its waiting message is normal. Repeat this step to test duplicate handling. Kafka offsets will rise, but the SQL count for this date must stay at 1,440.

## 8. Capture a live minute

**Tab B.** Let one BTC/USDT minute finish. Spark starts after the completed message arrives.

```bash
.venv/bin/python run.py live --count 1 --spark
cat var/live/batch/clean.jsonl
```

**Check** for `Closed minute received` and a row containing open, high, low, close and volume. The command exits after one minute record. Change `1` to `3` for a three-minute sample. A partial day gives no daily summary. This version runs a fixed batch and stops. Internet access and feed availability are required.

## 9. Run Airflow

**Tab B.** Keep Kafka running. Airflow starts each step only after the previous one succeeds. The order is **extract → transform → load → model**.

First run the practice workflow once. This sets up the local Airflow database. Wait for the final `success`.

```bash
export PATH="$PWD/.venv-air/bin:$PATH"
QF_SOURCE=demo QF_FULL=1 bash airflow-local.sh test
```

Now let Airflow run the **real archive** through Kafka, Spark, your storage nodes and SQL. The workflow processes the previous UTC day. Give it January 2 to load January 1. The parentheses keep the test settings local to this block.

```bash
(
  export AIRFLOW_HOME="$PWD/var/airflow"
  export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
  export AIRFLOW__CORE__LOAD_EXAMPLES=False
  export QF_HOME="$PWD" QF_PYTHON="$PWD/.venv/bin/python"
  export QF_SOURCE=archive QF_FULL=1
  .venv-air/bin/airflow dags test quanflow_etl 2025-01-02T02:15:00+00:00
)
```

**Check** for `state=success` on the final DAG run. Run the SQL check in step 7 again. Even after two imports, the same date should have 1,440 rows. This test ends on its own. The scheduled service starts in step 11.

## 10. Give the model 21 real days

**Tab B, optional.** One day can test storage. The model needs 21 consecutive complete days. This exercise uses a separate output folder so a newer archive cannot break the streak. It uses the lighter Python transform to save time on the Mac.

```bash
(
  export QF_OUTPUT="$PWD/var/history-test"
  for day in {01..21}; do
    .venv/bin/python run.py archive --day "2025-01-$day" || exit 1
  done
  cat "$QF_OUTPUT/archive/forecast.json"
)
```

**Check** for 30,240 minute rows, 21 days and a target date of January 22, 2025. The test uses seven past days for scoring. On this run, the model’s mean absolute errors were 2,069.43 USDT for the high and 1,338.36 USDT for the low. In `high_mae` and `low_mae`, compare `model` with `yesterday`. Smaller mean absolute error wins. This is a small historical exercise. It does not establish that the model will work on future markets.

If a download fails, fix the connection and rerun the loop. Previously stored timestamps will be updated without doubling the row count.

## 11. Open the Airflow dashboard

**Tab B.** Run this block last because it keeps the tab busy. The PATH line lets Airflow start its own scheduler and web server. The worker limits reduce memory use on an 8 GB Mac.

```bash
export PATH="$PWD/.venv-air/bin:$PATH"
export AIRFLOW__API__WORKERS=1
export AIRFLOW__CORE__PARALLELISM=2
export AIRFLOW__DAG_PROCESSOR__PARSING_PROCESSES=1
QF_SOURCE=archive QF_FULL=1 bash airflow-local.sh start
```

1. Wait for Airflow to start, then open [http://127.0.0.1:8080](http://127.0.0.1:8080).
2. Use the local login shown in tab B. If Airflow says the password was already generated, it prints the location of the local password file. Keep it private.
3. Find `quanflow_etl`. Only enable it if you want daily runs. You can trigger one run from the page. Open its task logs to see the four steps.
4. The schedule is **09:15 Phnom Penh time** (02:15 UTC). The Mac, Kafka and Airflow must be running. If the previous day’s archive is late, Airflow retries twice at five-minute intervals. A missed day can be loaded with step 7 by changing the date.

For a lighter dashboard practice run, stop tab B with Control+C. Use the same exports above and replace its last command with `QF_SOURCE=demo QF_FULL=0 bash airflow-local.sh start`. This uses synthetic data and skips Kafka and Spark.

**Optional tab C.** You can check the web server without logging in.

```bash
curl -sSL -o /dev/null -w 'Airflow HTTP %{http_code}\n' http://127.0.0.1:8080/
```

Expect HTTP 200 once the page is ready. To check individual tasks, use the dashboard.

## Stop safely

- If you enabled the schedule just for practice, pause the DAG in the browser. Wait for any active run to finish.
- Press **Control+C** in tab B to stop Airflow. Then press **Control+C** in tab A to stop Kafka. Wait for both prompts.
- Keep `var/`. It contains your databases, node data, the downloaded tools and Airflow’s private settings. Keep `.venv/` and `.venv-air/` too. They are ignored by Git.

## Next time

Skip all installations. Use these two blocks after opening Terminal.

**Tab A — start Kafka**

```bash
cd ~/Desktop/QuanFlow
export JAVA_HOME="$(brew --prefix openjdk@21)/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
export KAFKA_HOME="$PWD/var/tools/kafka_2.13-4.0.0"
bash kafka-local.sh
```

**Tab B — after Kafka starts, run the pipeline once**

```bash
cd ~/Desktop/QuanFlow
export JAVA_HOME="$(brew --prefix openjdk@21)/libexec/openjdk.jdk/Contents/Home"
export PATH="$PWD/.venv-air/bin:$JAVA_HOME/bin:$PATH"
QF_SOURCE=demo QF_FULL=1 bash airflow-local.sh test
```

For the real archive, use the dated test in step 9. For the dashboard, use step 11.

## Optional failure drill

To see how the storage works by hand, use four tabs **after stopping Kafka and Airflow**. This separate exercise saves files under `.qf/`. Your pipeline results in `var/` stay separate.

In each tab, run `cd ~/Desktop/QuanFlow`. Then start one node per tab.

| Tab | Run this command |
|---|---|
| A | `.venv/bin/python -m storage.node A 8001` |
| B | `.venv/bin/python -m storage.node B 8002` |
| C | `.venv/bin/python -m storage.node C 8003` |

In **tab D**, use the actual cleaned file from step 7. Save it in four KiB pieces. Inspect the first entries of the chunk map.

```bash
.venv/bin/python -m storage.client put var/archive/2025-01-01/clean.jsonl --size 4096
.venv/bin/python -m storage.client list
head -24 .qf/index.json
```

Press **Control+C in B only**. Return to D and run the following. A new output folder keeps earlier downloads safe.

```bash
checkdir="$(mktemp -d "$PWD/var/restore.XXXXXX")"
.venv/bin/python -m storage.client --trace get clean.jsonl "$checkdir/recovered.jsonl"
cmp var/archive/2025-01-01/clean.jsonl "$checkdir/recovered.jsonl" && echo "PASS - identical bytes"
.venv/bin/python -m storage.client --trace repair
.venv/bin/python -m storage.client repair
```

**Expected** — the file matches even with B offline. The first repair replaces missing copies. In a fresh lab I saw 28 for this file. The second says `Copies repaired: 0`. Restart B using its command above. Press **Control+C** in each server tab to finish. For more exercises, see the [storage lesson](storage/README.md).

## Fix a problem

| What you see | What to do |
|---|---|
| `No such file` for `run.py` | Run `pwd` and `ls`. Return to the folder with `run.py` and both shell scripts. |
| `NoBrokersAvailable` | Check tab A for `Kafka Server started`. Run the topic list command in step 6. |
| `JAVA_GATEWAY_EXITED` | Run `"$JAVA_HOME/bin/java" -version` in the failing tab. Repeat both Java exports for that tab. |
| `FileNotFoundError` mentioning `airflow` | Stop the failed launch. Repeat step 11 including the PATH export. |
| Port already in use | Run `lsof -nP -iTCP:9092 -iTCP:9093 -iTCP:8080 -sTCP:LISTEN`. Check which local service owns the port before starting a second copy. |
| Live stream disconnects | Run step 7 to test the archive path. Retry live mode when the feed is available. A dropped live batch has no automatic gap recovery. |
| Mac runs out of memory | Stop Airflow and Kafka. Close unused apps. Run `QF_FULL=0 QF_SOURCE=demo bash airflow-local.sh test` for a lighter check. |
| The model says it needs more days | This is expected for short runs. Follow step 10, which saves results under `var/history-test/`. |

## What was checked

The project commands were exercised on Linux with Python 3.12, Java 21 and one local Kafka broker. The Airflow test used the January 1 archive, and a separate live test captured one completed minute. Homebrew and Mac-specific setup steps still need a Mac check. The scheduled service was started for a local web check. An unattended daily cycle and multiple physical machines were outside this check.

## References

[Homebrew](https://brew.sh/) · [Python 3.12](https://formulae.brew.sh/formula/python@3.12) · [Java 21](https://formulae.brew.sh/formula/openjdk@21) · [Kafka binary](https://archive.apache.org/dist/kafka/4.0.0/) · [Spark 4.0.1](https://spark.apache.org/docs/4.0.1/api/python/getting_started/install.html) · [Airflow 3.1.5](https://airflow.apache.org/docs/apache-airflow/3.1.5/start.html) · [Binance archive guide](https://github.com/binance/binance-public-data)
