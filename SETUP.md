# Connect all six parts

Start with the [first run](README.md). These steps add the real services. Use the same project folder in every Terminal tab. A personal Mac or Linux computer is enough for this lab. Everything stays on localhost.

## 1. Install the extra Python tools once

Use Python 3.12 and a Java 21 JDK. These are the versions used in the integration test. Check the first two commands before continuing. See [Python downloads](https://www.python.org/downloads/macos/) and [JDK 21](https://adoptium.net/temurin/releases/?version=21) if needed.

```bash
cd ~/Downloads/QuanFlow_Platform
python3.12 --version
java -version
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
python3.12 -m venv .venv-air
.venv-air/bin/python -m pip install "apache-airflow==3.1.5"
```

The first environment runs the pipeline. Airflow gets a separate environment to keep its dependencies apart.

## 2. Start one Kafka broker in Terminal A

Download the [Kafka 4.0.0 binary archive](https://archive.apache.org/dist/kafka/4.0.0/kafka_2.13-4.0.0.tgz) and extract it in Downloads. The script expects the binary folder with a `bin` directory. Leave this tab running.

```bash
cd ~/Downloads/QuanFlow_Platform
export KAFKA_HOME="$HOME/Downloads/kafka_2.13-4.0.0"
bash kafka-local.sh
```

Wait for `Kafka Server started`. This lab uses ports 9092 and 9093. If another broker is already running on those ports, stop the lab and decide which broker to use. The script creates local Kafka files in `var/kafka/`.

## 3. Run Airflow once in Terminal B

```bash
cd ~/Downloads/QuanFlow_Platform
bash airflow-local.sh test
```

The test runs one Airflow workflow with four tasks. It uses the synthetic dataset, Kafka and Spark. Look for `success` at the end. This test leaves no Airflow web service running. It does not enable a daily schedule.

To troubleshoot, try the component commands in order.

```bash
.venv/bin/python run.py demo --kafka
.venv/bin/python run.py demo --spark
.venv/bin/python run.py demo --kafka --spark
```

Each Kafka run has its own ID. The producer sends records to partition 0 of a feed-specific topic. The reader retrieves the acknowledged offsets for that run. Spark processes the resulting batch in two local threads. The exercise deliberately cross-checks Spark’s result with Python in memory. This design is for small batches.

## 4. Capture a live minute

Leave Kafka running. In Terminal B, run the following command and wait for the next one-minute BTC/USDT candle to close.

```bash
.venv/bin/python run.py live --count 1
cat var/live/batch/clean.jsonl
```

A single minute gives you one SQL row and no complete daily summary. To capture three minutes and transform them with Spark, run `.venv/bin/python run.py live --count 3 --spark`. The live source depends on network and regional availability.

## 5. Optional daily archive schedule

```bash
QF_SOURCE=archive bash airflow-local.sh start
```

Open [local Airflow](http://localhost:8080), sign in using the local setup details and enable `quanflow_etl`. Each scheduled run processes the previous UTC day at 02:15 UTC, or 09:15 in Phnom Penh. It retries twice after a failure. A late archive may require a manual rerun. The schedule uses `catchup=False`. For missed dates, use the archive command in the README.

Keep Kafka, Airflow and your Mac awake for scheduled execution. To run the scheduler with just Python and SQLite plus the custom storage, use `QF_FULL=0 QF_SOURCE=archive bash airflow-local.sh start`. Control+C stops each local service. Keep the files in `var/` for future runs.

## Read the official references

[Binance archives](https://github.com/binance/binance-public-data) · [Public market streams](https://github.com/binance/binance-spot-api-docs/blob/master/faqs/market_data_only.md) · [Airflow TaskFlow](https://airflow.apache.org/docs/apache-airflow/stable/tutorial/taskflow.html) · [Kafka quickstart](https://kafka.apache.org/40/getting-started/quickstart/) · [PySpark](https://spark.apache.org/docs/latest/api/python/getting_started/install.html)
