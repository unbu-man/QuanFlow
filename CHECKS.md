# What has been checked

Test environment was Linux, Python 3.12, Java 21, Apache Kafka 4.0.0, PySpark 4.0.1 and Airflow 3.1.5. The source uses Python and shell commands compatible with macOS. The Mac itself was not used for these tests.

| Check | Observed result |
|---|---|
| Offline tests | 14 passed. They include failure recovery, damage to a stored chunk, duplicate events and repeated loads. |
| Airflow test run with Kafka and Spark | All four tasks completed in order. One duplicate among 1,441 synthetic events was removed. The SQL table held 1,440 hourly records and 60 days. |
| Replicated storage | The demo read and verified the stored batch with node B stopped. |
| Daily archive | The January 1, 2025 BTCUSDT ZIP passed the checksum. All 1,440 UTC minute slots were present. The range was 2,263.15 USDT. |
| WebSocket | One completed BTCUSDT minute passed through Kafka, Python validation, replicated storage and SQLite. No complete day was reported. |
| Model on synthetic data | Over 14 test days the high MAE was 1.6460 versus 1.5879 for yesterday. The low MAE was 1.4958 versus 1.5071. The baseline won on highs. These are practice values only. |

The live check and archive check were separate from the full synthetic Airflow run. The system was not deployed. Multi-host performance, unattended scheduling, uninterrupted streaming and predictive power on real markets remain unverified.
