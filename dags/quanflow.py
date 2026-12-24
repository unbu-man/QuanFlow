"""The same four commands, now orchestrated by Airflow 3."""
import os
from datetime import timedelta
from pathlib import Path
import pendulum
from airflow.sdk import dag, task, get_current_context


@dag(dag_id="quanflow_etl", schedule="15 2 * * *",
     start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
     catchup=False, max_active_runs=1, tags=["quanflow"])
def quanflow():
    @task(retries=2, retry_delay=timedelta(minutes=5))
    def run_stage(step):
        import subprocess
        root = Path(os.environ["QF_HOME"])
        python = os.environ.get("QF_PYTHON", str(root / ".venv" / "bin" / "python"))
        source = os.environ.get("QF_SOURCE", "demo")
        if source not in ("archive", "demo"):
            raise ValueError("Airflow supports archive or demo")
        cmd = [python, str(root / "run.py"), source, "--stage", step]
        if source == "archive":
            end = get_current_context()["data_interval_end"]
            day = end.in_timezone("UTC").date() - timedelta(days=1)
            cmd.extend(["--day", str(day)])
        if os.environ.get("QF_FULL") == "1":
            cmd.extend(["--kafka", "--spark"])
        subprocess.run(cmd, cwd=root, check=True)

    e, t, l, m = [run_stage.override(task_id=s)(s) for s in ("extract","transform","load","model")]
    e >> t >> l >> m


quanflow()
