#!/bin/bash
set -eu
cd "$(dirname "$0")"
export QF_HOME="$PWD" QF_PYTHON="$PWD/.venv/bin/python"
export AIRFLOW_HOME="$PWD/var/airflow"
export AIRFLOW__CORE__LOAD_EXAMPLES=False AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__API__HOST=127.0.0.1
export QF_FULL="${QF_FULL:-1}" QF_SOURCE="${QF_SOURCE:-demo}"
mkdir -p "$AIRFLOW_HOME"
if [ ! -x "$QF_PYTHON" ] || [ ! -x .venv-air/bin/airflow ]; then
  echo 'Please follow SETUP.md to create both Python environments.'
  exit 1
fi
.venv-air/bin/airflow db migrate
case "${1:-test}" in
  test) .venv-air/bin/python -c 'from dags.quanflow import quanflow; run = quanflow().test(); print(run.state); raise SystemExit(0 if run.state == "success" else 1)' ;;
  start) exec .venv-air/bin/airflow standalone ;;
  *) echo 'Use test or start'; exit 1 ;;
esac
