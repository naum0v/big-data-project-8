#!/usr/bin/env bash
source "$(dirname -- "$0")/common.sh"
# Сначала проверяем весь комплект, затем обновляем каталог DAG.
files=(weather_callbacks.py weather_incremental_etl_dag.py weather_kafka_watcher_dag.py)
for name in "${files[@]}"; do
    [[ -s "../airflow/$name" ]] || fail "Не найден ../airflow/$name"
done
mkdir -p "$LAB8_DAGS"
for name in "${files[@]}"; do
    install -m 0644 "../airflow/$name" "$LAB8_DAGS/.$name.tmp"
    mv -f -- "$LAB8_DAGS/.$name.tmp" "$LAB8_DAGS/$name"
done
dc exec -T airflow-scheduler python - <<'PY'
import sys
sys.path.insert(0, "/opt/airflow/dags")
from airflow.models import DagBag
bag = DagBag("/opt/airflow/dags", include_examples=False)
missing = {"weather_incremental_etl_dag", "weather_kafka_watcher_dag"} - set(bag.dags)
if bag.import_errors or missing:
    raise SystemExit(f"Проверь импорт DAG. Ошибки в {list(bag.import_errors)}, отсутствуют {missing}")
print("Оба DAG прочитаны.")
PY
dc exec -T airflow-triggerer python -c 'from weather_callbacks import signal; print("Triggerer видит signal")'
