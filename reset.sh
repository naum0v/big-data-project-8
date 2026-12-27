#!/usr/bin/env bash
if [[ "${BASH_SOURCE[0]}" != "$0" ]]; then
    echo 'Запустите отдельным процессом: bash reset.sh'
    return 1
fi
set -euo pipefail

cd "$(dirname -- "$0")"
file=clickhouse-airflow-kafka-final/docker-compose-clickhouse-airflow-kafka-final.yaml
compose=(docker compose -p weather-lr8 -f "$file")

# Для down нужны только имена ресурсов. Значения паролей не используются.
export LAB8_CH_PASSWORD=unused LAB8_CH_JSON=null LAB8_AIRFLOW_PASSWORD=unused
export LAB8_PG_PASSWORD=unused LAB8_WEB_KEY=unused LAB8_FERNET_KEY=unused

"${compose[@]}" config --format json | python3 -c '
import json, sys
config = json.load(sys.stdin)
expected = {"ch_data", "kafka_data", "pg_data", "airflow_logs"}
volumes = config["volumes"]
if config["name"] != "weather-lr8" or set(volumes) != expected:
    sys.exit("Другой проект или изменился набор томов. Сброс отменён.")
for key, volume in volumes.items():
    if volume.get("external") or volume["name"] != "weather-lr8_" + key:
        sys.exit("Обнаружен сторонний том. Сброс отменён.")
'

echo 'Будут удалены контейнеры и данные weather-lr8: ClickHouse, Kafka, история и логи Airflow.'
read -r -p 'Для сброса введите RESET: ' answer
if [[ "$answer" != RESET ]]; then
    echo 'Сброс отменён.'
    exit 0
fi

"${compose[@]}" down --volumes
echo 'Стенд удалён. CSV и образы сохранены.'
