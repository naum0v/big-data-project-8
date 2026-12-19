#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
project=lab8-weather
topic=weather_stream
airflow_image=lab8-airflow:2.11.2

dc() {
    sudo --preserve-env=LAB8_CH_PASSWORD,LAB8_AIRFLOW_PASSWORD,LAB8_PG,LAB8_WEB_KEY,LAB8_CLICK_CONN,LAB8_FERNET,WEATHER_ETL_SCHEDULE \
        docker compose -p "$project" --env-file /dev/null -f compose.yaml "$@"
}

ch() {
    dc exec -T clickhouse-single-node bash -c \
        'export CLICKHOUSE_USER CLICKHOUSE_PASSWORD; exec clickhouse-client --user "$CLICKHOUSE_USER" "$@"' bash "$@"
}

kafka_cli() {
    local tool=$1
    shift
    dc exec -T kafka "/opt/kafka/bin/kafka-${tool}.sh" --bootstrap-server kafka:9092 "$@"
}

fail() {
    echo "$*" >&2
    exit 1
}
