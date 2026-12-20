#!/usr/bin/env bash
source "$(dirname -- "$0")/common.sh"
dc ps -a
ch --query "SELECT version(), hostName()"
kafka_cli topics --describe --topic "$topic"
groups=$(kafka_cli consumer-groups --list)
for group in clickhouse_weather_group airflow_weather_group; do
    if grep -Fxq "$group" <<< "$groups"; then
        kafka_cli consumer-groups --describe --group "$group"
    else
        echo "$group пока не появилась"
    fi
done
curl --noproxy '*' -fsS --max-time 5 "http://127.0.0.1:$LAB8_HTTP/health"
echo
