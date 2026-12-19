#!/usr/bin/env bash
source "$(dirname -- "$0")/common.sh"
# По умолчанию ничего не отправляем.
case "${1:-}" in
    test) args=(--start 1 --limit 100 --inject) ;;
    rest) args=(--start 101 --limit 178296 --inject) ;;
    full) args=(--start 1 --limit 178396 --inject) ;;
    clean) args=(--start 1 --limit 178396) ;;
    *) fail 'bash 07-generator.sh {test|rest|full|clean}' ;;
esac
[[ -s ../stream_generator.py ]] || fail 'Нет ../stream_generator.py'
[[ -s ../weather_features.csv ]] || fail 'Нет weather_features.csv'
sudo -v
rows=$(ch --query 'SELECT count() FROM staging.weather_raw')
expected=0
[[ $1 != rest ]] || expected=100
[[ $rows == "$expected" ]] || fail "В raw уже $rows строк, ожидалось $expected. Проверь 20-check.sql."
# Учитываем и сообщения, которые ClickHouse ещё не успел прочитать.
offsets=$(kafka_cli get-offsets --topic "$topic" --time -1)
total=$(awk -F: '$1=="weather_stream" {n++; s+=$3} END {if(n!=3) exit 1; print s+0}' <<< "$offsets")
[[ $total == "$expected" ]] || fail "Сумма конечных смещений Kafka $total, ожидалось $expected."
sudo docker run --rm --pull=never -i --network "${project}_default" \
    --mount "type=bind,src=$(realpath ../weather_features.csv),dst=/data/weather_features.csv,readonly" \
    --entrypoint python "$airflow_image" - --csv /data/weather_features.csv \
    --bootstrap-server kafka:9092 --topic "$topic" "${args[@]}" < ../stream_generator.py
