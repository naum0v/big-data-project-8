#!/usr/bin/env bash
source "$(dirname -- "$0")/common.sh"
sudo -v
proxy=${LAB8_PROXY:-http://192.168.56.1:10819}
has_image() { sudo docker image inspect "$1" >/dev/null 2>&1; }
pull_if_missing() {
    has_image "$1" && return 0
    [[ $(sudo docker info --format '{{.HTTPSProxy}}') == "$proxy" ]] ||
        fail "Прокси Docker не совпадает с LAB8_PROXY."
    sudo docker pull "$1"
}

for image in postgres:13 apache/kafka:3.9.1 clickhouse/clickhouse-server:24.8.14; do
    pull_if_missing "$image"
done
if ! has_image "$airflow_image"; then
    base=apache/airflow-with-ch-plugin:2.11.2
    has_image "$base" || base=apache/airflow:2.11.2
    pull_if_missing "$base"
    curl --noproxy '' --proxy "$proxy" --max-time 20 -fsS -o /dev/null \
        https://pypi.org/simple/apache-airflow-providers-apache-kafka/
    sudo docker build --pull=false --network=host --build-arg BASE="$base" \
        --build-arg HTTPS_PROXY="$proxy" --build-arg HTTP_PROXY="$proxy" \
        -t "$airflow_image" - < Dockerfile
fi
sudo docker run --pull=never --rm --network none -i --entrypoint python "$airflow_image" - <<'PY'
import airflow
import confluent_kafka
from airflow.models import Variable
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
if airflow.__version__ != "2.11.2":
    raise SystemExit(airflow.__version__)
if Variable(key="check", val="1").val != "1":
    raise SystemExit("Ошибка чтения Airflow Variable")
print("Airflow, ClickHouse и Kafka готовы")
PY
