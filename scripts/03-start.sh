#!/usr/bin/env bash
source "$(dirname -- "$0")/common.sh"
sudo -v
mkdir -p "$LAB8_DAGS"
# При повторном старте существующих контейнеров пароли уже заданы.
if [[ $(dc ps -a -q airflow-scheduler) && $(dc ps -a -q airflow-triggerer) &&
      $(dc ps -a -q airflow-webserver) && $(dc ps -a -q postgres) &&
      $(dc ps -a -q clickhouse-single-node) && $(dc ps -a -q kafka) ]]; then
    dc start postgres kafka clickhouse-single-node
    dc start airflow-scheduler airflow-triggerer airflow-webserver
else
    if [[ -z ${LAB8_CH_PASSWORD:-} ]]; then
        read -rs -p 'Пароль ClickHouse для admin (ввод скрыт) ' LAB8_CH_PASSWORD
        echo
    fi
    if [[ -z ${LAB8_AIRFLOW_PASSWORD:-} ]]; then
        read -rs -p 'Пароль Airflow для airflow (ввод скрыт) ' LAB8_AIRFLOW_PASSWORD
        echo
    fi
    [[ -n "$LAB8_CH_PASSWORD" && -n "$LAB8_AIRFLOW_PASSWORD" ]] || fail 'Пароли не могут быть пустыми.'
    export LAB8_CH_PASSWORD LAB8_AIRFLOW_PASSWORD
    LAB8_PG=$(printf 'lab8-pg:%s' "$LAB8_AIRFLOW_PASSWORD" | sha256sum | cut -d' ' -f1)
    LAB8_WEB_KEY=$(printf 'lab8-web:%s' "$LAB8_AIRFLOW_PASSWORD" | sha256sum | cut -d' ' -f1)
    LAB8_FERNET=$(python3 - <<'PY'
import base64
import hashlib
import os
key = hashlib.sha256(("lab8-fernet:" + os.environ["LAB8_AIRFLOW_PASSWORD"]).encode()).digest()
print(base64.urlsafe_b64encode(key).decode())
PY
)
    LAB8_CLICK_CONN=$(python3 - <<'PY'
import json
import os
print(json.dumps(dict(conn_type="clickhouse", host="clickhouse-single-node",
                      login="admin", password=os.environ["LAB8_CH_PASSWORD"], port=8123)))
PY
)
    export LAB8_PG LAB8_WEB_KEY LAB8_CLICK_CONN LAB8_FERNET
    dc up -d --no-build --pull never
    unset LAB8_CH_PASSWORD LAB8_AIRFLOW_PASSWORD LAB8_PG LAB8_WEB_KEY LAB8_CLICK_CONN LAB8_FERNET
fi

echo 'Проверяем ClickHouse, Kafka и Airflow...'
for attempt in {1..60}; do
    if ch --query 'SELECT 1' >/dev/null 2>&1 &&
       curl --noproxy '*' -fsS --max-time 4 "http://127.0.0.1:$LAB8_HTTP/health" 2>/dev/null |
       python3 -c 'import json,sys
data=json.load(sys.stdin)
sys.exit(not all(data.get(k,{}).get("status")=="healthy" for k in ("metadatabase","scheduler","triggerer")))' 2>/dev/null &&
       kafka_cli topics --list >/dev/null 2>&1; then
        dc ps
        echo 'Стенд готов.'
        exit 0
    fi
    sleep 4
done
dc ps -a
fail 'Не все сервисы готовы. Проверь bash 08-status.sh, затем повтори 03-start.sh.'
