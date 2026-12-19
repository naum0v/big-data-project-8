#!/usr/bin/env bash
source "$(dirname -- "$0")/common.sh"
sudo -v
sudo docker compose version
mkdir -p dags
dc config -q
sha256sum --check <<'HASH'
3566c3c21179d4fc6691eec6d37a6cfe8fe6a4d9e097f95e4fda4a29dc683b18  ../weather_features.csv
HASH
for file in *.sh; do bash -n "$file"; done
for path in ../sql/{10-init-all,20-check,21-performance,22-query-log,23-explain-types}.sql \
            ../stream_generator.py ../airflow/weather_{callbacks,incremental_etl_dag,kafka_watcher_dag}.py; do
    [[ -s "$path" ]] || fail "Не найден $path"
done
echo 'Образы стенда ЛР8'
images=$(dc config --images | sort -u)
while IFS= read -r image; do
    if sudo docker image inspect "$image" >/dev/null 2>&1; then
        echo "  есть    $image"
    else
        echo "  нужен   $image"
    fi
done <<< "$images"
echo 'Подготовка проверена.'
