#!/usr/bin/env bash
source "$(dirname -- "$0")/common.sh"
sudo -v
sudo docker compose version
mkdir -p "$LAB8_DAGS"
dc config -q
csv=../weather_features.csv
digest=3566c3c21179d4fc6691eec6d37a6cfe8fe6a4d9e097f95e4fda4a29dc683b18
verify_csv() { printf '%s  %s\n' "$digest" "$1" | sha256sum --check; }
if [[ -e "$csv" ]]; then
    verify_csv "$csv" || fail 'Контрольная сумма CSV не совпала. Исходный файл сохранён.'
else
    url=https://huggingface.co/datasets/vitaliy-sharandin/energy-consumption-weather-hourly-spain/resolve/main/weather_features.csv
    tmp=$(mktemp "$csv.part.XXXXXX")
    trap 'rm -f -- "$tmp"' EXIT
    opts=()
    if [[ -n ${LAB8_PROXY:-} ]]; then opts=(--noproxy '' --proxy "$LAB8_PROXY"); fi
    curl "${opts[@]}" --proto '=https' --proto-redir '=https' -fSL --retry 2 \
        --connect-timeout 15 --max-time 300 -o "$tmp" "$url"
    verify_csv "$tmp" || fail 'Проверь версию CSV на Hugging Face.'
    chmod 644 "$tmp"
    ln -- "$tmp" "$csv"
fi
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
