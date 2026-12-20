#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
for file in lab scripts/*.sh; do bash -n "$file"; done

# Проверяем команды в отдельном каталоге без доступа к Docker.
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
cp -r lab scripts sql airflow stream_generator.py "$tmp"
cd "$tmp"
export trace="$tmp/commands"
cat > sudo <<'SH'
#!/usr/bin/env bash
echo "$*" >> "$trace"
case "$*" in
    *kafka-get-offsets*) printf 'weather_stream:%s:0\n' 0 1 2 ;;
    *'FORMAT CSV'*)
        if [[ -e sent ]]; then echo 25,22,2,1,3,22; else echo 0,0,0,0,0,0; fi ;;
    *'postgres psql'*) echo 2 ;;
    *'docker run '*) touch sent; cat >/dev/null ;;
    *'config --format json'*)
        python3 -c 'import json, os
p = os.getenv("FAKE_PROJECT", "lab8-weather-demo")
print(json.dumps({"name": p, "volumes": {k: {"name": p+"_"+k}
    for k in ("pg_data", "airflow_logs", "ch_data", "kafka_data")}}))' ;;
    *'docker compose '*) [[ "$*" == *' -p lab8-weather-demo '* ]] || exit 7 ;;
esac
SH
chmod +x sudo
export PATH="$tmp:$PATH"
echo sample > weather_features.csv
if bash lab up; then exit 1; fi
[[ $(cat weather_features.csv) == sample ]]
if grep -q 'docker run' "$trace"; then exit 1; fi
bash lab smoke
if bash lab smoke; then exit 1; fi
for mode in valid humidity broken mixed; do bash lab send "$mode"; done
[[ $(grep -c 'network lab8-weather-demo_default' "$trace") == 5 ]]
grep -q -- '--start 1 --limit 1$' "$trace"
grep -q -- '--start 10 --limit 1 --inject$' "$trace"
grep -q -- '--start 25 --limit 1 --inject$' "$trace"
grep -q -- '--start 1 --limit 25 --inject$' "$trace"
if bash scripts/07-generator.sh broken; then exit 1; fi
if bash lab send unknown; then exit 1; fi
if bash lab reset <<< no; then exit 1; fi
if FAKE_PROJECT=lab8-weather bash lab reset <<< RESET; then exit 1; fi
if grep -Eq ' down|volume rm' "$trace"; then exit 1; fi
bash lab reset <<< RESET
grep -q ' -p lab8-weather-demo .* down ' "$trace"
if grep -q ' -p lab8-weather ' "$trace"; then exit 1; fi
echo OK
