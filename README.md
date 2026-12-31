# Погода в пяти городах Испании

Лабораторная работа № 8 по дисциплине «Основы работы с большими данными».

[Генератор](stream_generator.py) отправляет в Kafka 178 396 наблюдений за 2015-2018 годы из [набора данных на Hugging Face](https://huggingface.co/datasets/vitaliy-sharandin/energy-consumption-weather-hourly-spain). ClickHouse записывает сообщения в `staging.weather_raw`. Airflow запускает обработку новых записей. Корректные данные попадают в `storage.weather_clean`, ошибочные - в `staging.weather_errors`. По чистым данным считаются температура, осадки и скорость ветра за час и за сутки.

## 1. Подготовка ВМ

Нужны Ubuntu, Bash, Python 3, Git, curl и Docker с Compose v2.20.3 или новее. Команды выполняются в одном терминале ВМ. Если проект уже скопирован на ВМ, перейдите в каталог с `init_all.sql` и пропустите клонирование.

```bash
git clone https://github.com/naum0v/big-data-project-8.git
cd big-data-project-8
```

Скачайте CSV в этот же каталог, если его там ещё нет. Можно также перенести [weather_features.csv](https://huggingface.co/datasets/vitaliy-sharandin/energy-consumption-weather-hourly-spain/resolve/main/weather_features.csv) на ВМ через SFTP.

```bash
curl -fL -O https://huggingface.co/datasets/vitaliy-sharandin/energy-consumption-weather-hourly-spain/resolve/main/weather_features.csv
```

Проверьте адрес адаптера Host-Only и доступ к Docker.

```bash
ip -4 addr
docker compose version
docker ps
```

Если у `docker ps` ошибка прав, выполните `sudo -s` в каталоге проекта до ввода переменных. Для `VM_IP` подставьте адрес своей ВМ. Порты 8080, 8123 и 9000 должны быть свободны при первом запуске.

### Переменные окружения

Выполните блок и по очереди введите четыре значения. Ввод скрыт. Для ClickHouse (`admin`) и Airflow (`airflow`) используйте пароли учебного стенда. Для PostgreSQL и ключа веб-сервера задайте две разные случайные строки из латинских букв и цифр. При повторном запуске используйте те же значения.

```bash
export VM_IP=192.168.56.102
export COMPOSE_PROJECT_NAME=weather-lr8
export COMPOSE_FILE="$PWD/clickhouse-airflow-kafka-final/docker-compose-clickhouse-airflow-kafka-final.yaml"
for key in LAB8_CH_PASSWORD LAB8_AIRFLOW_PASSWORD LAB8_PG_PASSWORD LAB8_WEB_KEY; do
    read -rs -p "$key: " "$key"
    echo
    export "$key"
done
```

Для нового стенда нужен один ключ Fernet на все сервисы Airflow. При повторном входе ключ берётся из контейнера планировщика, даже если он остановлен.

```bash
export LAB8_CH_JSON="$(python3 -c 'import json, os; print(json.dumps(os.environ["LAB8_CH_PASSWORD"]))')"
EXISTING=$(docker ps -aq --filter label=com.docker.compose.project=weather-lr8 --filter label=com.docker.compose.service=airflow-scheduler)
if [[ -n "$EXISTING" ]]; then
    LAB8_FERNET_KEY=$(docker inspect --format '{{json .Config.Env}}' "$EXISTING" |
        python3 -c 'import json, sys; print(next((v.split("=", 1)[1] for v in json.load(sys.stdin) if v.startswith("AIRFLOW__CORE__FERNET_KEY=")), ""))')
elif [[ -z "$LAB8_FERNET_KEY" ]] && ! docker volume inspect weather-lr8_pg_data >/dev/null 2>&1; then
    LAB8_FERNET_KEY=$(python3 -c 'import base64, secrets; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())')
fi
export LAB8_FERNET_KEY
docker compose config -q
```

Если `docker compose config -q` завершился без ошибок, конфигурация готова. Если осталась только база PostgreSQL, восстановите прежний `LAB8_FERNET_KEY` из пользовательского окружения. Новый ключ не откроет старые подключения и параметры задач.

### Первый запуск

```bash
docker compose build airflow-init
docker compose up -d --no-build
docker compose ps -a
```

Сборка `airflow-init` создаёт общий образ для четырёх сервисов Airflow. Повторите `docker compose ps -a` через пару минут. Дождитесь `Exited (0)` у `airflow-init` и `healthy` у ClickHouse, веб-сервера, планировщика и triggerer. Если интерфейс не открылся, проверьте `docker compose logs --tail 40 airflow-webserver`. При тайм-ауте Gunicorn повторите `docker compose up -d --no-build`.

## 2. Kafka и ClickHouse

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --create --if-not-exists \
  --topic weather_stream --partitions 3 --replication-factor 1
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --describe --topic weather_stream
docker compose exec -T clickhouse-single-node clickhouse-client --user admin --multiquery < init_all.sql
```

У топика должны быть три партиции с номерами 0, 1 и 2. [init_all.sql](init_all.sql) создаёт три базы и 12 таблиц и представлений. В DBeaver выберите ClickHouse, адрес ВМ, HTTP-порт `8123` и пользователя `admin`.

## 3. Airflow

Откройте [Airflow](http://192.168.56.102:8080) под пользователем `airflow`. При другом IP замените адрес в ссылке. На самой ВМ доступен [локальный адрес](http://127.0.0.1:8080). Подключение `click_test` передано через окружение и в списке Connections не отображается.

В **Admin → Connections** добавьте подключение `kafka_default` типа **Apache Kafka**. Скопируйте JSON в **Config Dict** и нажмите **Save**.

```json
{
  "bootstrap.servers": "kafka:9092",
  "group.id": "airflow_weather_group",
  "security.protocol": "PLAINTEXT",
  "session.timeout.ms": 10000,
  "enable.auto.commit": false,
  "auto.offset.reset": "earliest"
}
```

Снимите с паузы [weather_incremental_etl_dag](clickhouse-airflow-kafka-final/airflow/dags/weather_incremental_etl_dag.py), затем [weather_kafka_watcher_dag](clickhouse-airflow-kafka-final/airflow/dags/weather_kafka_watcher_dag.py). Дождитесь состояния `deferred` у `wait_for_signal`. Вручную запускать DAG для загрузки не нужно.

## 4. Загрузка всего CSV

```bash
python3 stream_generator.py
```

Генератор проверяет SHA-256 исходного CSV. Каждая десятая запись получает влажность 150%, каждое 25-е сообщение содержит оборванный JSON. При совпадении условий отправляется битый JSON. Для повторной загрузки файла нужен пустой топик.

Пока Airflow читает поток, проверьте смещения. Повторите проверку после обработки. Сумма конечных смещений по трём партициям нового топика должна быть 178 396. Распределение между ними может меняться.

```bash
for group in clickhouse_weather_group airflow_weather_group; do
    docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
      --bootstrap-server kafka:9092 --describe --group "$group"
done
```

Когда в обеих группах `LAG = 0` по всем трём партициям и последний ETL завершился, выполните первый запрос из [check_results.sql](check_results.sql) в DBeaver. Наблюдатель может уже ждать следующее сообщение.

| raw_rows | clean_rows | error_rows | mart_events | remaining | balanced | mart_balanced |
|---:|---:|---:|---:|---:|---:|---:|
| 178396 | 156946 | 21450 | 156946 | 0 | 1 | 1 |

## 5. Проверка в DBeaver и Airflow

В [check_results.sql](check_results.sql) запросы идут в порядке проверки.

1. Проверьте причины ошибок и смещения по партициям. Запрос с `HAVING n_raw != 1` должен вернуть пустую таблицу. Полная сверка выполняется отдельно от ETL, пока у исходных записей не истёк срок хранения 30 дней.
2. Выделите только четыре запроса из блока «Замеры» и выполните выделенный блок три раза. Все варианты должны вернуть одинаковые 35 строк за 1-7 июня 2015 года.
3. Выполните `SYSTEM FLUSH LOGS` и оба запроса к `system.query_log`. В сводке ожидаются четыре строки с `runs = 3`. Сравните медианы времени, числа прочитанных строк и байтов.
4. В первом `EXPLAIN` проверьте использование проекции `prj_time_city`, во втором - индекса `ix_wind`. Строка `Granules` показывает, сколько гранул осталось для чтения.

После замеров отправьте с ВМ одно битое сообщение.

```bash
python3 stream_generator.py --broken
```

Дождитесь окончания ETL. В карантине станет 21 451 запись, в чистой таблице останется 156 946. Запустите `weather_incremental_etl_dag` вручную дважды подряд, дожидаясь завершения каждого запуска. В **check_results → XCom** оба раза должны быть `inserted_rows = 0` и `inserted_errors = 0`.

**Повторная проверка на ВМ.** Airflow прочитал 100 000 и 78 396 сообщений за два запуска. ClickHouse читал топик независимо и к первому запуску ETL уже принял весь файл. Второй запуск ETL проверил 9 900 ранее обработанных строк за последнюю миллисекунду. Оба счётчика в XCom показали 0. После отправки битого JSON в карантин попала одна новая запись. Два ручных повтора ETL не создали дубликатов.

Обе ветки передают границы интервала в `staging.weather_classified`. Отбор по времени вставки выполняется при чтении `weather_raw`. Нижняя граница на 1 мс раньше `weather_last_ok`, чтобы учесть записи с той же меткой времени. Уже загруженные ключи `(_topic, _partition, _offset)` исключаются. В логе `check_results` виден баланс всех строк интервала, а в XCom — только прирост за запуск.

При потоке в 100 и 300 млрд сообщений в год на полный цикл с ожиданием ETL приходится соответственно 31,54 и 10,51 с при порции в 100 000 сообщений. Это расчёт для равномерного потока. Фактическое отставание проверяется по `LAG`.

## 6. Остановка и повторный запуск

Поставьте на паузу `weather_kafka_watcher_dag`. Дождитесь завершения ETL, поставьте его на паузу и выполните `docker compose stop`.

Для продолжения в новом терминале перейдите в каталог проекта и повторите блоки «Переменные окружения» из раздела 1. Выполните `docker compose start`, дождитесь готовности сервисов и включите сначала ETL, затем наблюдатель. Повторно загружать CSV не нужно.

**Обновление существующего стенда.** Приостановите наблюдатель и дождитесь завершения активного ETL. Обновите файлы проекта и повторите команду с `init_all.sql` из раздела 2. Она заменит обычные представления и сохранит таблицы с данными. Файлы DAG подключены из каталога проекта. После обновления DAG в Airflow включите наблюдатель.

**Полный сброс** выполняется из корня проекта командой `bash reset.sh`. После ввода `RESET` удаляются контейнеры, сеть и четыре тома проекта `weather-lr8`, включая данные ClickHouse, сообщения Kafka, историю и журналы Airflow. CSV и образы остаются. Для нового запуска повторите шаги с `docker compose up -d --no-build`, включая создание топика, схемы и подключения Kafka.
