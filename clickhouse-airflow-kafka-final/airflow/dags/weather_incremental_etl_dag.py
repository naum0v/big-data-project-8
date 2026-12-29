"""Инкрементальная загрузка погоды на основе шаблона преподавателя v3."""

import logging
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from airflow import DAG
from airflow.decorators import task, task_group
from airflow.models import Variable
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor

from weather_callbacks import on_failure_alert

CLICKHOUSE_CONN_ID = "click_test"
KEY = "_topic, _partition, _offset"
CLEAN = "storage.weather_clean"
ERRORS = "staging.weather_errors"
CLEAN_COLUMNS = """
    event_time, city_name, temp_c, temp_min_c, temp_max_c, pressure, humidity,
    wind_speed, wind_deg, rain_1h, rain_3h, snow_3h, clouds_all,
    weather_id, weather_main, weather_description, weather_icon,
    _topic, _partition, _offset, raw_record_inserted_at
"""
ERROR_COLUMNS = """
    dt_iso, city_name, temp, temp_min, temp_max, pressure, humidity,
    wind_speed, wind_deg, rain_1h, rain_3h, snow_3h, clouds_all,
    weather_id, weather_main, weather_description, weather_icon,
    _topic, _partition, _offset, _message_timestamp, _error, _raw_message,
    error_reason, raw_record_inserted_at
"""


def ready_sql(offsets: dict | None) -> str:
    if not offsets:
        return "SELECT 1"  # При ручном повторе новых сообщений может не быть.
    pairs = [(int(part), int(offset)) for part, offset in offsets.items()]
    if any(p not in range(3) or n < 0 for p, n in pairs):
        raise ValueError("Некорректные координаты Kafka")
    positions = ", ".join(str(n) for _, n in pairs)
    keys = ", ".join(f"({p}, {n})" for p, n in pairs)
    return f"""
        SELECT uniqExact(_partition, _offset) = {len(pairs)}
        FROM staging.weather_raw
        WHERE _topic = 'weather_stream'
          AND _offset IN ({positions}) AND (_partition, _offset) IN ({keys})
    """


# У двух блоков может совпасть миллисекунда вставки. Проверяем её повторно.
WINDOW_SQL = """
    WITH toInt64({{ var.value.get('weather_last_ok', '0') | int }}) AS previous_ms
    SELECT greatest(previous_ms - 1, 0) AS start_ms,
           greatest(previous_ms, toUnixTimestamp64Milli(max(record_inserted_at))) AS end_ms
    FROM staging.weather_raw
    WHERE record_inserted_at >= fromUnixTimestamp64Milli(previous_ms)
"""


def bounds(window):
    start, end = map(int, window[0])
    return moscow_time(start), moscow_time(end)


def moscow_time(ms: int) -> str:
    moment = datetime.fromtimestamp(ms // 1000, ZoneInfo("Europe/Moscow"))
    return f"{moment:%Y-%m-%d %H:%M:%S}.{ms % 1000:03d}"


def load_rows(window, target, view, columns):
    start, end = bounds(window)
    hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
    interval = f"raw_record_inserted_at > '{start}' AND raw_record_inserted_at <= '{end}'"
    count_sql = f"SELECT count() FROM {target} WHERE {interval}"
    before = hook.get_first(count_sql)[0]

    # При повторе одна из веток уже могла завершить вставку.
    hook.run(f"""
        INSERT INTO {target} ({columns})
        SELECT {columns}
        FROM staging.{view}(inserted_at_start='{start}', inserted_at_end='{end}')
        WHERE ({KEY}) NOT IN (SELECT {KEY} FROM {target} WHERE {interval})
        LIMIT 1 BY {KEY}
    """)
    return int(hook.get_first(count_sql)[0] - before)


def check_balance(window, inserted):
    start, end = bounds(window)
    hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
    raw, clean, errors = hook.get_first(f"""
        SELECT
            (SELECT count() FROM staging.weather_raw
             WHERE record_inserted_at > '{start}' AND record_inserted_at <= '{end}') AS raw_in_window,
            (SELECT count() FROM storage.weather_clean
             WHERE raw_record_inserted_at > '{start}' AND raw_record_inserted_at <= '{end}') AS clean_in_window,
            (SELECT count() FROM staging.weather_errors
             WHERE raw_record_inserted_at > '{start}' AND raw_record_inserted_at <= '{end}') AS errors_in_window
    """)
    if raw != clean + errors or not 0 <= inserted <= raw:
        raise ValueError(f"Нарушен баланс: raw={raw}, clean={clean}, errors={errors}")
    logging.info("Всего в интервале (%s, %s]: raw=%s, clean=%s, errors=%s", start, end, raw, clean, errors)


with DAG(
    dag_id="weather_incremental_etl_dag",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["lab8", "weather", "clickhouse"],
    user_defined_macros={"ready_sql": ready_sql},
    default_args={
        "owner": "airflow",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": True,
        "sla": timedelta(minutes=15),
        "on_failure_callback": on_failure_alert,
    },
) as dag:
    wait_for_new_raw_data = SqlSensor(
        task_id="wait_for_new_raw_data",
        conn_id=CLICKHOUSE_CONN_ID,
        sql="{{ ready_sql(dag_run.conf.get('offsets')) }}",
        mode="reschedule",
        poke_interval=10,
        timeout=600,
    )

    @task_group(group_id="load_group")
    def load_group() -> dict:
        bounds = SQLExecuteQueryOperator(
            task_id="get_max_raw_inserted_at",
            conn_id=CLICKHOUSE_CONN_ID,
            sql=WINDOW_SQL,
            do_xcom_push=True,
        )
        wait_for_new_raw_data >> bounds

        @task
        def load_valid_data(window: list) -> int:
            return load_rows(window, CLEAN, "weather_valid_view", CLEAN_COLUMNS)

        @task
        def load_error_data(window: list) -> int:
            return load_rows(window, ERRORS, "weather_errors_view", ERROR_COLUMNS)

        return {
            "window": bounds.output,
            "valid": load_valid_data(bounds.output),
            "errors": load_error_data(bounds.output),
        }

    @task(multiple_outputs=True)
    def check_results(window: list, valid: int, errors: int) -> dict:
        check_balance(window, valid + errors)
        logging.info("Добавлено за этот запуск: clean=%s, errors=%s", valid, errors)
        end = int(window[0][1])
        previous = int(Variable.get("weather_last_ok", default_var="0"))
        if end > previous:
            Variable.set("weather_last_ok", str(end))
        return {"inserted_rows": valid, "inserted_errors": errors}

    @task
    def notify(summary: dict) -> None:
        logging.info("Чистых строк добавлено %s, в карантин %s",
                     summary["inserted_rows"], summary["inserted_errors"])

    result = load_group()
    notify(check_results(**result))
