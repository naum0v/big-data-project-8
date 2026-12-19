"""Инкрементальная загрузка погоды на основе шаблона преподавателя v3."""

import logging
import os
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
    keys = ", ".join(f"({p}, {n})" for p, n in pairs)
    return f"""
        SELECT uniqExact(_partition, _offset) = {len(pairs)}
        FROM staging.weather_raw
        WHERE _topic = 'weather_stream' AND (_partition, _offset) IN ({keys})
    """


# Если старый блок стал виден позже, расширяем окно до первого пропущенного ключа.
WINDOW_SQL = """
    WITH toInt64({{ var.value.get('weather_last_ok', '0') | int }}) AS previous_ms
    SELECT
        if(countIf(missing) = 0, previous_ms,
           least(previous_ms, minIf(ms, missing) - 1)) AS start_ms,
        greatest(previous_ms, max(ms)) AS end_ms,
        countIf(missing) AS pending
    FROM
    (
        SELECT toUnixTimestamp64Milli(record_inserted_at) AS ms,
               (_topic, _partition, _offset) NOT IN
               (
                   SELECT _topic, _partition, _offset FROM storage.weather_clean
                   UNION ALL
                   SELECT _topic, _partition, _offset FROM staging.weather_errors
               ) AS missing
        FROM staging.weather_raw
    )
"""


def moscow_time(ms: int) -> str:
    moment = datetime.fromtimestamp(ms // 1000, ZoneInfo("Europe/Moscow"))
    return f"{moment:%Y-%m-%d %H:%M:%S}.{ms % 1000:03d}"


def load_rows(window: list, target: str, view: str, columns: str) -> int:
    start, end, pending = map(int, window[0])
    if not pending:
        return 0
    hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
    count_sql = f"SELECT count() FROM {target}"
    before = hook.get_first(count_sql)[0]
    # После Clear или retry часть ключей уже может быть записана.
    hook.run(f"""
        INSERT INTO {target} ({columns})
        SELECT {columns}
        FROM staging.{view}(
            inserted_at_start = '{moscow_time(start)}',
            inserted_at_end = '{moscow_time(end)}'
        )
        WHERE ({KEY}) NOT IN (SELECT {KEY} FROM {target})
        LIMIT 1 BY {KEY}
    """)
    inserted = hook.get_first(count_sql)[0] - before
    logging.info("%s: добавлено %s строк", target, inserted)
    return int(inserted)


def verify_window(start: int, end: int) -> int:
    hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
    raw_count, invalid_keys = hook.get_first(f"""
        SELECT sum(n_raw), countIf(n_raw != 1 OR n_processed != 1)
        FROM
        (
            SELECT {KEY}, countIf(raw = 1) AS n_raw, countIf(raw = 0) AS n_processed
            FROM
            (
                SELECT {KEY}, record_inserted_at AS ts, 1 AS raw FROM staging.weather_raw
                UNION ALL
                SELECT {KEY}, raw_record_inserted_at AS ts, 0 AS raw FROM {CLEAN}
                UNION ALL
                SELECT {KEY}, raw_record_inserted_at AS ts, 0 AS raw FROM {ERRORS}
            )
            WHERE toUnixTimestamp64Milli(ts) > {start} AND toUnixTimestamp64Milli(ts) <= {end}
            GROUP BY {KEY}
        )
    """)
    if invalid_keys:
        raise ValueError(f"Есть пропуски или дубли по {invalid_keys} ключам Kafka")
    return int(raw_count)


with DAG(
    dag_id="weather_incremental_etl_dag",
    start_date=datetime(2025, 1, 1),
    schedule=os.getenv("WEATHER_ETL_SCHEDULE") or None,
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
        start, end, pending = map(int, window[0])
        total = verify_window(start, end)
        # При повторе вставка могла завершиться до сбоя записи XCom.
        if not 0 <= valid + errors <= pending <= total:
            raise ValueError(f"Нарушен баланс: raw={total}, ожидалось={pending}, добавлено={valid + errors}")
        logging.info("Окно (%s, %s], raw=%s, уже записано=%s",
                     moscow_time(start), moscow_time(end), total, total - valid - errors)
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
