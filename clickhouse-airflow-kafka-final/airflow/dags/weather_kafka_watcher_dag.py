from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor

from weather_callbacks import on_failure_alert

TOPIC = "weather_stream"
KAFKA_CONN_ID = "kafka_default"

with DAG(
    dag_id="weather_kafka_watcher_dag",
    start_date=datetime(2025, 1, 1),
    schedule="@continuous",
    max_active_runs=1,
    catchup=False,
    render_template_as_native_obj=True,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "on_failure_callback": on_failure_alert,
    },
    tags=["lab8", "weather", "kafka"],
) as dag:
    # В провайдере 3.1.0 этот сенсор сам вызывает defer().
    wait_for_signal = AwaitMessageSensor(
        task_id="wait_for_signal",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC],
        apply_function="weather_callbacks.signal",
        commit_offset=False,
        poll_timeout=5,
        poll_interval=5,
    )

    consume_microbatch = ConsumeFromTopicOperator(
        task_id="consume_microbatch",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC],
        apply_function_batch="weather_callbacks.remember_offsets",
        commit_cadence="end_of_operator",
        max_messages=100_000,
        max_batch_size=100_000,
        # Даём Kafka время передать партиции от сенсора к оператору чтения.
        poll_timeout=15,
    )

    trigger_etl = TriggerDagRunOperator(
        task_id="trigger_etl",
        trigger_dag_id="weather_incremental_etl_dag",
        conf={
            "offsets": "{{ ti.xcom_pull(task_ids='consume_microbatch', key='offsets') "
                       "or ti.xcom_pull(task_ids='wait_for_signal') }}",
        },
        wait_for_completion=True,
        deferrable=True,
        poke_interval=5,
    )

    wait_for_signal >> consume_microbatch >> trigger_etl
