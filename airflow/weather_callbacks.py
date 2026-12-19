"""Функции должны импортироваться и в scheduler, и в triggerer."""

import logging

from airflow.operators.python import get_current_context
from confluent_kafka import Message


def signal(message: Message) -> dict[str, int]:
    # Даже битый JSON должен разбудить ETL и попасть в карантин.
    return {str(message.partition()): message.offset()}


def remember_offsets(messages: list[Message]) -> None:
    ti = get_current_context()["ti"]
    offsets = ti.xcom_pull(task_ids=ti.task_id, key="offsets") or {}
    for message in messages:
        if message.error():
            raise RuntimeError(str(message.error()))
        partition = str(message.partition())
        offsets[partition] = max(offsets.get(partition, -1), message.offset())
    ti.xcom_push(key="offsets", value=offsets)
    logging.info("Прочитано %s сообщений, последние offsets %s", len(messages), offsets)


def on_failure_alert(context: dict) -> None:
    ti = context["ti"]
    logging.error("[ALERT] %s / %s завершилась ошибкой, запуск %s", ti.dag_id, ti.task_id, ti.run_id)
