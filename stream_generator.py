"""Чтение почасовых наблюдений из CSV и отправка в три партиции Kafka."""

import argparse
import csv
import json
from collections.abc import Iterator
from itertools import islice
from pathlib import Path

from confluent_kafka import KafkaError, Message, Producer

FIELDS = (
    "dt_iso", "city_name", "temp", "temp_min", "temp_max", "pressure",
    "humidity", "wind_speed", "wind_deg", "rain_1h", "rain_3h", "snow_3h",
    "clouds_all", "weather_id", "weather_main", "weather_description", "weather_icon",
)


def events(path: Path, start: int, limit: int, inject: bool) -> Iterator[tuple[int, bytes]]:
    if start < 1 or limit < 1:
        raise ValueError("Номер первой строки и размер пачки должны быть положительными")
    with path.open(encoding="utf-8-sig", newline="") as source:
        rows = csv.DictReader(source)
        if tuple(rows.fieldnames or ()) != FIELDS:
            raise ValueError("Заголовок CSV не соответствует staging.weather_queue")
        batch = islice(rows, start - 1, start - 1 + limit)
        for number in range(start, start + limit):
            row = next(batch, None)
            if row is None or None in row or None in row.values():
                raise ValueError(f"Нет полной строки CSV с номером {number}")
            # Счётчик общий для test и rest. На 50-й строке приоритет у битого JSON.
            if inject and number % 25 == 0:
                payload = b'{"broken":'
            else:
                if inject and number % 10 == 0:
                    row = {**row, "humidity": "150"}
                payload = json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode()
            yield (number - 1) % 3, payload


def send(args: argparse.Namespace) -> None:
    producer = Producer({
        "bootstrap.servers": args.bootstrap_server,
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 10,
        "delivery.timeout.ms": 60000,
    })
    delivered = [0, 0, 0]
    failures = 0

    def on_delivery(error: KafkaError | None, message: Message) -> None:
        nonlocal failures
        if error is not None:
            failures += 1
            if failures == 1:
                print(f"Ошибка Kafka: {error}", flush=True)
        else:
            delivered[message.partition()] += 1

    try:
        for part, data in events(args.csv, args.start, args.limit, args.inject):
            while not failures:
                try:
                    producer.produce(args.topic, value=data, partition=part, on_delivery=on_delivery)
                    producer.poll(0)
                    break
                except BufferError:
                    producer.poll(0.5)
            if failures:
                break
    finally:
        pending = producer.flush(65)
        print(f"Подтверждено Kafka: {sum(delivered)}. По партициям 0, 1, 2: {delivered}")
    if failures or pending or sum(delivered) != args.limit:
        raise SystemExit("Неполная отправка. Проверь offsets и raw перед повтором.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, default=Path("weather_features.csv"))
    parser.add_argument("--bootstrap-server", default="kafka:9092")
    parser.add_argument("--topic", default="weather_stream")
    parser.add_argument("--start", type=int, default=1)
    parser.add_argument("--limit", type=int, required=True)
    parser.add_argument("--inject", action="store_true")
    send(parser.parse_args())
