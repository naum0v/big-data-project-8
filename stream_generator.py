"""Отправка weather_features.csv в Kafka. Для проверки карантина есть ключ --broken."""

import argparse
import csv
import hashlib
import json
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parent
STAND = ROOT / "clickhouse-airflow-kafka-final"
COMPOSE = STAND / "docker-compose-clickhouse-airflow-kafka-final.yaml"
TOPIC = "weather_stream"
CSV_SHA256 = "3566c3c21179d4fc6691eec6d37a6cfe8fe6a4d9e097f95e4fda4a29dc683b18"
FIELDS = (
    "dt_iso city_name temp temp_min temp_max pressure humidity wind_speed wind_deg "
    "rain_1h rain_3h snow_3h clouds_all weather_id weather_main weather_description weather_icon"
).split()


def check_csv(path: Path):
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    if digest.hexdigest() != CSV_SHA256:
        raise SystemExit("CSV отличается от исходного файла. Проверьте загрузку с Hugging Face.")


def messages(path: Path):
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source, strict=True)
        if reader.fieldnames != FIELDS:
            raise ValueError("Заголовок CSV не соответствует weather_queue")
        for number, row in enumerate(reader, 1):
            if None in row or None in row.values():
                raise ValueError(f"Неверное число полей в строке {number}")
            if number % 25 == 0:
                yield '{"broken":'
                continue
            if number % 10 == 0:
                row["humidity"] = "150"
            yield json.dumps(row, ensure_ascii=False, separators=(",", ":"))


def kafka(tool: str):
    return [
        "docker", "compose", "-f", str(COMPOSE), "exec", "-T", "kafka",
        f"/opt/kafka/bin/kafka-{tool}.sh", "--bootstrap-server", "kafka:9092",
        "--topic", TOPIC,
    ]


def offsets():
    output = subprocess.check_output(kafka("get-offsets") + ["--time", "-1"], text=True)
    result = {}
    for line in output.splitlines():
        topic, part, offset = line.split(":")
        if topic == TOPIC:
            result[int(part)] = int(offset)
    if set(result) != {0, 1, 2}:
        raise RuntimeError("У weather_stream должно быть три партиции")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broken", action="store_true", help="Отправить один битый JSON")
    args = parser.parse_args()
    path = ROOT / "weather_features.csv"
    if not args.broken:
        check_csv(path)
    before = offsets()
    if not args.broken and any(before.values()):
        raise SystemExit("Топик уже содержит данные. Повторная загрузка CSV отменена.")

    data = ['{"broken":'] if args.broken else messages(path)
    command = kafka("console-producer") + [
        "--producer-property", "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner",
        "--producer-property", "enable.idempotence=true",
        "--producer-property", "acks=all",
    ]
    sent = 0
    with subprocess.Popen(command, stdin=subprocess.PIPE, encoding="utf-8") as producer:
        for payload in data:
            producer.stdin.write(payload + "\n")
            sent += 1
    if producer.returncode:
        raise SystemExit("Ошибка отправки в Kafka. Проверьте смещения перед повтором.")

    after = offsets()
    counts = [after[p] - before[p] for p in range(3)]
    print(f"Отправлено: {sent}. Прирост смещений по партициям: {counts}")
    if sent != (1 if args.broken else 178396) or sum(counts) != sent:
        raise SystemExit("Количество событий не совпало с ожидаемым")
    if not args.broken and min(counts) <= 0:
        raise SystemExit("Не все три партиции получили данные")


if __name__ == "__main__":
    main()
