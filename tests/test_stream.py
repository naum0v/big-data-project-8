import csv
import json

import pytest

from stream_generator import FIELDS, events


def test_injection_and_resume(tmp_path):
    path = tmp_path / "weather.csv"
    with path.open("w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows([dict.fromkeys(FIELDS, "01")] * 101)

    first = list(events(path, 1, 100, True))
    assert [part for part, _ in first[:4]] == [0, 1, 2, 0]
    assert json.loads(first[9][1])["humidity"] == "150"
    assert json.loads(first[0][1])["weather_icon"] == "01"
    for i in [25, 50, 75, 100]:
        with pytest.raises(json.JSONDecodeError):
            json.loads(first[i - 1][1])
    assert first + list(events(path, 101, 1, True)) == list(events(path, 1, 101, True))
    assert json.loads(next(events(path, 50, 1, False))[1])["humidity"] == "01"
    with pytest.raises(ValueError):
        list(events(path, 101, 2, False))


def test_invalid_header(tmp_path):
    path = tmp_path / "bad.csv"
    path.write_text("a,b\n1,2\n")
    with pytest.raises(ValueError):
        list(events(path, 1, 1, False))
