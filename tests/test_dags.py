from unittest.mock import Mock, patch

import pytest

import weather_incremental_etl_dag as etl
from weather_callbacks import remember_offsets, signal
from weather_kafka_watcher_dag import dag as watcher


def test_airflow_dependencies():
    assert watcher.get_task("wait_for_signal").downstream_task_ids == {"consume_microbatch"}
    assert watcher.get_task("consume_microbatch").commit_cadence == "end_of_operator"
    trigger = watcher.get_task("trigger_etl")
    assert trigger.trigger_dag_id == etl.dag.dag_id
    assert trigger.wait_for_completion
    assert etl.dag.get_task("check_results").upstream_task_ids == {
        "load_group.load_valid_data", "load_group.load_error_data", "load_group.get_max_raw_inserted_at"
    }


def test_offsets():
    msg = Mock()
    msg.error.return_value = None
    msg.partition.return_value = 1
    msg.offset.return_value = 5
    assert signal(msg) == {"1": 5}

    ti = Mock()
    ti.xcom_pull.return_value = {"0": 3, "1": 4}
    with patch("weather_callbacks.get_current_context", return_value={"ti": ti}):
        remember_offsets([msg])
    ti.xcom_push.assert_called_once_with(key="offsets", value={"0": 3, "1": 5})
    assert etl.ready_sql({}) == "SELECT 1"
    assert "(1, 5)" in etl.ready_sql({"1": 5})
    for invalid in [{"3": 2}, {"1": -1}, {"0": "4 OR 1"}]:
        with pytest.raises(ValueError):
            etl.ready_sql(invalid)


def test_no_data_and_failed_balance():
    assert etl.moscow_time(123) == "1970-01-01 03:00:00.123"
    with patch.object(etl, "ClickHouseHook") as hook:
        assert etl.load_rows([[1, 1, 0]], etl.CLEAN, "weather_valid_view", etl.CLEAN_COLUMNS) == 0
        hook.assert_not_called()
        hook.return_value.get_first.return_value = (10, 1)
        with pytest.raises(ValueError):
            etl.verify_window(1, 2)
