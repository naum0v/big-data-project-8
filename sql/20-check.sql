-- До первого запуска ETL расхождение соответствует числу необработанных записей.
SELECT
    (SELECT count() FROM staging.weather_raw) AS raw_rows,
    (SELECT count() FROM storage.weather_clean) AS clean_rows,
    (SELECT count() FROM staging.weather_errors) AS error_rows,
    (SELECT sum(events) FROM data_marts.weather_hourly_view) AS mart_events,
    toInt64(raw_rows) - toInt64(clean_rows) - toInt64(error_rows) AS remaining,
    raw_rows = clean_rows + error_rows AS balanced,
    clean_rows = mart_events AS mart_balanced;

SELECT error_reason, count() AS records, any(_error) AS example
FROM staging.weather_errors
GROUP BY error_reason
ORDER BY records DESC;

SELECT _partition, min(_offset) AS first_offset, max(_offset) AS last_offset,
       count() AS messages, uniqExact(_offset) AS unique_offsets,
       countIf(isNotNull(_error)) AS json_errors
FROM staging.weather_raw
GROUP BY _partition ORDER BY _partition;

-- После ETL ожидаем пустой результат. Одинаковые общие количества могут скрыть пропуск и дубль.
SELECT _topic, _partition, _offset, countIf(layer = 'raw') AS n_raw,
       countIf(layer = 'clean') AS n_clean, countIf(layer = 'errors') AS n_errors
FROM
(
    SELECT _topic, _partition, _offset, 'raw' AS layer FROM staging.weather_raw
    UNION ALL
    SELECT _topic, _partition, _offset, 'clean' AS layer FROM storage.weather_clean
    UNION ALL
    SELECT _topic, _partition, _offset, 'errors' AS layer FROM staging.weather_errors
)
GROUP BY _topic, _partition, _offset
HAVING n_raw != 1 OR n_clean + n_errors != 1
ORDER BY _partition, _offset LIMIT 30;

SELECT city_name, count() AS days, sum(hours_observed) AS hours, sum(event_count) AS events
FROM data_marts.weather_daily GROUP BY city_name ORDER BY city_name;

SELECT city_name, day, hours_observed, event_count, round(mean_temp_c, 4) AS avg_c,
       round(total_rain_mm, 2) AS rain_mm, max_wind_speed, p95_wind_speed
FROM data_marts.weather_daily
WHERE city_name = 'Valencia' AND day IN ('2015-01-01', '2015-06-15')
ORDER BY day;

SELECT _topic, _partition, _offset, _message_timestamp, _error, left(_raw_message, 150) AS payload
FROM staging.weather_errors WHERE error_reason = 'kafka_json_parse_error'
ORDER BY record_inserted_at DESC LIMIT 5;
