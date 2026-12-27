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

-- Разовая сверка полного CSV до истечения TTL. При отсутствии пропусков и дублей строк нет.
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
       round(total_rain_mm, 2) AS rain_mm, max_wind_speed, p95_hourly_max_wind
FROM data_marts.weather_daily
WHERE city_name = 'Valencia' AND day IN ('2015-01-01', '2015-06-15')
ORDER BY day;

SELECT _topic, _partition, _offset, _message_timestamp, _error, left(_raw_message, 150) AS payload
FROM staging.weather_errors WHERE error_reason = 'kafka_json_parse_error'
ORDER BY record_inserted_at DESC LIMIT 5;

-- Замеры. Повторить только следующие четыре запроса три раза.
-- 1. Чтение raw с проверкой полей и преобразованием типов.
SELECT city_name, toDate(event_time, 'Europe/Madrid') AS day,
       round(avg(hour_temp), 4) AS avg_c, round(sum(hour_rain), 2) AS rain_mm
FROM
(
    SELECT city_name, event_time, avg(temp_c) AS hour_temp, avg(rain_1h) AS hour_rain
    FROM staging.weather_valid_view(
        inserted_at_start='2000-01-01 00:00:00.000',
        inserted_at_end='2100-01-01 00:00:00.000')
    WHERE event_time >= toDateTime('2015-06-01 00:00:00', 'Europe/Madrid')
      AND event_time <  toDateTime('2015-06-08 00:00:00', 'Europe/Madrid')
    GROUP BY city_name, event_time
)
GROUP BY city_name, day
ORDER BY city_name, day
SETTINGS use_query_cache = 0, log_comment = 'weather8_raw';

-- 2. Основной ключ остаётся активным, дополнительные оптимизации отключены.
SELECT city_name, toDate(event_time, 'Europe/Madrid') AS day,
       round(avg(hour_temp), 4) AS avg_c, round(sum(hour_rain), 2) AS rain_mm
FROM
(
    SELECT city_name, event_time, avg(temp_c) AS hour_temp, avg(rain_1h) AS hour_rain
    FROM storage.weather_clean
    WHERE event_time >= toDateTime('2015-06-01 00:00:00', 'Europe/Madrid')
      AND event_time <  toDateTime('2015-06-08 00:00:00', 'Europe/Madrid')
    GROUP BY city_name, event_time
)
GROUP BY city_name, day
ORDER BY city_name, day
SETTINGS use_query_cache = 0, optimize_use_projections = 0, use_skip_indexes = 0, log_comment = 'weather8_clean_off';

-- 3. Оптимизатор может использовать проекцию и дополнительные индексы.
SELECT city_name, toDate(event_time, 'Europe/Madrid') AS day,
       round(avg(hour_temp), 4) AS avg_c, round(sum(hour_rain), 2) AS rain_mm
FROM
(
    SELECT city_name, event_time, avg(temp_c) AS hour_temp, avg(rain_1h) AS hour_rain
    FROM storage.weather_clean
    WHERE event_time >= toDateTime('2015-06-01 00:00:00', 'Europe/Madrid')
      AND event_time <  toDateTime('2015-06-08 00:00:00', 'Europe/Madrid')
    GROUP BY city_name, event_time
)
GROUP BY city_name, day
ORDER BY city_name, day
SETTINGS use_query_cache = 0, optimize_use_projections = 1, use_skip_indexes = 1, log_comment = 'weather8_clean_on';

-- 4. Витрина.
SELECT city_name, day, round(mean_temp_c, 4) AS avg_c, round(total_rain_mm, 2) AS rain_mm
FROM data_marts.weather_daily
WHERE day >= '2015-06-01' AND day < '2015-06-08'
ORDER BY city_name, day
SETTINGS use_query_cache = 0, log_comment = 'weather8_mart';

-- Результаты последних трёх запусков каждого варианта.
SYSTEM FLUSH LOGS;

SELECT log_comment, count() AS runs, medianExact(query_duration_ms) AS median_ms,
       medianExact(read_rows) AS median_rows, medianExact(read_bytes) AS median_bytes,
       groupUniqArray(projections) AS plans
FROM
(
    SELECT log_comment, query_duration_ms, read_rows, read_bytes, projections
    FROM system.query_log
    WHERE type = 'QueryFinish' AND is_initial_query = 1 AND query_kind = 'Select'
      AND log_comment IN ('weather8_raw','weather8_clean_off','weather8_clean_on','weather8_mart')
    ORDER BY event_time_microseconds DESC
    LIMIT 3 BY log_comment
)
GROUP BY log_comment ORDER BY log_comment;

SELECT event_time_microseconds, log_comment, query_id, query_duration_ms, read_rows,
       read_bytes, projections
FROM system.query_log
WHERE type = 'QueryFinish' AND is_initial_query = 1 AND query_kind = 'Select'
  AND log_comment IN ('weather8_raw','weather8_clean_off','weather8_clean_on','weather8_mart')
ORDER BY event_time_microseconds DESC
LIMIT 3 BY log_comment;

-- На версии 24.8 использование проекции также видно в system.query_log.projections.
EXPLAIN indexes = 1
SELECT city_name, toDate(event_time, 'Europe/Madrid') AS day,
       round(avg(hour_temp), 4) AS avg_c, round(sum(hour_rain), 2) AS rain_mm
FROM
(
    SELECT city_name, event_time, avg(temp_c) AS hour_temp, avg(rain_1h) AS hour_rain
    FROM storage.weather_clean
    WHERE event_time >= toDateTime('2015-06-01 00:00:00', 'Europe/Madrid')
      AND event_time <  toDateTime('2015-06-08 00:00:00', 'Europe/Madrid')
    GROUP BY city_name, event_time
)
GROUP BY city_name, day
ORDER BY city_name, day
SETTINGS use_query_cache = 0, optimize_use_projections = 1, use_skip_indexes = 1;

EXPLAIN indexes = 1
SELECT count() FROM storage.weather_clean WHERE wind_speed >= 40
SETTINGS optimize_use_projections = 0, use_skip_indexes = 1;

SELECT position, name, type
FROM system.columns
WHERE database = 'storage' AND table = 'weather_clean'
ORDER BY position;

SELECT database, table, sum(rows) AS records,
       formatReadableSize(sum(data_compressed_bytes)) AS compressed,
       formatReadableSize(sum(data_uncompressed_bytes)) AS uncompressed,
       round(sum(data_compressed_bytes) / nullIf(sum(rows), 0), 2) AS bytes_per_row
FROM system.parts
WHERE active AND database IN ('staging', 'storage', 'data_marts')
GROUP BY database, table
ORDER BY database, table;

SELECT min(humidity), max(humidity), max(clouds_all), max(wind_speed),
       max(wind_deg), max(pressure), max(weather_id), uniqExact(city_name)
FROM storage.weather_clean;

SELECT database, name, engine FROM system.tables
WHERE database IN ('staging','storage','data_marts')
ORDER BY database, name;
