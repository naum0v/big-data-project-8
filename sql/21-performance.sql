-- Одни даты и группировка во всех вариантах. Для замеров выполнить файл три раза.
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
SETTINGS use_query_cache = 0, log_comment = 'lr8_raw';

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
SETTINGS use_query_cache = 0, optimize_use_projections = 0, use_skip_indexes = 0, log_comment = 'lr8_clean_off';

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
SETTINGS use_query_cache = 0, optimize_use_projections = 1, use_skip_indexes = 1, log_comment = 'lr8_clean_on';

-- 4. Витрина.
SELECT city_name, day, round(mean_temp_c, 4) AS avg_c, round(total_rain_mm, 2) AS rain_mm
FROM data_marts.weather_daily
WHERE day >= '2015-06-01' AND day < '2015-06-08'
ORDER BY city_name, day
SETTINGS use_query_cache = 0, log_comment = 'lr8_mart';
