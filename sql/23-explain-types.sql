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

SELECT position, name, type, formatReadableSize(data_compressed_bytes) AS compressed
FROM system.columns
WHERE database = 'storage' AND table = 'weather_clean'
ORDER BY position;

SELECT min(humidity), max(humidity), max(clouds_all), max(wind_speed),
       max(wind_deg), max(pressure), max(weather_id), uniqExact(city_name)
FROM storage.weather_clean;

SELECT database, name, engine FROM system.tables
WHERE database IN ('staging','storage','data_marts')
ORDER BY database, name;
