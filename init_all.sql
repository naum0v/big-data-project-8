-- Существующие таблицы сохраняются. Для первого запуска нужен топик weather_stream.

-- Базы данных
CREATE DATABASE IF NOT EXISTS staging;
CREATE DATABASE IF NOT EXISTS storage;
CREATE DATABASE IF NOT EXISTS data_marts;

-- Сырые события
-- TTL отсчитываем от загрузки. Наблюдения относятся к 2015-2018 годам.
CREATE TABLE IF NOT EXISTS staging.weather_raw
(
    dt_iso Nullable(String),
    city_name Nullable(String),
    temp Nullable(String),
    temp_min Nullable(String),
    temp_max Nullable(String),
    pressure Nullable(String),
    humidity Nullable(String),
    wind_speed Nullable(String),
    wind_deg Nullable(String),
    rain_1h Nullable(String),
    rain_3h Nullable(String),
    snow_3h Nullable(String),
    clouds_all Nullable(String),
    weather_id Nullable(String),
    weather_main Nullable(String),
    weather_description Nullable(String),
    weather_icon Nullable(String),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _error Nullable(String),
    _raw_message Nullable(String),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    INDEX ix_offset _offset TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE;

-- Очищенные данные и карантин
CREATE TABLE IF NOT EXISTS storage.weather_clean
(
    event_time DateTime('UTC'),
    city_name LowCardinality(String),
    temp_c Float64,
    temp_min_c Float64,
    temp_max_c Float64,
    pressure UInt16,
    humidity UInt8,
    wind_speed UInt8,
    wind_deg UInt16,
    rain_1h Decimal32(2),
    rain_3h Float64,
    snow_3h Float64,
    clouds_all UInt8,
    weather_id UInt16,
    weather_main LowCardinality(String),
    weather_description LowCardinality(String),
    weather_icon LowCardinality(String),
    _topic LowCardinality(String),
    _partition UInt8,
    _offset UInt64,
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    INDEX ix_raw_time raw_record_inserted_at TYPE minmax GRANULARITY 1,
    INDEX ix_wind wind_speed TYPE minmax GRANULARITY 1,
    PROJECTION prj_time_city
    (
        SELECT event_time, city_name, temp_c, rain_1h, wind_speed
        ORDER BY (event_time, city_name)
    )
)
ENGINE = MergeTree
PARTITION BY toYear(toTimeZone(event_time, 'Europe/Madrid'))
ORDER BY (city_name, event_time)
SETTINGS index_granularity = 2048;

CREATE TABLE IF NOT EXISTS staging.weather_errors
(
    dt_iso Nullable(String),
    city_name Nullable(String),
    temp Nullable(String),
    temp_min Nullable(String),
    temp_max Nullable(String),
    pressure Nullable(String),
    humidity Nullable(String),
    wind_speed Nullable(String),
    wind_deg Nullable(String),
    rain_1h Nullable(String),
    rain_3h Nullable(String),
    snow_3h Nullable(String),
    clouds_all Nullable(String),
    weather_id Nullable(String),
    weather_main Nullable(String),
    weather_description Nullable(String),
    weather_icon Nullable(String),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _error Nullable(String),
    _raw_message Nullable(String),
    error_reason LowCardinality(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    INDEX ix_error_time raw_record_inserted_at TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(raw_record_inserted_at)
ORDER BY (error_reason, raw_record_inserted_at, _partition, _offset);

-- Проверка и преобразование полей
-- Одна классификация для обеих веток. Сужаем типы только после проверки границ.
CREATE OR REPLACE VIEW staging.weather_classified
(
    dt_iso Nullable(String),
    city_name Nullable(String),
    temp Nullable(String),
    temp_min Nullable(String),
    temp_max Nullable(String),
    pressure Nullable(String),
    humidity Nullable(String),
    wind_speed Nullable(String),
    wind_deg Nullable(String),
    rain_1h Nullable(String),
    rain_3h Nullable(String),
    snow_3h Nullable(String),
    clouds_all Nullable(String),
    weather_id Nullable(String),
    weather_main Nullable(String),
    weather_description Nullable(String),
    weather_icon Nullable(String),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _error Nullable(String),
    _raw_message Nullable(String),
    record_inserted_at DateTime64(3, 'Europe/Moscow'),
    city Nullable(String),
    category Nullable(String),
    parsed_time Nullable(DateTime64(0, 'UTC')),
    n_temp Nullable(Float64),
    n_temp_min Nullable(Float64),
    n_temp_max Nullable(Float64),
    n_pressure Nullable(Float64),
    n_humidity Nullable(Float64),
    n_wind_speed Nullable(Float64),
    n_wind_deg Nullable(Float64),
    n_rain_1h Nullable(Float64),
    n_rain_3h Nullable(Float64),
    n_snow_3h Nullable(Float64),
    n_clouds_all Nullable(Float64),
    n_weather_id Nullable(Float64),
    business_error String
)
AS
SELECT
    dt_iso, city_name, temp, temp_min, temp_max,
    pressure, humidity, wind_speed, wind_deg, rain_1h,
    rain_3h, snow_3h, clouds_all, weather_id, weather_main,
    weather_description, weather_icon, _topic, _partition, _offset,
    _message_timestamp, _error, _raw_message, record_inserted_at,
    trimBoth(city_name) AS city,
    lowerUTF8(trimBoth(weather_main)) AS category,
    parseDateTime64BestEffortOrNull(dt_iso, 0, 'UTC') AS parsed_time,
    toFloat64OrNull(trimBoth(temp)) AS n_temp,
    toFloat64OrNull(trimBoth(temp_min)) AS n_temp_min,
    toFloat64OrNull(trimBoth(temp_max)) AS n_temp_max,
    toFloat64OrNull(trimBoth(pressure)) AS n_pressure,
    toFloat64OrNull(trimBoth(humidity)) AS n_humidity,
    toFloat64OrNull(trimBoth(wind_speed)) AS n_wind_speed,
    toFloat64OrNull(trimBoth(wind_deg)) AS n_wind_deg,
    toFloat64OrNull(trimBoth(rain_1h)) AS n_rain_1h,
    toFloat64OrNull(trimBoth(rain_3h)) AS n_rain_3h,
    toFloat64OrNull(trimBoth(snow_3h)) AS n_snow_3h,
    toFloat64OrNull(trimBoth(clouds_all)) AS n_clouds_all,
    toFloat64OrNull(trimBoth(weather_id)) AS n_weather_id,
    multiIf(
        NOT ifNull(
            length(dt_iso) = 25 AND substring(dt_iso, 23, 1) = ':'
            AND substring(dt_iso, 14, 6) = ':00:00'
            AND toYear(toTimeZone(parsed_time, 'Europe/Madrid')) BETWEEN 2015 AND 2018
            AND formatDateTime(parsed_time, '%Y-%m-%d %H:%i:%S%z', 'Europe/Madrid')
                = concat(left(dt_iso, 22), right(dt_iso, 2)), 0), 'bad_event_time',
        ifNull(city, '') NOT IN ('Barcelona','Bilbao','Madrid','Seville','Valencia'), 'bad_city',
        NOT ifNull(n_humidity BETWEEN 0 AND 100 AND n_humidity = trunc(n_humidity), 0), 'bad_humidity',
        NOT ifNull(n_pressure BETWEEN 850 AND 1100 AND n_pressure = trunc(n_pressure), 0), 'bad_pressure',
        NOT ifNull(n_wind_speed BETWEEN 0 AND 100 AND n_wind_speed = trunc(n_wind_speed), 0), 'bad_wind_speed',
        NOT ifNull(n_wind_deg BETWEEN 0 AND 360 AND n_wind_deg = trunc(n_wind_deg), 0), 'bad_wind_deg',
        NOT ifNull(n_clouds_all BETWEEN 0 AND 100 AND n_clouds_all = trunc(n_clouds_all), 0), 'bad_clouds',
        NOT ifNull(n_temp BETWEEN 213.15 AND 333.15
            AND n_temp_min BETWEEN 213.15 AND 333.15
            AND n_temp_max BETWEEN 213.15 AND 333.15, 0), 'bad_temperature',
        n_temp_min > n_temp OR n_temp > n_temp_max, 'bad_temp_order',
        NOT ifNull(
            match(trimBoth(rain_1h), '^[0-9]{1,7}([.][0-9]{1,2})?$')
            AND n_rain_3h >= 0 AND isFinite(n_rain_3h)
            AND n_snow_3h >= 0 AND isFinite(n_snow_3h), 0), 'bad_precipitation',
        ifNull(n_weather_id, -1) NOT IN
            (200,201,202,210,211,300,301,302,310,311,500,501,502,503,520,521,522,531,600,
             601,602,611,612,615,616,620,701,711,721,731,741,761,771,800,801,802,803,804), 'bad_weather_id',
        ifNull(category, '') NOT IN
            ('clear','clouds','rain','mist','fog','drizzle','thunderstorm','haze','dust','snow','smoke','squall'),
            'bad_weather_main',
        empty(ifNull(trimBoth(weather_description), '')), 'bad_weather_description',
        NOT match(ifNull(trimBoth(weather_icon), ''), '^(01|02|03|04|09|10|11|13|50)[dn]?$'), 'bad_weather_icon',
        ''
    ) AS business_error
FROM staging.weather_raw
WHERE record_inserted_at > {inserted_at_start:DateTime64(3, 'Europe/Moscow')}
  AND record_inserted_at <= {inserted_at_end:DateTime64(3, 'Europe/Moscow')};

CREATE OR REPLACE VIEW staging.weather_valid_view
(
    event_time DateTime('UTC'),
    city_name LowCardinality(String),
    temp_c Float64,
    temp_min_c Float64,
    temp_max_c Float64,
    pressure UInt16,
    humidity UInt8,
    wind_speed UInt8,
    wind_deg UInt16,
    rain_1h Decimal32(2),
    rain_3h Float64,
    snow_3h Float64,
    clouds_all UInt8,
    weather_id UInt16,
    weather_main LowCardinality(String),
    weather_description LowCardinality(String),
    weather_icon LowCardinality(String),
    _topic LowCardinality(String),
    _partition UInt8,
    _offset UInt64,
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow')
)
AS
SELECT
    toDateTime(assumeNotNull(parsed_time), 'UTC') AS event_time,
    assumeNotNull(city) AS city_name,
    assumeNotNull(n_temp) - 273.15 AS temp_c,
    assumeNotNull(n_temp_min) - 273.15 AS temp_min_c,
    assumeNotNull(n_temp_max) - 273.15 AS temp_max_c,
    toUInt16(assumeNotNull(n_pressure)) AS pressure,
    toUInt8(assumeNotNull(n_humidity)) AS humidity,
    toUInt8(assumeNotNull(n_wind_speed)) AS wind_speed,
    toUInt16(assumeNotNull(n_wind_deg)) AS wind_deg,
    assumeNotNull(toDecimal32OrNull(trimBoth(rain_1h), 2)) AS rain_1h,
    assumeNotNull(n_rain_3h) AS rain_3h,
    assumeNotNull(n_snow_3h) AS snow_3h,
    toUInt8(assumeNotNull(n_clouds_all)) AS clouds_all,
    toUInt16(assumeNotNull(n_weather_id)) AS weather_id,
    assumeNotNull(category) AS weather_main,
    assumeNotNull(trimBoth(weather_description)) AS weather_description,
    assumeNotNull(trimBoth(weather_icon)) AS weather_icon,
    _topic, toUInt8(_partition) AS _partition, _offset,
    record_inserted_at AS raw_record_inserted_at
FROM staging.weather_classified(
    inserted_at_start = {inserted_at_start:DateTime64(3, 'Europe/Moscow')},
    inserted_at_end = {inserted_at_end:DateTime64(3, 'Europe/Moscow')}
)
WHERE _error IS NULL AND business_error = '';

CREATE OR REPLACE VIEW staging.weather_errors_view
(
    dt_iso Nullable(String),
    city_name Nullable(String),
    temp Nullable(String),
    temp_min Nullable(String),
    temp_max Nullable(String),
    pressure Nullable(String),
    humidity Nullable(String),
    wind_speed Nullable(String),
    wind_deg Nullable(String),
    rain_1h Nullable(String),
    rain_3h Nullable(String),
    snow_3h Nullable(String),
    clouds_all Nullable(String),
    weather_id Nullable(String),
    weather_main Nullable(String),
    weather_description Nullable(String),
    weather_icon Nullable(String),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _error Nullable(String),
    _raw_message Nullable(String),
    error_reason LowCardinality(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow')
)
AS
SELECT
    dt_iso, city_name, temp, temp_min, temp_max, pressure, humidity,
    wind_speed, wind_deg, rain_1h, rain_3h, snow_3h, clouds_all,
    weather_id, weather_main, weather_description, weather_icon,
    _topic, _partition, _offset, _message_timestamp, _error, _raw_message,
    multiIf(
        _error IS NOT NULL, 'kafka_json_parse_error',
        business_error
    ) AS error_reason,
    record_inserted_at AS raw_record_inserted_at
FROM staging.weather_classified(
    inserted_at_start = {inserted_at_start:DateTime64(3, 'Europe/Moscow')},
    inserted_at_end = {inserted_at_end:DateTime64(3, 'Europe/Moscow')}
)
WHERE (_error IS NOT NULL OR business_error != '');

-- Часовая и дневная витрины
-- На один час бывает несколько описаний погоды с одинаковыми измерениями.
CREATE TABLE IF NOT EXISTS data_marts.weather_hourly
(
    city_name LowCardinality(String),
    hour_utc DateTime('UTC'),
    events_s AggregateFunction(count),
    temp_avg_s AggregateFunction(avg, Float64),
    temp_min_s AggregateFunction(min, Float64),
    temp_max_s AggregateFunction(max, Float64),
    humidity_s AggregateFunction(avg, UInt8),
    rain_s AggregateFunction(sum, Decimal(9, 2)),
    wind_s AggregateFunction(max, UInt8),
    wind_p95_s AggregateFunction(quantileTDigest(0.95), UInt8)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYear(toTimeZone(hour_utc, 'Europe/Madrid'))
ORDER BY (city_name, hour_utc);

CREATE MATERIALIZED VIEW IF NOT EXISTS data_marts.mv_weather_hourly
TO data_marts.weather_hourly
(
    city_name LowCardinality(String),
    hour_utc DateTime('UTC'),
    events_s AggregateFunction(count),
    temp_avg_s AggregateFunction(avg, Float64),
    temp_min_s AggregateFunction(min, Float64),
    temp_max_s AggregateFunction(max, Float64),
    humidity_s AggregateFunction(avg, UInt8),
    rain_s AggregateFunction(sum, Decimal(9, 2)),
    wind_s AggregateFunction(max, UInt8),
    wind_p95_s AggregateFunction(quantileTDigest(0.95), UInt8)
)
AS
SELECT
    city_name, toStartOfHour(event_time) AS hour_utc,
    countState() AS events_s,
    avgState(temp_c) AS temp_avg_s,
    minState(temp_c) AS temp_min_s,
    maxState(temp_c) AS temp_max_s,
    avgState(humidity) AS humidity_s,
    sumState(rain_1h) AS rain_s,
    maxState(wind_speed) AS wind_s,
    quantileTDigestState(0.95)(wind_speed) AS wind_p95_s
FROM storage.weather_clean
GROUP BY city_name, hour_utc;

CREATE OR REPLACE VIEW data_marts.weather_hourly_view
(
    city_name LowCardinality(String),
    hour_utc DateTime('UTC'),
    events UInt64,
    temp_avg_c Float64,
    temp_min_c Float64,
    temp_max_c Float64,
    humidity_avg Float64,
    rain_mm Float64,
    wind_max UInt8,
    wind_p95 Float32
)
AS
SELECT
    city_name, hour_utc,
    countMerge(events_s) AS events,
    avgMerge(temp_avg_s) AS temp_avg_c,
    minMerge(temp_min_s) AS temp_min_c,
    maxMerge(temp_max_s) AS temp_max_c,
    avgMerge(humidity_s) AS humidity_avg,
    toFloat64(sumMerge(rain_s)) / countMerge(events_s) AS rain_mm,
    maxMerge(wind_s) AS wind_max,
    quantileTDigestMerge(0.95)(wind_p95_s) AS wind_p95
FROM data_marts.weather_hourly
GROUP BY city_name, hour_utc;

-- Сначала объединяем часовые состояния из разных вставок, затем считаем сутки.
CREATE OR REPLACE VIEW data_marts.weather_daily
(
    city_name LowCardinality(String),
    day Date,
    hours_observed UInt64,
    event_count UInt64,
    mean_temp_c Float64,
    min_temp_c Float64,
    max_temp_c Float64,
    mean_humidity Float64,
    total_rain_mm Float64,
    max_wind_speed UInt8,
    p95_hourly_max_wind Float32
)
AS
SELECT
    city_name, toDate(hour_utc, 'Europe/Madrid') AS day,
    count() AS hours_observed,
    sum(events) AS event_count,
    avg(temp_avg_c) AS mean_temp_c,
    min(temp_min_c) AS min_temp_c,
    max(temp_max_c) AS max_temp_c,
    avg(humidity_avg) AS mean_humidity,
    sum(rain_mm) AS total_rain_mm,
    max(wind_max) AS max_wind_speed,
    quantileTDigest(0.95)(wind_max) AS p95_hourly_max_wind
FROM data_marts.weather_hourly_view
GROUP BY city_name, day;

-- Приём сообщений из Kafka
-- Сначала создаём все объекты-получатели и топик, затем включаем приём.
CREATE TABLE IF NOT EXISTS staging.weather_queue
(
    dt_iso Nullable(String),
    city_name Nullable(String),
    temp Nullable(String),
    temp_min Nullable(String),
    temp_max Nullable(String),
    pressure Nullable(String),
    humidity Nullable(String),
    wind_speed Nullable(String),
    wind_deg Nullable(String),
    rain_1h Nullable(String),
    rain_3h Nullable(String),
    snow_3h Nullable(String),
    clouds_all Nullable(String),
    weather_id Nullable(String),
    weather_main Nullable(String),
    weather_description Nullable(String),
    weather_icon Nullable(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'weather_stream',
    kafka_group_name = 'clickhouse_weather_group',
    kafka_format = 'JSONEachRow',
    kafka_handle_error_mode = 'stream',
    kafka_num_consumers = 1,
    kafka_flush_interval_ms = 3000,
    kafka_max_block_size = 10000;

CREATE MATERIALIZED VIEW IF NOT EXISTS staging.mv_weather_kafka
TO staging.weather_raw
(
    dt_iso Nullable(String),
    city_name Nullable(String),
    temp Nullable(String),
    temp_min Nullable(String),
    temp_max Nullable(String),
    pressure Nullable(String),
    humidity Nullable(String),
    wind_speed Nullable(String),
    wind_deg Nullable(String),
    rain_1h Nullable(String),
    rain_3h Nullable(String),
    snow_3h Nullable(String),
    clouds_all Nullable(String),
    weather_id Nullable(String),
    weather_main Nullable(String),
    weather_description Nullable(String),
    weather_icon Nullable(String),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    _error Nullable(String),
    _raw_message Nullable(String),
    record_inserted_at DateTime64(3, 'Europe/Moscow')
)
AS
SELECT
    dt_iso, city_name, temp, temp_min, temp_max, pressure, humidity,
    wind_speed, wind_deg, rain_1h, rain_3h, snow_3h, clouds_all,
    weather_id, weather_main, weather_description, weather_icon,
    _topic, _partition, _offset,
    toTimeZone(_timestamp_ms, 'Europe/Moscow') AS _message_timestamp,
    nullIf(_error, '') AS _error,
    nullIf(_raw_message, '') AS _raw_message,
    now64(3, 'Europe/Moscow') AS record_inserted_at
FROM staging.weather_queue;
