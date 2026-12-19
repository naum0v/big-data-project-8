-- Снимок после трёх запусков 21. Нужен доступ к system.query_log.
SYSTEM FLUSH LOGS;

SELECT log_comment, count() AS runs, medianExact(query_duration_ms) AS median_ms,
       medianExact(read_rows) AS median_rows, medianExact(read_bytes) AS median_bytes,
       groupUniqArray(projections) AS plans
FROM
(
    SELECT log_comment, query_duration_ms, read_rows, read_bytes, projections
    FROM system.query_log
    WHERE type = 'QueryFinish' AND is_initial_query = 1 AND query_kind = 'Select'
      AND log_comment IN ('lr8_raw','lr8_clean_off','lr8_clean_on','lr8_mart')
    ORDER BY event_time_microseconds DESC
    LIMIT 3 BY log_comment
)
GROUP BY log_comment ORDER BY log_comment;

SELECT event_time_microseconds, log_comment, query_id, query_duration_ms, read_rows,
       read_bytes, projections
FROM system.query_log
WHERE type = 'QueryFinish' AND is_initial_query = 1 AND query_kind = 'Select'
  AND log_comment IN ('lr8_raw','lr8_clean_off','lr8_clean_on','lr8_mart')
ORDER BY event_time_microseconds DESC
LIMIT 3 BY log_comment;
