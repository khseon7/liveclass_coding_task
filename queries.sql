-- 1) 시간대별 이벤트 추이 (1시간 단위)
SELECT
    DATE_TRUNC('hour', event_time) AS event_hour,
    event_type,
    COUNT(*) AS event_count
FROM event_logs
GROUP BY event_hour, event_type
ORDER BY event_hour DESC, event_type;

-- 2) 에러 이벤트 발생 비율
SELECT
    COUNT(*) AS total_events,
    COUNT(CASE WHEN event_type = 'error' THEN 1 END) AS error_events,
    ROUND(
        COUNT(CASE WHEN event_type = 'error' THEN 1 END)::NUMERIC
        / NULLIF(COUNT(*), 0) * 100,
        2
    ) AS error_rate_percentage
FROM event_logs;

-- 3) 최근 1시간 5분 버킷 에러율 추세
SELECT
    TO_TIMESTAMP(FLOOR(EXTRACT(EPOCH FROM event_time) / 300) * 300) AS bucket_5m,
    COUNT(*) AS total_events,
    COUNT(*) FILTER (WHERE event_type = 'error') AS error_events,
    ROUND(
        COUNT(*) FILTER (WHERE event_type = 'error')::NUMERIC
        / NULLIF(COUNT(*), 0) * 100,
        2
    ) AS error_rate_percentage
FROM event_logs
WHERE event_time >= NOW() - INTERVAL '1 hour'
GROUP BY bucket_5m
ORDER BY bucket_5m;

-- 4) 수집 지연(초) 분포: p50 / p95 / max
SELECT
    ROUND(
        PERCENTILE_CONT(0.50) WITHIN GROUP (
            ORDER BY EXTRACT(EPOCH FROM (ingested_at - event_time))
        )::NUMERIC,
        3
    ) AS latency_p50_seconds,
    ROUND(
        PERCENTILE_CONT(0.95) WITHIN GROUP (
            ORDER BY EXTRACT(EPOCH FROM (ingested_at - event_time))
        )::NUMERIC,
        3
    ) AS latency_p95_seconds,
    ROUND(
        MAX(EXTRACT(EPOCH FROM (ingested_at - event_time)))::NUMERIC,
        3
    ) AS latency_max_seconds
FROM event_logs
WHERE ingested_at >= event_time;

-- 5) 최근 24시간 이벤트 타입 비중
SELECT
    event_type,
    COUNT(*) AS event_count,
    ROUND(
        COUNT(*)::NUMERIC
        / NULLIF(SUM(COUNT(*)) OVER (), 0) * 100,
        2
    ) AS event_ratio_percentage
FROM event_logs
WHERE event_time >= NOW() - INTERVAL '24 hours'
GROUP BY event_type
ORDER BY event_count DESC;

-- 6) 데이터 품질 점검 (attributes 누락/비객체 비율)
SELECT
    COUNT(*) AS total_events,
    COUNT(*) FILTER (
        WHERE attributes IS NULL
           OR attributes = '{}'::jsonb
           OR jsonb_typeof(attributes) <> 'object'
    ) AS invalid_attributes_events,
    ROUND(
        COUNT(*) FILTER (
            WHERE attributes IS NULL
               OR attributes = '{}'::jsonb
               OR jsonb_typeof(attributes) <> 'object'
        )::NUMERIC
        / NULLIF(COUNT(*), 0) * 100,
        2
    ) AS invalid_attributes_ratio_percentage
FROM event_logs;

-- 7) 에러 카테고리별 발생 건수 및 비중
SELECT
    COALESCE(attributes->>'error_category', 'unknown') AS error_category,
    COUNT(*) AS error_count,
    ROUND(
        COUNT(*)::NUMERIC
        / NULLIF(SUM(COUNT(*)) OVER (), 0) * 100,
        2
    ) AS category_ratio_percentage
FROM event_logs
WHERE event_type = 'error'
GROUP BY error_category
ORDER BY error_count DESC;

-- 8) 에러 세부 항목(error_code / error_subtype)별 건수
SELECT
    COALESCE(attributes->>'error_category', 'unknown') AS error_category,
    COALESCE(attributes->>'error_code', 'unknown') AS error_code,
    COALESCE(attributes->>'error_subtype', 'unknown') AS error_subtype,
    COUNT(*) AS error_count
FROM event_logs
WHERE event_type = 'error'
GROUP BY error_category, error_code, error_subtype
ORDER BY error_count DESC, error_category, error_code;
