-- StratoFlow streaming lake: Synapse Serverless SQL views
-- Run in a serverless SQL database (not master), e.g. CREATE DATABASE stratoflow;

-- 1. Readings view with partition columns exposed.
--    filepath(1) = date, filepath(2) = city. Filtering on these prunes whole
--    folders before any bytes are read, which is what Synapse bills on.
--    No window functions here: anything computed across the whole lake would
--    force a full scan before the caller's filters apply. The pipeline lands
--    each reading once in normal operation and under retries; the one known
--    exception (a crash between writing and committing, then a redelivery with
--    different batch boundaries) can leave a rare duplicate, so aggregates here
--    may very slightly overcount after such an incident. Use
--    dbo.readings_dedup_audit for exact counts, and pipeline.reconcile /
--    pipeline.compact to detect and remove such duplicates.
CREATE OR ALTER VIEW dbo.readings AS
SELECT
    r.*,
    CAST(r.filepath(1) AS DATE) AS event_date,
    r.filepath(2)               AS city
FROM OPENROWSET(
    BULK 'https://stratoflowdata.blob.core.windows.net/lake/readings/date=*/city=*/*.parquet',
    FORMAT = 'PARQUET'
) AS r;
GO

-- 1b. Belt-and-braces variant that drops duplicate event_ids, for audits only.
--     It ranks across the whole lake, so it scans everything: never point a
--     dashboard at it.
CREATE OR ALTER VIEW dbo.readings_dedup_audit AS
SELECT *
FROM (
    SELECT r.*, ROW_NUMBER() OVER (PARTITION BY r.event_id ORDER BY r.ingest_time) AS rn
    FROM dbo.readings AS r
) AS d
WHERE d.rn = 1;
GO

-- 2. Hourly air quality per city: the dashboard's main query.
--    Keep the date/city filter in the outer query so pruning still applies.
SELECT
    city,
    DATEADD(hour, DATEDIFF(hour, 0, event_time), 0) AS hour,
    AVG(CASE WHEN sensor_type = 'pm25' THEN value END) AS avg_pm25,
    AVG(CASE WHEN sensor_type = 'pm10' THEN value END) AS avg_pm10,
    COUNT(*) AS readings
FROM dbo.readings
WHERE event_date = '2026-01-08' AND city = 'delhi'
GROUP BY city, DATEADD(hour, DATEDIFF(hour, 0, event_time), 0)
ORDER BY hour;

-- 3. Data quality: how late is late, per city per day.
SELECT
    event_date,
    city,
    COUNT(*)                                            AS readings,
    SUM(CASE WHEN is_late = 1 THEN 1 ELSE 0 END)        AS late_readings,
    SUM(CASE WHEN is_out_of_order = 1 THEN 1 ELSE 0 END) AS out_of_order,
    AVG(CAST(DATEDIFF(second, event_time, ingest_time) AS FLOAT)) AS avg_ingest_lag_s
FROM dbo.readings
WHERE event_date >= '2026-01-01'
GROUP BY event_date, city
ORDER BY event_date, city;

-- 4. Dead-letter queue by reason (raw packets are JSON lines).
SELECT
    JSON_VALUE(line, '$.reason') AS reason,
    COUNT(*)                     AS packets
FROM OPENROWSET(
    BULK 'https://stratoflowdata.blob.core.windows.net/lake/dlq/date=*/*.jsonl',
    FORMAT = 'CSV', FIELDTERMINATOR = '0x0b', FIELDQUOTE = '0x0b'
) WITH (line NVARCHAR(MAX)) AS dlq
GROUP BY JSON_VALUE(line, '$.reason')
ORDER BY packets DESC;
