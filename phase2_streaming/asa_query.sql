SELECT
    category,
    System.Timestamp() AS WindowEnd,
    COUNT(*) AS EventVolume,
    AVG(metric_value) AS AvgMetricValue,
    MAX(latency_ms) AS MaxLatencyMs
INTO [streamingsink]
FROM [eh-warehouse-stream] TIMESTAMP BY event_timestamp
GROUP BY category, TUMBLINGWINDOW(second, 10)