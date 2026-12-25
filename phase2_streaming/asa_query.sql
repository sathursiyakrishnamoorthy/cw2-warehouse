SELECT
    category,
    System.Timestamp() AS WindowEnd,
    COUNT(*) AS EventVolume,
    AVG(metric_value) AS AvgMetricValue,
    MAX(latency_ms) AS MaxLatencyMs
INTO [StreamSink]
FROM [InputStream] TIMESTAMP BY event_timestamp
GROUP BY category, TUMBLINGWINDOW(second, 10)