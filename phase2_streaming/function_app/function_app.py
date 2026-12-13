import json
import logging

import azure.functions as func
from evaluate import ALERT_THRESHOLD, find_alerts, parse_windows

app = func.FunctionApp()


@app.blob_trigger(arg_name="blob", path="streamingsink/{name}",
                  connection="SINK_STORAGE", source="EventGrid")
def validate_window_file(blob: func.InputStream):
    text = blob.read().decode("utf-8")
    rows, errors = parse_windows(text)
    alerts = find_alerts(rows)

    logging.info(json.dumps({
        "event": "window_file_processed", "blob": blob.name,
        "windows": len(rows), "parse_errors": len(errors), "alerts": len(alerts),
        "threshold": ALERT_THRESHOLD,
        "threshold_note": "coursework threshold, not operational policy"}))
    for e in errors:
        logging.warning(json.dumps({"event": "window_parse_error", "blob": blob.name, **e}))
    for a in alerts:
        logging.warning(json.dumps({
            "event": "ALERT_low_capacity_remaining", "blob": blob.name,
            "category": a["category"], "window_end": a["WindowEnd"],
            "avg_metric_value": a["AvgMetricValue"],
            "event_volume": a["EventVolume"], "max_latency_ms": a["MaxLatencyMs"]}))