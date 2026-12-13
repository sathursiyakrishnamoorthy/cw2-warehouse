"""Window-file validation logic (no Azure imports, so it is unit-testable)."""
import json

ALERT_THRESHOLD = 0.75   # coursework threshold, not an observed operational policy
REQUIRED = ("category", "WindowEnd", "EventVolume", "AvgMetricValue", "MaxLatencyMs")


def parse_windows(text):
    """Parse ASA output: newline-delimited JSON or a JSON array."""
    errors = []
    raw = []
    stripped = text.strip()
    if stripped.startswith("["):
        try:
            raw = list(enumerate(json.loads(stripped), start=1))
        except json.JSONDecodeError as exc:
            return [], [{"line": 0, "error": f"invalid JSON array: {exc.msg}"}]
    else:
        for n, line in enumerate(text.splitlines(), start=1):
            line = line.strip()
            if not line:
                continue
            try:
                raw.append((n, json.loads(line)))
            except json.JSONDecodeError as exc:
                errors.append({"line": n, "error": f"invalid JSON: {exc.msg}"})

    rows = []
    for n, row in raw:
        missing = [k for k in REQUIRED if not isinstance(row, dict) or k not in row]
        if missing:
            errors.append({"line": n, "error": f"missing fields: {missing}"})
            continue
        try:
            row["AvgMetricValue"] = float(row["AvgMetricValue"])
        except (TypeError, ValueError):
            errors.append({"line": n, "error": "AvgMetricValue is not a number"})
            continue
        rows.append(row)
    return rows, errors


def find_alerts(rows, threshold=ALERT_THRESHOLD):
    return [r for r in rows if r["AvgMetricValue"] > threshold]