"""Local approximation of the ASA query, for checking only (not evidence)."""
import json
import pandas as pd

rows = []
with open("phase2_streaming/out/events.jsonl", encoding="utf-8") as f:
    for line in f:
        rows.append(json.loads(line)["body"])

df = pd.DataFrame(rows)
df["event_timestamp"] = pd.to_datetime(df["event_timestamp"])
df["window_start"] = df["event_timestamp"].dt.floor("10s")

w = (df.groupby(["window_start", "category"])
       .agg(EventVolume=("event_id", "count"),
            AvgMetricValue=("metric_value", "mean"),
            MaxLatencyMs=("latency_ms", "max"))
       .reset_index())

print(w.head(8).to_string(index=False))
print("\nwindow rows:", len(w))
print("windows with AvgMetricValue > 0.75:", int((w["AvgMetricValue"] > 0.75).sum()))
print("lowest window average:", round(w["AvgMetricValue"].min(), 3))
print("events per window row (min / median):",
      int(w["EventVolume"].min()), "/", int(w["EventVolume"].median()))