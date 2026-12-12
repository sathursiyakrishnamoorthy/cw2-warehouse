"""Phase 2 producer (Track EVEN): replays warehouse rows as events.

Events are REPLAYED from the Kaggle file, with synthetic event types and
replay-time timestamps. Provenance is carried in message properties so the
JSON body keeps exactly the seven contract fields.
"""
import argparse
import asyncio
import json
import os
import time
from datetime import datetime, timedelta, timezone

import pandas as pd

CSV_PATH = "data/raw/warehouse_iot_dataset.csv"
FILE_NAME = os.path.basename(CSV_PATH)
ALERT_RISK = 0.75          # coursework threshold, not an operational policy
HIGH_RISK_MIN = 0.60       # used only by --subset high_risk
NON_ALERT_TYPES = ["rfid_scan", "pick", "pack"]


def load_events(subset):
    df = pd.read_csv(CSV_PATH)
    df["row"] = range(len(df))                       # 0-based position in the file
    df["record_id"] = [f"{FILE_NAME}:{i:05d}" for i in df["row"]]
    df["ts"] = pd.to_datetime(df["Timestamp"])
    df = df.sort_values(["ts", "record_id"]).reset_index(drop=True)

    cap = df["Stock_Capacity"].astype(float)
    ratio = df["Current_Stock_Level"] / cap.where(cap > 0)   # NaN when capacity is 0
    risk = (1 - ratio).clip(0, 1).fillna(0.0)                # zero capacity -> 0.0

    events = []
    for i, r in df.iterrows():
        rk = float(risk[i])
        if subset == "high_risk" and rk < HIGH_RISK_MIN:
            continue
        etype = "alert" if rk >= ALERT_RISK else NON_ALERT_TYPES[int(r["row"]) % 3]
        events.append({
            "body": {
                "event_id": f"evt-{int(r['row']):05d}",
                "product_id": str(r["Product_ID"]).strip(),
                "category": str(r["Warehouse_ID"]),
                "event_type": etype,
                "metric_value": round(rk, 4),
                "latency_ms": int(r["Transport_Delay_sec"]) * 1000,
            },
            "source_record_id": r["record_id"],
            "original_timestamp": str(r["Timestamp"]),
        })
    return events


class FileSink:
    """Local test sink: appends {"body":..., "properties":...} lines."""
    def __init__(self, path):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        self.f = open(path, "w", encoding="utf-8")

    async def send(self, batch):
        for body, props in batch:
            self.f.write(json.dumps({"body": body, "properties": props}) + "\n")
        self.f.flush()

    async def close(self):
        self.f.close()


class EventHubSink:
    """Azure sink (used in the cloud session). Credentials come from env vars."""
    def __init__(self):
        from azure.eventhub import EventData
        from azure.eventhub.aio import EventHubProducerClient
        self._EventData = EventData
        self.client = EventHubProducerClient.from_connection_string(
            conn_str=os.environ["EH_CONN_STR"], eventhub_name=os.environ["EH_NAME"])

    async def send(self, batch):
        eb = await self.client.create_batch()
        for body, props in batch:
            ed = self._EventData(json.dumps(body))
            ed.properties = props
            eb.add(ed)
        await self.client.send_batch(eb)

    async def close(self):
        await self.client.close()


async def send_with_retry(sink, batch, attempts=3):
    for n in range(1, attempts + 1):
        try:
            await sink.send(batch)
            return True
        except Exception as exc:                     # network, auth, throttling...
            wait = 2 ** n
            print(f"  send failed (attempt {n}/{attempts}): {exc!r}; retry in {wait}s")
            await asyncio.sleep(wait)
    return False


async def run(args):
    events = load_events(args.subset)[: args.max_events]
    sink = EventHubSink() if args.sink == "eventhub" else FileSink(args.out)
    replay_start = datetime.now(timezone.utc).replace(microsecond=0)
    t0 = time.monotonic()
    sent = failed = 0
    by_cat, by_type = {}, {}
    print(f"Replaying {len(events)} events at {args.rate}/s "
          f"(sink={args.sink}, subset={args.subset})")

    try:
        for start in range(0, len(events), args.rate):
            chunk = events[start:start + args.rate]
            batch = []
            for k, ev in enumerate(chunk):
                ts = replay_start + timedelta(seconds=(start + k) / args.rate)
                body = {**ev["body"],
                        "event_timestamp": ts.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"}
                props = {
                    "origin": "replayed-from-kaggle-source",
                    "scenario": "high_risk_subset" if args.subset == "high_risk" else "full_replay",
                    "source_record_id": ev["source_record_id"],
                    "original_timestamp": ev["original_timestamp"],
                    "replay_start": replay_start.isoformat(),
                    "rate_per_sec": args.rate,
                }
                batch.append((body, props))

            delay = (t0 + start / args.rate) - time.monotonic()   # keep the pace
            if delay > 0:
                await asyncio.sleep(delay)

            if await send_with_retry(sink, batch):
                sent += len(batch)
                for body, _ in batch:
                    c = by_cat.setdefault(body["category"], [0, 0.0])
                    c[0] += 1
                    c[1] += body["metric_value"]
                    by_type[body["event_type"]] = by_type.get(body["event_type"], 0) + 1
            else:
                failed += len(batch)
                with open("failed_events.jsonl", "a", encoding="utf-8") as f:
                    for body, props in batch:
                        f.write(json.dumps({"body": body, "properties": props}) + "\n")
            print(f"  batch {start // args.rate + 1}: sent={sent} failed={failed}")
    finally:                                         # runs on normal end AND on Ctrl+C
        await sink.close()
        print("\n--- summary ---")
        print(f"sent={sent} failed={failed}")
        print("event types:", by_type)
        for cat, (n, total) in sorted(by_cat.items()):
            print(f"  {cat}: {n} events, mean metric_value = {total / n:.3f}")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--sink", choices=["file", "eventhub"], default="file")
    p.add_argument("--rate", type=int, default=10, help="events per second (5-20)")
    p.add_argument("--max-events", type=int, default=200)
    p.add_argument("--subset", choices=["all", "high_risk"], default="all")
    p.add_argument("--out", default="phase2_streaming/out/events.jsonl")
    args = p.parse_args()
    if not 5 <= args.rate <= 20:
        p.error("--rate must be between 5 and 20 (coursework limit)")
    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        print("Stopped by user (graceful shutdown completed).")


if __name__ == "__main__":
    main()