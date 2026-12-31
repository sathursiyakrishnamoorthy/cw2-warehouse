"""Chronological 70/15/15 split of the ORIGINAL rows for AutoML (Phase 4.1)."""
import os
import pandas as pd

RAW = "data/raw/warehouse_iot_dataset.csv"
FEATURES = ["Warehouse_ID", "Section_ID", "Current_Stock_Level", "Stock_Capacity", "Temperature_C",
            "Humidity_%", "Order_Quantity", "Order_Fulfillment_Time_sec", "Transport_Delay_sec", "Actual_Demand"]

df = pd.read_csv(RAW)
df["Timestamp"] = pd.to_datetime(df["Timestamp"])
df = df.sort_values("Timestamp").reset_index(drop=True)
n = len(df)
i1, i2 = int(n * 0.70), int(n * 0.85)
parts = {"train": df.iloc[:i1], "validation": df.iloc[i1:i2], "test": df.iloc[i2:]}

os.makedirs("data/ml", exist_ok=True)
for name, part in parts.items():
    out = part[FEATURES + ["Target"]].rename(columns={"Humidity_%": "Humidity_pct"})   # '%' avoided in AutoML
    out.to_csv(f"data/ml/warehouse_{name}.csv", index=False)
    print(f"{name:10s} rows={len(part):5d}  {part['Timestamp'].min()} -> {part['Timestamp'].max()}  at-risk share={part['Target'].mean():.3f}")