import pandas as pd

df = pd.read_csv("data/raw/warehouse_iot_dataset.csv")

print("Rows, columns:", df.shape)
print(df.columns.tolist())
print(df.head(3).to_string())
print(df.dtypes)
print("Missing values:")
print(df.isna().sum())
print("Target balance:")
print(df["Target"].value_counts())
print("Distinct Product_ID:", df["Product_ID"].nunique())
print("Distinct Warehouse_ID:", df["Warehouse_ID"].nunique())
print("Zero-capacity rows:", (df["Stock_Capacity"] == 0).sum())
print("Duplicate rows:", df.duplicated().sum())
print("Timestamp range:", df["Timestamp"].min(), "to", df["Timestamp"].max())
df["fill_ratio"] = df["Current_Stock_Level"] / df["Stock_Capacity"]
print(df.groupby("Target")["fill_ratio"].describe())
print("Timestamp range:", df["Timestamp"].min(), "to", df["Timestamp"].max())