"""Phase 3.1: RU benchmark (3 operations) and partition-key skew check."""
import json, os, statistics
import pandas as pd
from azure.cosmos import CosmosClient

client = CosmosClient(os.environ["COSMOS_ENDPOINT"], credential=os.environ["COSMOS_KEY"])
container = client.get_database_client("warehouse").get_container_client("products")
RUNS = 10

def last_charge():
    return float(container.client_connection.last_response_headers["x-ms-request-charge"])

def query_cost(query, **kwargs):
    total, rows = 0.0, 0
    for page in container.query_items(query=query, **kwargs).by_page():
        rows += len(list(page))
        total += last_charge()
    return total, rows

with open("data/export/cosmos_docs.json", encoding="utf-8") as f:
    docs = json.load(f)
sample = docs[len(docs) // 2]
pid, doc_id = sample["product_id"], sample["id"]

def point_read():
    container.read_item(item=doc_id, partition_key=pid)
    return last_charge(), 1

def projected_single_partition():
    return query_cost("SELECT c.id, c.primary_metric FROM c WHERE c.product_id = @p",
                      parameters=[{"name": "@p", "value": pid}], partition_key=pid)

def cross_partition():
    return query_cost("SELECT * FROM c WHERE c.secondary_metric > @t",
                      parameters=[{"name": "@t", "value": 300}], enable_cross_partition_query=True)

rows = []
for name, fn in [("(a) point read by id + partition key", point_read),
                 ("(b) projected single-partition query", projected_single_partition),
                 ("(c) cross-partition query, secondary_metric > 300", cross_partition)]:
    charges, returned = [], 0
    for _ in range(RUNS):
        ru, returned = fn()
        charges.append(ru)
    rows.append({"operation": name, "rows_returned": returned, "runs": RUNS,
                 "mean_RU": round(statistics.mean(charges), 2),
                 "min_RU": round(min(charges), 2), "max_RU": round(max(charges), 2)})
result = pd.DataFrame(rows)
print(result.to_string(index=False))
result.to_csv("phase3_serving/ru_results.csv", index=False)

print("\nSkew by product_id (documents per partition key value):")
keys = pd.DataFrame(list(container.query_items(
    "SELECT c.product_id, c.category FROM c", enable_cross_partition_query=True)))
print(f"documents: {len(keys)}")
print(keys["product_id"].value_counts().describe().round(1))
print("\nAlternative key /category:")
print(keys["category"].value_counts().to_string())