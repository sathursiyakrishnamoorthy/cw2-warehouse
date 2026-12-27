"""Phase 3.1: upsert the curated documents into Cosmos DB (partition key /product_id)."""
import json, os
from azure.cosmos import CosmosClient

client = CosmosClient(os.environ["COSMOS_ENDPOINT"], credential=os.environ["COSMOS_KEY"])
container = client.get_database_client("warehouse").get_container_client("products")

with open("data/export/cosmos_docs.json", encoding="utf-8") as f:
    docs = json.load(f)

total_ru, failed = 0.0, 0
for i, d in enumerate(docs, 1):
    try:
        container.upsert_item(d)
        total_ru += float(container.client_connection.last_response_headers["x-ms-request-charge"])
    except Exception as exc:
        failed += 1
        print("failed:", d["id"], repr(exc))
    if i % 100 == 0:
        print(f"{i} upserted | cumulative RU {total_ru:.1f}")
print(f"done: {len(docs) - failed} upserted, {failed} failed, total {total_ru:.1f} RU")