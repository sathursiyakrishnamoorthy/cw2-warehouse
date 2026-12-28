"""Phase 3.3: warehouse stock-risk dashboard (Track EVEN)."""
import os

import pandas as pd
import plotly.express as px
import streamlit as st

st.set_page_config(page_title="Warehouse stock monitor (Track EVEN)", layout="wide")

RISK_COLOURS = {"At risk": "#D1495B", "Not at risk": "#2E86AB"}
COLUMNS = ["id", "product_id", "category", "primary_metric", "secondary_metric", "target_label"]


@st.cache_data(ttl=600, show_spinner="Loading data...")
def load_docs(use_cosmos: bool):
    if use_cosmos:
        from azure.cosmos import CosmosClient

        container = (
            CosmosClient(os.environ["COSMOS_ENDPOINT"], credential=os.environ["COSMOS_KEY"])
            .get_database_client("warehouse")
            .get_container_client("products")
        )
        query = "SELECT " + ", ".join(f"c.{name}" for name in COLUMNS) + " FROM c"
        items = list(container.query_items(query, enable_cross_partition_query=True))
        return pd.DataFrame(items), "Cosmos DB (live)"
    return pd.read_parquet("data/export/cosmos_docs.parquet")[COLUMNS], "exported Parquet file"


def style(fig):
    fig.update_layout(margin=dict(l=10, r=10, t=10, b=10), legend_title_text="", height=360)
    return fig


df, source = load_docs(os.environ.get("USE_COSMOS") == "1")
df["status"] = df["target_label"].map({1: "At risk", 0: "Not at risk"})

st.title("Warehouse stock monitor")
st.caption(f"Which stock needs attention? Source: {source}. Curated Silver sample (seed 42).")

warehouses = sorted(df["category"].unique())
chosen = st.sidebar.multiselect("Warehouse", warehouses, default=warehouses)
only_risk = st.sidebar.toggle("Show at-risk records only")

view = df[df["category"].isin(chosen)]
if only_risk:
    view = view[view["target_label"] == 1]
if view.empty:
    st.info("Select at least one warehouse in the sidebar.")
    st.stop()

c1, c2, c3, c4 = st.columns(4)
c1.metric("Records", f"{len(view):,}", border=True)
c2.metric("At-risk records", f"{int(view['target_label'].sum()):,}", border=True)
c3.metric("At-risk share", f"{view['target_label'].mean():.1%}", border=True)
c4.metric("Median stock (units)", f"{view['primary_metric'].median():,.0f}", border=True)

overview, stock, records = st.tabs(["Risk overview", "Stock and fulfilment", "Records to check"])

with overview:
    left, right = st.columns(2)
    with left:
        st.subheader("At-risk share by warehouse")
        share = view.groupby("category", as_index=False)["target_label"].mean()
        fig = px.bar(share, x="category", y="target_label", text_auto=".1%",
                     color_discrete_sequence=[RISK_COLOURS["At risk"]],
                     labels={"category": "Warehouse", "target_label": "At-risk share"})
        fig.update_yaxes(tickformat=".0%", rangemode="tozero")
        st.plotly_chart(style(fig))
    with right:
        st.subheader("Products with most at-risk records")
        top = (view.groupby("product_id", as_index=False)["target_label"].sum()
               .nlargest(10, "target_label"))
        fig = px.bar(top, x="target_label", y="product_id", orientation="h",
                     color_discrete_sequence=[RISK_COLOURS["At risk"]],
                     labels={"product_id": "Product", "target_label": "At-risk records"})
        fig.update_yaxes(autorange="reversed", type="category")
        st.plotly_chart(style(fig))

with stock:
    st.subheader("Stock level by risk status")
    fig = px.histogram(view, x="primary_metric", color="status", nbins=30,
                       color_discrete_map=RISK_COLOURS,
                       labels={"primary_metric": "Stock level (units)"})
    st.plotly_chart(style(fig))

    st.subheader("Order fulfilment time by warehouse")
    fig = px.box(view, x="category", y="secondary_metric", color="status",
                 color_discrete_map=RISK_COLOURS,
                 labels={"category": "Warehouse", "secondary_metric": "Fulfilment time (seconds)"})
    st.plotly_chart(style(fig))

with records:
    st.subheader("Lowest-stock records")
    count = st.slider("Number of records", 10, 50, 10, step=5)
    low = view.nsmallest(count, "primary_metric")[
        ["product_id", "category", "primary_metric", "secondary_metric", "status"]
    ].rename(columns={
        "product_id": "Product", "category": "Warehouse", "primary_metric": "Stock (units)",
        "secondary_metric": "Fulfilment time (s)", "status": "Status",
    })
    st.dataframe(low, hide_index=True)
    st.download_button("Download this table as CSV", low.to_csv(index=False),
                       "lowest_stock.csv", "text/csv")
