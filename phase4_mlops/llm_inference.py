"""Phase 4.2: grounded LLM summary of 10 source-derived warehouse records."""
import json
import os
import re
import sys

import pandas as pd

SOURCE = "data/raw/warehouse_iot_dataset.csv"
OUTPUT = "phase4_mlops/llm_sample_output.json"
FIELDS = {
    "Current_Stock_Level": "stock_units",
    "Stock_Capacity": "capacity_units",
    "Temperature_C": "temperature_c",
    "Transport_Delay_sec": "transport_delay_sec",
    "Target": "at_risk",
}
SYSTEM = (
    "You summarise warehouse records. Use only the JSON data supplied. "
    "Do not invent sensor values, quotations or customer reviews. "
    "Do not calculate new numbers such as percentages or totals. "
    "Return only a JSON object with: key_findings (list of strings), "
    "evidence_fields (list of field names copied from the data) "
    "and recommended_action (string)."
)


def build_context(warehouse):
    df = pd.read_csv(SOURCE, parse_dates=["Timestamp"])
    rows = df[df["Warehouse_ID"] == warehouse].sort_values("Timestamp").tail(10)
    if len(rows) != 10:
        sys.exit(f"Expected 10 records for {warehouse}, found {len(rows)}")
    records = rows[["Product_ID", *FIELDS]].rename(
        columns={"Product_ID": "product_id", **FIELDS})
    a = {"record_count": len(records), "at_risk_count": int(records["at_risk"].sum())}
    for name in ("stock_units", "capacity_units", "temperature_c", "transport_delay_sec"):
        a[f"mean_{name}"] = round(float(records[name].mean()), 1)
    summary = (
        f"Warehouse {warehouse}: {a['record_count']} latest records, "
        f"{a['at_risk_count']} at risk. Mean stock {a['mean_stock_units']} units, "
        f"capacity {a['mean_capacity_units']} units, "
        f"temperature {a['mean_temperature_c']} C, "
        f"transport delay {a['mean_transport_delay_sec']} seconds."
    )
    return {"warehouse": warehouse, "summary_context": summary, "aggregates": a,
            "records": json.loads(records.to_json(orient="records"))}


def numbers_in(text):
    # Digits inside IDs such as P104 or W1 are not counted as measurements
    return {float(n) for n in re.findall(r"(?<![A-Za-z_\d.])\d+(?:\.\d+)?", text)}


def validate(reply, context):
    """Return the parsed reply, or raise ValueError if it breaks a rule."""
    data = json.loads(reply)
    keys = {"key_findings", "evidence_fields", "recommended_action"}
    if not isinstance(data, dict) or set(data) != keys:
        raise ValueError("wrong JSON keys")
    findings, evidence = data["key_findings"], data["evidence_fields"]
    action = data["recommended_action"]
    for value in (findings, evidence):
        if not (isinstance(value, list) and value and all(isinstance(v, str) for v in value)):
            raise ValueError("expected a non-empty list of strings")
    if not isinstance(action, str) or not action.strip():
        raise ValueError("recommended_action must be text")

    allowed = set(context["aggregates"]) | set(context["records"][0]) | {"warehouse"}
    if not set(evidence) <= allowed:
        raise ValueError(f"unknown evidence fields: {set(evidence) - allowed}")

    text = " ".join([*findings, action])
    invented = numbers_in(text) - numbers_in(json.dumps(context))
    if invented:
        raise ValueError(f"numbers not in the data: {invented}")
    if re.search(r"customers? (said|review)|[\"“”]", text, re.IGNORECASE):
        raise ValueError("quotation or customer review wording")
    return data


def main():
    from openai import OpenAI
    from safety_test import check_text

    warehouse = sys.argv[1] if len(sys.argv) > 1 else "W1"
    context = build_context(warehouse)
    prompt = json.dumps(context)
    if check_text(prompt)["blocked"]:
        sys.exit("Input blocked by Content Safety")

    client = OpenAI(base_url=os.environ["FOUNDRY_OPENAI_ENDPOINT"],
                    api_key=os.environ["FOUNDRY_API_KEY"])
    messages = [{"role": "system", "content": SYSTEM},
                {"role": "user", "content": prompt}]
    for attempt in range(1, 4):
        response = client.chat.completions.create(
            model=os.environ["FOUNDRY_DEPLOYMENT"],
            response_format={"type": "json_object"},
            temperature=0,
            messages=messages,
        )
        reply = response.choices[0].message.content
        try:
            result = validate(reply, context)
        except ValueError as error:
            print(f"attempt {attempt} rejected: {error}")
            messages += [{"role": "assistant", "content": reply},
                         {"role": "user", "content": f"Rejected: {error}. Fix it."}]
            continue
        if check_text(reply)["blocked"]:
            sys.exit("Output blocked by Content Safety")
        print(json.dumps(context, indent=2))
        print(json.dumps(result, indent=2))
        saved = {"model": response.model, "context": context, "output": result}
        with open(OUTPUT, "w", encoding="utf-8") as f:
            json.dump(saved, f, indent=2)
        return
    sys.exit("No valid reply after 3 attempts")


if __name__ == "__main__":
    main()