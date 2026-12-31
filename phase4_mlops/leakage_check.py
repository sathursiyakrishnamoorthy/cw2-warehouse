"""Local baseline and leakage check on the same chronological split (Phase 4.1 discussion)."""
import pandas as pd
from sklearn.dummy import DummyClassifier
from sklearn.ensemble import RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import confusion_matrix, f1_score, roc_auc_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

SEED = 42
tr, va, te = (pd.read_csv(f"data/ml/warehouse_{n}.csv") for n in ("train", "validation", "test"))
print("rows train/val/test:", len(tr), len(va), len(te))
print("at-risk share train/val/test:", [round(d["Target"].mean(), 3) for d in (tr, va, te)])

for d in (tr, va, te):
    d["fill_ratio"] = d["Current_Stock_Level"] / d["Stock_Capacity"]
for name, d in (("train", tr), ("test", te)):
    print(f"AUC of fill_ratio alone ({name}):", round(roc_auc_score(d["Target"], -d["fill_ratio"]), 3))

numeric = ["Current_Stock_Level", "Stock_Capacity", "Temperature_C", "Humidity_pct", "Order_Quantity",
           "Order_Fulfillment_Time_sec", "Transport_Delay_sec", "Actual_Demand"]
no_stock = [c for c in numeric if c not in ("Current_Stock_Level", "Stock_Capacity")]
models = {
    "majority class": (DummyClassifier(strategy="most_frequent"), numeric),
    "logistic regression, numeric": (make_pipeline(StandardScaler(), LogisticRegression(max_iter=1000, random_state=SEED)), numeric),
    "random forest, numeric": (RandomForestClassifier(300, random_state=SEED), numeric),
    "random forest WITHOUT stock/capacity": (RandomForestClassifier(300, random_state=SEED), no_stock),
}
rows = []
for name, (model, cols) in models.items():
    model.fit(tr[cols], tr["Target"])
    prob, pred = model.predict_proba(te[cols])[:, 1], model.predict(te[cols])
    tn, fp, fn, tp = confusion_matrix(te["Target"], pred, labels=[0, 1]).ravel()
    rows.append({"model": name, "test_AUC": roc_auc_score(te["Target"], prob),
                 "test_F1": f1_score(te["Target"], pred, zero_division=0), "TN": tn, "FP": fp, "FN": fn, "TP": tp})
print(pd.DataFrame(rows).round(3).to_string(index=False))