"""Phase 4.3: tests for the JSON schema, grounding rules and prompt. No keys needed."""
import json

import pytest
from llm_inference import SYSTEM, validate

CONTEXT = {"warehouse": "W1", "aggregates": {"record_count": 10, "at_risk_count": 3},
           "records": [{"product_id": "P104", "stock_units": 25, "at_risk": 1}]}


def reply(**changes):
    data = {"key_findings": ["3 of 10 records in W1 are at risk."],
            "evidence_fields": ["at_risk_count", "record_count"],
            "recommended_action": "Check stock for P104."}
    return json.dumps({**data, **changes})


def test_valid_reply_passes():
    assert validate(reply(), CONTEXT)["evidence_fields"]


@pytest.mark.parametrize("bad", [
    {"extra": "x"},
    {"key_findings": []},
    {"evidence_fields": ["humidity"]},
    {"key_findings": ["7 records are at risk."]},
    {"recommended_action": "Customers said stock is low."},
])
def test_bad_reply_is_rejected(bad):
    with pytest.raises(ValueError):
        validate(reply(**bad), CONTEXT)


def test_prompt_states_the_rules():
    for phrase in ("Do not invent", "key_findings", "evidence_fields", "recommended_action"):
        assert phrase in SYSTEM