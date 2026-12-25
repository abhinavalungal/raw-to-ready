"""Fast dashboard tests: plain-word reasons, name matching and safe embedding (no Spark needed)."""

from __future__ import annotations

import json
from typing import Any

import pytest

from lakehouse.config import DQRuleConfig
from lakehouse.dashboard import _source_fields, explain_failure, render_dashboard


@pytest.mark.parametrize(
    ("rule", "value", "shown", "reason"),
    [
        ({"type": "not_null", "column": "voyage_no"}, "  ", None, "Voyage number is missing"),
        ({"type": "range", "column": "hfo_t", "min": 0, "max": 10000}, "-12.5", "−12.5 t HFO", "Fuel cannot be below zero"),
        ({"type": "range", "column": "distance_nm", "min": 1, "max": 30000}, "0", "0 nm", "Distance cannot be below 1 nm"),
        ({"type": "range", "column": "distance_nm", "min": 1, "max": 30000}, "50000", "50,000 nm", "Distance cannot be above 30,000 nm"),
        ({"type": "range", "column": "hfo_t", "min": 0}, "lots", "lots", "Fuel is not a number"),
        ({"type": "regex", "column": "imo_number", "pattern": "^[0-9]{7}$"}, 12345, "12345", "IMO number needs 7 digits"),
        ({"type": "allowed_values", "column": "voyage_status", "values": ["COMPLETED"]}, "MAYBE", "MAYBE", "Unknown status"),
        ({"type": "type_check", "column": "departure_date", "target_type": "date"}, "not-a-date", "not-a-date", "Departure is not a date"),
        ({"type": "freshness", "column": "updated_at", "max_future_hours": 24}, "2099-01-01T00:00:00Z", "1 Jan 2099", "Updated in the future"),
    ],
)  # fmt: skip
def test_failures_are_explained_in_plain_words(rule: dict[str, Any], value: Any, shown: str | None, reason: str) -> None:
    config = DQRuleConfig(name="check", **rule)
    assert explain_failure(config, {rule["column"]: value}) == {"value": shown, "reason": reason}


def test_source_fields_follow_the_column_map() -> None:
    row = {"ImoNo": 9900143, "Fuel": {"HFO": 838.5, "LNG": 1}, "Extra": "x", "_ingested_at": "2026-01-01"}
    fields = list(_source_fields(row, {"imo_number": "ImoNo", "hfo_t": "Fuel.HFO"}))
    # Fuel.LNG is left out because Silver drops the rest of a nested field once part of it is mapped.
    assert [(f["name"], f["shared"]) for f in fields] == [("ImoNo", "imo_number"), ("Fuel.HFO", "hfo_t"), ("Extra", "Extra")]


def test_client_text_cannot_break_out_of_the_page() -> None:
    data = {"voyages": [{"departure_port": "</script><script>alert(1)</script>"}]}
    page = render_dashboard(data)
    assert page.count("</script>") == 1
    embedded = page.split("const D = ", 1)[1].split(";\n", 1)[0]
    assert json.loads(embedded) == data
