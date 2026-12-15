import pytest

from data.generator import generate_crm_events


def test_generate_crm_events_is_deterministic_and_includes_duplicate():
    events_a = generate_crm_events("2026-10-15", count=20, seed=42)
    events_b = generate_crm_events("2026-10-15", count=20, seed=42)
    assert events_a == events_b
    assert len(events_a) == 20

    lead_ids = [item["lead_uuid"] for item in events_a]
    assert len(set(lead_ids)) == 19
    assert events_a[-1]["lead_uuid"] == events_a[0]["lead_uuid"]
    assert events_a[-1]["outcome"]["lead_status"] == "LOST"


def test_generate_crm_events_requires_min_count():
    with pytest.raises(ValueError):
        generate_crm_events("2026-10-15", count=1)
