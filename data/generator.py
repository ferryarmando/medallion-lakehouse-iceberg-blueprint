"""Deterministic synthetic CRM lead event generator for lakehouse pipeline testing."""

from __future__ import annotations

import json
import random
from pathlib import Path

CHANNELS = ["MOBILE_APP", "DEALER_PORTAL", "WEB_FORM", "PARTNER_API"]
BRANCHES = ["JKT_01", "BDG_02", "SBY_03", "MDN_04", "MKS_05"]
PRODUCTS = ["AUTO_NEW", "AUTO_USED", "MOTOR_NEW", "FLEET_CORP"]
SEGMENTS = ["RETAIL", "SME", "CORPORATE"]
PROVINCES = ["31", "32", "35", "12", "73"]
LOST_REASONS = [
    "RATE_TOO_HIGH",
    "DOC_INCOMPLETE",
    "CANCELLED_BY_CUSTOMER",
    "COMPETITOR_OFFER",
    "CREDIT_REJECTED",
]


def generate_crm_events(
    execution_date: str,
    count: int = 50,
    seed: int = 42,
) -> list[dict]:
    """Generate synthetic nested CRM lead events including duplicate updates for dedup testing."""
    if count < 2:
        raise ValueError("count must be at least 2 to include duplicate update coverage")

    rng = random.Random(f"{seed}-{execution_date}")
    events: list[dict] = []

    for idx in range(count - 1):
        lead_uuid = f"lead-{execution_date.replace('-', '')}-{idx:05d}"
        is_lost = rng.random() < 0.35
        status = "LOST" if is_lost else rng.choice(["NEW", "QUALIFIED", "CONVERTED"])
        lost_reason = rng.choice(LOST_REASONS) if is_lost else None

        # Add intentional whitespace on every 5th record to exercise Silver normalization.
        channel = CHANNELS[idx % len(CHANNELS)]
        if idx % 5 == 0:
            channel = f"  {channel.lower()}  "

        events.append(
            {
                "lead_uuid": lead_uuid,
                "event_ts": f"{execution_date}T{(idx % 18) + 6:02d}:{(idx * 7) % 60:02d}:00Z",
                "event_type": "LEAD_UPDATED" if idx % 4 == 0 else "LEAD_CREATED",
                "customer": {
                    "segment": rng.choice(SEGMENTS),
                    "province_code": rng.choice(PROVINCES),
                },
                "application": {
                    "channel_code": channel,
                    "branch_code": rng.choice(BRANCHES),
                    "product_code": rng.choice(PRODUCTS),
                    "asset_amount": round(rng.uniform(45_000_000, 450_000_000), 2),
                },
                "outcome": {
                    "lead_status": status,
                    "lost_reason_code": lost_reason,
                },
            }
        )

    # Append a newer event for the first lead_uuid to test latest-event deduplication.
    first = events[0]
    events.append(
        {
            "lead_uuid": first["lead_uuid"],
            "event_ts": f"{execution_date}T23:55:00Z",
            "event_type": "LEAD_STATUS_FINALIZED",
            "customer": dict(first["customer"]),
            "application": dict(first["application"]),
            "outcome": {
                "lead_status": "LOST",
                "lost_reason_code": "CANCELLED_BY_CUSTOMER",
            },
        }
    )
    return events


def write_ndjson(events: list[dict], output_path: str | Path) -> Path:
    """Write events as newline-delimited JSON."""
    target = Path(output_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("w", encoding="utf-8") as handle:
        for row in events:
            handle.write(json.dumps(row) + "\n")
    return target
