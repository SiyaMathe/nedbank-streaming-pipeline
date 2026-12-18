"""
Pure-Python reference implementation of the Silver fraud rules.

This is NOT the streaming pipeline (that lives in ``src.streaming``). It exists
because row-at-a-time Python is the fastest way to unit-test the business rules,
and it is the oracle for the Spark implementation: ``tests/test_spark_transforms.py``
runs the same records through both and asserts identical fraud scores.
"""

from datetime import datetime, timezone
from typing import Any, Callable, Optional

from src.fraud_rules import (
    FRAUD_SCORE_WEIGHTS,
    HIGH_AMOUNT_ZAR_THRESHOLD,
    HIGH_RISK_CATEGORIES,
    HIGH_RISK_THRESHOLD,
    LARGE_ATM_THRESHOLD,
    REVIEW_THRESHOLD,
)


Record = dict[str, Any]


def _amt(r: Record) -> float:
    try:
        return float(r.get("amount", 0) or 0)
    except (ValueError, TypeError):
        return 0.0


FRAUD_RULES: dict[str, Callable[[Record], bool]] = {
    "high_amount_zar": lambda r: r.get("currency") == "ZAR" and _amt(r) > HIGH_AMOUNT_ZAR_THRESHOLD,
    "high_risk_category": lambda r: r.get("merchant_category") in HIGH_RISK_CATEGORIES,
    "foreign_currency": lambda r: r.get("currency") not in {"ZAR", None},
    "large_atm_withdrawal": lambda r: r.get("merchant_category") == "ATM Withdrawal"
    and _amt(r) > LARGE_ATM_THRESHOLD,
    "no_device_id": lambda r: r.get("device_id") is None and r.get("channel") == "Online",
}


def compute_fraud_features(record: Record) -> Record:
    """Rule flags plus the weighted composite score."""
    flags = {rule: fn(record) for rule, fn in FRAUD_RULES.items()}
    fraud_score = round(
        sum(FRAUD_SCORE_WEIGHTS[rule] for rule, triggered in flags.items() if triggered), 4
    )
    return {
        **flags,
        "fraud_score": fraud_score,
        "is_high_risk": fraud_score >= HIGH_RISK_THRESHOLD,
        "requires_review": REVIEW_THRESHOLD <= fraud_score < HIGH_RISK_THRESHOLD,
    }


def transform_record(raw: Record, pipeline_run_id: str = "local") -> Optional[Record]:
    """
    Validate and enrich one raw event. Returns None when the record would be
    dead-lettered by the streaming pipeline.
    """
    required = {"transaction_id", "account_id", "amount", "merchant_category", "event_time"}
    if required - set(raw.keys()):
        return None

    try:
        amount = float(raw["amount"])
    except (ValueError, TypeError):
        return None
    if amount <= 0:
        return None

    return {
        "transaction_id": raw["transaction_id"],
        "account_id": raw["account_id"],
        "merchant_name": (raw.get("merchant_name") or "Unknown").strip(),
        "merchant_category": raw["merchant_category"],
        "amount_zar": round(amount, 2),
        "currency": raw.get("currency", "ZAR"),
        "originating_bank": raw.get("originating_bank", "Unknown"),
        "province": raw.get("province", "Unknown"),
        "channel": raw.get("channel", "Unknown"),
        "device_id": raw.get("device_id"),
        **compute_fraud_features(raw),
        "event_time": raw.get("event_time"),
        "processing_time": datetime.now(timezone.utc).isoformat(),
        "event_date": raw.get("event_time", "")[:10],
        "_pipeline_run_id": pipeline_run_id,
        "_silver_version": "1.0",
    }
