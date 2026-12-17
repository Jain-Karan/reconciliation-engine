"""Injected breaks are found and attributed to the right root cause."""

import pytest

from recon import engine

CORE = [
    "missing_in_ledger",
    "missing_in_processor",
    "missing_in_warehouse",
    "ledger_duplicate",
    "warehouse_duplicate",
    "fee_booked_net",
    "fx_rate_date",
    "unbooked_refund",
]


@pytest.mark.parametrize("cause", CORE)
def test_injected_break_is_classified(cause, truth, outcome):
    keys = [k for k, v in truth["expected"].items() if v == cause]
    assert keys
    wrong = {k: outcome.get(k, "matched") for k in keys if outcome.get(k) != cause}
    assert wrong == {}


def test_every_root_cause_has_an_action():
    assert all(action for _, action in engine.ROOT_CAUSES.values())


def test_summary_counts(spark, period_dir):
    from tests.conftest import PERIOD

    res = engine.reconcile(*engine.load(spark, str(period_dir)), PERIOD)
    s = engine.summary(res)
    assert s["total_breaks"] == sum(s["breaks"].values()) > 0
    assert s["matched"] > 10 * s["total_breaks"]
