"""Processor rows without a merchant reference (~2% of sales)."""

from recon import engine
from tests.conftest import PERIOD


def test_no_processor_row_is_dropped(spark, period_dir):
    ledger, processor, warehouse = engine.load(spark, str(period_dir))
    res = engine.reconcile(ledger, processor, warehouse, PERIOD)
    assert res.agg({"p_lines": "sum"}).first()[0] == processor.count()


def test_matched_sales_are_not_reported_as_breaks(truth, outcome):
    """Two sales of the same amount a few minutes apart must not make the heuristic give up on
    both: that reports a missing_in_processor break for a sale that settled fine."""
    false_breaks = {k: v for k, v in outcome.items() if k not in truth["expected"]}
    assert false_breaks == {}


def _frames(spark, ledger_rows, processor_rows):
    from datetime import date, datetime

    ledger = spark.createDataFrame(
        [
            (f"GL-{i}", ref, "sale", amt, datetime.fromisoformat(t), date(2026, 10, 5))
            for i, (ref, amt, t) in enumerate(ledger_rows)
        ],
        "entry_id string, txn_ref string, entry_type string, amount_usd_cents long,"
        " booked_at timestamp, business_date date",
    )
    processor = spark.createDataFrame(
        [
            (
                psp,
                ref,
                "sale",
                "USD",
                amt,
                1.0,
                amt,
                0,
                amt,
                datetime.fromisoformat(t),
                datetime(2026, 10, 6, 2),
            )
            for psp, ref, amt, t in processor_rows
        ],
        "psp_txn_id string, merchant_ref string, type string, currency string,"
        " orig_amount_minor long, fx_rate double, gross_usd_cents long, fee_usd_cents long,"
        " net_usd_cents long, captured_at timestamp, settled_at timestamp",
    )
    warehouse = ledger.select("txn_ref", "entry_type", "amount_usd_cents", "business_date")
    return ledger, processor, warehouse


def test_same_amount_sales_minutes_apart_resolve_to_the_closest_line(spark):
    ledger, processor, warehouse = _frames(
        spark,
        [("A", 2137, "2026-10-05 15:03:28"), ("B", 2137, "2026-10-05 15:07:40")],
        [
            ("psp_a", None, 2137, "2026-10-05 15:02:24"),  # card-present: no reference
            ("psp_b", "B", 2137, "2026-10-05 15:07:09"),
        ],
    )
    res = engine.reconcile(ledger, processor, warehouse, PERIOD)
    assert {r.txn_ref: r.status for r in res.collect()} == {"A": "matched", "B": "matched"}


def test_unresolvable_processor_row_is_reported_not_dropped(spark):
    ledger, processor, warehouse = _frames(
        spark,
        [("A", 500, "2026-10-05 15:03:00"), ("B", 500, "2026-10-05 15:04:00")],
        [("psp_x", None, 500, "2026-10-05 15:02:00"), ("psp_y", None, 500, "2026-10-05 15:02:30")],
    )
    res = engine.reconcile(ledger, processor, warehouse, PERIOD)
    # identical amounts 30 s apart: one pairing is clear (mutual nearest), the other is not, and
    # the leftover processor row must surface for a human rather than vanish
    causes = [r.root_cause for r in res.collect()]
    assert res.agg({"p_lines": "sum"}).first()[0] == 2
    assert "unmatched_no_reference" in causes
