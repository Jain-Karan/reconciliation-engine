"""Processor rows without a merchant reference (~2% of sales)."""

from datetime import date, datetime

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


def test_a_line_already_matched_by_reference_is_not_a_candidate(spark):
    """Two sales of the same amount minutes apart. B's processor row carries its reference, so
    A's unreferenced row has exactly one candidate and must pair with it."""
    ledger, processor, warehouse = _frames(
        spark,
        [("A", 2137, "2026-10-05 15:03:28"), ("B", 2137, "2026-10-05 15:07:40")],
        [
            ("psp_a", None, 2137, "2026-10-05 15:02:24"),  # card-present: no reference
            ("psp_b", "B", 2137, "2026-10-05 15:04:00"),  # booked 3m40s after capture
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


def test_ambiguous_pairing_never_hides_a_missing_settlement(spark):
    """Found at 2.4M sales, where same-amount sales minutes apart are common. Sale Y was never
    settled; sale X settled without a reference. Nearest-in-time pairs X's processor row with
    Y's ledger line, so Y looks matched (its real break disappears) and X is reported as
    missing_in_processor. With two plausible lines and nothing to tell them apart, neither may
    be auto-paired: both go to a human, with the orphan row."""
    ledger, processor, warehouse = _frames(
        spark,
        [("X", 4200, "2026-10-05 10:05:00"), ("Y", 4200, "2026-10-05 10:01:00")],
        [
            ("psp_x", None, 4200, "2026-10-05 10:00:00"),
            ("psp_ref", "R", 999, "2026-10-05 09:00:00"),
        ],  # referenced row: calibrates the lag
    )
    ledger = ledger.union(
        spark.createDataFrame(
            [("GL-9", "R", "sale", 999, datetime(2026, 10, 5, 9, 6), date(2026, 10, 5))],
            ledger.schema,
        )
    )
    warehouse = ledger.select("txn_ref", "entry_type", "amount_usd_cents", "business_date")
    res = {
        r.txn_ref: (r.status, r.root_cause)
        for r in engine.reconcile(ledger, processor, warehouse, PERIOD).collect()
    }
    assert res["Y"] != ("matched", None), "a never-settled sale was paired away"
    assert res["X"][1] == res["Y"][1] == "unmatched_no_reference"
    assert res["psp:psp_x"][1] == "unmatched_no_reference"
