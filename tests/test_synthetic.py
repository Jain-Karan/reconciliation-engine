import collections

import pyarrow.parquet as pq

from recon import synthetic


def test_every_root_cause_is_injected(truth):
    counts = collections.Counter(truth["expected"].values())
    assert set(synthetic.BREAKS) | {"timing"} == set(counts)


def test_money_is_integer_minor_units(period_dir):
    for name, col in (
        ("ledger", "amount_usd_cents"),
        ("processor", "gross_usd_cents"),
        ("warehouse", "amount_usd_cents"),
    ):
        assert str(pq.read_schema(period_dir / f"{name}.parquet").field(col).type) == "int64"


def test_processor_net_is_gross_minus_fee(period_dir):
    t = pq.read_table(period_dir / "processor.parquet").to_pandas()
    assert ((t.gross_usd_cents - t.fee_usd_cents) == t.net_usd_cents).all()


def test_generation_is_deterministic(tmp_path):
    a = synthetic.build(tmp_path / "a", n_sales=2_000, seed=3)
    b = synthetic.build(tmp_path / "b", n_sales=2_000, seed=3)
    assert a == b
