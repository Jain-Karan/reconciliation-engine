import json
from datetime import date

import pytest

from recon import engine, synthetic

PERIOD = engine.Period(date(2026, 10, 1), date(2026, 10, 31))


@pytest.fixture(scope="session")
def spark():
    s = engine.spark_session("recon-tests")
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def period_dir(tmp_path_factory):
    root = tmp_path_factory.mktemp("period")
    synthetic.build(root, n_sales=20_000, seed=11)
    return root


@pytest.fixture(scope="session")
def truth(period_dir):
    return json.loads((period_dir / "truth.json").read_text())


@pytest.fixture(scope="session")
def outcome(spark, period_dir):
    """key -> (status, root_cause) for every key that didn't match."""
    ledger, processor, warehouse = engine.load(spark, str(period_dir))
    res = engine.reconcile(ledger, processor, warehouse, PERIOD)
    rows = res.filter("status != 'matched'").select("txn_ref", "kind", "root_cause").collect()
    return {f"{r.txn_ref}|{r.kind}": r.root_cause for r in rows}
