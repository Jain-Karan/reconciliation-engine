"""Records on one side of the period boundary are timing differences, not breaks."""


def test_prior_period_captures_are_timing_not_missing_in_ledger(truth, outcome):
    """Captured in the first hours of 1 Oct UTC = 30 Sep in New York: the ledger books them in
    September, the processor settles them in October."""
    timing = [k for k, v in truth["expected"].items() if v == "timing"]
    misread = [k for k in timing if outcome.get(k) == "missing_in_ledger"]
    assert misread == []


def test_period_end_captures_are_timing(truth, outcome):
    timing = [k for k, v in truth["expected"].items() if v == "timing"]
    assert not [k for k in timing if outcome.get(k) == "missing_in_processor"]
