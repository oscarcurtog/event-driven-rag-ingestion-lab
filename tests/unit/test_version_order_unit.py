import pytest

from ingestion_lab.version_order import normalize_sequencer


def test_sequencer_comparison_pads_shorter_hex_value():
    assert normalize_sequencer("F") < normalize_sequencer("10")
    assert normalize_sequencer("000A") < normalize_sequencer("B")


@pytest.mark.parametrize("value", ["", "xyz", "g1", "f" * 129])
def test_invalid_sequencer_is_rejected(value):
    with pytest.raises(ValueError):
        normalize_sequencer(value)
