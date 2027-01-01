import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "app"))

from lab import compare  # noqa: E402


def test_everything_processed_once():
    result = compare(3, stored=[0, 1, 2], processed=[2, 1, 0])
    assert (result["lost_in_kafka"], result["never_processed"],
            result["processed_twice_or_more"]) == (0, 0, 0)


def test_loss_is_found_in_the_right_place():
    result = compare(3, stored=[0, 1], processed=[0])
    assert (result["lost_in_kafka"], result["never_processed"]) == (1, 2)


def test_repeats_are_counted_but_are_not_loss():
    result = compare(2, stored=[0, 1], processed=[0, 0, 0, 1])
    assert result["processed_twice_or_more"] == 1
    assert result["never_processed"] == 0
