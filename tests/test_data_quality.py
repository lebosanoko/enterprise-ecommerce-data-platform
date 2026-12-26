from decimal import Decimal

import pytest

from src.data_quality import validate_order_amount


@pytest.mark.parametrize(
    "amount",
    [
        150.50,
        0,
        100,
        Decimal("250.75"),
        Decimal("0"),
    ],
)
def test_valid_order_amount(amount):
    assert validate_order_amount(amount) is True


@pytest.mark.parametrize(
    "amount",
    [
        None,
        -50,
        True,
        False,
        "150.50",
        float("nan"),
        float("inf"),
        Decimal("NaN"),
        Decimal("Infinity"),
    ],
)
def test_invalid_order_amount(amount):
    assert validate_order_amount(amount) is False
