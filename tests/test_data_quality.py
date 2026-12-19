
from src.data_quality import validate_order_amount


def test_valid_order_amount():
    assert validate_order_amount(150.50) is True


def test_zero_order_amount():
    assert validate_order_amount(0) is True


def test_negative_order_amount():
    assert validate_order_amount(-50) is False


def test_missing_order_amount():
    assert validate_order_amount(None) is False

