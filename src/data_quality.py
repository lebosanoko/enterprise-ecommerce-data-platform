import math
from decimal import Decimal


def validate_order_amount(amount: int | float | Decimal | None) -> bool:
    """
    Validate an e-commerce order amount.

    A valid amount must be numeric, finite and greater than or equal to zero.
    """
    if amount is None or isinstance(amount, bool):
        return False

    if not isinstance(amount, (int, float, Decimal)):
        return False

    if isinstance(amount, float) and not math.isfinite(amount):
        return False

    if isinstance(amount, Decimal) and not amount.is_finite():
        return False

    return amount >= 0
