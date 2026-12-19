def validate_order_amount(amount):
    """
    Validate an e-commerce order amount.
    """
    if amount is None:
        return False

    if amount < 0:
        return False

    return True
