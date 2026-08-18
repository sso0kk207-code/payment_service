class PaymentNotFoundError(Exception):
    """Raised when a payment with the given id does not exist."""


class IdempotencyKeyMissingError(Exception):
    """Raised when the required Idempotency-Key header is missing."""
