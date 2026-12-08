"""Relay: at-least-once webhook delivery.

The delivery contract is at-least-once. Enqueue is exactly-once per
idempotency key. Retries are bounded, after which the delivery is parked in a
dead-letter queue for replay.
"""

__version__ = "0.1.0"
