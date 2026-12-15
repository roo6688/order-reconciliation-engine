"""Order reconciliation engine.

Reference implementation of idempotent webhook ingestion, an explicit order state
machine, retry-with-backoff + dead-letter handling, and cross-system reconciliation.
"""

__version__ = "1.0.0"
