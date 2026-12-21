from collections import deque

from src.transformations.transaction_transformer import (
    transform_transaction,
)
from src.validation.transaction_validator import validate_transaction


class TransactionProcessor:
    """Validate, deduplicate, and transform streaming transactions."""

    def __init__(self, max_cache_size: int = 10000):
        if max_cache_size <= 0:
            raise ValueError("max_cache_size must be positive")

        self.max_cache_size = max_cache_size
        self.seen_event_ids = set()
        self.event_id_queue = deque()

        self.processed_count = 0
        self.duplicate_count = 0
        self.rejected_count = 0

    def process(self, event: dict) -> dict | None:
        """Process one transaction. Return None for duplicates."""

        try:
            validate_transaction(event)
        except (TypeError, ValueError):
            self.rejected_count += 1
            raise

        event_id = event["event_id"]

        if event_id in self.seen_event_ids:
            self.duplicate_count += 1
            return None

        transformed = transform_transaction(event)

        self.seen_event_ids.add(event_id)
        self.event_id_queue.append(event_id)

        if len(self.event_id_queue) > self.max_cache_size:
            oldest_event_id = self.event_id_queue.popleft()
            self.seen_event_ids.remove(oldest_event_id)

        self.processed_count += 1

        return transformed
