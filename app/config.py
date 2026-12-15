"""Runtime settings, read from environment variables with safe defaults."""

import os
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Settings:
    """Tunable knobs for the engine. All durations are in seconds."""

    database_path: str = "orders.db"
    max_retries: int = 3
    base_delay_seconds: float = 0.5
    max_delay_seconds: float = 8.0
    stuck_threshold_seconds: int = 900

    @classmethod
    def from_env(cls) -> "Settings":
        """Build settings from ``ORE_*`` environment variables."""
        defaults = cls()
        return cls(
            database_path=os.environ.get("ORE_DATABASE_PATH", defaults.database_path),
            max_retries=int(os.environ.get("ORE_MAX_RETRIES", defaults.max_retries)),
            base_delay_seconds=float(
                os.environ.get("ORE_BASE_DELAY_SECONDS", defaults.base_delay_seconds)
            ),
            max_delay_seconds=float(
                os.environ.get("ORE_MAX_DELAY_SECONDS", defaults.max_delay_seconds)
            ),
            stuck_threshold_seconds=int(
                os.environ.get("ORE_STUCK_THRESHOLD_SECONDS", defaults.stuck_threshold_seconds)
            ),
        )
