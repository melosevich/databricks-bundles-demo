"""JobConfig — central configuration dataclass for all pipeline tasks."""

from __future__ import annotations

import os
from dataclasses import dataclass, field


@dataclass
class JobConfig:
    """Holds all runtime parameters for ingestion and validation tasks.

    Populated either from CLI args (via argparse in main.py) or from environment
    variables for local development (via `from_env()`).
    """

    source_path: str
    catalog: str
    schema: str
    checkpoint_base: str

    # Optional overrides; derived properties are used when not supplied.
    _bronze_table: str = field(default="", repr=False)
    _silver_table: str = field(default="", repr=False)
    _gold_daily_table: str = field(default="", repr=False)
    _gold_user_table: str = field(default="", repr=False)

    # ------------------------------------------------------------------
    # Derived table name properties
    # ------------------------------------------------------------------

    @property
    def bronze_table(self) -> str:
        return self._bronze_table or f"{self.catalog}.{self.schema}.bronze_users"

    @property
    def silver_table(self) -> str:
        return self._silver_table or f"{self.catalog}.{self.schema}.silver_users"

    @property
    def gold_daily_table(self) -> str:
        return self._gold_daily_table or f"{self.catalog}.{self.schema}.gold_daily_registrations"

    @property
    def gold_user_table(self) -> str:
        return self._gold_user_table or f"{self.catalog}.{self.schema}.gold_subscription_metrics"

    @property
    def checkpoint_location(self) -> str:
        """Fully qualified checkpoint path for the bronze Autoloader stream."""
        return f"{self.checkpoint_base.rstrip('/')}/bronze_events/"

    @property
    def schema_location(self) -> str:
        """Schema inference location for cloudFiles."""
        return f"{self.checkpoint_base.rstrip('/')}/schemas/events/"

    # ------------------------------------------------------------------
    # Factory helpers
    # ------------------------------------------------------------------

    @classmethod
    def from_env(cls) -> "JobConfig":
        """Construct config from environment variables for local dev/testing."""
        return cls(
            source_path=os.environ.get("SOURCE_PATH", "/tmp/raw/events/"),
            catalog=os.environ.get("CATALOG", "dev_catalog"),
            schema=os.environ.get("SCHEMA", "dev_schema"),
            checkpoint_base=os.environ.get("CHECKPOINT_BASE", "/tmp/checkpoints/"),
        )
