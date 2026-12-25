"""Shared A2A principal identity constants."""

from __future__ import annotations

SERVICE_PRINCIPAL = "service"
RESERVED_PRINCIPALS = frozenset({SERVICE_PRINCIPAL})

__all__ = ["RESERVED_PRINCIPALS", "SERVICE_PRINCIPAL"]
