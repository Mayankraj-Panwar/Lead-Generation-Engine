"""Code-defined registry for lead-discovery source adapters."""

from __future__ import annotations

from hn_collector.sources.base import (
    AdapterConfigError,
    DisabledSourceError,
    SourceAdapter,
    SourceMetadata,
    UnknownSourceError,
)


class SourceRegistry:
    """In-memory registry mapping unique source IDs to SourceAdapter instances."""

    def __init__(self) -> None:
        self._adapters: dict[str, SourceAdapter] = {}

    def register(self, adapter: SourceAdapter) -> None:
        """Register a SourceAdapter, rejecting invalid or duplicate source IDs."""
        if not isinstance(adapter, SourceAdapter):
            raise AdapterConfigError(
                f"Adapter {adapter!r} does not implement the SourceAdapter protocol"
            )
        source_id = adapter.metadata.source_id.strip()
        if not source_id:
            raise AdapterConfigError("Adapter metadata.source_id must be non-empty")
        if source_id in self._adapters:
            raise AdapterConfigError(f"Source {source_id!r} is already registered")
        self._adapters[source_id] = adapter

    def get(self, source_id: str, *, require_enabled: bool = True) -> SourceAdapter:
        """Resolve a registered adapter by source_id."""
        adapter = self._adapters.get(source_id)
        if adapter is None:
            raise UnknownSourceError(f"Unknown source: {source_id!r}")
        if require_enabled and not adapter.metadata.enabled:
            raise DisabledSourceError(f"Source {source_id!r} is disabled")
        return adapter

    def is_enabled(self, source_id: str) -> bool:
        """Return True if source_id is registered and enabled."""
        adapter = self._adapters.get(source_id)
        if adapter is None:
            raise UnknownSourceError(f"Unknown source: {source_id!r}")
        return adapter.metadata.enabled

    def list_sources(self, *, enabled_only: bool = False) -> list[SourceMetadata]:
        """Return metadata for registered sources."""
        items = [adapter.metadata for adapter in self._adapters.values()]
        if enabled_only:
            items = [m for m in items if m.enabled]
        return items
