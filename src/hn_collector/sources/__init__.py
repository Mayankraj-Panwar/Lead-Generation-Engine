"""Source adapter contract, registry, and built-in adapters."""

from hn_collector.sources.base import (
    AdapterConfigError,
    CollectionMethod,
    DisabledSourceError,
    DiscoveryError,
    IngestedItem,
    InvalidSourceResponseError,
    NormalizationError,
    RetrievalError,
    SourceAdapter,
    SourceError,
    SourceMetadata,
    UnknownSourceError,
)
from hn_collector.sources.hn_adapter import DEFAULT_HN_METADATA, DEFAULT_HN_SOURCE_ID, HackerNewsAskAdapter
from hn_collector.sources.registry import SourceRegistry

__all__ = [
    "AdapterConfigError",
    "CollectionMethod",
    "DEFAULT_HN_METADATA",
    "DEFAULT_HN_SOURCE_ID",
    "DisabledSourceError",
    "DiscoveryError",
    "HackerNewsAskAdapter",
    "IngestedItem",
    "InvalidSourceResponseError",
    "NormalizationError",
    "RetrievalError",
    "SourceAdapter",
    "SourceError",
    "SourceMetadata",
    "SourceRegistry",
    "UnknownSourceError",
]
