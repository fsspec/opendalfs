from __future__ import annotations

from asyncio import AbstractEventLoop
from collections.abc import Sequence
from typing import TypedDict

from opendal.config import ContextConfig, LayerConfig


class OpendalFSOptions(TypedDict, total=False):
    """Adapter, context, and layer options shared across OpenDAL filesystems."""

    asynchronous: bool
    loop: AbstractEventLoop | None
    batch_size: int | None
    use_listings_cache: bool
    listings_expiry_time: float | None
    max_paths: int | None
    write_concurrent: int
    write_chunk: int | None
    context: ContextConfig | None
    layers: Sequence[LayerConfig] | None
