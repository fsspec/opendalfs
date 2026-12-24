from __future__ import annotations

from asyncio import AbstractEventLoop
from collections.abc import Sequence
from typing import TypedDict

from opendal.config import ContextConfig, LayerConfig
from opendal.options import ReadKwargs, WriteKwargs


class OpendalFSOptions(TypedDict, total=False):
    """Adapter, context, layer, and I/O options shared across OpenDAL filesystems."""

    asynchronous: bool
    loop: AbstractEventLoop | None
    batch_size: int | None
    use_listings_cache: bool
    listings_expiry_time: float | None
    max_paths: int | None
    block_size: int | None
    read_options: ReadKwargs | None
    write_options: WriteKwargs | None
    context: ContextConfig | None
    layers: Sequence[LayerConfig] | None
