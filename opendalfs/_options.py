from __future__ import annotations

from asyncio import AbstractEventLoop
from typing import TypedDict


class OpendalFSOptions(TypedDict, total=False):
    """Adapter options shared across OpenDAL filesystem implementations."""

    asynchronous: bool
    loop: AbstractEventLoop | None
    batch_size: int | None
    use_listings_cache: bool
    listings_expiry_time: float | None
    max_paths: int | None
    retries: int
    write_concurrent: int
    write_chunk: int | None
