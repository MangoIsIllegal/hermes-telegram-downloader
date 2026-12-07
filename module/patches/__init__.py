"""Centralized Pyrogram monkey-patches and client hooks (M2)."""

from module.patches.pyrogram_patches import (
    DEFAULT_PYROGRAM_CHUNK_SIZE,
    DOWNLOAD_CHUNK_SIZE,
    HookClient,
    HookSession,
    apply_pyrogram_patches,
    get_download_chunk_size,
)

__all__ = [
    "DEFAULT_PYROGRAM_CHUNK_SIZE",
    "DOWNLOAD_CHUNK_SIZE",
    "HookClient",
    "HookSession",
    "apply_pyrogram_patches",
    "get_download_chunk_size",
]
