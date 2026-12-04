"""Centralized Pyrogram monkey-patches and client hooks (M2)."""

from module.patches.pyrogram_patches import (
    HookClient,
    HookSession,
    apply_pyrogram_patches,
)

__all__ = ["HookClient", "HookSession", "apply_pyrogram_patches"]
