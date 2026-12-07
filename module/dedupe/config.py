"""Dedupe configuration model (pure stdlib)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Optional, Union


@dataclass
class DedupeConfig:
    """Configuration for tgdown Phase 1 deduplication."""

    enabled: bool = True
    shadow_mode: bool = True
    precheck_timeout_ms: int = 100
    min_size_mb: float = 10.0
    protected_forward_exempt: bool = True
    json_fallback_path: str = "./log/dedupe_index.json"

    @classmethod
    def from_dict(cls, data: Optional[Union["DedupeConfig", Dict[str, Any]]]) -> "DedupeConfig":
        if isinstance(data, cls):
            return data
        if not isinstance(data, dict):
            return cls()

        def _bool(key: str, default: bool) -> bool:
            val = data.get(key, default)
            if isinstance(val, bool):
                return val
            if isinstance(val, str):
                s = val.strip().lower()
                if s in ("true", "1", "yes", "on"):
                    return True
                if s in ("false", "0", "no", "off"):
                    return False
            return bool(val) if val is not None else default

        def _int(key: str, default: int, minimum: int = 1) -> int:
            raw = data.get(key, default)
            try:
                return max(minimum, int(raw))
            except (TypeError, ValueError):
                return default

        def _float(key: str, default: float, minimum: float = 0.0) -> float:
            raw = data.get(key, default)
            try:
                return max(minimum, float(raw))
            except (TypeError, ValueError):
                return default

        raw_path = data.get("json_fallback_path", "./log/dedupe_index.json")
        json_path = str(raw_path).strip() if raw_path is not None and str(raw_path).strip() else "./log/dedupe_index.json"

        return cls(
            enabled=_bool("enabled", True),
            shadow_mode=_bool("shadow_mode", True),
            precheck_timeout_ms=_int("precheck_timeout_ms", 100, minimum=10),
            min_size_mb=_float("min_size_mb", 10.0, minimum=0.0),
            protected_forward_exempt=_bool("protected_forward_exempt", True),
            json_fallback_path=json_path,
        )

    @property
    def min_size_bytes(self) -> int:
        return int(max(0.0, float(self.min_size_mb)) * 1024 * 1024)
