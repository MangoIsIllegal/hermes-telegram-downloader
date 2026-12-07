"""Data models and reason constants for tgdown deduplication (pure stdlib)."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, Optional

from utils.format import format_byte


class DedupeReason(str, Enum):
    """Canonical dedupe / skip outcome reasons."""

    DUPLICATE_FILE = "duplicate_file"
    DUPLICATE_VERSION = "duplicate_version"
    DUPLICATE_INFLIGHT = "duplicate_inflight"
    UPGRADE_CANDIDATE = "upgrade_candidate"
    FORCE_DOWNLOAD = "force_download"
    # Existing non-dedupe skip reasons
    FILE_EXISTS = "file_exists"
    FORMAT_EXCLUDED = "format_excluded"
    NO_MEDIA = "no_media"


SKIP_REASONS = frozenset(
    {
        DedupeReason.DUPLICATE_FILE.value,
        DedupeReason.DUPLICATE_VERSION.value,
        DedupeReason.DUPLICATE_INFLIGHT.value,
        DedupeReason.FILE_EXISTS.value,
        DedupeReason.FORMAT_EXCLUDED.value,
        DedupeReason.NO_MEDIA.value,
    }
)

FORCE_DOWNLOADABLE_REASONS = frozenset(
    {
        DedupeReason.DUPLICATE_FILE.value,
        DedupeReason.DUPLICATE_VERSION.value,
        DedupeReason.FILE_EXISTS.value,
    }
)

REASON_LABELS_ZH: Dict[str, str] = {
    DedupeReason.DUPLICATE_FILE.value: "重复文件",
    DedupeReason.DUPLICATE_VERSION.value: "已有更高清版本",
    DedupeReason.DUPLICATE_INFLIGHT.value: "重复文件正在下载",
    DedupeReason.UPGRADE_CANDIDATE.value: "高清升级候选",
    DedupeReason.FORCE_DOWNLOAD.value: "强制下载",
    DedupeReason.FILE_EXISTS.value: "文件已存在",
    DedupeReason.FORMAT_EXCLUDED.value: "格式不在下载范围",
    DedupeReason.NO_MEDIA.value: "消息无媒体",
}


def reason_label(reason: str) -> str:
    r = str(reason or "").strip()
    return REASON_LABELS_ZH.get(r, r or "已跳过")


def format_resolution(width: int = 0, height: int = 0, resolution_tag: str = "") -> str:
    w = int(width or 0)
    h = int(height or 0)
    if w > 0 and h > 0:
        short_side = min(w, h)
        if short_side >= 2100:
            tag = "2160p"
        elif short_side >= 1400:
            tag = "1440p"
        elif short_side >= 1000:
            tag = "1080p"
        elif short_side >= 700:
            tag = "720p"
        elif short_side >= 460:
            tag = "480p"
        elif short_side >= 340:
            tag = "360p"
        else:
            tag = f"{short_side}p"
        return f"{w}x{h} ({tag})"
    if resolution_tag:
        return str(resolution_tag)
    return ""


@dataclass
class MediaCandidate:
    """Extracted metadata for an incoming Telegram media message (zero hashing / zero ffprobe)."""

    chat_id: int = 0
    message_id: Optional[int] = None
    chat_title: str = ""
    media_type: str = ""
    file_unique_id: str = ""
    raw_file_name: str = ""
    derived_title: str = ""
    normalized_title: str = ""
    code_key: str = ""
    episode_key: str = ""
    resolution_tag: str = ""
    version_tag: str = ""
    file_size: int = 0
    duration_sec: int = 0
    width: int = 0
    height: int = 0
    rel_path: str = ""
    partial_hash_key: str = ""  # Phase 1: tgdown NEVER computes hashes; kept empty for Cron
    task_id: Optional[int] = None
    display_id: str = ""
    source_link: str = ""

    def to_summary_dict(self) -> Dict[str, Any]:
        return {
            "chat_id": self.chat_id,
            "chat_title": self.chat_title or str(self.chat_id or ""),
            "message_id": self.message_id,
            "media_type": self.media_type,
            "file_unique_id": self.file_unique_id,
            "file_name": self.raw_file_name,
            "derived_title": self.derived_title,
            "code_key": self.code_key,
            "episode_key": self.episode_key,
            "resolution_tag": self.resolution_tag,
            "version_tag": self.version_tag,
            "file_size": int(self.file_size or 0),
            "file_size_label": format_byte(self.file_size) if self.file_size and self.file_size > 0 else "",
            "duration_sec": int(self.duration_sec or 0),
            "width": int(self.width or 0),
            "height": int(self.height or 0),
            "resolution": format_resolution(self.width, self.height, self.resolution_tag),
            "rel_path": self.rel_path,
            "task_id": self.task_id,
            "display_id": self.display_id,
        }


@dataclass
class MediaIndexRecord:
    """Persisted row in tgdown_media_index (PG) or JSON fallback."""

    id: Optional[int] = None
    file_unique_id: str = ""
    chat_id: int = 0
    message_id: Optional[int] = None
    chat_title: str = ""
    media_type: str = ""
    raw_file_name: str = ""
    derived_title: str = ""
    normalized_title: str = ""
    code_key: str = ""
    episode_key: str = ""
    resolution_tag: str = ""
    version_tag: str = ""
    file_size: int = 0
    duration_sec: int = 0
    width: int = 0
    height: int = 0
    status: str = "active"
    rel_path: str = ""
    partial_hash_key: str = ""
    superseded_by_id: Optional[int] = None
    task_id: Optional[int] = None
    display_id: str = ""
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    def to_summary_dict(self) -> Dict[str, Any]:
        return {
            "media_id": self.id,
            "task_id": self.task_id,
            "display_id": self.display_id,
            "chat_id": self.chat_id,
            "chat_title": self.chat_title or str(self.chat_id or ""),
            "message_id": self.message_id,
            "media_type": self.media_type,
            "file_unique_id": self.file_unique_id,
            "file_name": self.raw_file_name,
            "derived_title": self.derived_title,
            "code_key": self.code_key,
            "episode_key": self.episode_key,
            "resolution_tag": self.resolution_tag,
            "version_tag": self.version_tag,
            "file_size": int(self.file_size or 0),
            "file_size_label": format_byte(self.file_size) if self.file_size and self.file_size > 0 else "",
            "duration_sec": int(self.duration_sec or 0),
            "width": int(self.width or 0),
            "height": int(self.height or 0),
            "resolution": format_resolution(self.width, self.height, self.resolution_tag),
            "rel_path": self.rel_path,
            "status": self.status,
            "created_at": float(self.created_at or 0.0),
        }

    def to_storage_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "file_unique_id": self.file_unique_id,
            "chat_id": int(self.chat_id or 0),
            "message_id": self.message_id,
            "chat_title": self.chat_title,
            "media_type": self.media_type,
            "raw_file_name": self.raw_file_name,
            "derived_title": self.derived_title,
            "normalized_title": self.normalized_title,
            "code_key": self.code_key,
            "episode_key": self.episode_key,
            "resolution_tag": self.resolution_tag,
            "version_tag": self.version_tag,
            "file_size": int(self.file_size or 0),
            "duration_sec": int(self.duration_sec or 0),
            "width": int(self.width or 0),
            "height": int(self.height or 0),
            "status": self.status or "active",
            "rel_path": self.rel_path,
            "partial_hash_key": self.partial_hash_key,
            "superseded_by_id": self.superseded_by_id,
            "task_id": self.task_id,
            "display_id": self.display_id,
            "created_at": float(self.created_at or time.time()),
            "updated_at": float(self.updated_at or time.time()),
        }

    @classmethod
    def from_storage_dict(cls, data: Dict[str, Any]) -> "MediaIndexRecord":
        return cls(
            id=data.get("id"),
            file_unique_id=str(data.get("file_unique_id") or ""),
            chat_id=int(data.get("chat_id") or 0),
            message_id=data.get("message_id"),
            chat_title=str(data.get("chat_title") or ""),
            media_type=str(data.get("media_type") or ""),
            raw_file_name=str(data.get("raw_file_name") or ""),
            derived_title=str(data.get("derived_title") or ""),
            normalized_title=str(data.get("normalized_title") or ""),
            code_key=str(data.get("code_key") or ""),
            episode_key=str(data.get("episode_key") or ""),
            resolution_tag=str(data.get("resolution_tag") or ""),
            version_tag=str(data.get("version_tag") or ""),
            file_size=int(data.get("file_size") or 0),
            duration_sec=int(data.get("duration_sec") or 0),
            width=int(data.get("width") or 0),
            height=int(data.get("height") or 0),
            status=str(data.get("status") or "active"),
            rel_path=str(data.get("rel_path") or ""),
            partial_hash_key=str(data.get("partial_hash_key") or ""),
            superseded_by_id=data.get("superseded_by_id"),
            task_id=data.get("task_id"),
            display_id=str(data.get("display_id") or ""),
            created_at=float(data.get("created_at") or 0.0),
            updated_at=float(data.get("updated_at") or 0.0),
        )


@dataclass
class UpgradeCandidateRecord:
    """Recorded upgrade candidate when higher-quality version arrives (old file NEVER deleted by tgdown)."""

    id: Optional[int] = None
    existing_media_id: Optional[int] = None
    new_media_id: Optional[int] = None
    existing_rel_path: str = ""
    new_rel_path: str = ""
    existing_file_unique_id: str = ""
    new_file_unique_id: str = ""
    existing_chat_id: int = 0
    existing_message_id: Optional[int] = None
    new_chat_id: int = 0
    new_message_id: Optional[int] = None
    existing_width: int = 0
    existing_height: int = 0
    existing_file_size: int = 0
    existing_duration_sec: int = 0
    new_width: int = 0
    new_height: int = 0
    new_file_size: int = 0
    new_duration_sec: int = 0
    match_reason: str = ""
    status: str = "pending"
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    def to_storage_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "existing_media_id": self.existing_media_id,
            "new_media_id": self.new_media_id,
            "existing_rel_path": self.existing_rel_path,
            "new_rel_path": self.new_rel_path,
            "existing_file_unique_id": self.existing_file_unique_id,
            "new_file_unique_id": self.new_file_unique_id,
            "existing_chat_id": int(self.existing_chat_id or 0),
            "existing_message_id": self.existing_message_id,
            "new_chat_id": int(self.new_chat_id or 0),
            "new_message_id": self.new_message_id,
            "existing_width": int(self.existing_width or 0),
            "existing_height": int(self.existing_height or 0),
            "existing_file_size": int(self.existing_file_size or 0),
            "existing_duration_sec": int(self.existing_duration_sec or 0),
            "new_width": int(self.new_width or 0),
            "new_height": int(self.new_height or 0),
            "new_file_size": int(self.new_file_size or 0),
            "new_duration_sec": int(self.new_duration_sec or 0),
            "match_reason": self.match_reason,
            "status": self.status or "pending",
            "created_at": float(self.created_at or time.time()),
            "updated_at": float(self.updated_at or time.time()),
        }


@dataclass
class DedupeResult:
    """Decision returned by DedupeService.precheck()."""

    action: str = "allow"  # "allow" | "skip"
    reason: str = ""  # DedupeReason value or ""
    shadow_hit: bool = False
    shadow_reason: str = ""
    match_detail: str = ""
    force_downloadable: bool = False
    candidate: Optional[MediaCandidate] = None
    matched_record: Optional[MediaIndexRecord] = None
    matched_inflight: Optional[Dict[str, Any]] = None
    upgrade_of: Optional[MediaIndexRecord] = None
    fail_open: bool = False
    checked_at: float = field(default_factory=time.time)

    @property
    def should_skip(self) -> bool:
        return self.action == "skip"

    def to_meta_dict(self) -> Dict[str, Any]:
        """Structured metadata dictionary persisted on tasks & returned by Web API."""
        matched: Optional[Dict[str, Any]] = None
        if self.matched_record is not None:
            matched = self.matched_record.to_summary_dict()
        elif self.matched_inflight is not None:
            matched = dict(self.matched_inflight)
        elif self.upgrade_of is not None:
            matched = self.upgrade_of.to_summary_dict()

        current = self.candidate.to_summary_dict() if self.candidate is not None else {}
        eff_reason = self.reason or self.shadow_reason or ""
        return {
            "action": self.action,
            "reason": eff_reason,
            "reason_label": reason_label(eff_reason) if eff_reason else "",
            "shadow_hit": bool(self.shadow_hit),
            "shadow_reason": self.shadow_reason,
            "match_detail": self.match_detail,
            "force_downloadable": bool(self.force_downloadable),
            "fail_open": bool(self.fail_open),
            "checked_at": float(self.checked_at or time.time()),
            "current": current,
            "matched": matched,
        }
