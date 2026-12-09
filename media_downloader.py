"""Downloads media from telegram."""
import asyncio
from enum import Enum
import logging
import os
import shutil
import sys
import time
from typing import List, Optional, Tuple, Union

import pyrogram
from loguru import logger
from pyrogram.types import Audio, Document, Photo, Video, VideoNote, Voice
from rich.logging import RichHandler

from module.app import Application, ChatDownloadConfig, DownloadStatus, TaskNode
from module.bot import start_download_bot, stop_download_bot
from module.dedupe import (
    extract_media_candidate,
    get_dedupe_service,
    init_dedupe,
    resolve_candidate_display_name,
    shutdown_dedupe,
)
from module.download_stat import (
    DownloadState,
    add_failed_download as _add_failed_download,
    clear_cancelled_task,
    get_download_state,
    has_active_download,
    is_task_cancelled,
    load_downloads,
    record_completed_download,
    reset_task_speed_baseline,
    save_downloads,
    set_chat_title,
    snapshot_download_result,
    touch_task_heartbeat,
    update_download_status,
)
from module.task_store import update_task_progress, update_download_state
from module.throttle import global_throttle_state
from module.get_chat_history_v2 import get_chat_history_v2
from module.language import _t
from module.naming import derive_display_name, is_bad_name, resolve_chat_config
from module.patches.pyrogram_patches import (
    HookClient,
    apply_pyrogram_patches,
    get_download_chunk_size,
)
from module.pyrogram_extension import (
    _unified_flood_wait,
    fetch_message,
    get_extension,
    get_flood_wait_snapshot,
    is_flood_wait_active,
    record_download_status,
    record_timeout_error,
    reset_timeout_errors,
    set_flood_wait,
    set_max_concurrent_transmissions,
    set_meta_data,
    set_network_backoff,
    update_cloud_upload_stat,
    upload_telegram_chat,
)
from module.runtime import runtime
from module.storage import StorageStartupError, get_storage, init_storage, shutdown_storage
from module.web import init_web
from utils.format import truncate_filename, validate_title
from utils.log import LogFilter
from utils.meta import print_meta
from utils.meta_data import MetaData

logging.basicConfig(
    level=logging.INFO,
    format="%(message)s",
    datefmt="[%X]",
    handlers=[RichHandler()],
)

CONFIG_NAME = "config.yaml"
DATA_FILE_NAME = "data.yaml"
APPLICATION_NAME = "media_downloader"
app = Application(CONFIG_NAME, DATA_FILE_NAME, APPLICATION_NAME)

queue: asyncio.Queue = None  # Created in main() after event loop starts
RETRY_TIME_OUT = 3

# ── Client connection error tracking & auto-reconnect ──
# Shared counters (_client_conn_errors, throttle_state, active_downloads, main_client)
# live in module.runtime.runtime (M1) to prevent __main__ dual-module divergence.
_CLIENT_RECONNECT_THRESHOLD = 10
_client_last_reconnect = {"time": 0.0}
_CLIENT_RECONNECT_COOLDOWN = 300  # 5 min between reconnect attempts
_MAX_WATCHDOG_RETRIES = 2  # watchdog cancel 后最多重试次数
_watchdog_retry_count = {}  # task_id → 已重试次数

# Single-Flight reconnect task & pending stop task guard (M-07)
_reconnect_inflight_task: Optional[asyncio.Task] = None
_pending_stop_task: Optional[asyncio.Task] = None

# --- 9-24 S1+ 静默限速超时重启器（用户方案）---
_THROTTLE_RESTART_AFTER = 24 * 3600  # 24h 无任何下载进度
_THROTTLE_RESTART_MAX = 3            # 连续 N 次重连无效后只告警不再自动重连

# --- 动态 worker 池（9-21 + M9 修复扩容竞态）：WebUI 改 max_download_task 不重启即时生效 ---
import threading as _threading
_worker_pool_lock = _threading.Lock()
_live_workers = 0          # 当前存活的 worker 数（启动 +1，退出 -1）
_spawning_workers = 0      # 已调度但尚未进入 worker() 入口的在途 worker 数（防连续扩容多拉起）
_target_workers = 2        # 目标并发 worker 数（锁内读写）
_worker_exit_signal = False  # 缩容信号：多余 worker 在取到任务前自检退出（锁内读写）


async def _spawn_one_worker(client):
    """在主 event loop 内创建一个 worker task（供 run_coro_threadsafe 调度）。"""
    asyncio.get_running_loop().create_task(worker(client))


def _worker_pool_set_target(n: int):
    """设置目标 worker 数并同步伸缩 worker 池（可能从 Flask 线程调用）。"""
    global _worker_exit_signal, _live_workers, _spawning_workers, _target_workers
    n = max(1, int(n))
    to_spawn = 0
    to_wake = 0
    with _worker_pool_lock:
        _target_workers = n
        cur_live = _live_workers
        effective = _live_workers + _spawning_workers
        if n > effective:
            _worker_exit_signal = False
            to_spawn = n - effective
            _spawning_workers += to_spawn
        elif n < effective:
            _worker_exit_signal = True
            to_wake = effective

    if to_spawn > 0:
        # 扩容：按锁内预占的 to_spawn 数量补足，避免连续快速调参叠加多拉起 (M9)
        added = 0
        client = runtime.main_client
        loop = runtime.loop or (client.loop if client and getattr(client, "loop", None) else None)
        for _ in range(to_spawn):
            try:
                if loop and loop.is_running():
                    fut = asyncio.run_coroutine_threadsafe(_spawn_one_worker(client), loop)
                    fut.result(timeout=10)
                else:
                    asyncio.get_running_loop().create_task(worker(client))
                added += 1
            except Exception as e:
                logger.error(
                    f"Worker pool: failed to spawn worker: {e} "
                    f"(loop={loop}, is_running={loop.is_running() if loop else None}, "
                    f"cur={cur_live}, n={n})"
                )
                break
        failed_spawns = to_spawn - added
        if failed_spawns > 0:
            with _worker_pool_lock:
                _spawning_workers = max(0, _spawning_workers - failed_spawns)
        logger.info(f"Worker pool: scaled up {cur_live} -> {cur_live + added} workers (target={n})")
    elif to_wake > 0:
        # 缩容：置退出信号，通过 runtime.loop.call_soon_threadsafe 线程安全地投递哨兵 None (M1 + S-10)
        excess = max(0, to_wake - n)
        q = runtime.queue or queue
        loop = runtime.loop
        if q is not None:
            for _ in range(to_wake):  # 唤醒所有等待中的 worker
                try:
                    if loop and loop.is_running():
                        loop.call_soon_threadsafe(q.put_nowait, None)
                    else:
                        q.put_nowait(None)
                except Exception:
                    pass
        logger.info(f"Worker pool: scaling down {to_wake} -> {n} workers ({excess} excess)")
    return cur_live

logging.getLogger("pyrogram.session.session").addFilter(LogFilter())
logging.getLogger("pyrogram.client").addFilter(LogFilter())

logging.getLogger("pyrogram").setLevel(logging.WARNING)


def _check_download_finish(media_size: int, download_path: str, ui_file_name: str):
    """Check download task if finish.

    大小不匹配时不再删除部分文件——保留为 .temp，下一次重试由
    _resume_download_from_temp 从断点续传（9-21 断点续传修复）。
    """
    download_size = os.path.getsize(download_path)
    if media_size == download_size:
        logger.success(f"{_t('Successfully downloaded')} - {ui_file_name}")
    else:
        logger.warning(
            f"{_t('Media downloaded with wrong size')}: "
            f"{download_size}, {_t('actual')}: "
            f"{media_size}, {_t('file name')}: {ui_file_name}"
        )
        # 保留部分文件 → 改名为 .temp 供断点续传（原逻辑: os.remove(download_path)）
        temp_path = download_path + ".temp"
        try:
            if os.path.exists(temp_path):
                os.remove(temp_path)
            os.rename(download_path, temp_path)
            logger.info(
                f"Partial file preserved for resume: {temp_path} "
                f"({download_size} bytes)"
            )
        except OSError as rename_err:
            logger.warning(f"Could not preserve partial file: {rename_err}")
            try:
                os.remove(download_path)
            except OSError:
                pass
        err = pyrogram.errors.exceptions.bad_request_400.BadRequest()
        err._is_size_mismatch = True  # type: ignore[attr-defined]
        raise err


def _move_to_download_path(temp_download_path: str, download_path: str):
    """Move file to download path"""
    directory, _ = os.path.split(download_path)
    os.makedirs(directory, exist_ok=True)
    shutil.move(temp_download_path, download_path)


def _finalize_downloaded_file(src_path: str, dest_path: str):
    """Move completed file to destination, clean up .bak backup, and reset conn errors (M-03)."""
    _move_to_download_path(src_path, dest_path)
    bak_path = dest_path + ".bak"
    if os.path.exists(bak_path):
        try:
            os.remove(bak_path)
        except OSError:
            pass
    runtime.reset_conn_errors()


def _is_recoverable_bad_request(err: Exception) -> bool:
    """Distinguish FILE_REFERENCE_EXPIRED / size-mismatch from permanent BadRequest errors (S-05)."""
    if getattr(err, "_is_size_mismatch", False):
        return True
    br_mod = pyrogram.errors.exceptions.bad_request_400
    ref_classes = tuple(
        cls
        for cls in (
            getattr(br_mod, "FileReferenceExpired", None),
            getattr(br_mod, "FileReferenceInvalid", None),
            getattr(br_mod, "FileReferenceEmpty", None),
        )
        if cls is not None
    )
    if ref_classes and isinstance(err, ref_classes):
        return True
    err_upper = str(err).upper()
    if "FILE_REFERENCE" in err_upper or err_upper.strip() == "":
        return True
    return False


def _check_timeout(retry: int, _: int):
    """Check if message download timeout"""
    if retry == 2:
        return True
    return False


def _can_download(_type: str, file_formats: dict, file_format: Optional[str]) -> bool:
    """Check if the given file format can be downloaded."""
    if _type in ["audio", "document", "video"]:
        allowed_formats: list = file_formats.get(_type) or []
        if not allowed_formats or (
            file_format not in allowed_formats and "all" not in allowed_formats
        ):
            return False
    return True


def _is_exist(file_path: str) -> bool:
    """Check if a file exists and it is not a directory."""
    return not os.path.isdir(file_path) and os.path.exists(file_path)


def _next_non_clobbering_path(file_path: str) -> str:
    """Generate a non-colliding file path (never overwriting/deleting existing disk files)."""
    if not file_path or not _is_exist(file_path):
        return file_path
    root, ext = os.path.splitext(file_path)
    for idx in range(2, 1000):
        cand = f"{root} ({idx}){ext}"
        if not _is_exist(cand):
            return cand
    return f"{root} ({int(time.time())}){ext}"


def _build_message_source_link(node: TaskNode, message, message_id: int) -> str:
    """Build clickable Telegram source link from node or message."""
    if getattr(node, "source_chat_id", 0) and getattr(node, "source_message_id", 0):
        source_id = node.source_chat_id
        link_id = str(source_id)[4:] if str(source_id).startswith("-100") else str(source_id)
        return f"https://t.me/c/{link_id}/{node.source_message_id}"
    if message and getattr(message, "chat", None):
        chat_id_for_link = message.chat.id
        if getattr(message.chat, "username", None):
            return f"https://t.me/{message.chat.username}/{message_id}"
        link_id = (
            str(chat_id_for_link)[4:]
            if str(chat_id_for_link).startswith("-100")
            else str(chat_id_for_link)
        )
        return f"https://t.me/c/{link_id}/{message_id}"
    return ""


def _cleanup_temp_file(temp_file_name: str):
    """Remove temp file only if it is empty (0 bytes).

    9-23 判死审计批次2：改为"只删 0 字节"（与 pyrogram 补丁同款语义）。
    原版无条件 os.remove，会删掉 _resume_download_from_temp 归位后的
    temp_file_name（不带 .temp 后缀的完整/部分数据）——判死路径上
    销毁可续传资产。0 字节空壳仍清理，避免垃圾堆积。
    """
    if temp_file_name and os.path.exists(temp_file_name):
        try:
            if os.path.getsize(temp_file_name) == 0:
                os.remove(temp_file_name)
        except OSError:
            pass


_MB = 1024 * 1024


class _ResumeResult(Enum):
    """Explicit outcome of _resume_download_from_temp (M-03)."""

    RESUMED = "resumed"
    NO_MEDIA = "no_media"
    FALLBACK_FULL = "fallback_full"


async def _resume_download_from_temp(
    client: pyrogram.client.Client,
    message: pyrogram.types.Message,
    temp_file_name: str,
    media_size: int,
    node,
    ui_file_name: str,
    task_start_time: float,
) -> _ResumeResult:
    """断点续传：若 .temp 已有 >= 1MB 部分数据，从 1MB 对齐边界继续下载并追加。

    返回 _ResumeResult 枚举：
      - RESUMED: 续传完成并归位到 temp_file_name
      - NO_MEDIA: 刷新后的消息中无媒体对象
      - FALLBACK_FULL: .temp 不存在 / <1MB / truncate 失败，可安全回落全量下载
    """
    from pyrogram.file_id import FileId

    if not temp_file_name:
        return _ResumeResult.FALLBACK_FULL
    # pyrogram 实际写盘路径是 <temp_file_name>.temp（handle_download 内部拼接）
    real_temp = temp_file_name if temp_file_name.endswith(".temp") else temp_file_name + ".temp"
    if not os.path.exists(real_temp):
        return _ResumeResult.FALLBACK_FULL

    chunk_size = get_download_chunk_size(client)
    existing = os.path.getsize(real_temp)
    if existing < _MB:
        return _ResumeResult.FALLBACK_FULL
    if media_size > 0 and existing >= media_size:
        # 交回调用方按 == / > 分支处理
        return _ResumeResult.FALLBACK_FULL

    aligned = (existing // chunk_size) * chunk_size
    offset_chunks = aligned // chunk_size
    if aligned != existing:
        # 截断到当前 get_file 分片边界（分片内的残余数据丢弃）
        try:
            os.truncate(real_temp, aligned)
        except OSError as e:
            logger.warning(f"Resume: truncate failed: {e}, fallback to full re-download")
            return _ResumeResult.FALLBACK_FULL

    if aligned <= 0:
        return _ResumeResult.FALLBACK_FULL

    logger.info(
        f"Resume download: {ui_file_name} from {aligned/1024/1024:.2f}MB "
        f"(had {existing} bytes, aligned to {aligned}, "
        f"chunk={chunk_size // 1024}KiB, offset={offset_chunks})"
    )

    # 从 fresh message 提取 FileId（fetch_message 后 file_reference 已刷新）
    media = getattr(message, "video", None) or getattr(message, "document", None) \
        or getattr(message, "audio", None) or getattr(message, "photo", None) \
        or getattr(message, "voice", None) or getattr(message, "video_note", None) \
        or getattr(message, "animation", None)
    if media is None:
        logger.warning("Resume: no downloadable media in refreshed message")
        return _ResumeResult.NO_MEDIA
    file_id_str = media if isinstance(media, str) else media.file_id
    file_id_obj = FileId.decode(file_id_str)
    real_size = getattr(media, "file_size", 0) or media_size

    # V2: Align resume baseline offset before streaming so existing .temp bytes
    # are never counted as a fake speed/recovery spike in GlobalThrottleState
    # or in per-task live WebUI display speed.
    try:
        global_throttle_state.register_active_task(
            f"{node.chat_id}_{message.id}",
            task_id=getattr(node, "task_id", ""),
            total_size=real_size,
            initial_offset=aligned,
            explicit_offset=True,
        )
    except Exception:
        pass
    try:
        reset_task_speed_baseline(node.chat_id, message.id, baseline_byte=aligned)
    except Exception:
        pass

    with open(real_temp, "r+b") as f:
        f.seek(aligned)
        async for chunk in client.get_file(
            file_id_obj, real_size, 0, offset_chunks,
            progress=update_download_status,
            progress_args=(message.id, ui_file_name, task_start_time, node, client),
        ):
            f.write(chunk)

    final_size = os.path.getsize(real_temp)
    if media_size > 0 and final_size < media_size:
        raise ConnectionError(
            f"resume stream ended early: {final_size}/{media_size} bytes"
        )
    logger.info(
        f"Resume download finished: {ui_file_name} now {final_size} bytes "
        f"(expected {media_size})"
    )
    if real_temp != temp_file_name and os.path.exists(temp_file_name):
        os.remove(temp_file_name)
    os.rename(real_temp, temp_file_name)
    return _ResumeResult.RESUMED


def _cleanup_stale_temp_files():
    """Remove stale temp files on startup safely (L-03).

    Rules:
    - 0-byte .temp files: always delete (empty shells from failed downloads)
    - Non-zero .temp files: ONLY delete when a same-basename completed file
      physically exists under app.save_path with target_size >= temp_size
      (indexed from startup-loaded download_history + app.save_path scan).
      All other non-zero .temp files are preserved for resume/paused tasks.
    - Empty directories in temp/: delete
    """
    temp_dir = app.temp_save_path
    if not os.path.isdir(temp_dir):
        return

    save_root = os.path.realpath(app.save_path)
    # Build {basename -> max_size} index of completed target files under app.save_path
    completed_index: dict = {}

    # 1. Seed from storage completed records (works for both file and postgres backends)
    try:
        completed_records, _ = get_storage().list_completed(offset=0, limit=0)
        for rec in completed_records:
            fpath = rec.save_path or rec.file_name or ""
            if fpath and os.path.isfile(fpath):
                try:
                    real_fp = os.path.realpath(fpath)
                    if os.path.commonpath([save_root, real_fp]) == save_root:
                        bname = os.path.basename(real_fp)
                        fsize = os.path.getsize(real_fp)
                        if fsize > completed_index.get(bname, -1):
                            completed_index[bname] = fsize
                except (OSError, ValueError):
                    pass
    except Exception as e:
        logger.warning(f"Startup temp cleanup: failed indexing completed storage records: {e}")

    # 2. Scan app.save_path for completed files (covers cleared history / arbitrary file_path_prefix)
    if os.path.isdir(save_root):
        for s_root, _s_dirs, s_files in os.walk(save_root):
            for sf in s_files:
                if sf.endswith(".temp") or sf.endswith(".bak"):
                    continue
                sp = os.path.join(s_root, sf)
                try:
                    sz = os.path.getsize(sp)
                    if sz > completed_index.get(sf, -1):
                        completed_index[sf] = sz
                except OSError:
                    pass

    removed = 0
    for root, dirs, files in os.walk(temp_dir, topdown=False):
        for f in files:
            if not f.endswith('.temp'):
                continue
            temp_path = os.path.join(root, f)
            try:
                file_size = os.path.getsize(temp_path)
            except OSError:
                continue

            if file_size == 0:
                # Empty temp file — always remove
                try:
                    os.remove(temp_path)
                    removed += 1
                except OSError:
                    pass
            else:
                target_name = f[:-5]
                target_size = completed_index.get(target_name)
                if target_size is not None and target_size >= file_size:
                    try:
                        os.remove(temp_path)
                        removed += 1
                    except OSError:
                        pass

        # Remove empty directories
        for d in dirs:
            dir_path = os.path.join(root, d)
            try:
                if not os.listdir(dir_path):
                    os.rmdir(dir_path)
            except OSError:
                pass

    if removed:
        logger.info(f"Startup cleanup: removed {removed} stale temp files")


async def _get_media_meta(
    chat_id: Union[int, str],
    message: pyrogram.types.Message,
    media_obj: Union[Audio, Document, Photo, Video, VideoNote, Voice],
    _type: str,
    source_chat_title: str = "",
    client: Optional[pyrogram.Client] = None,
) -> Tuple[str, str, Optional[str]]:
    """Extract file name and file id from media object."""
    mime_type: str = getattr(media_obj, "mime_type", None) or ""
    if _type in ["audio", "document", "video"]:
        file_format: Optional[str] = mime_type.split("/")[-1] if mime_type else None
    else:
        file_format = None

    file_name = None
    temp_file_name = None
    dirname = validate_title(f"{chat_id}")
    if message.chat and message.chat.title:
        dirname = validate_title(f"{message.chat.title}")
    elif source_chat_title:
        dirname = validate_title(f"{source_chat_title}")
    elif getattr(getattr(message, "forward_from_chat", None), "title", None):
        dirname = validate_title(f"{message.forward_from_chat.title}")

    if message.date:
        datetime_dir_name = message.date.strftime(app.date_format)
    else:
        datetime_dir_name = "0"

    if _type in ["voice", "video_note"]:
        default_ext = "ogg" if _type == "voice" else "mp4"
        file_format = mime_type.split("/")[-1] if mime_type else default_ext
        file_save_path = app.get_file_save_path(_type, dirname, datetime_dir_name)
        file_name = "{} - {}_{}.{}".format(
            message.id, _type, media_obj.date.isoformat(), file_format,
        )
        file_name = validate_title(file_name)
        temp_file_name = os.path.join(app.temp_save_path, dirname, file_name)
        file_name = os.path.join(file_save_path, file_name)
    else:
        file_name = getattr(media_obj, "file_name", None)
        raw_caption = getattr(message, "caption", None)
        caption = raw_caption

        file_name_suffix = ".unknown"
        if not file_name:
            file_name_suffix = get_extension(
                media_obj.file_id, mime_type
            )
        else:
            _, file_name_without_suffix = os.path.split(os.path.normpath(file_name))
            file_name, file_name_suffix = os.path.splitext(file_name_without_suffix)
            if not file_name_suffix:
                file_name_suffix = get_extension(
                    media_obj.file_id, mime_type
                )

        if caption:
            app.set_raw_caption_name(chat_id, message.media_group_id, raw_caption)
            caption = validate_title(caption)
            app.set_caption_name(chat_id, message.media_group_id, caption)
        else:
            caption = app.get_caption_name(chat_id, message.media_group_id)

        if not file_name and message.photo:
            file_name = f"{message.photo.file_unique_id}"

        naming_cfg = getattr(app, "naming", None)
        if naming_cfg is not None and _type != "photo":
            chat_title = (
                (message.chat.title if getattr(message, "chat", None) and getattr(message.chat, "title", None) else "")
                or source_chat_title
                or (
                    getattr(getattr(message, "forward_from_chat", None), "title", None)
                    or ""
                )
            )
            eff_naming_cfg = resolve_chat_config(
                naming_cfg, chat_id=chat_id, chat_title=chat_title
            )
            if eff_naming_cfg.enabled and (
                (file_name and is_bad_name(file_name, eff_naming_cfg))
                or not file_name
            ):
                mgid = getattr(message, "media_group_id", None)
                group_cap = (
                    app.get_raw_caption_name(chat_id, mgid)
                    or app.get_caption_name(chat_id, mgid)
                )
                if not group_cap and not raw_caption and mgid:
                    # 兜底：相册 caption 在兄弟照片上且缓存未命中时，优先用 User Client 主动拉一次相册
                    try:
                        from module.group_caption import (
                            ensure_group_caption,
                            pick_group_caption_client,
                        )

                        fetch_client = pick_group_caption_client(
                            client, fallback_client=runtime.get_main_client()
                        )
                        if fetch_client is not None:
                            group_cap = await ensure_group_caption(
                                fetch_client, chat_id, mgid, message.id, app
                            )
                    except Exception:
                        group_cap = group_cap or ""
                derived = derive_display_name(
                    file_name,
                    raw_caption,
                    group_cap,
                    eff_naming_cfg,
                )
                if derived and not is_bad_name(derived, eff_naming_cfg):
                    file_name = derived

        gen_file_name = (
            app.get_file_name(message.id, file_name, caption) + file_name_suffix
        )
        file_save_path = app.get_file_save_path(_type, dirname, datetime_dir_name)
        temp_file_name = os.path.join(app.temp_save_path, dirname, gen_file_name)
        file_name = os.path.join(file_save_path, gen_file_name)
    return truncate_filename(file_name), truncate_filename(temp_file_name), file_format


_bg_notify_tasks: set = set()


def _spawn_notify_task(loop, coro):
    """强引用托管后台通知任务，避免 GC 回收未完成协程。"""
    task = loop.create_task(coro)
    _bg_notify_tasks.add(task)
    task.add_done_callback(_bg_notify_tasks.discard)
    return task


def _move_task_to_failed(node, message, error_message):
    """移任务到失败列表 + 清理 placeholder + 补发终态失败卡 + 从 bot_tasks.json 删除。"""
    try:
        from module.download_stat import add_failed_download, delete_download_result_entry as _ddre
        from module.notify import TaskPhase, task_notifier
        from module.task_store import complete_task as _ct
        if node and node.task_id:
            msg_id = message.id if message else getattr(node, "source_message_id", 0)
            source_link = ""
            if getattr(node, 'source_chat_id', 0) and getattr(node, 'source_message_id', 0):
                sid = node.source_chat_id
                link_id = str(sid)[4:] if str(sid).startswith("-100") else str(sid)
                source_link = f"https://t.me/c/{link_id}/{node.source_message_id}"
            elif message and getattr(message, "chat", None):
                cid_link = message.chat.id
                if getattr(message.chat, "username", None):
                    source_link = f"https://t.me/{message.chat.username}/{msg_id}"
                else:
                    link_id = str(cid_link)[4:] if str(cid_link).startswith("-100") else str(cid_link)
                    source_link = f"https://t.me/c/{link_id}/{msg_id}"
            node.error_summary = error_message or "下载失败"
            if msg_id:
                node.download_status[msg_id] = DownloadStatus.FailedDownload
            if callable(getattr(node, "stat", None)):
                node.stat(DownloadStatus.FailedDownload)
            else:
                node.total_download_task = getattr(node, "total_download_task", 0) + 1
                node.failed_download_task = getattr(node, "failed_download_task", 0) + 1
            add_failed_download(
                chat_id=node.chat_id,
                msg_id=msg_id,
                task_id=getattr(node, "task_id_display", str(node.task_id)),
                file_name=getattr(node, "current_file_name", "") or "",
                error_message=error_message,
                total_size=0,
                source_link=source_link,
                from_user_id=str(getattr(node, "from_user_id", "")) or "",
                internal_task_id=node.task_id,
            )
            _ddre(node.chat_id, msg_id)
            _watchdog_retry_count.pop(node.task_id, None)

            is_single = (
                getattr(node, "limit", 0) == 1
                and not getattr(node, "upload_telegram_chat_id", None)
            )
            is_finished = (
                bool(node.is_finish())
                if callable(getattr(node, "is_finish", None))
                else False
            )
            is_terminal = is_single or is_finished
            if is_terminal:
                _ct(node.task_id)

            # 仅单文件或批量已完成时补发终态卡；多文件未完成时保留活跃态与 [⏹ 停止] 按钮
            if getattr(node, "bot", None):
                try:
                    loop = asyncio.get_running_loop()
                    if is_terminal:
                        _spawn_notify_task(
                            loop,
                            task_notifier.refresh_task_card(
                                node,
                                force=True,
                                force_phase=TaskPhase.FAILED if is_single else None,
                            ),
                        )
                    else:
                        _spawn_notify_task(
                            loop,
                            task_notifier.refresh_task_card(node, force=False),
                        )
                except RuntimeError:
                    pass
    except Exception:
        pass


async def _heartbeat_sleep(seconds: float, composite_key: str, task_id=None):
    """分段 sleep 并周期 touch 心跳——dl_task 内部所有长等待统一走这里（含 task_id 维度，S-11）。"""
    _waited = 0.0
    while _waited < seconds:
        _chunk = min(30.0, seconds - _waited)
        await asyncio.sleep(_chunk)
        _waited += _chunk
        try:
            touch_task_heartbeat(composite_key, task_id=task_id)
        except Exception:
            pass


async def _reset_task_for_retry(node, message):
    """重置 node 状态，准备重新入队下载。"""
    from module.pyrogram_extension import remove_download_cache
    import time as _time
    # 清理 download_cache 与取消标记，防止短路或被误停 (L-04(3))
    if message:
        remove_download_cache(node.chat_id, message.id)
        clear_cancelled_task(f"{node.chat_id}_{message.id}", str(node.task_id))
        from module.download_stat import zero_task_download_speed
        zero_task_download_speed(node.chat_id, message.id)
    else:
        clear_cancelled_task(str(node.task_id))
    # 10-24 修复：不再删除 _download_result placeholder。旧逻辑 requeue 后
    # 若下载挂在启动阶段（无任何进度回调），placeholder 永不重建 → 任务
    # 从 Active 列表消失 + Pending 列表因 state=downloading 也排除 →
    # UI 三处全不可见（1012-198 个案：暂停的任务凭空消失）。
    # 保留条目：requeue 期间显示冻结进度（速度归 0），重挑后回调覆盖。
    # 最终失败路径 _move_task_to_failed 仍会删除条目。
    # 重置 node 状态（区分单消息与多消息批量任务，避免清零整批进度）
    if getattr(node, "limit", 0) == 1:
        node.total_task = 0
        node.total_download_task = 0
        node.success_download_task = 0
        node.failed_download_task = 0
        node.skip_download_task = 0
        node.download_status = {}
    elif message is not None:
        node.download_status[message.id] = DownloadStatus.Downloading
    node.last_reply_time = _time.time()
    node.last_edit_msg = ""
    node.last_progress_pct = -1
    node.last_progress_key = None
    node.last_card_edit_time = 0.0
    node.final_notified = False
    node.initial_progress_reported = False


async def _requeue_item(message: pyrogram.types.Message, node: TaskNode):
    """Unified worker requeue helper: backfill _bot._in_queue for single-message tasks
    so concurrency guard counts the requeued item before active_downloads decrements."""
    is_single = getattr(node, "limit", 0) == 1
    if is_single:
        node.total_task = 1
    if message is not None:
        node.download_status[message.id] = DownloadStatus.Downloading
    node.is_running = True
    if is_single and node.task_id:
        from module.bot import _bot
        _bot._in_queue.add(node.task_id)
    await queue.put((message, node))


async def add_download_task(message: pyrogram.types.Message, node: TaskNode):
    """Add Download task"""
    if message.empty:
        return False
    if queue is None:
        logger.error(f"add_download_task: queue is None! msg {message.id} cannot be queued")
        return False
    node.download_status[message.id] = DownloadStatus.Downloading
    await queue.put((message, node))
    node.total_task += 1
    logger.info(f"add_download_task: put msg {message.id} into queue (size now {queue.qsize()}), task {getattr(node, 'task_id_display', node.task_id)}")
    return True


async def save_msg_to_file(app, chat_id: Union[int, str], message: pyrogram.types.Message):
    """Write message text into file"""
    dirname = validate_title(
        message.chat.title if message.chat and message.chat.title else str(chat_id)
    )
    datetime_dir_name = message.date.strftime(app.date_format) if message.date else "0"
    file_save_path = app.get_file_save_path("msg", dirname, datetime_dir_name)
    file_name = os.path.join(
        file_save_path,
        f"{app.get_file_name(message.id, None, None)}.txt",
    )
    os.makedirs(os.path.dirname(file_name), exist_ok=True)
    if _is_exist(file_name):
        return DownloadStatus.SkipDownload, None
    with open(file_name, "w", encoding="utf-8") as f:
        f.write(message.text or "")
    return DownloadStatus.SuccessDownload, file_name


async def download_task(client: pyrogram.Client, message: pyrogram.types.Message, node: TaskNode):
    """Download and Forward media"""
    message_id = message.id if message else getattr(node, "source_message_id", 0)
    try:
        download_status, file_name, error_message = await download_media(
            client, message, app.media_types, app.file_formats, node
        )
    finally:
        try:
            get_dedupe_service().unregister_inflight(
                getattr(node, "dedupe_candidate", None),
                task_id=node.task_id,
            )
        except Exception:
            pass
    # Backfill source_chat_title from cache (populated during download_media)
    if not node.source_chat_title and getattr(node, 'source_chat_id', 0):
        from module.download_stat import get_chat_title as _gct
        cached = _gct(node.source_chat_id)
        if cached:
            node.source_chat_title = cached
    if app.enable_download_txt and message and message.text and not message.media:
        download_status, file_name = await save_msg_to_file(app, node.chat_id, message)
    if file_name:
        node.current_file_name = file_name
    composite_key = f"{node.chat_id}_{message_id}"
    was_cancelled = bool(
        node.is_stop_transmission
        or is_task_cancelled(composite_key)
        or is_task_cancelled(node.task_id)
        or (getattr(node, "task_id_display", "") and is_task_cancelled(node.task_id_display))
    )
    if was_cancelled and download_status is not DownloadStatus.SuccessDownload:
        # 明确区分“手动取消/停止”与“真正跳过”，绝不把取消显示成“跳过”
        node.is_stop_transmission = True
        from module.download_stat import delete_download_result_entry as _ddre
        from module.notify import TaskPhase, task_notifier
        _ddre(node.chat_id, message_id)
        if node.bot:
            try:
                await task_notifier.refresh_task_card(
                    node, force=True, force_phase=TaskPhase.CANCELLED
                )
            except Exception as e:
                logger.warning(f"Failed to send cancelled status for task {node.task_id}: {e}")
        return
    if not node.bot:
        app.set_download_id(node, message_id, download_status)
    node.download_status[message_id] = download_status
    file_size = os.path.getsize(file_name) if file_name else 0
    # Record failed downloads to the failed list for webui display
    if download_status is DownloadStatus.FailedDownload:
        node.error_summary = error_message or "下载失败"
        # Get task_id_display (format: MMDD-N)
        task_id_display = getattr(node, "task_id_display", "") or str(node.task_id)
        # Build source link from node or message
        source_link = ""
        if getattr(node, 'source_chat_id', 0) and getattr(node, 'source_message_id', 0):
            # For forwarded messages, use source channel link
            source_id = node.source_chat_id
            if str(source_id).startswith("-100"):
                link_id = str(source_id)[4:]
            else:
                link_id = str(source_id)
            source_link = f"https://t.me/c/{link_id}/{node.source_message_id}"
        elif message and message.chat:
            # For direct messages, use current message link
            chat_id_for_link = message.chat.id
            if hasattr(message.chat, 'username') and message.chat.username:
                source_link = f"https://t.me/{message.chat.username}/{message_id}"
            else:
                if str(chat_id_for_link).startswith("-100"):
                    link_id = str(chat_id_for_link)[4:]
                else:
                    link_id = str(chat_id_for_link)
                source_link = f"https://t.me/c/{link_id}/{message_id}"
        _add_failed_download(
            chat_id=node.chat_id,
            msg_id=message_id,
            task_id=task_id_display,
            file_name=file_name or getattr(node, "current_file_name", "") or "",
            error_message=error_message or "下载失败",
            total_size=file_size,
            source_link=source_link,
            from_user_id=getattr(node, "from_user_id", "") or "",
            internal_task_id=node.task_id,
        )
        # Remove from active download list so it doesn't stay in WebUI forever
        from module.download_stat import delete_download_result_entry as _ddre
        _ddre(node.chat_id, message_id)
    elif download_status is DownloadStatus.SuccessDownload:
        # M7: Persist completed status ONLY after file size verification & finalization
        # succeeded, and always write the real finalized file_name/save_path (never ****.mp4).
        record_completed_download(
            node.chat_id,
            message_id,
            task_id=node.task_id,
            display_id=getattr(node, "task_id_display", "") or "",
            file_name=file_name or "",
            save_path=file_name or "",
            total_size=file_size,
            chat_title=getattr(node, "source_chat_title", "") or "",
        )
        # Phase 1 dedupe indexing: write metadata ONLY (0 hashing, never scans/deletes old files; failures never affect completion)
        if not getattr(node, "upload_telegram_chat_id", None):
            try:
                cand = getattr(node, "dedupe_candidate", None)
                if cand is None and message is not None:
                    cand = extract_media_candidate(
                        message,
                        app=app,
                        chat_id=node.chat_id,
                        chat_title=getattr(node, "source_chat_title", "") or "",
                        task_id=node.task_id if isinstance(node.task_id, int) else None,
                        display_id=getattr(node, "task_id_display", "") or "",
                    )
                if cand is not None:
                    get_dedupe_service().record_download_completed(
                        cand,
                        save_path=file_name or "",
                        save_root=app.save_path,
                        actual_file_size=file_size,
                        upgrade_of=getattr(node, "dedupe_upgrade_of", None),
                        match_reason=str((getattr(node, "dedupe_meta", None) or {}).get("match_detail") or ""),
                    )
            except Exception as idx_err:
                logger.warning(f"Dedupe post-download indexing failed (ignored) msg={message_id}: {idx_err}")
        # V2: Single-file completion clears consecutive timeout counter and only
        # notifies authoritative FloodWait recovery (NEVER triggers silent-throttle recovery).
        reset_timeout_errors()
        if node.bot:
            try:
                from module.notify import throttle_notifier
                from module.pin_status import throttle_pin_manager

                target_uid = getattr(node, "reply_chat_id", 0) or getattr(node, "from_user_id", 0)
                if target_uid:
                    pin_act = "noop"
                    if not is_flood_wait_active():
                        try:
                            pin_act = await throttle_pin_manager.sync_state(
                                node.bot,
                                target_uid,
                                flood_snapshot=get_flood_wait_snapshot(),
                                throttle_snapshot=global_throttle_state.get_snapshot(),
                                flood_min_notify_sec=global_throttle_state.config.flood_wait_notify_min_sec,
                                notify_enabled=getattr(app, "notify_enabled", True),
                            )
                        except Exception:
                            pin_act = "noop"
                    if pin_act != "recovering" and getattr(app, "notify_enabled", True):
                        await throttle_notifier.notify_flood_recovered_if_active(node.bot, target_uid)
            except Exception:
                pass
    elif download_status is DownloadStatus.SkipDownload:
        # Remove placeholder from active download list
        from module.download_stat import delete_download_result_entry as _ddre
        _ddre(node.chat_id, message_id)
        # Persist skipped audit record (never mixed into completed/failed; never deleted by complete_bot_task)
        if not getattr(node, "upload_telegram_chat_id", None):
            try:
                is_single_task = getattr(node, "limit", 0) == 1
                cand = getattr(node, "dedupe_candidate", None)
                skip_fname = (
                    file_name
                    or getattr(node, "current_file_name", "")
                    or resolve_candidate_display_name(cand)
                    or ""
                )
                skip_size = file_size or (cand.file_size if cand else 0)
                source_link = _build_message_source_link(node, message, message_id)
                get_storage().mark_skipped(
                    node.task_id if is_single_task else None,
                    chat_id=node.chat_id,
                    msg_id=message_id,
                    display_id=getattr(node, "task_id_display", "") or str(node.task_id),
                    file_name=skip_fname,
                    save_path=skip_fname,
                    total_size=skip_size,
                    chat_title=getattr(node, "source_chat_title", "") or "",
                    source_link=source_link,
                    from_user_id=getattr(node, "from_user_id", "") or "",
                    skip_reason=getattr(node, "skip_reason", "") or "file_exists",
                    dedupe_meta=getattr(node, "dedupe_meta", None) or {},
                    reply_message_id=getattr(node, "reply_message_id", 0) or 0,
                    reply_chat_id=getattr(node, "reply_chat_id", 0) or 0,
                )
            except Exception as skip_err:
                logger.warning(f"Failed to persist skipped audit record (chat={node.chat_id} msg={message_id}): {skip_err}")
    await upload_telegram_chat(
        client, node.upload_user if node.upload_user else client,
        app, node, message, download_status, file_name,
    )
    if not node.upload_telegram_chat_id and download_status is DownloadStatus.SuccessDownload:
        ui_file_name = file_name
        if app.hide_file_name:
            ui_file_name = f"****{os.path.splitext(file_name)[-1]}"
        try:
            if await app.upload_file(file_name, update_cloud_upload_stat, (node, message_id, ui_file_name)):
                node.upload_success_count += 1
        finally:
            node.cloud_drive_upload_stat_dict.pop(message_id, None)
    node.stat(download_status)
    node.total_download_byte += file_size
    # Send final status with full stats immediately when finished, otherwise throttled progress
    if node.bot and node.is_finish() and not node.is_stop_transmission:
        from module.pyrogram_extension import report_bot_status
        try:
            await report_bot_status(node.bot, node, immediate_reply=True)
        except Exception as e:
            logger.warning(f"Failed to send final bot status for task {node.task_id}: {e}")
        try:
            from module.task_store import complete_task as _ct
            _ct(node.task_id)
        except Exception as e:
            logger.warning(f"Failed to complete task {node.task_id}: {e}")
    elif node.bot:
        from module.pyrogram_extension import report_bot_status
        await report_bot_status(node.bot, node)


async def _handle_authoritative_flood_wait(
    wait_seconds: float,
    reason: str,
    node: Optional[TaskNode] = None,
) -> None:
    """Centralized authoritative 420 FloodWait/FloodPremiumWait handler (V2).

    - Writes ONLY official 420 waits to _unified_flood_wait via set_flood_wait().
    - Notifies TG globally ONLY when wait_seconds > flood_wait_notify_min_sec (default 30s).
    """
    set_flood_wait(wait_seconds, reason)
    bot_obj = getattr(node, "bot", None) if node is not None else None
    target_uid = (
        (getattr(node, "reply_chat_id", 0) or getattr(node, "from_user_id", 0))
        if node is not None
        else 0
    )
    if bot_obj is None or not target_uid:
        fb_bot, fb_chat = global_throttle_state.resolve_notify_target(runtime)
        bot_obj = bot_obj or fb_bot
        target_uid = target_uid or fb_chat
    if bot_obj is not None and target_uid:
        notify_on = getattr(app, "notify_enabled", True)
        pin_handled = False
        try:
            from module.pin_status import throttle_pin_manager

            pin_act = await throttle_pin_manager.sync_state(
                bot_obj,
                target_uid,
                flood_snapshot=get_flood_wait_snapshot(),
                throttle_snapshot=global_throttle_state.get_snapshot(),
                flood_min_notify_sec=global_throttle_state.config.flood_wait_notify_min_sec,
                notify_enabled=notify_on,
            )
            pin_handled = (
                throttle_pin_manager.config.replace_enter_notify
                and pin_act in ("pinned", "edited", "degraded")
            )
            if pin_act == "degraded":
                from module.notify import throttle_notifier

                throttle_notifier.flood_active = True
                throttle_notifier.flood_tg_notified = True
                throttle_notifier.flood_last_chat_id = target_uid
        except Exception:
            pin_handled = False
        if not pin_handled and notify_on:
            try:
                from module.notify import throttle_notifier

                await throttle_notifier.notify_flood_wait(
                    bot_obj,
                    target_uid,
                    wait_seconds,
                    min_notify_sec=global_throttle_state.config.flood_wait_notify_min_sec,
                )
            except Exception:
                pass


async def _safe_fetch_message(
    client: pyrogram.client.Client,
    message: pyrogram.types.Message,
    *,
    composite_key: str = "",
    task_id=None,
    label: str = "",
    node: Optional[TaskNode] = None,
):
    """Safely refresh a Telegram message reference without leaking FloodWait/network errors (M8).

    Returns:
        (refreshed_msg, is_deleted)
        - When Telegram confirms message is missing/empty -> (None, True).
        - On FloodWait/FloodPremiumWait/timeout/network errors -> backs off and
          returns (original message, False) so download_media continues retrying
          instead of crashing into worker and failing the task.
    """
    msg_id = getattr(message, "id", 0)
    try:
        refreshed = await fetch_message(client, message)
        if refreshed is None:
            return None, True
        return refreshed, False
    except (
        pyrogram.errors.exceptions.flood_420.FloodWait,
        pyrogram.errors.FloodPremiumWait,
    ) as fw:
        wait_val = max(1, int(getattr(fw, "value", 60) or 60))
        capped = min(wait_val, 600)
        await _handle_authoritative_flood_wait(
            wait_val,
            f"fetch_message FloodWait {wait_val}s (msg {msg_id})",
            node=node,
        )
        logger.warning(
            f"Message[{msg_id}] {label}: fetch_message FloodWait {wait_val}s, sleeping {capped}s"
        )
        await _heartbeat_sleep(capped, composite_key, task_id=task_id)
        return message, False
    except (asyncio.TimeoutError, TimeoutError, ConnectionError, OSError) as net_err:
        runtime.inc_conn_errors(1)
        logger.warning(
            f"Message[{msg_id}] {label}: fetch_message network/timeout error ({type(net_err).__name__}: {net_err}), "
            f"keeping existing message for retry"
        )
        return message, False
    except Exception as fetch_err:
        logger.warning(
            f"Message[{msg_id}] {label}: fetch_message error ({type(fetch_err).__name__}: {fetch_err}), "
            f"keeping existing message for retry"
        )
        return message, False


def _is_worker_network_error(exc: Exception) -> bool:
    """Return True if an exception escaped to worker() is transient network/rate-limit (M8)."""
    if isinstance(
        exc,
        (
            ConnectionError,
            TimeoutError,
            asyncio.TimeoutError,
            OSError,
            pyrogram.errors.exceptions.flood_420.FloodWait,
            pyrogram.errors.FloodPremiumWait,
        ),
    ):
        return True
    err_str = str(exc)
    err_lower = err_str.lower()
    return (
        "Client has not been started" in err_str
        or "ConnectionError" in err_str
        or "Connection lost" in err_str
        or "timed out" in err_lower
        or "timeout" in err_lower
        or "flood" in err_lower
    )


@record_download_status
async def download_media(
    client: pyrogram.client.Client,
    message: pyrogram.types.Message,
    media_types: List[str],
    file_formats: dict,
    node: TaskNode,
):
    """Download media from Telegram. Each file retried 3 times with 5s delay.
    Returns: (DownloadStatus, file_name, error_message)
    """
    try:
        return await _download_media_impl(client, message, media_types, file_formats, node)
    finally:
        try:
            get_dedupe_service().unregister_inflight(
                getattr(node, "dedupe_candidate", None),
                task_id=getattr(node, "task_id", None),
            )
        except Exception:
            pass


async def _download_media_impl(
    client: pyrogram.client.Client,
    message: pyrogram.types.Message,
    media_types: List[str],
    file_formats: dict,
    node: TaskNode,
):
    file_name: str = ""
    ui_file_name: str = ""
    task_start_time: float = time.time()
    media_size = 0
    _media = None
    _matched_media_type = ""
    _dedupe_candidate = None
    _inflight_registered = False
    error_message = ""  # Track specific error reason
    message_id = message.id if message else 0
    # 心跳 key：与 update_download_status / worker watchdog 一致
    composite_key = f"{node.chat_id}_{message_id}" if message else ""
    is_protected_forward = bool(getattr(node, "upload_telegram_chat_id", None))
    bypass_dedupe = bool(getattr(node, "bypass_dedupe", False))
    # Skip the initial fetch_message — the pending consumer already called
    # get_messages seconds ago, so the file reference is fresh. The extra
    # get_messages call here was causing indefinite blocks when TG rate-limits
    # the same chat. If the file reference does expire during download, the
    # retry loop below will call fetch_message to refresh it.

    # Cache chat title from message object
    if message and message.chat:
        chat_title = getattr(message.chat, 'title', None) or getattr(message.chat, 'first_name', None)
        if chat_title:
            set_chat_title(message.chat.id, chat_title)
    try:
        for _type in media_types:
            _media = getattr(message, _type, None)
            if _media is None:
                continue
            _matched_media_type = _type
            _src_title = getattr(node, "source_chat_title", "") or ""
            if _src_title and not getattr(getattr(message, "chat", None), "title", None):
                try:
                    file_name, temp_file_name, file_format = await _get_media_meta(
                        node.chat_id, message, _media, _type,
                        source_chat_title=_src_title, client=client,
                    )
                except TypeError:
                    file_name, temp_file_name, file_format = await _get_media_meta(
                        node.chat_id, message, _media, _type
                    )
            else:
                try:
                    file_name, temp_file_name, file_format = await _get_media_meta(
                        node.chat_id, message, _media, _type, client=client
                    )
                except TypeError:
                    file_name, temp_file_name, file_format = await _get_media_meta(
                        node.chat_id, message, _media, _type
                    )
            media_size = getattr(_media, "file_size", 0)
            ui_file_name = file_name
            if app.hide_file_name:
                ui_file_name = f"****{os.path.splitext(file_name)[-1]}"
            _prev_display_base = os.path.basename(getattr(node, "current_file_name", "") or "")
            if ui_file_name:
                node.current_file_name = ui_file_name
            if (
                not app.hide_file_name
                and file_name
                and getattr(node, "task_id", None)
            ):
                _new_display_base = os.path.basename(file_name)
                if _new_display_base and _new_display_base != _prev_display_base:
                    try:
                        _upd_extra = getattr(get_storage(), "update_extra_data", None)
                        if callable(_upd_extra):
                            await asyncio.to_thread(
                                _upd_extra,
                                node.task_id,
                                {"filename": _new_display_base, "needs_name_fix": False},
                            )
                    except Exception:
                        pass

            if _can_download(_type, file_formats, file_format):
                # Extract metadata candidate for dedupe precheck & post-download indexing (0 hashing)
                try:
                    _dedupe_candidate = extract_media_candidate(
                        message,
                        app=app,
                        chat_id=node.chat_id,
                        chat_title=getattr(node, "source_chat_title", "") or "",
                        media_obj=_media,
                        media_type=_type,
                        task_id=node.task_id if isinstance(node.task_id, int) else None,
                        display_id=getattr(node, "task_id_display", "") or "",
                    )
                    if _dedupe_candidate is not None and file_name:
                        try:
                            _dedupe_candidate.rel_path = os.path.relpath(file_name, app.save_path).replace("\\", "/")
                        except ValueError:
                            _dedupe_candidate.rel_path = file_name.replace("\\", "/")
                    node.dedupe_candidate = _dedupe_candidate
                except Exception as cand_err:
                    logger.debug(f"Message[{message_id}]: extract_media_candidate warning: {cand_err}")

                # Unified dedupe precheck fallback (exempt for protected forwards; fail-open on error/timeout)
                if not is_protected_forward and _dedupe_candidate is not None:
                    dedupe_svc = get_dedupe_service()
                    dedupe_res = dedupe_svc.precheck(
                        _dedupe_candidate,
                        bypass_dedupe=bypass_dedupe,
                        is_protected_forward=is_protected_forward,
                        exclude_task_id=node.task_id,
                    )
                    if dedupe_res.should_skip:
                        node.skip_reason = dedupe_res.reason
                        node.dedupe_meta = dedupe_res.to_meta_dict()
                        logger.info(
                            f"id={message_id} {ui_file_name} dedupe skipped: "
                            f"reason={dedupe_res.reason} ({dedupe_res.match_detail})"
                        )
                        return DownloadStatus.SkipDownload, None, ""
                    if dedupe_res.shadow_hit or dedupe_res.reason == "upgrade_candidate":
                        node.dedupe_meta = dedupe_res.to_meta_dict()
                        node.dedupe_upgrade_of = dedupe_res.upgrade_of

                if _is_exist(file_name):
                    file_size = os.path.getsize(file_name)
                    if media_size > 0 and file_size >= media_size:
                        if bypass_dedupe:
                            file_name = _next_non_clobbering_path(file_name)
                            ui_file_name = file_name
                            if app.hide_file_name:
                                ui_file_name = f"****{os.path.splitext(file_name)[-1]}"
                            node.current_file_name = ui_file_name
                            logger.info(
                                f"id={message_id} bypass_dedupe active; using non-clobbering path {ui_file_name}"
                            )
                        else:
                            logger.info(
                                f"id={message_id} {ui_file_name} "
                                f"{_t('already download,download skipped')}."
                            )
                            node.skip_reason = "file_exists"
                            if _dedupe_candidate is not None:
                                node.dedupe_meta = {
                                    "action": "skip",
                                    "reason": "file_exists",
                                    "reason_label": "文件已存在",
                                    "force_downloadable": True,
                                    "current": _dedupe_candidate.to_summary_dict(),
                                    "matched": None,
                                }
                            return DownloadStatus.SkipDownload, None, ""
                    elif file_size > 0:
                        # 先重命名原文件为 .bak，下载成功后再删除备份
                        backup_path = file_name + ".bak"
                        os.replace(file_name, backup_path)
                        logger.info(
                            f"id={message_id} {ui_file_name} "
                            f"{_t('File exists but size mismatch')}: "
                            f"{file_size} != {media_size}, {_t('re-downloading')}."
                        )
            else:
                node.skip_reason = "format_excluded"
                node.dedupe_meta = {
                    "action": "skip",
                    "reason": "format_excluded",
                    "reason_label": "格式不在下载范围",
                    "force_downloadable": False,
                    "current": _dedupe_candidate.to_summary_dict() if _dedupe_candidate else {},
                    "matched": None,
                }
                return DownloadStatus.SkipDownload, None, ""
            break
    except Exception as e:
        logger.error(
            f"Message[{message_id}]: "
            f"{_t('could not be downloaded due to following exception')}:\n[{e}].",
            exc_info=True,
        )
        return DownloadStatus.SkipDownload, None, ""
    if _media is None:
        logger.warning(f"Message[{message_id}]: no media found in message, skipping download")
        node.skip_reason = "no_media"
        node.dedupe_meta = {
            "action": "skip",
            "reason": "no_media",
            "reason_label": "消息无媒体",
            "force_downloadable": False,
            "current": {},
            "matched": None,
        }
        return DownloadStatus.SkipDownload, None, ""
    if not is_protected_forward and _dedupe_candidate is not None:
        get_dedupe_service().register_inflight(
            _dedupe_candidate,
            task_id=node.task_id,
            display_id=getattr(node, "task_id_display", "") or "",
        )
        _inflight_registered = True
    # Build source link from message for failed downloads
    source_link = ""
    if message and message.chat:
        chat_id_for_link = message.chat.id
        # For private chats (user bot), use username if available
        if hasattr(message.chat, 'username') and message.chat.username:
            source_link = f"https://t.me/{message.chat.username}/{message_id}"
        else:
            # For channels/supergroups, use c/ prefix
            # Remove -100 prefix for channels
            if str(chat_id_for_link).startswith("-100"):
                link_id = str(chat_id_for_link)[4:]
            else:
                link_id = str(chat_id_for_link)
            source_link = f"https://t.me/c/{link_id}/{message_id}"

    total_wait = 0
    # 9-23 重构（Jayinne 2小时下载被3秒抖动判死）：for→while，
    # retry 显式管理——stream ended early 断流走独立退避（不消耗
    # 3 次下载重试），其他异常照旧推进 retry。
    retry = -1
    while retry < 2:
        retry += 1
        # M-03: 断点续传 4 支处理（按 .temp 实际尺寸明确分流）
        _pyrogram_temp = (temp_file_name + ".temp") if temp_file_name else None
        _resume_attempted = False
        if _pyrogram_temp and os.path.exists(_pyrogram_temp):
            try:
                _temp_size = os.path.getsize(_pyrogram_temp)
            except OSError:
                _temp_size = 0

            if media_size > 0 and _temp_size == media_size:
                # Branch 1: .temp 已完整（严格 == media_size）→ 归位返回 SuccessDownload
                logger.info(
                    f"Message[{message_id}] {ui_file_name}: "
                    f".temp already complete ({_temp_size} bytes == media_size), finalizing"
                )
                await asyncio.sleep(0.5)
                _finalize_downloaded_file(_pyrogram_temp, file_name)
                return DownloadStatus.SuccessDownload, file_name, ""
            elif media_size > 0 and _temp_size > media_size:
                # Branch 2: .temp 超过 media_size → 判定损坏，删除后走全新下载
                logger.warning(
                    f"Message[{message_id}] {ui_file_name}: "
                    f".temp corrupted ({_temp_size} > {media_size}), removing for re-download"
                )
                try:
                    os.remove(_pyrogram_temp)
                except OSError as rm_err:
                    logger.warning(f"Message[{message_id}]: failed to remove oversized .temp: {rm_err}")
            elif 0 < _temp_size < _MB:
                # Branch 3: < 1MB 不足 MTProto 1MB 对齐块 → 直接回落全新 download_media（不误触发 NO_MEDIA）
                logger.debug(
                    f"Message[{message_id}] {ui_file_name}: "
                    f".temp size {_temp_size} < 1MB, falling back to full download"
                )
            elif _temp_size >= _MB:
                # Branch 4: 1MB <= size < media_size (或 media_size == 0) → 续传
                _resume_attempted = True
                try:
                    # 无条件刷新消息引用：上一轮的 message 对象引用可能已过期
                    message, _msg_deleted = await _safe_fetch_message(
                        client, message, composite_key=composite_key, task_id=node.task_id, label=ui_file_name
                    )
                    if _msg_deleted or message is None:
                        logger.error(f"Message[{message_id}] {ui_file_name}: 消息已被删除，终止续传")
                        error_message = "消息不存在或已被删除"
                        break
                    resume_res = await _resume_download_from_temp(
                        client, message, temp_file_name, media_size,
                        node, ui_file_name, task_start_time,
                    )
                    if resume_res is _ResumeResult.RESUMED:
                        _check_download_finish(media_size, temp_file_name, ui_file_name)
                        await asyncio.sleep(0.5)
                        _finalize_downloaded_file(temp_file_name, file_name)
                        logger.info(f"Message[{message_id}] {ui_file_name}: 断点续传完成（pre-loop）")
                        return DownloadStatus.SuccessDownload, file_name, ""
                    elif resume_res is _ResumeResult.NO_MEDIA:
                        # M-03: 仅处理 NO_MEDIA（修正原缩进死代码，绝不误伤 <1MB 回落）
                        logger.warning(
                            f"Message[{message_id}] {ui_file_name}: "
                            f"resume skipped (no media in refreshed message), "
                            f"temp preserved, retrying"
                        )
                        error_message = "续传跳过：刷新消息中无媒体"
                        _skip_retry = getattr(node, "_resume_skip_retries", 0) + 1
                        node._resume_skip_retries = _skip_retry
                        if _skip_retry > 6:
                            logger.error(
                                f"Message[{message_id}] {ui_file_name}: "
                                f"resume skipped x{_skip_retry}, giving up (temp preserved)"
                            )
                            error_message = "续传跳过超限（刷新消息中持续无媒体）"
                            break
                        await asyncio.sleep(RETRY_TIME_OUT)
                        retry -= 1  # 本轮不消耗下载重试
                        continue
                except pyrogram.StopTransmission:
                    logger.info(f"Message[{message_id}] {ui_file_name}: resume stopped/cancelled by user")
                    node.is_stop_transmission = True
                    return DownloadStatus.SkipDownload, None, ""
                except (
                    pyrogram.errors.exceptions.flood_420.FloodWait,
                    pyrogram.errors.FloodPremiumWait,
                ) as fw_err:
                    _raw_fw = max(1, int(getattr(fw_err, "value", 60) or 60))
                    _fw = min(_raw_fw + 5, 3600)
                    logger.warning(
                        f"Message[{message_id}] {ui_file_name}: "
                        f"resume FloodWait {_raw_fw}s (sleep {_fw}s) — no retry counted"
                    )
                    await _handle_authoritative_flood_wait(
                        _raw_fw,
                        f"续传 FloodWait {_raw_fw}s (msg {message_id})",
                        node=node,
                    )
                    await _heartbeat_sleep(_fw, composite_key, task_id=node.task_id)
                    retry -= 1
                    continue
                except pyrogram.errors.exceptions.bad_request_400.BadRequest as br_err:
                    if not _is_recoverable_bad_request(br_err):
                        logger.error(
                            f"Message[{message_id}] {ui_file_name}: "
                            f"permanent BadRequest during resume: {br_err}"
                        )
                        error_message = f"不可恢复的请求错误: {str(br_err)[:80]}"
                        break
                    # 续传后大小不符或引用过期 → 保留 temp 继续下一轮重试（补齐缺失的 continue）
                    logger.warning(f"Message[{message_id}]: resume pre-loop BadRequest ({br_err}), will retry")
                    error_message = "续传后大小不符或引用过期"
                    continue
                except Exception as resume_err:
                    # 关键：绝不回落到 client.download_media —— 保留 .temp 下一轮继续续传
                    logger.warning(
                        f"Message[{message_id}] {ui_file_name}: pre-loop resume failed: "
                        f"{type(resume_err).__name__}: {str(resume_err)[:100]}, "
                        f"retry with fresh reference (temp preserved)"
                    )
                    _err_str = str(resume_err)
                    _is_network_err = (
                        isinstance(resume_err, (ConnectionError, TimeoutError, OSError))
                        or "timed out" in _err_str.lower()
                        or "timeout" in _err_str.lower()
                        or "connection" in _err_str.lower()
                        or "flood" in _err_str.lower()
                    )
                    if _is_network_err:
                        _net_retry = getattr(node, "_resume_net_retries", 0) + 1
                        node._resume_net_retries = _net_retry
                        import re as _re
                        _fw_m = _re.search(
                            r"FLOOD_(?:PREMIUM_)?WAIT_(?:(\d+)|X).*?wait of (\d+) seconds?",
                            _err_str, _re.IGNORECASE,
                        )
                        if _fw_m:
                            _raw_fw = max(1, int(_fw_m.group(1) or _fw_m.group(2)))
                            _fw = min(_raw_fw + 5, 3600)
                            logger.warning(
                                f"Message[{message_id}] {ui_file_name}: "
                                f"resume FloodWait {_raw_fw}s (sleep {_fw}s) — no retry counted"
                            )
                            await _handle_authoritative_flood_wait(
                                _raw_fw,
                                f"续传 FloodWait {_raw_fw}s (msg {message_id})",
                                node=node,
                            )
                            await _heartbeat_sleep(_fw, composite_key, task_id=node.task_id)
                            retry -= 1
                            continue
                        _backoff = min(15 * (2 ** (_net_retry - 1)), 600)
                        logger.warning(
                            f"Message[{message_id}] {ui_file_name}: "
                            f"resume network error (retry {_net_retry}), "
                            f"backoff {_backoff}s (does NOT consume download retries)"
                        )
                        error_message = f"续传网络错误，退避{_backoff}秒"
                        await _heartbeat_sleep(_backoff, composite_key, task_id=node.task_id)
                        retry -= 1  # while 循环：本轮不消耗下载重试
                        continue
                    error_message = f"续传失败: {str(resume_err)[:60]}"
                    await asyncio.sleep(RETRY_TIME_OUT)
                    continue
        if _resume_attempted and _pyrogram_temp and os.path.exists(_pyrogram_temp) \
                and os.path.getsize(_pyrogram_temp) >= _MB:
            # 走到这里说明本轮续传没成功也没 continue 掉——保险拦截：
            # .temp >= 1MB 时永远不进入 client.download_media
            logger.warning(
                f"Message[{message_id}] {ui_file_name}: "
                f"skip download_media to protect .temp "
                f"({os.path.getsize(_pyrogram_temp)} bytes), retrying"
            )
            error_message = "保护断点，等待续传"
            _prot_retry = getattr(node, "_protect_retries", 0) + 1
            node._protect_retries = _prot_retry
            if _prot_retry > 6:
                logger.error(
                    f"Message[{message_id}] {ui_file_name}: "
                    f"protect-block x{_prot_retry}, giving up (temp preserved)"
                )
                error_message = "保护断点拦截超限（续传持续未完成）"
                break
            await asyncio.sleep(RETRY_TIME_OUT)
            retry -= 1  # 本轮不消耗下载重试
            continue
        try:
            temp_download_path = await client.download_media(
                message, file_name=temp_file_name,
                progress=update_download_status,
                progress_args=(message_id, ui_file_name, task_start_time, node, client),
            )
            if temp_download_path and isinstance(temp_download_path, str):
                _check_download_finish(media_size, temp_download_path, ui_file_name)
                await asyncio.sleep(0.5)
                _finalize_downloaded_file(temp_download_path, file_name)
                return DownloadStatus.SuccessDownload, file_name, ""
            else:
                # S-05: temp_download_path is None 时优先判断是否已被用户停止/取消，
                # 是则直接返回不再 3 连重试、不计入失败列表
                if (
                    node.is_stop_transmission
                    or is_task_cancelled(composite_key)
                    or is_task_cancelled(node.task_id)
                ):
                    logger.info(
                        f"Message[{message_id}] {ui_file_name}: "
                        f"download stopped/cancelled (returned None), exiting without retry"
                    )
                    node.is_stop_transmission = True
                    return DownloadStatus.SkipDownload, None, ""
                reason = "下载返回为空" if temp_download_path is None else f"下载返回类型异常: {type(temp_download_path).__name__}"
                logger.warning(
                    f"Message[{message_id}] {ui_file_name}: "
                    f"client.download_media returned {repr(temp_download_path)}, "
                    f"retry {retry + 1}/3"
                )
                error_message = reason
                await asyncio.sleep(RETRY_TIME_OUT)
                message, _msg_deleted = await _safe_fetch_message(
                    client, message, composite_key=composite_key, task_id=node.task_id, label=ui_file_name
                )
                if _msg_deleted or message is None:
                    logger.error(f"Message[{message_id}] {ui_file_name}: fetch_message returned None, message may be deleted")
                    error_message = "消息不存在或已被删除"
                    break
                if _check_timeout(retry, message_id):
                    logger.error(
                        f"Message[{message_id}] {ui_file_name}: "
                        f"download_media returned None/empty after 3 retries."
                    )
                    if error_message:
                        error_message = f"{error_message}（重试3次后失败）"
        except pyrogram.StopTransmission:
            logger.info(f"Message[{message_id}] {ui_file_name}: download stopped/cancelled by user")
            node.is_stop_transmission = True
            return DownloadStatus.SkipDownload, None, ""
        except pyrogram.errors.exceptions.bad_request_400.BadRequest as br_err:
            # S-05: 区分 FILE_REFERENCE_EXPIRED / 大小不符 与永久性 BadRequest
            if not _is_recoverable_bad_request(br_err):
                logger.error(
                    f"Message[{message_id}] {ui_file_name}: "
                    f"permanent BadRequest (no reconnect): {br_err}"
                )
                error_message = f"不可恢复的请求错误: {str(br_err)[:80]}"
                break
            # 断点续传：保留 .temp，刷新消息引用后从断点续传
            logger.warning(
                f"Message[{message_id}]: {_t('file reference expired, refetching')}... ({br_err})"
            )
            error_message = "文件引用过期"
            if not getattr(br_err, "_is_size_mismatch", False):
                runtime.inc_conn_errors(1)
                if await _maybe_reconnect_client():
                    error_message = "文件引用过期（触发客户端重连）"
            await asyncio.sleep(RETRY_TIME_OUT)
            message, _msg_deleted = await _safe_fetch_message(
                client, message, composite_key=composite_key, task_id=node.task_id, label=ui_file_name
            )
            if _msg_deleted or message is None:
                logger.error(f"Message[{message_id}] {ui_file_name}: fetch_message returned None (file ref expired), message may be deleted")
                error_message = "消息不存在或已被删除（文件引用过期）"
                break
            # 尝试从 pyrogram 断点文件（temp_file_name + ".temp"）续传
            if temp_file_name and os.path.exists(temp_file_name + ".temp"):
                try:
                    resume_res = await _resume_download_from_temp(
                        client, message, temp_file_name, media_size,
                        node, ui_file_name, task_start_time,
                    )
                    if resume_res is _ResumeResult.RESUMED:
                        _check_download_finish(media_size, temp_file_name, ui_file_name)
                        await asyncio.sleep(0.5)
                        _finalize_downloaded_file(temp_file_name, file_name)
                        logger.info(f"Message[{message_id}] {ui_file_name}: 断点续传完成")
                        return DownloadStatus.SuccessDownload, file_name, ""
                except pyrogram.StopTransmission:
                    logger.info(f"Message[{message_id}] {ui_file_name}: resume stopped/cancelled by user")
                    node.is_stop_transmission = True
                    return DownloadStatus.SkipDownload, None, ""
                except (
                    pyrogram.errors.exceptions.flood_420.FloodWait,
                    pyrogram.errors.FloodPremiumWait,
                ) as fw_err:
                    _raw_fw = max(1, int(getattr(fw_err, "value", 60) or 60))
                    _fw = min(_raw_fw + 5, 3600)
                    logger.warning(
                        f"Message[{message_id}] {ui_file_name}: "
                        f"BadRequest-inline resume FloodWait {_raw_fw}s (sleep {_fw}s) — no retry counted"
                    )
                    await _handle_authoritative_flood_wait(
                        _raw_fw,
                        f"续传 FloodWait {_raw_fw}s (msg {message_id})",
                        node=node,
                    )
                    await _heartbeat_sleep(_fw, composite_key, task_id=node.task_id)
                    retry -= 1
                    continue
                except pyrogram.errors.exceptions.bad_request_400.BadRequest:
                    # 续传后大小仍不符 → 下一轮 retry；temp 已保留
                    error_message = "文件引用过期（续传后大小仍不符）"
                    continue
                except Exception as resume_err:
                    logger.warning(
                        f"Message[{message_id}] {ui_file_name}: resume failed: "
                        f"{type(resume_err).__name__}: {str(resume_err)[:100]}, "
                        f"retry with fresh reference (temp preserved)"
                    )
                    _err_str = str(resume_err)
                    _is_network_err = (
                        isinstance(resume_err, (ConnectionError, TimeoutError, OSError))
                        or "timed out" in _err_str.lower()
                        or "timeout" in _err_str.lower()
                        or "connection" in _err_str.lower()
                        or "flood" in _err_str.lower()
                    )
                    if _is_network_err:
                        _net_retry = getattr(node, "_resume_net_retries", 0) + 1
                        node._resume_net_retries = _net_retry
                        _backoff = min(15 * (2 ** (_net_retry - 1)), 600)
                        error_message = f"续传网络错误，退避{_backoff}秒"
                        await _heartbeat_sleep(_backoff, composite_key, task_id=node.task_id)
                        retry -= 1
                        continue
                    error_message = f"续传失败: {str(resume_err)[:60]}"
                    await asyncio.sleep(RETRY_TIME_OUT)
            if _check_timeout(retry, message_id):
                logger.error(
                    f"Message[{message_id}]: {_t('file reference expired for 3 retries, download skipped.')}"
                )
                error_message = "文件引用过期（重试3次后失败）"
        except (pyrogram.errors.exceptions.flood_420.FloodWait,
                pyrogram.errors.FloodPremiumWait) as wait_err:
            total_wait += wait_err.value
            if total_wait > 600:
                logger.error(
                    f"Message[{message_id}]: {_t('FloodWait total timeout exceeded, download skipped.')}"
                )
                error_message = f"频率限制总超时，累计等待{total_wait}秒"
                break
            await _handle_authoritative_flood_wait(
                wait_err.value,
                f"download_media FloodWait {wait_err.value}s (msg {message_id})",
                node=node,
            )
            await _heartbeat_sleep(wait_err.value, composite_key, task_id=node.task_id)
            logger.info("Message[{}]: FlowWait {}s, waiting (total={}s)", message_id, wait_err.value, total_wait)
            error_message = f"频率限制，等待{wait_err.value}秒"
            _check_timeout(retry, message_id)
        except TypeError as type_err:
            # L15: Log real TypeError details with stack trace instead of misreporting as timeout
            _cleanup_temp_file(temp_file_name)
            logger.warning(
                f"Message[{message_id}] {ui_file_name}: unexpected TypeError ({type_err}), "
                f"retrying after {RETRY_TIME_OUT}s (retry {retry + 1}/3)",
                exc_info=True,
            )
            error_message = f"类型错误: {str(type_err)[:80]}"
            await asyncio.sleep(RETRY_TIME_OUT)
            if _check_timeout(retry, message_id):
                logger.error(
                    f"Message[{message_id}] {ui_file_name}: TypeError persisted after 3 retries: {type_err}"
                )
                error_message = f"类型错误（重试3次后失败）: {str(type_err)[:60]}"
        except TimeoutError as e:
            _cleanup_temp_file(temp_file_name)
            backoff = [60, 120, 300][min(retry, 2)]
            # V2: TimeoutError NEVER pollutes _unified_flood_wait; single timeout NEVER notifies.
            set_network_backoff(backoff + 5, f"连接超时 (msg {message_id})")
            consecutive_timeouts = record_timeout_error(f"download_media timeout (msg {message_id})")
            runtime.inc_conn_errors(1)
            if await _maybe_reconnect_client():
                backoff = 5  # Short backoff ONLY when an actual reconnect succeeded
            if consecutive_timeouts >= 3 and node and node.bot:
                target_uid = getattr(node, "reply_chat_id", 0) or getattr(node, "from_user_id", 0)
                if target_uid:
                    try:
                        from module.notify import throttle_notifier
                        await throttle_notifier.notify_timeout(
                            node.bot,
                            target_uid,
                            backoff,
                            consecutive=consecutive_timeouts,
                        )
                    except Exception:
                        pass
            await _heartbeat_sleep(backoff, composite_key, task_id=node.task_id)
            _refreshed, _msg_deleted = await _safe_fetch_message(
                client, message, composite_key=composite_key, task_id=node.task_id, label=ui_file_name, node=node
            )
            if _msg_deleted or _refreshed is None:
                logger.error(f"Message[{message_id}] {ui_file_name}: fetch_message returned None after timeout, message may be deleted")
                error_message = "消息不存在或已被删除（超时刷新）"
                break
            message = _refreshed
            error_message = f"网络/代理连接超时（等待{backoff}秒后重试）"
        except OSError as e:
            _cleanup_temp_file(temp_file_name)
            err_str = str(e).lower()
            if "timed out" in err_str or "timeout" in err_str:
                backoff = [60, 120, 300][min(retry, 2)]
                set_network_backoff(backoff + 5, f"连接超时 (msg {message_id})")
                consecutive_timeouts = record_timeout_error(f"download_media os timeout (msg {message_id})")
            else:
                backoff = [10, 60, 300][min(retry, 2)]
                consecutive_timeouts = 0
            runtime.inc_conn_errors(1)
            if await _maybe_reconnect_client():
                backoff = 5  # Short backoff ONLY when an actual reconnect succeeded
            if consecutive_timeouts >= 3 and node and node.bot:
                target_uid = getattr(node, "reply_chat_id", 0) or getattr(node, "from_user_id", 0)
                if target_uid:
                    try:
                        from module.notify import throttle_notifier
                        await throttle_notifier.notify_timeout(
                            node.bot,
                            target_uid,
                            backoff,
                            consecutive=consecutive_timeouts,
                        )
                    except Exception:
                        pass
            logger.warning(
                f"Message[{message_id}] {ui_file_name}: connection error ({type(e).__name__}), "
                f"retry {retry + 1}/3 after {backoff}s backoff"
            )
            error_message = f"连接错误: {str(e)[:80]}"
            await _heartbeat_sleep(backoff, composite_key, task_id=node.task_id)
            message, _msg_deleted = await _safe_fetch_message(
                client, message, composite_key=composite_key, task_id=node.task_id, label=ui_file_name
            )
            if _msg_deleted or message is None:
                logger.error(f"Message[{message_id}] {ui_file_name}: fetch_message returned None after connection error")
                error_message = "连接错误后消息不可用"
                break
            if _check_timeout(retry, message_id):
                logger.error(
                    f"Message[{message_id}] {ui_file_name}: connection failed after 3 retries"
                )
                error_message = f"连接错误（重试3次后失败）"
        except Exception as e:
            _cleanup_temp_file(temp_file_name)
            error_str = str(e)
            if "doesn't contain any downloadable media" in error_str:
                logger.warning(
                    f"Message[{message_id}] {ui_file_name}: stale file reference "
                    f"(no downloadable media), refreshing message (retry {retry + 1}/3)"
                )
                error_message = "文件引用过期，正在刷新消息"
                await asyncio.sleep(RETRY_TIME_OUT)
                message, _msg_deleted = await _safe_fetch_message(
                    client, message, composite_key=composite_key, task_id=node.task_id, label=ui_file_name
                )
                if _msg_deleted or message is None:
                    logger.error(f"Message[{message_id}] {ui_file_name}: fetch_message returned None (stale file ref)")
                    error_message = "文件引用过期且消息不可用"
                    break
                if _check_timeout(retry, message_id):
                    logger.error(
                        f"Message[{message_id}] {ui_file_name}: "
                        f"still no downloadable media after 3 retries with message refresh"
                    )
                    error_message = "文件引用过期（刷新消息后重试3次仍失败）"
                continue
            logger.error(
                f"Message[{message_id}]: "
                f"{_t('could not be downloaded due to following exception')}:\n[{e}].",
                exc_info=True,
            )
            _unknown_retries = getattr(node, "_unknown_err_retries", 0) + 1
            node._unknown_err_retries = _unknown_retries
            if _unknown_retries <= 1 and retry < 2:
                logger.warning(
                    f"Message[{message_id}] {ui_file_name}: "
                    f"unknown exception, retrying once before giving up "
                    f"(temp preserved, {_unknown_retries}/1)"
                )
                error_message = f"下载异常（重试{_unknown_retries}/1）: {error_str[:80]}"
                await asyncio.sleep(RETRY_TIME_OUT)
                message, _msg_deleted = await _safe_fetch_message(
                    client, message, composite_key=composite_key, task_id=node.task_id, label=ui_file_name
                )
                if _msg_deleted or message is None:
                    logger.error(f"Message[{message_id}] {ui_file_name}: fetch_message returned None (unknown exception), message may be deleted")
                    error_message = "消息不存在或已被删除"
                    break
                continue
            error_message = f"下载异常: {error_str[:100]}"
            break
    # M-03: 失败前检查 temp_file_name 与 temp_file_name + ".temp" 是否恰好 == media_size，
    # 若完整则归位并返回 SuccessDownload（修正原返回 SkipDownload 的 Bug）
    if temp_file_name and media_size > 0:
        for _cand in (temp_file_name, temp_file_name + ".temp"):
            if os.path.exists(_cand):
                try:
                    temp_size = os.path.getsize(_cand)
                except OSError:
                    continue
                if temp_size == media_size:
                    try:
                        _finalize_downloaded_file(_cand, file_name)
                        logger.info(
                            f"Message[{message_id}] {ui_file_name}: "
                            f"下载实际已完成(temp {temp_size}字节)，已归位"
                        )
                        return DownloadStatus.SuccessDownload, file_name, ""
                    except Exception as e:
                        logger.warning(f"Message[{message_id}]: 移动已完成文件失败: {e}")
    _cleanup_temp_file(temp_file_name)
    # 场景2: 目标文件已存在（可能被并发任务或之前的成功下载写入）
    if file_name and _is_exist(file_name):
        file_size = os.path.getsize(file_name)
        if media_size > 0 and file_size >= media_size:
            logger.info(f"Message[{message_id}] {ui_file_name}: 文件已存在({file_size}字节)，标记为跳过")
            node.skip_reason = "file_exists"
            return DownloadStatus.SkipDownload, None, ""
    # Log the specific failure reason before returning
    final_reason = error_message or "下载失败（未知原因）"
    logger.warning(f"Message[{message_id}] {ui_file_name}: download failed after 3 retries, reason: {final_reason}")
    return DownloadStatus.FailedDownload, None, final_reason


def _load_config():
    """Load config"""
    app.load_config()


def _check_config() -> bool:
    """Check config"""
    print_meta(logger)
    try:
        _load_config()

        logger.add(
            os.path.join(app.log_file_path, "tdl.log"),
            rotation="10 MB",
            retention="30 days",
            level=app.log_level,
        )

        logger.add(
            os.path.join(app.log_file_path, "download.log"),
            rotation="10 MB",
            retention="30 days",
            level=app.log_level,
            format="{time:YYYY-MM-DD HH:mm:ss.SSS} | {level:<8} | {name}:{function}:{line} - {message}",
        )

        init_storage(app.config)
        try:
            init_dedupe(app.config)
        except Exception as dedupe_err:
            logger.warning(f"Dedupe initialization warning (fail-open): {dedupe_err}")
        load_downloads(force=True)
    except StorageStartupError as e:
        logger.error(f"Storage initialization failed (fail_fast): {e}")
        return False
    except Exception as e:
        logger.exception(f"load config error: {e}")
        return False
    return True


async def worker(client: pyrogram.client.Client):
    """Work for download task

    9-24 watchdog 降级版：download_task 在独立 Task 中执行，worker 每 30s
    检查 _task_heartbeat。静默限速(S1)/断流退避(S2)造成的长时间无进度
    只记告警日志（5min 限频），不 cancel——保持任务持续挂起下载。
    仅当 30 分钟(_ZOMBIE_TIMEOUT) 无任何进度时才认定协程僵尸挂死
    （无异常抛出的真死 TCP），cancel 后走重连+requeue 续传。
    """
    from module.download_stat import (
        _TASK_HEARTBEAT_TIMEOUT, get_task_heartbeat_age, clear_task_heartbeat,
    )
    global _live_workers, _spawning_workers, _target_workers, _worker_exit_signal
    with _worker_pool_lock:
        _live_workers += 1
        if _spawning_workers > 0:
            _spawning_workers -= 1
    try:
        while app.is_running:
            _counted = False
            try:
                logger.info(f"Worker waiting for queue item...")
                item = await queue.get()
                # 动态缩容：哨兵 None 唤醒 → 若自己是多余的 worker 则退出
                if item is None:
                    with _worker_pool_lock:
                        target = max(1, _target_workers)
                        if _worker_exit_signal and _live_workers > target:
                            logger.info("Worker exiting (pool scale-down)")
                            return
                        if _live_workers + _spawning_workers <= target:
                            _worker_exit_signal = False
                    continue
                message = item[0]
                node: TaskNode = item[1]
                runtime.active_downloads += 1  # M1: 共享运行态并发计数 +1
                _counted = True
                logger.info(f"Worker picked up message {message.id} from chat {node.chat_id} for task {node.task_id_display} (active={runtime.active_downloads})")
                _requeued = False
                if node.task_id:
                    from module.bot import _bot
                    _bot._in_queue.discard(node.task_id)
                    update_download_state(node.task_id, "downloading")
                if node.is_stop_transmission:
                    if getattr(node, "bot", None) and not getattr(node, "final_notified", False):
                        try:
                            from module.notify import TaskPhase, task_notifier
                            await task_notifier.refresh_task_card(
                                node, force=True, force_phase=TaskPhase.CANCELLED
                            )
                        except Exception:
                            pass
                    continue

                target_client = node.client if node.client else client
                composite_key = f"{node.chat_id}_{message.id}"
                # pickup 即 seed 心跳（composite_key + task_id 双维度，S-11）
                try:
                    touch_task_heartbeat(composite_key, task_id=node.task_id)
                except Exception:
                    pass

                dl_task = asyncio.create_task(
                    download_task(target_client, message, node)
                )
                dl_task_start = time.time()
                _ZOMBIE_TIMEOUT = 1800  # 30min：僵尸协程兜底
                _last_warn = 0.0
                watchdog_triggered = False
                try:
                    while not dl_task.done():
                        done, _ = await asyncio.wait({dl_task}, timeout=30)
                        if dl_task in done:
                            break
                        age = get_task_heartbeat_age(composite_key)
                        if age > _TASK_HEARTBEAT_TIMEOUT:
                            now = time.time()
                            if now - _last_warn >= 300:
                                logger.warning(
                                    f"Worker: task {node.task_id_display} (msg {message.id}) "
                                    f"no progress for {int(age)}s — likely silent throttle "
                                    f"(S1), keep waiting (no cancel)"
                                )
                                _last_warn = now
                            if age > _ZOMBIE_TIMEOUT:
                                logger.error(
                                    f"Worker: task {node.task_id_display} (msg {message.id}) "
                                    f"no progress for {int(age)}s (>{_ZOMBIE_TIMEOUT}s zombie "
                                    f"threshold), cancelling — coroutine hung with no exception"
                                )
                                dl_task.cancel()
                                watchdog_triggered = True
                                break
                    await dl_task
                    _watchdog_retry_count.pop(node.task_id, None)
                except asyncio.CancelledError:
                    if watchdog_triggered:
                        logger.warning(
                            f"Worker: task {node.task_id_display} cancelled by zombie watchdog"
                        )
                        runtime.inc_conn_errors(3)
                        reconnect_ok = await _maybe_reconnect_client(force=True)
                        retry_count = _watchdog_retry_count.get(node.task_id, 0)
                        if reconnect_ok and retry_count < _MAX_WATCHDOG_RETRIES:
                            _watchdog_retry_count[node.task_id] = retry_count + 1
                            logger.info(
                                f"Worker: requeue task {node.task_id_display} "
                                f"(retry {retry_count + 1}/{_MAX_WATCHDOG_RETRIES}) after zombie cancel + reconnect"
                            )
                            await _reset_task_for_retry(node, message)
                            clear_task_heartbeat(composite_key)
                            await _requeue_item(message, node)
                            _requeued = True
                            continue
                        else:
                            if not reconnect_ok:
                                err_msg = "任务僵死被watchdog取消（重连失败）"
                            else:
                                err_msg = f"任务僵死被watchdog取消（重试{_MAX_WATCHDOG_RETRIES}次后仍失败）"
                            logger.warning(
                                f"Worker: moving task {node.task_id_display} to failed: {err_msg}"
                            )
                            _move_task_to_failed(node, message, err_msg)
                    else:
                        # M-07: Distinguish shutdown / worker cancellation from unexpected dl_task cancellation
                        cur_task = asyncio.current_task()
                        worker_cancelling = (
                            not app.is_running
                            or (cur_task is not None and getattr(cur_task, "cancelling", lambda: 0)() > 0)
                        )
                        if worker_cancelling:
                            if not dl_task.done():
                                dl_task.cancel()
                            raise
                        # Unexpected inner task cancellation while app is running: reconnect & requeue without killing worker
                        logger.warning(
                            f"Worker: unexpected CancelledError for task {node.task_id_display}, "
                            f"reconnecting and requeuing without killing worker"
                        )
                        runtime.inc_conn_errors(3)
                        reconnect_ok = await _maybe_reconnect_client(force=True)
                        await _reset_task_for_retry(node, message)
                        clear_task_heartbeat(composite_key)
                        if not reconnect_ok:
                            await asyncio.sleep(60)
                        if message:
                            await _requeue_item(message, node)
                        _requeued = True
                        continue
                finally:
                    clear_task_heartbeat(composite_key)
            except Exception as e:
                logger.exception(f"Worker exception for task {getattr(node, 'task_id_display', '?')}: {e}")
                error_str = str(e)
                _is_flood = isinstance(
                    e,
                    (
                        pyrogram.errors.exceptions.flood_420.FloodWait,
                        pyrogram.errors.FloodPremiumWait,
                    ),
                )
                if _is_flood:
                    wait_val = max(1, int(getattr(e, "value", 60) or 60))
                    capped = min(wait_val, 600)
                    await _handle_authoritative_flood_wait(
                        wait_val,
                        f"Worker FloodWait {wait_val}s ({getattr(node, 'task_id_display', '?')})",
                        node=node,
                    )
                    logger.warning(
                        f"Worker: FloodWait {wait_val}s for {node.task_id_display}, "
                        f"sleeping {capped}s then requeue (NOT failing)"
                    )
                    await _reset_task_for_retry(node, message)
                    clear_task_heartbeat(f"{node.chat_id}_{message.id}" if message else "")
                    await asyncio.sleep(capped)
                    if message:
                        await _requeue_item(message, node)
                    _requeued = True
                    continue
                if _is_worker_network_error(e):
                    runtime.inc_conn_errors(3)
                    reconnect_ok = await _maybe_reconnect_client(force=True)
                    if reconnect_ok:
                        _watchdog_retry_count.pop(node.task_id, None)
                        logger.info(
                            f"Worker: requeue task {node.task_id_display} "
                            f"after network exception + reconnect"
                        )
                        await _reset_task_for_retry(node, message)
                        clear_task_heartbeat(f"{node.chat_id}_{message.id}" if message else "")
                        if message:
                            await _requeue_item(message, node)
                        _requeued = True
                        continue
                    logger.warning(
                        f"Worker: reconnect failed for {node.task_id_display}, "
                        f"backoff 60s then requeue (temp preserved, NOT failing)"
                    )
                    await _reset_task_for_retry(node, message)
                    clear_task_heartbeat(f"{node.chat_id}_{message.id}" if message else "")
                    await asyncio.sleep(60)
                    if message:
                        await _requeue_item(message, node)
                    _requeued = True
                    continue
                _move_task_to_failed(node, message, f"Worker异常: {error_str[:80]}")
            finally:
                if _counted:
                    runtime.active_downloads -= 1
    finally:
        with _worker_pool_lock:
            _live_workers -= 1


async def download_chat_task(
    client: pyrogram.Client,
    chat_download_config: ChatDownloadConfig,
    node: TaskNode,
    start_offset_id: Optional[int] = None,
    is_config_chat: bool = False,
):
    """Download all task"""
    offset_id = (
        start_offset_id
        if start_offset_id is not None
        else chat_download_config.last_read_message_id
    )
    messages_iter = get_chat_history_v2(
        client, node.chat_id, limit=node.limit,
        max_id=node.end_offset_id, offset_id=offset_id, reverse=True,
    )
    chat_download_config.node = node
    if chat_download_config.ids_to_retry:
        logger.info(f"{_t('Downloading files failed during last run')}...")
        try:
            skipped_messages: list = await asyncio.wait_for(
                client.get_messages(
                    chat_id=node.chat_id, message_ids=chat_download_config.ids_to_retry
                ),
                timeout=120,
            )
        except asyncio.TimeoutError:
            logger.error(
                f"download_chat_task: get_messages timeout (120s) for {len(chat_download_config.ids_to_retry)} "
                f"retry messages in chat {node.chat_id}, skipping retry this run"
            )
            skipped_messages = []
        for message in skipped_messages:
            await add_download_task(message, node)

    scanned_count = 0
    async for message in messages_iter:
        # 让出控制权，避免阻塞 handler
        await asyncio.sleep(0)
        scanned_count += 1

        # Cache chat title from message
        if message and message.chat:
            chat_title = getattr(message.chat, 'title', None) or getattr(message.chat, 'first_name', None)
            if chat_title:
                set_chat_title(message.chat.id, chat_title)
        meta_data = MetaData()
        caption = message.caption
        if caption:
            app.set_raw_caption_name(node.chat_id, message.media_group_id, caption)
            caption = validate_title(caption)
            app.set_caption_name(node.chat_id, message.media_group_id, caption)
        else:
            caption = app.get_caption_name(node.chat_id, message.media_group_id)
        set_meta_data(meta_data, message, caption)
        if app.need_skip_message(chat_download_config, message.id):
            continue
        if app.exec_filter(chat_download_config, meta_data):
            if message.media:  # Only add to download queue if message has media
                # Batch/config precheck (protected forwards with upload_telegram_chat_id are globally exempt)
                _precheck_skipped = False
                if not getattr(node, "upload_telegram_chat_id", None) and not getattr(node, "bypass_dedupe", False):
                    try:
                        _cand = extract_media_candidate(
                            message,
                            app=app,
                            chat_id=node.chat_id,
                            chat_title=getattr(node, "source_chat_title", "") or "",
                            task_id=node.task_id if isinstance(node.task_id, int) else None,
                            display_id=getattr(node, "task_id_display", "") or "",
                        )
                        if _cand is not None:
                            _dres = get_dedupe_service().precheck(
                                _cand,
                                bypass_dedupe=False,
                                is_protected_forward=False,
                                exclude_task_id=node.task_id,
                            )
                            if _dres.should_skip:
                                _precheck_skipped = True
                                node.download_status[message.id] = DownloadStatus.SkipDownload
                                node.total_task += 1
                                node.stat(DownloadStatus.SkipDownload)
                                node.skip_reason = _dres.reason
                                node.dedupe_meta = _dres.to_meta_dict()
                                _slink = _build_message_source_link(node, message, message.id)
                                get_storage().mark_skipped(
                                    None,
                                    chat_id=node.chat_id,
                                    msg_id=message.id,
                                    display_id=getattr(node, "task_id_display", "") or str(node.task_id),
                                    file_name=resolve_candidate_display_name(_cand),
                                    save_path=_cand.rel_path or _cand.raw_file_name or "",
                                    total_size=_cand.file_size,
                                    chat_title=getattr(node, "source_chat_title", "") or _cand.chat_title or "",
                                    source_link=_slink,
                                    from_user_id=getattr(node, "from_user_id", "") or "",
                                    skip_reason=_dres.reason,
                                    dedupe_meta=_dres.to_meta_dict(),
                                    reply_message_id=getattr(node, "reply_message_id", 0) or 0,
                                    reply_chat_id=getattr(node, "reply_chat_id", 0) or 0,
                                )
                    except Exception as pre_err:
                        logger.warning(f"download_chat_task dedupe precheck error (fail-open) msg={message.id}: {pre_err}")
                if not _precheck_skipped:
                    await add_download_task(message, node)
        else:
            node.download_status[message.id] = DownloadStatus.SkipDownload
            if message.media_group_id:
                await upload_telegram_chat(client, node.upload_user, app, node, message, DownloadStatus.SkipDownload)
        # Update task progress for crash recovery (non-config bot tasks only)
        if not is_config_chat and node.task_id:
            update_task_progress(node.task_id, message.id)
        chat_download_config.last_read_message_id = max(
            chat_download_config.last_read_message_id, message.id
        )
        # L-05(4): Use scanned_count % 200 and only persist config for config channels
        if is_config_chat and scanned_count % 200 == 0:
            app.update_config(immediate=True)
    # 扫描结束后仅配置频道保存最终位置，确保重启时从正确位置继续
    chat_download_config.need_check = True
    chat_download_config.total_task = node.total_task
    node.is_running = True
    if is_config_chat:
        app.update_config(immediate=True)
    elif node.bot:
        from module.notify import TaskPhase, task_notifier
        if node.is_stop_transmission:
            await task_notifier.refresh_task_card(
                node, force=True, force_phase=TaskPhase.CANCELLED
            )
            if node.total_task == 0:
                try:
                    from module.bot import _bot
                    from module.task_store import complete_task as _ct
                    _ct(node.task_id)
                    _bot.remove_task_node(node.task_id)
                except Exception:
                    pass
        elif node.total_task == 0:
            # 批量/受保护转发范围内 0 条匹配媒体：补发终态卡并清理任务，避免残留 1 小时
            await task_notifier.refresh_task_card(
                node, force=True, force_phase=TaskPhase.EMPTY
            )
            try:
                from module.bot import _bot
                from module.task_store import complete_task as _ct
                _ct(node.task_id)
                _bot.remove_task_node(node.task_id)
            except Exception:
                pass
        elif node.is_finish():
            # 所有条目在预检阶段即全部跳过（未入 worker 队列）：立即发送终态 SKIPPED 卡并清理父任务
            from module.pyrogram_extension import report_bot_status
            try:
                await report_bot_status(node.bot, node, immediate_reply=True)
            except Exception as e:
                logger.warning(f"Failed to send all-skipped final bot status for task {node.task_id}: {e}")
            try:
                from module.bot import _bot
                from module.task_store import complete_task as _ct
                _ct(node.task_id)
                _bot.remove_task_node(node.task_id)
            except Exception:
                pass
        else:
            await task_notifier.refresh_task_card(node, force=True)


async def download_all_chat(client: pyrogram.Client):
    """Download All chat"""
    for key, value in app.chat_download_config.items():
        value.node = TaskNode(chat_id=key, task_id_display=f"config-{key}")
        try:
            # M-10: Explicitly pass start_offset_id = last_read_message_id + 1 when > 0
            start_offset = (
                value.last_read_message_id + 1 if value.last_read_message_id > 0 else 0
            )
            await download_chat_task(
                client,
                value,
                value.node,
                start_offset_id=start_offset,
                is_config_chat=True,
            )
        except Exception as e:
            logger.warning(f"Download {key} error: {e}")
        finally:
            value.need_check = True


async def run_until_all_task_finish():
    """Normal download"""
    while True:
        finish = all(value.need_check and value.total_task == value.finish_task for _, value in app.chat_download_config.items())
        if (not app.bot_token and finish) or app.restart_program:
            break
        await asyncio.sleep(1)


def _exec_loop():
    """Exec loop"""
    app.loop.run_until_complete(run_until_all_task_finish())


async def start_server(client: pyrogram.Client):
    """Start the server"""
    runtime.main_client = client
    await client.start()


async def _do_reconnect_client() -> bool:
    """Actual reconnect execution body (always invoked via Single-Flight _reconnect_client).

    Preserves 9-23 create_task + asyncio.Event hard timeout semantics for stop()/start(),
    tracks _pending_stop_task so start() never races an unfinished stop(), and releases
    session/storage handles safely without deleting SQLite journal/WAL files (M-07).
    """
    global _pending_stop_task
    client = runtime.main_client
    if client is None:
        logger.error("Cannot reconnect: no client reference")
        return False

    # Refuse to run start() while a previous timed-out stop_task is still alive
    if _pending_stop_task is not None and not _pending_stop_task.done():
        logger.warning("Previous stop_task still running — waiting up to 5s before reconnecting")
        done, _ = await asyncio.wait({_pending_stop_task}, timeout=5)
        if _pending_stop_task not in done:
            logger.error("Previous stop_task still hung — refusing to start() to avoid killing new connection")
            return False
        _pending_stop_task = None

    logger.warning("Client auto-reconnect: stop()...")
    stop_done = asyncio.Event()
    stop_task = asyncio.create_task(client.stop())

    def _stop_finished(_t=None):
        stop_done.set()

    stop_task.add_done_callback(_stop_finished)
    try:
        await asyncio.wait_for(stop_done.wait(), timeout=30)
        try:
            stop_task.result()
        except Exception as e:
            logger.warning(f"client.stop() during reconnect failed (continuing): {e}")
            client.is_connected = False
            _force_release_session_lock(client)
    except asyncio.TimeoutError:
        logger.error(
            "client.stop() not finished within 30s (hard timeout) — "
            "abandoning reconnect, returning False (workers stay alive)"
        )
        _pending_stop_task = stop_task
        client.is_connected = False
        _force_release_session_lock(client)
        return False  # 关键：不执行 start()，避免迟到 stop() 杀新连接
    except Exception as e:
        logger.error(f"reconnect stop-phase interrupted: {e}, abandoning")
        if not stop_task.done():
            _pending_stop_task = stop_task
        client.is_connected = False
        _force_release_session_lock(client)
        return False

    logger.warning("Client auto-reconnect: start()...")
    start_done = asyncio.Event()
    start_task = asyncio.create_task(client.start())

    def _start_finished(_t=None):
        start_done.set()

    start_task.add_done_callback(_start_finished)
    try:
        await asyncio.wait_for(start_done.wait(), timeout=30)
        try:
            start_task.result()
        except asyncio.TimeoutError:
            raise
        except Exception as e:
            error_str = str(e)
            if "database is locked" in error_str:
                logger.warning("client.start() failed with database is locked, forcing release and retrying...")
                _force_release_session_lock(client)
                retry_done = asyncio.Event()
                retry_task = asyncio.create_task(client.start())
                retry_task.add_done_callback(lambda _t: retry_done.set())
                try:
                    await asyncio.wait_for(retry_done.wait(), timeout=30)
                    retry_task.result()
                    logger.success("Client reconnected successfully on retry — fresh TCP session established")
                    runtime.reset_conn_errors()
                    return True
                except Exception as e2:
                    logger.error(f"client.start() retry also failed: {e2}")
                    return False
            logger.error(f"client.start() during reconnect failed: {e}")
            return False
        logger.success("Client reconnected successfully — fresh TCP session established")
        runtime.reset_conn_errors()
        return True
    except asyncio.TimeoutError:
        logger.error(
            "client.start() not finished within 30s (hard timeout) — "
            "abandoning reconnect, returning False"
        )
        return False


async def _reconnect_client() -> bool:
    """Single-Flight reconnect entry point (M-07).

    Concurrent callers share the exact same in-flight reconnect task via
    asyncio.shield() instead of running back-to-back stop()/start() cycles.
    """
    global _reconnect_inflight_task
    if _reconnect_inflight_task is not None and not _reconnect_inflight_task.done():
        logger.debug("Reconnect already in-flight — awaiting shared Single-Flight result")
        return await asyncio.shield(_reconnect_inflight_task)

    task = asyncio.create_task(_do_reconnect_client())
    _reconnect_inflight_task = task
    try:
        return await asyncio.shield(task)
    finally:
        if _reconnect_inflight_task is task and task.done():
            _reconnect_inflight_task = None


def _force_release_session_lock(client):
    """Safely release Pyrogram session TCP & SQLite handles without deleting SQLite files (M-07).

    1. Close MTProto session TCP connection first (unblocks hung stop_task)
    2. Rollback & close storage SQLite connection (prevents 'database is locked')
    3. Reset client flags so next start() re-opens cleanly
    """
    try:
        # 1. Close MTProto session TCP connection first to help unblock any hung stop()
        session = getattr(client, "session", None)
        if session:
            try:
                conn = getattr(session, "connection", None)
                if conn:
                    try:
                        conn.close()
                    except Exception:
                        pass
            except Exception:
                pass
            client.session = None

        # 2. Rollback and close storage SQLite connection (holds EXCLUSIVE lock)
        storage = getattr(client, "storage", None)
        if storage and getattr(storage, "conn", None):
            try:
                storage.conn.rollback()
            except Exception:
                pass
            try:
                storage.conn.close()
                logger.info("Closed storage SQLite connection")
            except Exception:
                pass
            storage.conn = None

        # 3. Reset client internal flags for clean restart
        client.is_initialized = False
        client.is_connected = False
        logger.info("Reset client session/storage/flags for clean restart")
    except Exception as e:
        logger.warning(f"Failed to release session lock: {e}")


async def _maybe_reconnect_client(force=False) -> bool:
    """Check if consecutive connection errors warrant a Single-Flight client reconnect (M-07).

    Returns True ONLY when a client reconnect actually succeeded; returns False when
    the error threshold is not reached, cooldown suppressed reconnect, or reconnect failed.
    """
    if _reconnect_inflight_task is not None and not _reconnect_inflight_task.done():
        logger.debug("Reconnect already in progress — sharing Single-Flight result")
        return await asyncio.shield(_reconnect_inflight_task)

    if runtime.client_conn_errors["count"] < _CLIENT_RECONNECT_THRESHOLD and not force:
        return False

    now = time.time()
    if not force and now - _client_last_reconnect["time"] < _CLIENT_RECONNECT_COOLDOWN:
        logger.debug(
            f"Reconnect cooldown active ({int(_CLIENT_RECONNECT_COOLDOWN - (now - _client_last_reconnect['time']))}s remaining), skipping"
        )
        return False

    logger.warning(
        f"Client connection errors reached {runtime.client_conn_errors['count']} "
        f"(threshold {_CLIENT_RECONNECT_THRESHOLD}) — triggering auto-reconnect"
    )
    _client_last_reconnect["time"] = now
    success = await _reconnect_client()
    if not success:
        _client_last_reconnect["time"] = now - _CLIENT_RECONNECT_COOLDOWN + 60
        return False
    global_throttle_state.on_grace_reset("reconnect")
    return True


async def _run_global_throttle_tick(now: Optional[float] = None):
    """Execute one global 5s rate-limit V2 evaluation & dispatch at most 1:1 global notice."""
    from module.notify import throttle_notifier
    from module.pin_status import throttle_pin_manager

    ts_now = time.time() if now is None else float(now)
    flood_active = is_flood_wait_active()
    global_paused = get_download_state() == DownloadState.StopDownload
    notify_on = getattr(app, "notify_enabled", True)

    bot_obj, chat_id = global_throttle_state.resolve_notify_target(runtime)

    decision = global_throttle_state.evaluate(
        ts_now,
        flood_active=flood_active,
        global_paused=global_paused,
    )

    # 旁路观察：仅在状态切换点发送/编辑/撤销置顶卡（稳态严格 no-op，不做周期性 edit）
    pin_act = "noop"
    if bot_obj is not None and chat_id:
        try:
            pin_act = await throttle_pin_manager.sync_state(
                bot_obj,
                chat_id,
                flood_snapshot=get_flood_wait_snapshot(now=ts_now),
                throttle_snapshot=global_throttle_state.get_snapshot(now=ts_now),
                flood_min_notify_sec=global_throttle_state.config.flood_wait_notify_min_sec,
                action_hint=decision.action,
                exit_avg_kbps=decision.avg_kbps if decision.action == "exit" else 0.0,
                notify_enabled=notify_on,
            )
        except Exception as exc:
            logger.debug(f"Global throttle tick pin status sync error: {exc}")

    # Authoritative FloodWait 420 ended -> send independent FloodWait recovery if notified
    if not flood_active and throttle_notifier.flood_active:
        if pin_act == "recovering" or not notify_on:
            throttle_notifier.flood_active = False
            throttle_notifier.flood_tg_notified = False
            throttle_notifier.flood_cooldown_until = 0.0
        else:
            try:
                await throttle_notifier.notify_flood_recovered_if_active(bot_obj, chat_id)
            except Exception as exc:
                logger.debug(f"Global throttle tick flood recovery error: {exc}")

    if decision.action == "idle_reset":
        throttle_notifier.clear_silent_state()
        return decision

    if decision.action == "enter" and decision.should_notify:
        pin_replaced_enter = (
            throttle_pin_manager.config.replace_enter_notify
            and pin_act in ("pinned", "edited", "degraded")
        )
        if pin_replaced_enter:
            global_throttle_state.mark_enter_notified(now=ts_now)
            if pin_act == "degraded":
                throttle_notifier.silent_active = True
                throttle_notifier.silent_tg_notified = True
                throttle_notifier.silent_last_chat_id = chat_id
        elif notify_on and bot_obj is not None and chat_id:
            try:
                sent = await throttle_notifier.notify_silent_enter(
                    bot_obj,
                    chat_id,
                    trigger_reason=decision.trigger_reason,
                    avg_kbps=decision.avg_kbps,
                    window_bytes=decision.window_bytes,
                    window_sec=decision.window_sec,
                    no_progress_sec=decision.no_progress_sec,
                    active_tasks=decision.active_tasks,
                    starved_tasks=decision.starved_tasks,
                    starve_ratio=decision.starve_ratio,
                    task_starvation_sustain=decision.task_starvation_sustain,
                )
                if sent:
                    global_throttle_state.mark_enter_notified(now=ts_now)
            except Exception as exc:
                logger.debug(f"Global throttle tick enter notify error: {exc}")
    elif decision.action == "exit" and decision.should_notify:
        if pin_act == "recovering" or not notify_on:
            throttle_notifier.clear_silent_state()
        elif bot_obj is not None and chat_id:
            try:
                await throttle_notifier.notify_silent_recovered(
                    bot_obj,
                    chat_id,
                    avg_kbps=decision.avg_kbps,
                    window_bytes=decision.window_bytes,
                    window_sec=decision.window_sec,
                )
            except Exception as exc:
                logger.debug(f"Global throttle tick exit notify error: {exc}")
    elif decision.action == "exit":
        throttle_notifier.clear_silent_state()

    return decision


async def _global_throttle_tick_loop():
    """Single global 5s tick loop driving GlobalThrottleState (runs even without Bot for WebUI)."""
    while app.is_running:
        try:
            interval = max(1.0, float(global_throttle_state.config.tick_interval_sec))
            await asyncio.sleep(interval)
            if not app.is_running:
                break
            await _run_global_throttle_tick()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"global_throttle_tick_loop error: {e}")
            await asyncio.sleep(5)


async def _throttle_restart_loop(client):
    """9-24 S1+ 静默限速超时重启器（S-06 + M1 + M-07 修复版）。

    每 10 分钟检查一次全局下载进度：
    - 使用 download_stat.has_active_download() 判活跃（排除暂停/取消任务）
    - 有真实活跃任务 且 全局无进度 >= 24h → 走 Single-Flight _reconnect_client()
    - 任何进度回调都会经 runtime.record_progress() 同步清零 restarts
    """
    # 启动时初始化基线（避免容器重启后立即误判"无进度 24h"）
    while app.is_running and runtime.throttle_state["last_progress"] == 0.0:
        await asyncio.sleep(60)
    while app.is_running:
        try:
            await asyncio.sleep(600)  # 10 分钟检查周期
            if not has_active_download():
                # 无真实活跃任务（全部完成/暂停/取消）：重置计时基线
                runtime.throttle_state["last_progress"] = time.time()
                continue
            silent = time.time() - runtime.throttle_state["last_progress"]
            if silent < _THROTTLE_RESTART_AFTER:
                continue
            if runtime.throttle_state["restarts"] >= _THROTTLE_RESTART_MAX:
                logger.warning(
                    f"Throttle-restart: silent {int(silent/3600)}h, "
                    f"{runtime.throttle_state['restarts']} restarts already tried without "
                    f"progress — manual node change suggested (no more auto-restarts)"
                )
                continue
            logger.warning(
                f"Throttle-restart: no download progress for {int(silent/3600)}h "
                f"— restarting node connection "
                f"(attempt {runtime.throttle_state['restarts'] + 1}/{_THROTTLE_RESTART_MAX})"
            )
            runtime.throttle_state["restarts"] += 1
            runtime.throttle_state["last_progress"] = time.time()
            ok = await _reconnect_client()
            if ok:
                logger.success(
                    "Throttle-restart: node connection restarted — "
                    "watching for progress to confirm throttle reset"
                )
            else:
                logger.error("Throttle-restart: reconnect failed, will retry next cycle")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"throttle_restart_loop error: {e}")
            await asyncio.sleep(60)


async def stop_server(client: pyrogram.Client):
    """Stop the server"""
    await client.stop()


def main():
    """Main function"""
    # M2: Apply all Pyrogram patches once before any Client instantiation
    apply_pyrogram_patches(tcp_timeout=900)

    # M1: Register shared runtime references & callbacks before creating client
    runtime.app = app
    runtime.loop = app.loop
    runtime.register_callbacks(
        set_worker_target=_worker_pool_set_target,
        maybe_reconnect_client=_maybe_reconnect_client,
    )

    tasks = []
    client = HookClient(
        "media_downloader", api_id=app.api_id, api_hash=app.api_hash,
        proxy=app.proxy, workdir=app.session_file_path,
        start_timeout=app.start_timeout, no_updates=False,
    )
    runtime.main_client = client
    try:
        app.pre_run()
        # Apply rate_limit V2 config (uses safe V2 defaults when omitted from config.yaml)
        global_throttle_state.configure(app.rate_limit)
        from module.notify import throttle_notifier as _tn_init
        from module.pin_status import throttle_pin_manager as _pin_init
        _tn_init.flood_wait_notify_min_sec = app.rate_limit.flood_wait_notify_min_sec
        _pin_init.configure(
            app.rate_limit.pin_status,
            notify_enabled=getattr(app, "notify_enabled", True),
        )
        _cleanup_stale_temp_files()
        init_web(app)
        set_max_concurrent_transmissions(client, app.max_concurrent_transmissions)
        app.loop.run_until_complete(start_server(client))
        global queue, _live_workers, _spawning_workers, _target_workers, _worker_exit_signal
        queue = asyncio.Queue()
        runtime.queue = queue
        logger.success(_t("Successfully started (Press Ctrl+C to stop)"))
        app.loop.create_task(download_all_chat(client))
        # Worker 数量 = max_download_task，物理上限制并发
        # 之前硬编码 6 个 worker，并发守卫有竞态时直接放行超量任务
        _MAX_WORKERS = max(1, getattr(app, 'max_download_task', 2))
        logger.info(f"Starting {_MAX_WORKERS} workers (max_download_task={_MAX_WORKERS})")
        with _worker_pool_lock:
            _live_workers = 0  # 重置计数；存活数由 worker() 入口/退出唯一维护（11-10）
            _spawning_workers = _MAX_WORKERS
            _target_workers = _MAX_WORKERS
            _worker_exit_signal = False
        for _ in range(_MAX_WORKERS):
            tasks.append(app.loop.create_task(worker(client)))
        # 9-24 S1+ 静默限速重启器（方案改动 3）
        tasks.append(app.loop.create_task(_throttle_restart_loop(client)))
        # V2 全局唯一 5s 限速判定 tick（无 Bot 模式下同样运行以更新 WebUI 状态）
        tasks.append(app.loop.create_task(_global_throttle_tick_loop()))
        if app.bot_token:
            app.loop.run_until_complete(start_download_bot(app, client, add_download_task, download_chat_task))
        _exec_loop()
    except KeyboardInterrupt:
        logger.info(_t("KeyboardInterrupt"))
    except Exception as e:
        logger.exception("{}", e)
    finally:
        # M9: Isolate every shutdown step so an error in stop_download_bot/stop_server
        # can NEVER skip task cancellation, config flush, or shutdown_storage() (PG pool close).
        app.is_running = False
        try:
            save_downloads()
        except Exception as e:
            logger.warning(f"Shutdown save_downloads error: {e}")
        if app.bot_token:
            try:
                app.loop.run_until_complete(stop_download_bot())
            except Exception as e:
                logger.warning(f"Shutdown stop_download_bot error: {e}")
        try:
            app.loop.run_until_complete(stop_server(client))
        except Exception as e:
            logger.warning(f"Shutdown stop_server error: {e}")
        for task in tasks:
            try:
                task.cancel()
            except Exception:
                pass
        if tasks and not app.loop.is_closed():
            try:
                app.loop.run_until_complete(
                    asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=5)
                )
            except Exception as e:
                logger.warning(f"Shutdown task gather warning: {e}")
        try:
            app.executor.shutdown(wait=False)
        except Exception as e:
            logger.warning(f"Shutdown executor error: {e}")
        logger.info(_t("Stopped!"))
        logger.info(f"{_t('update config')}......")
        try:
            app.update_config()
        except Exception as e:
            logger.warning(f"Shutdown update_config error: {e}")
        try:
            shutdown_dedupe()
        except Exception as e:
            logger.warning(f"Shutdown dedupe error: {e}")
        try:
            shutdown_storage()
        except Exception as e:
            logger.warning(f"Shutdown storage error: {e}")
        logger.success(
            f"{_t('Updated last read message_id to config file')},"
            f"{_t('total download')} {app.total_download_task}, "
            f"{_t('total upload file')} {app.cloud_drive_config.total_upload_success_file_count}"
        )


if __name__ == "__main__":
    if not _check_config():
        sys.exit(1)
    main()