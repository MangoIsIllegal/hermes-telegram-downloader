"""Bot for media downloader"""

import asyncio
import os
import time
from collections import OrderedDict
from datetime import datetime
from typing import Any, Callable, List, Optional, Union

import pyrogram
from loguru import logger
from pyrogram import types
from pyrogram.handlers import CallbackQueryHandler, MessageHandler
from pyrogram.types import InlineKeyboardButton, InlineKeyboardMarkup
from ruamel import yaml

import utils
from module.app import (
    Application,
    ChatDownloadConfig,
    DownloadStatus,
    ForwardStatus,
    QueryHandler,
    QueryHandlerStr,
    TaskNode,
    TaskType,
    UploadStatus,
)
from module.dedupe import (
    extract_media_candidate,
    get_dedupe_service,
    resolve_candidate_display_name,
)
from module.download_stat import (
    add_failed_download,
    clear_cancelled_task,
    clear_task_id_heartbeat,
    delete_download_result_entry,
    delete_task as _delete_download_progress,
    ensure_placeholder,
    get_task_heartbeat_age_for_task,
    is_task_cancelled,
    mark_task_cancelled,
    pause_task as _pause_download_task,
    prune_stale_cancelled,
    resume_task as _resume_download_task,
    set_chat_title,
    snapshot_download_result,
    snapshot_failed_downloads,
)
from module.filter import Filter
from module.notify import (
    TaskPhase,
    _extract_flood_wait_seconds,
    _is_message_deleted_error,
    build_source_link,
    build_stop_panel,
    edit_html,
    get_bot_commands_spec,
    global_edit_gate,
    humanize_error,
    notify_text,
    render_ad_result,
    render_ad_usage,
    render_duplicate_task,
    render_error_chat_resolve,
    render_error_download_usage,
    render_error_filter_syntax,
    render_error_forward_self,
    render_error_forward_usage,
    render_error_get_info_usage,
    render_error_invalid_link,
    render_error_msg_unavailable,
    render_error_no_media,
    render_error_range_invalid,
    render_forward_ack,
    render_get_info,
    render_help_menu,
    render_language_updated,
    render_language_usage,
    render_storage_error,
    send_html,
    task_notifier,
    throttle_notifier,
)
from module.runtime import runtime
from module.storage import get_storage
from module.storage.base import parse_seq_from_display
from module.task_store import save_task, complete_task, get_running_tasks, update_task_progress, get_pending_tasks, update_download_state
from module.get_chat_history_v2 import get_chat_history_v2
from module.language import Language
from module.pyrogram_extension import (
    check_user_permission,
    get_utf16_length,
    is_flood_wait_active,
    parse_link,
    proc_cache_forward,
    report_bot_forward_status,
    report_bot_status,
    retry,
    set_meta_data,
    upload_telegram_chat_message,
)
from utils.format import replace_date_time, validate_title
from utils.meta_data import MetaData

# pylint: disable = C0301, R0902


def _cleanup_stopped_task(node):
    """When a task is stopped by user: clear download progress and record as failed.
    
    This ensures the task:
    1. Shows up in webui's Failed tab with '手动终止' reason
    2. Does NOT show lingering progress in the active/completed list
    3. Does NOT get recovered on next restart
    
    Only incomplete entries (down_byte < total_size) are recorded as failed.
    Already-completed entries are left untouched.
    """
    try:
        download_result = snapshot_download_result()
        removed = 0
        recorded = 0
        task_id_display = getattr(node, "task_id_display", "") or str(node.task_id)
        for chat_id, messages in list(download_result.items()):
            for msg_id, value in list(messages.items()):
                tid = str(value.get("task_id", ""))
                if tid != str(node.task_id) and tid != task_id_display:
                    continue
                total = value.get("total_size", 0)
                down = value.get("down_byte", 0)
                is_complete = total > 0 and down >= total
                if not is_complete:
                    # Build source link
                    source_link = ""
                    source_chat_id = value.get("source_chat_id", 0) or getattr(node, 'source_chat_id', 0)
                    source_message_id = value.get("source_message_id", 0) or getattr(node, 'source_message_id', 0)
                    if source_chat_id and source_message_id:
                        if str(source_chat_id).startswith("-100"):
                            link_id = str(source_chat_id)[4:]
                        else:
                            link_id = str(source_chat_id)
                        source_link = f"https://t.me/c/{link_id}/{source_message_id}"
                    # Record in failed list before deleting
                    add_failed_download(
                        chat_id=chat_id,
                        msg_id=msg_id,
                        task_id=task_id_display,
                        file_name=value.get("file_name", ""),
                        error_message="手动终止",
                        total_size=total,
                        source_link=source_link,
                        from_user_id=getattr(node, "from_user_id", "") or "",
                        internal_task_id=node.task_id,
                    )
                    recorded += 1
                    # Delete only incomplete active entries from download result / storage;
                    # preserve the 'failed' record we just wrote above.
                    _delete_download_progress(
                        f"{chat_id}_{msg_id}",
                        allowed_statuses=("pending", "fetching", "downloading"),
                    )
                    removed += 1
        if removed > 0:
            logger.info(f"Cleaned up {removed} download entries for stopped task {task_id_display}")
        else:
            # No download_result entries found — download never started or already cleaned up.
            # Don't write empty failed records (msg_id=0, file_name="") — they're useless
            # and can't be retried via WebUI.
            logger.info(f"Stopped task {task_id_display} had no active download entries to clean")
    except Exception as e:
        logger.warning(f"Failed to cleanup stopped task {getattr(node, 'task_id_display', node.task_id)}: {e}")


def _record_pending_failures(node):
    """Record failed download_status entries that weren't caught by download_task.
    
    The criteria: entry exists in _download_result, belongs to this task,
    is incomplete (down_byte < total_size), AND has NEVER been touched by
    update_download_status (start_time == end_time means Pyrogram callback 
    never ran → never reached download_media's actual download loop).
    Entries that were touched by download (start_time < end_time) have already
    been handled by download_task's add_failed_download call, so we skip them
    to avoid duplicates.
    """
    try:
        download_result = snapshot_download_result()
        # Collect existing failed composite keys to avoid duplicates
        existing_keys = {f"{f.get('chat_id', '')}_{f.get('msg_id', '')}" for f in snapshot_failed_downloads()}
        recorded = 0
        task_id_display = getattr(node, "task_id_display", "") or str(node.task_id)
        for chat_id, messages in list(download_result.items()):
            for msg_id, value in list(messages.items()):
                tid = str(value.get("task_id", ""))
                if not (tid == str(node.task_id) or tid == task_id_display):
                    continue
                # Skip entries already recorded by download_task
                composite_key = f"{chat_id}_{msg_id}"
                if composite_key in existing_keys:
                    continue
                # Only catch entries that never started downloading
                # (down_byte == 0 or down_byte == total_size with same timestamps
                #  means Pyrogram progress callback never ran)
                if value.get("down_byte", 0) < value.get("total_size", 1) and value.get("total_size", 0) > 0:
                    # Build source link
                    source_link = ""
                    source_chat_id = value.get("source_chat_id", 0) or getattr(node, 'source_chat_id', 0)
                    source_message_id = value.get("source_message_id", 0) or getattr(node, 'source_message_id', 0)
                    if source_chat_id and source_message_id:
                        if str(source_chat_id).startswith("-100"):
                            link_id = str(source_chat_id)[4:]
                        else:
                            link_id = str(source_chat_id)
                        source_link = f"https://t.me/c/{link_id}/{source_message_id}"
                    add_failed_download(
                        chat_id=chat_id,
                        msg_id=msg_id,
                        task_id=task_id_display,
                        file_name=value.get("file_name", ""),
                        error_message="下载中断残留（未完成即被终止）",
                        total_size=value.get("total_size", 0),
                        source_link=source_link,
                        from_user_id=getattr(node, "from_user_id", "") or "",
                        internal_task_id=node.task_id,
                    )
                    recorded += 1
        if recorded > 0:
            logger.warning(f"Recorded {recorded} pending failures for task {task_id_display}")
    except Exception as e:
        logger.warning(f"Failed to record pending failures for task {getattr(node, 'task_id_display', node.task_id)}: {e}")


class DownloadBot:
    """Download bot"""

    def __init__(self):
        self.bot = None
        self.client = None
        self.add_download_task: Callable = None
        self.download_chat_task: Callable = None
        self.app = None
        self.listen_forward_chat: dict = {}
        self.config: dict = {}
        self._yaml = yaml.YAML()
        self.config_path = os.path.join(os.path.abspath("."), "bot.yaml")
        self.download_command: dict = {}
        self.filter = Filter()
        self.bot_info = None
        self.task_node: dict = {}
        self.is_running = True
        self.allowed_user_ids: List[Union[int, str]] = []
        self._listen_handler_ref = None

        meta = MetaData(datetime(2022, 8, 5, 14, 35, 12), 0, "", 0, 0, 0, "", 0)
        self.filter.set_meta_data(meta)

        self.download_filter: List[str] = []
        self.task_id: int = 0
        self.reply_task = None
        self.pending_loop_task = None

        # In-memory set of task_ids that are in asyncio Queue but not yet picked
        # up by a worker. Replaces the "queued" download_state — no longer written
        # to bot_tasks.json. Cleared on restart (workers re-fetch via get_messages).
        self._in_queue: set = set()
        self._consuming: set = set()
        # Bounded LRU cache (max 500) of message objects from direct_download/retry
        # so consumer can skip get_messages. {task_id: pyrogram.Message}. Cleared on restart.
        self._max_cached_messages: int = 500
        self._cached_messages: OrderedDict = OrderedDict()

    def cache_message(self, task_id, message):
        """Store message in bounded LRU cache (L-04(4), cap 500)."""
        self._cached_messages[task_id] = message
        self._cached_messages.move_to_end(task_id)
        while len(self._cached_messages) > self._max_cached_messages:
            self._cached_messages.popitem(last=False)

    def gen_task_id(self) -> int:
        """Gen monotonic internal task id via active StorageBackend (single source, S2).

        PG backend draws directly from BIGSERIAL sequence (nextval); File backend
        draws from its thread-safe monotonic counter. Eliminates in-memory vs DB drift.
        """
        new_id = get_storage().next_task_id()
        self.task_id = new_id
        return new_id

    def add_task_node(self, node: TaskNode):
        """Add task node"""
        self.task_node[node.task_id] = node

    def remove_task_node(self, task_id: int):
        """Remove task node safely with default and clean associated memory/heartbeat."""
        self.task_node.pop(task_id, None)
        clear_task_id_heartbeat(task_id)
        cleanup_pending_task_memory(task_id)

    def stop_task(self, task_id: str, task_type: Optional[TaskType] = None):
        """精准停止单个或全部任务（支持按类型过滤，且彻底停止 ListenForward）。"""
        def _stop_single_node(node: TaskNode):
            node.stop_transmission()
            if node.task_type is TaskType.ListenForward:
                node.is_running = False
                if self.listen_forward_chat.get(node.chat_id) is node:
                    self.listen_forward_chat.pop(node.chat_id, None)
            else:
                keys = [str(node.task_id)]
                if getattr(node, "task_id_display", ""):
                    keys.append(str(node.task_id_display))
                if getattr(node, "chat_id", 0) and getattr(node, "source_message_id", 0):
                    keys.append(f"{node.chat_id}_{node.source_message_id}")
                mark_task_cancelled(*keys)

        if str(task_id) == "all":
            targets = list(self.task_node.values())
            for value in targets:
                if task_type is not None and value.task_type is not task_type:
                    continue
                _stop_single_node(value)
            if task_type is None or task_type is TaskType.ListenForward:
                for chat_key, lnode in list(self.listen_forward_chat.items()):
                    _stop_single_node(lnode)
                    self.listen_forward_chat.pop(chat_key, None)
            return

        node = None
        try:
            node = self.task_node.get(int(task_id))
        except Exception:
            node = self.task_node.get(task_id)
        if node is None:
            for lnode in list(self.listen_forward_chat.values()):
                if str(lnode.task_id) == str(task_id):
                    node = lnode
                    break
        if node is not None:
            if task_type is not None and node.task_type is not task_type:
                return
            _stop_single_node(node)

    def get_active_tasks(self) -> List[TaskNode]:
        """收集当前所有运行中的任务节点（含监听转发，按 task_id 去重）。"""
        seen = {}
        for tid, node in list(self.task_node.items()):
            if getattr(node, "is_stop_transmission", False):
                continue
            if node.task_type is TaskType.ListenForward:
                if node.is_running and not getattr(node, "final_notified", False):
                    seen[str(node.task_id)] = node
            elif not node.is_finish() and not getattr(node, "final_notified", False):
                seen[str(node.task_id)] = node
        for lnode in list(self.listen_forward_chat.values()):
            if lnode.is_running and not getattr(lnode, "is_stop_transmission", False):
                seen[str(lnode.task_id)] = lnode
        return list(seen.values())

    def find_task_node(self, identifier) -> Optional[TaskNode]:
        """按内部 task_id、task_id_display 或 chat_id_msg_id 查找活跃 TaskNode。"""
        if identifier is None or str(identifier) == "":
            return None
        ident = str(identifier).strip()
        if ident.isdigit():
            hit = self.task_node.get(int(ident))
            if hit is not None:
                return hit
        hit = self.task_node.get(ident)
        if hit is not None:
            return hit
        for node in list(self.task_node.values()):
            if str(getattr(node, "task_id", "")) == ident or str(getattr(node, "task_id_display", "")) == ident:
                return node
            cid = getattr(node, "chat_id", "")
            smid = getattr(node, "source_message_id", 0)
            if cid and smid and f"{cid}_{smid}" == ident:
                return node
            for mid in list(getattr(node, "download_status", {}).keys()):
                if f"{cid}_{mid}" == ident:
                    return node
        for lnode in list(self.listen_forward_chat.values()):
            if str(getattr(lnode, "task_id", "")) == ident or str(getattr(lnode, "task_id_display", "")) == ident:
                return lnode
        return None

    async def update_reply_message(self):
        """Task lifecycle watchdog (stopped/finished/1h-zombie cleanup).

        Progress edits are strictly event/threshold-driven via TaskNotifier.on_progress()
        and refresh_task_card(); this loop MUST NOT periodically poll/edit running cards.
        """
        while self.is_running:
            try:
                pending_ids_cache = None

                for key, value in self.task_node.copy().items():
                    if value.is_stop_transmission:
                        if value.task_type is TaskType.ListenForward:
                            if self.listen_forward_chat.get(value.chat_id) is value:
                                self.listen_forward_chat.pop(value.chat_id, None)
                            value.is_running = False
                        else:
                            _cleanup_stopped_task(value)
                        await task_notifier.refresh_task_card(
                            value, force=True, force_phase=TaskPhase.CANCELLED, bot=self.bot
                        )
                        complete_task(value.task_id)
                        self.remove_task_node(key)
                        if get_pending_tasks():
                            _spawn_bg_task(_consume_one_pending(), loop=getattr(_bot.app, "loop", None))
                    elif value.is_running and value.is_finish():
                        # Record any failed download_status entries that weren't caught by
                        # download_task (e.g. messages that were queued but never processed)
                        if value.failed_download_task > 0:
                            _record_pending_failures(value)
                        # Send final status update before completing
                        await report_bot_status(self.bot, value, immediate_reply=True)
                        # Safety net: if media_downloader's immediate complete_task failed,
                        # ensure task is marked complete before removal
                        complete_task(value.task_id)
                        self.remove_task_node(key)
                        if get_pending_tasks():
                            _spawn_bg_task(_consume_one_pending(), loop=getattr(_bot.app, "loop", None))
                    elif value.is_running and not value.is_finish() and not value.is_stop_transmission:
                        if value.task_type is TaskType.ListenForward:
                            continue
                        # S-11: Exempt queued/pending tasks (total_task == 0 and still waiting
                        # in pending / _in_queue / _consuming) from 1h zombie sweep.
                        if value.total_task == 0:
                            if value.task_id in self._in_queue or value.task_id in self._consuming:
                                continue
                            if pending_ids_cache is None:
                                pending_ids_cache = {
                                    t.get("task_id") for t in get_pending_tasks()
                                }
                            if value.task_id in pending_ids_cache or str(value.task_id) in pending_ids_cache:
                                continue

                        # S-11: Query heartbeat aggregated by task_id (covering both single
                        # and multi-message batch tasks).
                        try:
                            _hb_age = get_task_heartbeat_age_for_task(
                                value.task_id,
                                chat_id=value.chat_id,
                                message_ids=value.download_status.keys(),
                            )
                        except Exception:
                            _hb_age = -1.0
                        # 心跳存在且新于 1h → 有进度回调，任务活跃，豁免
                        if 0 <= _hb_age < 3600:
                            continue
                        idle_time = time.time() - value.last_reply_time
                        if idle_time > 3600:  # 1小时无进展
                            logger.warning(
                                f"Zombie task detected: {value.task_id_display} "
                                f"idle {int(idle_time)}s, total_task={value.total_task}, "
                                f"total_download_task={value.total_download_task}, force completing"
                            )
                            value.error_summary = "任务长时间无进展，已自动终止"
                            await task_notifier.refresh_task_card(
                                value, force=True, force_phase=TaskPhase.FAILED, bot=self.bot
                            )
                            complete_task(value.task_id)
                            self.remove_task_node(key)
                            if get_pending_tasks():
                                _spawn_bg_task(_consume_one_pending(), loop=getattr(_bot.app, "loop", None))
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.exception(f"update_reply_message loop error: {e}")
            await asyncio.sleep(3)

    def _sync_local_tasks_on_startup(self) -> list:
        """S-02 + S-03 + M3: Synchronously restore persisted task state via StorageBackend.

        Pure storage operations (no Telegram network I/O, no sleep):
        1. Delegate interrupted task recovery to storage.recover_interrupted_tasks()
           (single-message fetching/downloading -> pending, batch/forward -> interrupted,
           leftover config tasks removed).
        2. Sync self.task_id to max existing int task_id via storage.get_max_task_id().
        3. Sync daily display counter to max existing sequence number via storage.sync_min_seq().
        """
        all_tasks = []
        try:
            storage = get_storage()
            storage.recover_interrupted_tasks()
            all_tasks = get_running_tasks()

            # Sync self.task_id to max existing internal id before any new task or consumer runs
            try:
                max_tid = storage.get_max_task_id()
                if max_tid > self.task_id:
                    self.task_id = max_tid
                    logger.info(f"Synced internal task_id counter to {max_tid} (max existing)")
            except Exception as e:
                logger.warning(f"Failed to sync internal task_id counter: {e}")

            # Sync persistent display counter to max of today's task display IDs
            try:
                max_seq = 0
                today = time.strftime("%m%d")
                for task_data in all_tasks:
                    extra = task_data.get("extra_data", {}) or {}
                    display = extra.get("task_id_display", "")
                    if display and str(display).startswith(f"{today}-"):
                        seq = parse_seq_from_display(display)
                        if seq > max_seq:
                            max_seq = seq
                if max_seq > 0:
                    storage.sync_min_seq(today, max_seq)
                    logger.info(
                        f"Updated persistent task counter to {max_seq} (from {len(all_tasks)} tasks)"
                    )
            except Exception as e:
                logger.warning(f"Failed to update task counter on startup: {e}")
        except Exception as e:
            logger.warning(f"Startup local task sync failed: {e}")
        return all_tasks

    async def recover_tasks(self):
        """Background post-start hook after synchronous local recovery (S-02).

        Pure local state reset & ID sync now run synchronously in DownloadBot.start()
        before _pending_consumer_loop() starts. This method only performs an optional
        initial kick once the bot finishes starting.
        """
        try:
            if get_pending_tasks():
                _spawn_bg_task(_consume_one_pending(), loop=getattr(self.app, "loop", None))
        except Exception as e:
            logger.warning(f"Post-start recovery kick failed: {e}")

    def assign_config(self, _config: dict):
        """assign config from str.

        Parameters
        ----------
        _config: dict
            application config dict

        Returns
        -------
        bool
        """

        self.download_filter = _config.get("download_filter", self.download_filter)

        return True

    def update_config(self):
        """Update config from str."""
        self.config["download_filter"] = self.download_filter

        with open(self.config_path, "w", encoding="utf-8") as yaml_file:
            self._yaml.dump(self.config, yaml_file)

    def _register_listen_handler(self):
        """在 user client 上注册 NewMessage handler，实时检测监听频道的新消息"""
        if self._listen_handler_ref:
            return  # 已注册

        async def _on_new_message(client, message):
            chat_id = message.chat.id
            if not message.media:
                logger.debug(f"NewMessage handler: msg {message.id} from chat {chat_id} has no media, skipping")
                return

            # 检查是否是 listen_forward_chat 中的频道
            if chat_id in self.listen_forward_chat:
                node = self.listen_forward_chat[chat_id]
                if not node.is_running:
                    logger.debug(f"NewMessage handler: msg {message.id} from chat {chat_id} matches listen_forward but node not running")
                    return
                try:
                    if not node.has_protected_content:
                        await forward_normal_content(self.bot, node, message)
                        await report_bot_status(self.bot, node)
                    else:
                        await self.add_download_task(message, node)
                except Exception as e:
                    logger.exception(f"Listen handler error for chat {chat_id}: {e}")
                return

            # 检查是否是 config.yaml 中配置的 chat
            if self.app and chat_id in self.app.chat_download_config:
                chat_config = self.app.chat_download_config[chat_id]
                # 只处理比 last_read_message_id 新的消息
                if message.id <= chat_config.last_read_message_id:
                    logger.debug(f"NewMessage handler: msg {message.id} from config chat {chat_id} <= last_read {chat_config.last_read_message_id}, skipping")
                    return

                # 创建临时 TaskNode 下载这条消息
                try:
                    if not getattr(chat_config, "upload_telegram_chat_id", None):
                        try:
                            _cand = extract_media_candidate(
                                message,
                                app=self.app,
                                chat_id=chat_id,
                                chat_title=getattr(getattr(message, "chat", None), "title", "") or "",
                                display_id=f"config-{chat_id}-{message.id}",
                            )
                            if _cand is not None:
                                _dres = get_dedupe_service().precheck(
                                    _cand,
                                    bypass_dedupe=False,
                                    is_protected_forward=False,
                                )
                                if _dres.should_skip:
                                    logger.info(
                                        f"Config chat {chat_id}: new message {message.id} "
                                        f"dedupe skipped ({_dres.reason})"
                                    )
                                    get_storage().mark_skipped(
                                        None,
                                        chat_id=chat_id,
                                        msg_id=message.id,
                                        display_id=f"config-{chat_id}-{message.id}",
                                        file_name=resolve_candidate_display_name(_cand),
                                        save_path=_cand.rel_path or _cand.raw_file_name or "",
                                        total_size=_cand.file_size,
                                        chat_title=_cand.chat_title or str(chat_id),
                                        source_link=build_source_link(chat_id, message.id),
                                        from_user_id=0,
                                        skip_reason=_dres.reason,
                                        dedupe_meta=_dres.to_meta_dict(),
                                    )
                                    return
                        except Exception as dedupe_err:
                            logger.warning(f"Config chat {chat_id} dedupe precheck error (fail-open): {dedupe_err}")

                    node = TaskNode(
                        chat_id=chat_id,
                        from_user_id=0,
                        limit=1,
                        bot=self.bot,
                        download_filter=chat_config.download_filter,
                        task_id_display=f"config-{chat_id}-{message.id}",
                    )

                    # 不更新 last_read_message_id — 实时监控只负责下载，
                    # 扫描位置由 download_chat_task 管理。这样下载失败时
                    # 重启扫描能重新覆盖这些消息（_is_exist 检查防止重复下载）。

                    # 加入下载队列
                    await self.add_download_task(message, node)
                    logger.info(f"Config chat {chat_id}: new message {message.id} queued for download")
                except Exception as e:
                    logger.exception(f"Config chat handler error for chat {chat_id}: {e}")
                return

            # 消息不属于任何已配置的频道
            logger.debug(f"NewMessage handler: msg {message.id} from chat {chat_id} not in any configured channel (listen_forward={list(self.listen_forward_chat.keys())}, config_chats={list(self.app.chat_download_config.keys()) if self.app else []})")

        handler = MessageHandler(
            _on_new_message,
            filters=pyrogram.filters.media  # 只处理有媒体的消息
        )
        self.client.add_handler(handler)
        self._listen_handler_ref = handler
        logger.info("Listen handler registered on user client for real-time monitoring")

    async def start(
        self,
        app: Application,
        client: pyrogram.Client,
        add_download_task: Callable,
        download_chat_task: Callable,
    ):
        """Start bot"""
        self.bot = pyrogram.Client(
            app.application_name + "_bot",
            api_hash=app.api_hash,
            api_id=app.api_id,
            bot_token=app.bot_token,
            workdir=app.session_file_path,
            proxy=app.proxy,
        )

        # 精简核心快捷命令（7 个常用命令，广告与语言命令仍注册 handler 可正常输入）
        commands = [
            types.BotCommand(cmd, desc) for cmd, desc in get_bot_commands_spec()
        ]

        self.app = app
        self.client = client
        self.add_download_task = add_download_task
        self.download_chat_task = download_chat_task
        runtime.bot = self

        # load config
        if os.path.exists(self.config_path):
            with open(self.config_path, encoding="utf-8") as f:
                config = self._yaml.load(f.read())
                if config:
                    self.config = config
                    self.assign_config(self.config)

        await self.bot.start()

        self.bot_info = await self.bot.get_me()

        for allowed_user_id in self.app.allowed_user_ids:
            try:
                chat = await self.client.get_chat(allowed_user_id)
                self.allowed_user_ids.append(chat.id)
            except Exception as e:
                logger.warning(f"set allowed_user_ids error: {e}")

        admin = await self.client.get_me()
        self.allowed_user_ids.append(admin.id)

        await self.bot.set_bot_commands(commands)

        self._register_bot_handlers()

        # 启动不再自动推送帮助菜单，避免容器重启刷屏；需要时用户自行发送 /start 或 /help

        # 限速置顶状态卡启动对账（清除旧进程遗留幽灵置顶，异常绝不阻塞 Bot 启动）
        try:
            from module.pin_status import throttle_pin_manager

            primary_chat_id = 0
            for uid in self.allowed_user_ids:
                if isinstance(uid, int) and not isinstance(uid, bool) and uid > 0:
                    primary_chat_id = uid
                    break
            if primary_chat_id:
                await throttle_pin_manager.reconcile_on_startup(
                    self.bot,
                    chat_id=primary_chat_id,
                    bot_user_id=getattr(self.bot_info, "id", None),
                    notify_enabled=getattr(self.app, "notify_enabled", True),
                    timeout=10.0,
                )
        except Exception as e:
            logger.warning(f"[THROTTLE_PIN] startup reconcile error (ignored): {e}")

        self.reply_task = _bot.app.loop.create_task(_bot.update_reply_message())

        # S-02: Synchronously complete local task state/ID/counter recovery first (zero sleep),
        # then unconditionally start _pending_consumer_loop() so cold starts consume immediately.
        self._sync_local_tasks_on_startup()
        if not self.pending_loop_task or self.pending_loop_task.done():
            self.pending_loop_task = self.app.loop.create_task(_pending_consumer_loop())
            self._pending_loop_started = True

        # Trigger background post-start recovery hook if needed
        _spawn_bg_task(_bot.recover_tasks(), loop=getattr(_bot.app, "loop", None))

        # 自动注册频道监听 handler（支持 config.yaml 中的 chat）
        if self.app.chat_download_config:
            self._register_listen_handler()
            logger.info("Auto-registered listen handler for config chats")

    def _register_bot_handlers(self):
        """Register all bot MessageHandlers and CallbackQueryHandler."""
        self.bot.add_handler(
            MessageHandler(
                download_from_bot,
                filters=pyrogram.filters.command(["download"])
                & pyrogram.filters.user(self.allowed_user_ids),
            )
        )
        self.bot.add_handler(
            MessageHandler(
                forward_messages,
                filters=pyrogram.filters.command(["forward"])
                & pyrogram.filters.user(self.allowed_user_ids),
            )
        )
        # 先注册链接下载，再注册媒体转发，并排除 web_page，避免带网页预览的 t.me 链接被 filters.media 截胡
        self.bot.add_handler(
            MessageHandler(
                download_from_link,
                filters=pyrogram.filters.text
                & pyrogram.filters.regex(r"^https?://t\.me.*")
                & pyrogram.filters.user(self.allowed_user_ids),
            )
        )
        media_filter = pyrogram.filters.media
        web_page_filter = getattr(pyrogram.filters, "web_page", None)
        if web_page_filter is not None:
            media_filter = media_filter & ~web_page_filter
        self.bot.add_handler(
            MessageHandler(
                download_forward_media,
                filters=media_filter
                & pyrogram.filters.user(self.allowed_user_ids),
            )
        )
        self.bot.add_handler(
            MessageHandler(
                set_listen_forward_msg,
                filters=pyrogram.filters.command(["listen_forward"])
                & pyrogram.filters.user(self.allowed_user_ids),
            )
        )
        self.bot.add_handler(
            MessageHandler(
                help_command,
                filters=pyrogram.filters.command(["help"])
                & pyrogram.filters.user(self.allowed_user_ids),
            )
        )
        self.bot.add_handler(
            MessageHandler(
                get_info,
                filters=pyrogram.filters.command(["get_info"])
                & pyrogram.filters.user(self.allowed_user_ids),
            )
        )
        self.bot.add_handler(
            MessageHandler(
                help_command,
                filters=pyrogram.filters.command(["start"])
                & pyrogram.filters.user(self.allowed_user_ids),
            )
        )
        self.bot.add_handler(
            MessageHandler(
                set_language,
                filters=pyrogram.filters.command(["set_language"])
                & pyrogram.filters.user(self.allowed_user_ids),
            )
        )

        self.bot.add_handler(
            MessageHandler(
                add_filter_advertisement_filter,
                filters=pyrogram.filters.command(["add_ad"])
                & pyrogram.filters.user(self.allowed_user_ids),
            )
        )
        self.bot.add_handler(
            MessageHandler(
                remove_filter_advertisement_filter,
                filters=pyrogram.filters.command(["remove_ad"])
                & pyrogram.filters.user(self.allowed_user_ids),
            )
        )
        self.bot.add_handler(
            MessageHandler(
                add_replace_advertisement_filter,
                filters=pyrogram.filters.command(["add_replace_ad"])
                & pyrogram.filters.user(self.allowed_user_ids),
            )
        )
        self.bot.add_handler(
            MessageHandler(
                remove_replace_advertisement_filter,
                filters=pyrogram.filters.command(["remove_replace_ad"])
                & pyrogram.filters.user(self.allowed_user_ids),
            )
        )
        self.bot.add_handler(
            MessageHandler(
                set_add_advertisement,
                filters=pyrogram.filters.command(["set_ad"])
                & pyrogram.filters.user(self.allowed_user_ids),
            )
        )

        self.bot.add_handler(
            MessageHandler(
                stop,
                filters=pyrogram.filters.command(["stop"])
                & pyrogram.filters.user(self.allowed_user_ids),
            )
        )

        self.bot.add_handler(
            CallbackQueryHandler(
                on_query_handler, filters=pyrogram.filters.user(self.allowed_user_ids)
            )
        )

        # forward_to_comments handler
        self.bot.add_handler(
            MessageHandler(
                forward_to_comments,
                filters=pyrogram.filters.command(["forward_to_comments"])
                & pyrogram.filters.user(self.allowed_user_ids),
            )
        )


# pending consumer 连续超时计数 — 超过3次标失败，避免无限循环
_pending_timeout_counts: dict = {}
# 后台 fire-and-forget 协程强引用托管，防止 GC 回收未完成任务
_bg_tasks: set = set()


def _spawn_bg_task(coro, *, loop=None):
    """创建并强引用托管后台 asyncio.Task，完成后自动清理。"""
    if loop is not None:
        task = loop.create_task(coro)
    else:
        task = asyncio.create_task(coro)
    _bg_tasks.add(task)
    task.add_done_callback(_bg_tasks.discard)
    return task

_bot = DownloadBot()


def cleanup_pending_task_memory(task_id):
    """Clean up in-memory pending tracking structures for a task (L-04(4))."""
    if task_id is None or task_id == "":
        return
    candidates = [task_id, str(task_id)]
    try:
        candidates.append(int(task_id))
    except (ValueError, TypeError):
        pass
    for key in candidates:
        _pending_timeout_counts.pop(key, None)
        _bot._cached_messages.pop(key, None)
        _bot._in_queue.discard(key)
        _bot._consuming.discard(key)


async def start_download_bot(
    app: Application,
    client: pyrogram.Client,
    add_download_task: Callable,
    download_chat_task: Callable,
):
    """Start download bot"""
    await _bot.start(app, client, add_download_task, download_chat_task)


async def stop_download_bot():
    """Stop download bot"""
    _bot.update_config()
    _bot.is_running = False
    if _bot.pending_loop_task and not _bot.pending_loop_task.done():
        _bot.pending_loop_task.cancel()
        try:
            await _bot.pending_loop_task
        except asyncio.CancelledError:
            pass
        except Exception:
            pass
        _bot.pending_loop_task = None
    if _bot.reply_task:
        _bot.reply_task.cancel()
    _bot.stop_task("all")
    try:
        await task_notifier.flush_pending_finals(timeout=5.0)
    except Exception:
        pass
    try:
        from module.pin_status import throttle_pin_manager

        await throttle_pin_manager.shutdown(_bot.bot, timeout=3.0)
    except Exception:
        pass
    if _bot.bot:
        await _bot.bot.stop()


async def send_help_str(client: pyrogram.Client, chat_id):
    """发送精简后的中文 HTML 帮助菜单（无版本号、无上游外链按钮）。"""
    await send_html(client, chat_id, render_help_menu())


async def help_command(client: pyrogram.Client, message: pyrogram.types.Message):
    """显示帮助菜单。"""
    await send_help_str(client, message.chat.id)


async def set_language(client: pyrogram.Client, message: pyrogram.types.Message):
    """设置界面与通知语言并持久化到 config.yaml。"""
    args = (message.text or "").split()
    if len(args) != 2:
        await send_html(client, message.from_user.id, render_language_usage())
        return

    raw_lang = args[1].strip().upper()
    if raw_lang not in ("ZH", "EN"):
        await send_html(client, message.from_user.id, render_language_usage())
        return

    language = Language[raw_lang]
    _bot.app.set_language(language)
    try:
        _bot.app.update_config(True)
    except Exception as e:
        logger.warning(f"Failed to persist language config: {e}")
    try:
        commands = [types.BotCommand(cmd, desc) for cmd, desc in get_bot_commands_spec(language)]
        await client.set_bot_commands(commands)
    except Exception:
        pass
    await send_html(client, message.from_user.id, render_language_updated(language))


async def get_info(client: pyrogram.Client, message: pyrogram.types.Message):
    """查看群组与消息信息（精简 HTML 模板，仅展示非空字段）。"""
    args = (message.text or "").split()
    if len(args) != 2:
        await send_html(client, message.from_user.id, render_error_get_info_usage())
        return

    try:
        chat_id, message_id, _ = await parse_link(_bot.client, args[1])
        entity = await _bot.client.get_chat(chat_id) if chat_id else None
    except Exception as e:
        await send_html(client, message.from_user.id, render_error_chat_resolve(e))
        return

    if not entity:
        await send_html(client, message.from_user.id, render_error_invalid_link())
        return

    meta_data = None
    if message_id:
        _message = await retry(_bot.client.get_messages, args=(chat_id, message_id))
        if _message:
            meta_data = MetaData()
            set_meta_data(meta_data, _message)

    await send_html(client, message.from_user.id, render_get_info(entity, meta_data))


async def add_filter_advertisement_filter(
    client: pyrogram.Client, message: pyrogram.types.Message
):
    """添加广告过滤关键词。"""
    args = (message.text or "").split(maxsplit=1)
    if len(args) != 2:
        await send_html(client, message.from_user.id, render_ad_usage("add_ad"))
        return

    filter_str = args[1]
    if filter_str in _bot.app.filter_advertisement_list:
        await send_html(
            client, message.from_user.id, render_ad_result("exists", filter_str, ok=False)
        )
        return

    _bot.app.filter_advertisement_list.append(filter_str)
    _bot.app.update_config(True)
    await send_html(client, message.from_user.id, render_ad_result("added", filter_str))


async def remove_filter_advertisement_filter(
    client: pyrogram.Client, message: pyrogram.types.Message
):
    """移除广告过滤关键词。"""
    args = (message.text or "").split(maxsplit=1)
    if len(args) != 2:
        await send_html(client, message.from_user.id, render_ad_usage("remove_ad"))
        return

    filter_str = args[1]
    if filter_str in _bot.app.filter_advertisement_list:
        _bot.app.filter_advertisement_list.remove(filter_str)
        _bot.app.update_config(True)
        await send_html(client, message.from_user.id, render_ad_result("removed", filter_str))
    else:
        await send_html(
            client, message.from_user.id, render_ad_result("not_found", filter_str, ok=False)
        )


async def set_add_advertisement(
    client: pyrogram.Client, message: pyrogram.types.Message
):
    """设置或清除指定群组的转发追加广告文案。"""
    args = (message.text or "").split(maxsplit=2)
    if len(args) < 2:
        await send_html(client, message.from_user.id, render_ad_usage("set_ad"))
        return

    message_link = args[1]
    advertisement_str = None if len(args) < 3 else args[2]

    try:
        chat_id, _, _ = await parse_link(_bot.client, message_link)
        if not chat_id:
            await send_html(client, message.from_user.id, render_error_invalid_link())
            return
        if advertisement_str:
            _bot.app.group_add_advertisement[chat_id] = advertisement_str
            _bot.app.update_config(True)
            await send_html(
                client, message.from_user.id, render_ad_result("set_group", advertisement_str)
            )
        else:
            if chat_id in _bot.app.group_add_advertisement:
                del _bot.app.group_add_advertisement[chat_id]
                _bot.app.update_config(True)
                await send_html(
                    client, message.from_user.id, render_ad_result("cleared_group", str(chat_id))
                )
            else:
                await send_html(
                    client,
                    message.from_user.id,
                    render_ad_result("no_group_ad", str(chat_id), ok=False),
                )
    except Exception as e:
        await send_html(
            client,
            message.from_user.id,
            render_ad_result("failed", humanize_error(e), ok=False),
        )
        return


class MessageProcessor:
    """Helper class for processing message captions and entities."""

    def __init__(self, raw_message, filter_str):
        self.raw_message = raw_message
        self.raw_caption = raw_message.caption
        self.filter_str = filter_str
        self.raw_filter_str = pyrogram.parser.utils.add_surrogates(filter_str)
        self.raw_caption_str = pyrogram.parser.utils.add_surrogates(raw_message.caption)
        self.idx = self.raw_caption_str.find(self.raw_filter_str)
        self.start_offset = self.idx
        self.end_offset = self.idx + get_utf16_length(filter_str)
        self.filtered_entities = []

    # pylint: disable = R0916
    def process_entities(self):
        """Process and filter message entities."""
        for entity in self.raw_message.caption_entities:
            cur_start_offset = entity.offset
            cur_end_offset = entity.offset + entity.length

            # Check if entity should be included
            if (
                (
                    cur_start_offset >= self.start_offset
                    and cur_end_offset <= self.end_offset
                )
                or (
                    cur_start_offset < self.start_offset
                    and cur_end_offset > self.start_offset
                )
                or (
                    cur_start_offset < self.end_offset
                    and cur_end_offset > self.end_offset
                )
            ):
                self.filtered_entities.append(entity)

        self.filtered_entities.sort(key=lambda x: x.offset)

    def get_total_span(self):
        """Calculate the total span for text extraction."""
        if self.filtered_entities:
            first_entity = self.filtered_entities[0]
            last_entity = self.filtered_entities[-1]
            return (
                min(self.start_offset, first_entity.offset),
                max(self.end_offset, last_entity.offset + last_entity.length),
            )
        return (self.start_offset, self.end_offset)

    def extract_text(self, total_span):
        """Extract and process text with adjusted entity offsets."""
        text = self.raw_caption[total_span[0] : total_span[1]]
        for entity in self.filtered_entities:
            entity.offset -= total_span[0]
        return pyrogram.parser.Parser.unparse(text, self.filtered_entities, True)


async def proc_replace_advertisement(mesage_link: str, filter_str: str):
    """
    Process and replace advertisement content in a message.

    This function takes a message link and a filter string, retrieves the message,
    and processes its caption by handling entities and filtering advertisement content.
    It preserves the formatting and entities while replacing the specified filter text.

    Args:
        mesage_link (str): The link to the Telegram message
        filter_str (str): The string to filter/replace in the message caption

    Returns:
        str: The processed caption with preserved formatting and entities

    Raises:
        Exception: If there are issues parsing the message link or accessing the message
    """
    chat_id, message_id, _ = await parse_link(_bot.client, mesage_link)
    raw_message = await retry(_bot.client.get_messages, args=(chat_id, message_id))

    processor = MessageProcessor(raw_message, filter_str)
    processor.process_entities()
    total_span = processor.get_total_span()
    return processor.extract_text(total_span)


async def add_replace_advertisement_filter(
    client: pyrogram.Client, message: pyrogram.types.Message
):
    """添加转发替换广告规则。"""
    args = (message.text or "").split(maxsplit=2)
    if len(args) != 3:
        await send_html(client, message.from_user.id, render_ad_usage("add_replace_ad"))
        return

    message_link = args[1]
    filter_str = args[2]

    try:
        filter_str = await proc_replace_advertisement(message_link, filter_str)
        _bot.app.replace_advertisement_list.append(filter_str)
        _bot.app.update_config(True)
        await send_html(client, message.from_user.id, render_ad_result("added", filter_str))
    except Exception as e:
        await send_html(
            client,
            message.from_user.id,
            render_ad_result("failed", humanize_error(e), ok=False),
        )
        return


async def remove_replace_advertisement_filter(
    client: pyrogram.Client, message: pyrogram.types.Message
):
    """移除转发替换广告规则。"""
    args = (message.text or "").split(maxsplit=2)
    if len(args) != 3:
        await send_html(client, message.from_user.id, render_ad_usage("remove_replace_ad"))
        return

    message_link = args[1]
    filter_str = args[2]

    try:
        filter_str = await proc_replace_advertisement(message_link, filter_str)

        if filter_str in _bot.app.replace_advertisement_list:
            _bot.app.replace_advertisement_list.remove(filter_str)
            _bot.app.update_config(True)
            await send_html(client, message.from_user.id, render_ad_result("removed", filter_str))
        else:
            await send_html(
                client,
                message.from_user.id,
                render_ad_result("not_found", filter_str, ok=False),
            )
    except Exception as e:
        await send_html(
            client,
            message.from_user.id,
            render_ad_result("failed", humanize_error(e), ok=False),
        )
        return


# 转发媒体后台单次源解析硬超时（秒）；严禁走 retry() 3x15s 或二段 link retry
FORWARD_SOURCE_FETCH_TIMEOUT: float = 12.0
# direct 入队阶段相册 caption 短超时（秒），避免阻塞消息处理热路径；超时后走一次性后台二次修正
DIRECT_GROUP_CAPTION_TIMEOUT: float = 4.0


async def _async_fix_direct_task_name(
    *,
    download_bot: DownloadBot,
    node: TaskNode,
    download_message: Any,
    chat_id: Any,
    message_id: Any,
    chat_title: str,
    media_type: str = "",
    client: Any = None,
) -> Optional[str]:
    """一次性后台二次修正 direct 任务坏名（非周期任务、幂等、失败保持原名）。"""
    try:
        from module.group_caption import fix_task_bad_name_once, pick_group_caption_client

        eff_client = pick_group_caption_client(
            download_bot.client or client,
            fallback_client=runtime.get_main_client(),
        )
        if eff_client is None:
            return None

        async def _refresh_card(_new_name: str) -> None:
            if getattr(node, "bot", None) and getattr(node, "reply_message_id", 0):
                try:
                    await task_notifier.refresh_task_card(node, force=True, bot=node.bot)
                except Exception:
                    pass

        return await fix_task_bad_name_once(
            app=download_bot.app,
            client=eff_client,
            chat_id=chat_id,
            message_id=message_id,
            current_name=getattr(node, "current_file_name", "") or "",
            chat_title=chat_title,
            message=download_message,
            node=node,
            storage=get_storage(),
            task_id=node.task_id,
            media_type=media_type,
            on_updated=_refresh_card,
            timeout=12.0,
        )
    except Exception as err:
        logger.debug(
            f"direct_download async bad-name fix skipped chat={chat_id} msg={message_id}: {err}"
        )
        return None


async def direct_download(
    download_bot: DownloadBot,
    chat_id: Union[str, int],
    message: pyrogram.types.Message,
    download_message: pyrogram.types.Message,
    client: pyrogram.Client = None,
    source_chat_id: int = 0,
    source_message_id: int = 0,
    source_chat_title: str = "",
    *,
    existing_reply_message: Any = None,
    effective_message_id: int = 0,
    cache_download_message: bool = True,
    source_link: str = "",
    use_bot_client: bool = False,
    prechecked_dedupe: Optional[tuple] = None,
):
    """单文件直下入口：创建/复用唯一 HTML 任务卡并持久化 reply_message_id/reply_chat_id。

    客户端归属不变量：
    - User Client 视角 (use_bot_client=False): chat_id=source_chat_id, eff_msg_id=source_message_id,
      node.client=download_bot.client，仅当 download_message 为 User Client 视角源消息时才缓存；
    - Bot Client 视角 (use_bot_client=True): chat_id=message.chat.id, eff_msg_id=message.id,
      node.client=download_bot.bot，缓存 Bot 收到的 message，同时在 node.source_* / extra_data 保留源频道信息。
    """
    eff_msg_id = (
        int(effective_message_id)
        if effective_message_id
        else int(getattr(download_message, "id", 0) or 0)
    )

    resolved_title = source_chat_title
    if not resolved_title and getattr(download_message, "chat", None):
        resolved_title = (
            getattr(download_message.chat, "title", None)
            or getattr(download_message.chat, "first_name", None)
            or ""
        )

    node = TaskNode(
        chat_id=chat_id,
        from_user_id=message.from_user.id,
        reply_message_id=0,
        replay_message="",
        limit=1,
        bot=download_bot.bot,
        task_id=_bot.gen_task_id(),
        task_id_display=get_storage().next_display_id(),
    )
    node.source_chat_title = resolved_title
    node.source_chat_id = source_chat_id or (
        getattr(download_message.chat, "id", 0) if getattr(download_message, "chat", None) else 0
    )
    node.source_message_id = source_message_id or eff_msg_id
    node.reply_chat_id = message.from_user.id
    node.client = (download_bot.bot or client) if use_bot_client else download_bot.client

    eff_source_link = str(source_link or "").strip()
    if not eff_source_link and node.source_chat_id and node.source_message_id:
        src_username = (
            getattr(getattr(message, "forward_from_chat", None), "username", "")
            or getattr(getattr(download_message, "chat", None), "username", "")
            or ""
        )
        eff_source_link = build_source_link(
            node.source_chat_id,
            node.source_message_id,
            username=src_username,
        )

    # Phase 1 dedupe precheck at direct_download entry (fail-open; extracts & persists file_unique_id)
    dedupe_cand = None
    dedupe_res = None
    needs_name_fix = False
    if prechecked_dedupe is not None:
        dedupe_cand, dedupe_res = prechecked_dedupe
        if dedupe_cand is not None:
            dedupe_cand.message_id = eff_msg_id
            dedupe_cand.task_id = node.task_id if isinstance(node.task_id, int) else None
            dedupe_cand.display_id = node.task_id_display
            node.dedupe_candidate = dedupe_cand
            display_name = resolve_candidate_display_name(dedupe_cand)
            if display_name:
                node.current_file_name = display_name
    else:
        try:
            dedupe_cand = extract_media_candidate(
                download_message,
                app=download_bot.app,
                chat_id=chat_id,
                chat_title=resolved_title,
                task_id=node.task_id if isinstance(node.task_id, int) else None,
                display_id=node.task_id_display,
                source_link=eff_source_link,
            )
            if dedupe_cand is not None:
                dedupe_cand.message_id = eff_msg_id
                node.dedupe_candidate = dedupe_cand
                display_name = resolve_candidate_display_name(dedupe_cand)
                if display_name:
                    node.current_file_name = display_name

                # 兜底：direct 入队遇到坏名/无名且组 caption 缓存未命中时，
                # 优先复用 User Client 单例以短超时主动拉一次相册（不阻塞消息热路径）。
                if dedupe_cand.media_type != "photo" and download_bot.app is not None:
                    try:
                        from module.group_caption import (
                            pick_group_caption_client,
                            resolve_bad_name_with_group_caption,
                        )
                        from module.naming import is_bad_name, resolve_chat_config

                        eff_naming_cfg = resolve_chat_config(
                            getattr(download_bot.app, "naming", None),
                            chat_id=node.source_chat_id or chat_id,
                            chat_title=resolved_title,
                        )
                        cur_name = node.current_file_name or ""
                        if eff_naming_cfg.enabled and (
                            not cur_name or is_bad_name(cur_name, eff_naming_cfg)
                        ):
                            caption_client = pick_group_caption_client(
                                download_bot.client or (client if not use_bot_client else None),
                                fallback_client=runtime.get_main_client(),
                            )
                            resolved_name = await resolve_bad_name_with_group_caption(
                                download_message,
                                app=download_bot.app,
                                client=caption_client,
                                chat_id=node.source_chat_id or chat_id,
                                chat_title=resolved_title,
                                current_name=cur_name,
                                media_type=dedupe_cand.media_type,
                                timeout=DIRECT_GROUP_CAPTION_TIMEOUT,
                                source_chat_id=node.source_chat_id,
                                source_message_id=node.source_message_id,
                            )
                            if resolved_name and not is_bad_name(resolved_name, eff_naming_cfg):
                                # Re-extract candidate so title/episode dedupe keys also benefit
                                refreshed_cand = extract_media_candidate(
                                    download_message,
                                    app=download_bot.app,
                                    chat_id=chat_id,
                                    chat_title=resolved_title,
                                    task_id=node.task_id if isinstance(node.task_id, int) else None,
                                    display_id=node.task_id_display,
                                    source_link=eff_source_link,
                                )
                                if refreshed_cand is not None:
                                    refreshed_cand.message_id = eff_msg_id
                                    dedupe_cand = refreshed_cand
                                    node.dedupe_candidate = refreshed_cand
                                node.current_file_name = resolved_name
                            else:
                                # 仍为坏名（如短超时未返回、User Client 暂未连接或延迟拉取分支）：
                                # 标记待修正，入队后走一次性后台二次修正与消费阶段兜底。
                                if node.source_chat_id and node.source_message_id:
                                    needs_name_fix = True
                    except Exception as cap_err:
                        logger.debug(
                            f"direct_download group caption fallback skipped chat={chat_id} msg={eff_msg_id}: {cap_err}"
                        )

                dedupe_res = get_dedupe_service().precheck(
                    dedupe_cand,
                    bypass_dedupe=False,
                    is_protected_forward=False,
                    exclude_task_id=node.task_id,
                )
        except Exception as pre_err:
            logger.warning(f"direct_download dedupe precheck error (fail-open) chat={chat_id} msg={eff_msg_id}: {pre_err}")
            dedupe_res = None

    if dedupe_res is not None and dedupe_res.should_skip:
        node.skip_reason = dedupe_res.reason
        node.dedupe_meta = dedupe_res.to_meta_dict()
        node.download_status[eff_msg_id] = DownloadStatus.SkipDownload
        node.total_task = 1
        node.stat(DownloadStatus.SkipDownload)
        from module.notify import TaskStats
        skip_stats = TaskStats(
            total=1,
            skipped=1,
            done=1,
            completed_file_name=node.current_file_name,
        )
        try:
            await task_notifier.send_initial_card(
                download_bot.bot,
                message.from_user.id,
                node,
                TaskPhase.SKIPPED,
                reply_to_message_id=message.id,
                stats=skip_stats,
                existing_message=existing_reply_message,
            )
        except Exception as notify_err:
            logger.warning(
                f"direct_download: send_initial_card (skipped) failed for chat={chat_id} "
                f"msg={eff_msg_id} task={node.task_id}: {notify_err}; continuing mark_skipped"
            )
        node.final_notified = True
        src_username = (
            getattr(getattr(message, "forward_from_chat", None), "username", "")
            or getattr(getattr(download_message, "chat", None), "username", "")
            or ""
        )
        src_link = eff_source_link or build_source_link(
            node.source_chat_id or chat_id,
            node.source_message_id or eff_msg_id,
            username=src_username,
        )
        try:
            get_storage().mark_skipped(
                node.task_id,
                chat_id=int(chat_id),
                msg_id=int(eff_msg_id),
                display_id=node.task_id_display,
                file_name=node.current_file_name or "",
                save_path=dedupe_cand.rel_path if dedupe_cand else "",
                total_size=dedupe_cand.file_size if dedupe_cand else 0,
                chat_title=resolved_title,
                source_link=src_link,
                from_user_id=message.from_user.id,
                skip_reason=dedupe_res.reason,
                dedupe_meta=node.dedupe_meta,
                reply_message_id=node.reply_message_id,
                reply_chat_id=node.reply_chat_id,
            )
        except Exception as ms_err:
            logger.warning(f"direct_download mark_skipped failed: {ms_err}")
        return

    if dedupe_res is not None and (dedupe_res.shadow_hit or dedupe_res.reason == "upgrade_candidate"):
        node.dedupe_meta = dedupe_res.to_meta_dict()
        node.dedupe_upgrade_of = dedupe_res.upgrade_of

    last_reply_message = None
    try:
        last_reply_message = await task_notifier.send_initial_card(
            download_bot.bot,
            message.from_user.id,
            node,
            TaskPhase.QUEUED,
            reply_to_message_id=message.id,
            existing_message=existing_reply_message,
        )
    except Exception as notify_err:
        logger.warning(
            f"direct_download: send_initial_card failed for chat={chat_id} "
            f"msg={eff_msg_id} task={node.task_id}: {notify_err}; continuing enqueue"
        )
        last_reply_message = None

    _bot.add_task_node(node)

    extra_data = {
        "message_id": eff_msg_id,
        "task_id_display": node.task_id_display,
        "reply_message_id": node.reply_message_id,
        "reply_chat_id": node.reply_chat_id,
    }
    if use_bot_client:
        extra_data["use_bot_client"] = True
    if node.current_file_name:
        extra_data["filename"] = node.current_file_name
    if dedupe_cand is not None:
        if dedupe_cand.file_size:
            extra_data["total_size"] = int(dedupe_cand.file_size)
        if dedupe_cand.file_unique_id:
            extra_data["file_unique_id"] = dedupe_cand.file_unique_id
    if node.dedupe_meta:
        extra_data["dedupe_meta"] = dict(node.dedupe_meta)
    if source_chat_id and source_message_id:
        extra_data["source_chat_id"] = source_chat_id
        extra_data["source_message_id"] = source_message_id
    elif source_chat_id:
        extra_data["source_chat_id"] = source_chat_id
    if resolved_title:
        extra_data["source_chat_title"] = resolved_title
    if needs_name_fix:
        extra_data["needs_name_fix"] = True
        dl_mgid = getattr(download_message, "media_group_id", None)
        if dl_mgid is not None and str(dl_mgid).strip():
            extra_data["media_group_id"] = str(dl_mgid).strip()

    # S2: Check save_task() return value & exceptions — never silently drop a task
    try:
        saved_ok = save_task(
            task_id=node.task_id,
            chat_id=chat_id,
            url=eff_source_link,
            start_offset_id=0,
            end_offset_id=0,
            limit=1,
            download_filter=None,
            from_user_id=message.from_user.id,
            task_type="direct",
            extra_data=extra_data,
        )
    except Exception as save_err:
        logger.error(
            f"direct_download: save_task raised for chat={chat_id} msg={eff_msg_id} "
            f"task={node.task_id}: {save_err}"
        )
        _bot.remove_task_node(node.task_id)
        if last_reply_message:
            try:
                await edit_html(
                    download_bot.bot,
                    message.from_user.id,
                    last_reply_message.id,
                    render_storage_error(save_err),
                    reply_markup=None,
                )
            except Exception:
                pass
        return

    if not saved_ok:
        logger.warning(
            f"direct_download: save_task returned False (duplicate active task) "
            f"chat={chat_id} msg={eff_msg_id} task={node.task_id}"
        )
        _bot.remove_task_node(node.task_id)
        existing_did = ""
        try:
            existing_rec = get_storage().find_task(
                f"{chat_id}_{eff_msg_id}",
                allowed_statuses=("pending", "fetching", "downloading"),
            )
            if existing_rec:
                existing_did = existing_rec.display_id or ""
        except Exception:
            pass
        if last_reply_message:
            try:
                await edit_html(
                    download_bot.bot,
                    message.from_user.id,
                    last_reply_message.id,
                    render_duplicate_task(existing_did),
                    reply_markup=None,
                )
            except Exception:
                pass
        return

    # Clear any stale cancelled flag before enqueuing (L-04(3))
    clear_cancelled_task(f"{chat_id}_{eff_msg_id}", str(node.task_id))

    # Cache the message ONLY when it matches the task's client & (chat_id, eff_msg_id) perspective.
    # For delayed User Client fetch (Branch 2A), cache_download_message=False so consumer fetches fresh source_msg.
    if cache_download_message:
        _bot.cache_message(node.task_id, download_message)
    node.is_running = True

    # 若入队时仍保留坏名（如短超时/暂断连/延迟拉取），派发一次性后台二次修正（非周期任务）
    if needs_name_fix and download_bot.app is not None and node.source_chat_id and node.source_message_id:
        _spawn_bg_task(
            _async_fix_direct_task_name(
                download_bot=download_bot,
                node=node,
                download_message=download_message if cache_download_message else None,
                chat_id=node.source_chat_id,
                message_id=node.source_message_id,
                chat_title=resolved_title,
                media_type=dedupe_cand.media_type if dedupe_cand is not None else "",
                client=client if not use_bot_client else None,
            ),
            loop=getattr(download_bot.app, "loop", None),
        )

    # Do NOT trigger _consume_one_pending directly — let the periodic
    # _pending_consumer_loop (every 2s) pick it up. This ensures the
    # concurrency guard is always respected.


async def _fetch_forward_source_fast(
    source_chat_id: int,
    source_message_id: int,
    *,
    fwd_username: str = "",
    timeout: Optional[float] = None,
) -> tuple:
    """转发频道消息的单次有界源拉取（绝不走 retry 3x15s，绝不做二段 link retry）。

    返回值：
    - ("ok", source_msg): User Client 成功拉到带媒体的源消息
    - ("network_error", None): User Client 未连接、超时或瞬态网络/限速异常
    - ("unavailable", None): 无权访问频道、源消息已删/空/无媒体等不可用状态
    """
    eff_timeout = FORWARD_SOURCE_FETCH_TIMEOUT if timeout is None else float(timeout)
    user_client = _bot.client
    if user_client is None or not getattr(user_client, "is_connected", False):
        logger.info(
            f"Forward fast source fetch skipped (user client disconnected) "
            f"chat={source_chat_id} msg={source_message_id}"
        )
        return "network_error", None

    try:
        src_msg = await asyncio.wait_for(
            user_client.get_messages(source_chat_id, source_message_id),
            timeout=eff_timeout,
        )
        if src_msg and not getattr(src_msg, "empty", False) and getattr(src_msg, "media", None):
            return "ok", src_msg
        return "unavailable", None
    except (
        asyncio.TimeoutError,
        TimeoutError,
        ConnectionError,
        OSError,
        pyrogram.errors.exceptions.flood_420.FloodWait,
        pyrogram.errors.FloodPremiumWait,
    ) as net_err:
        logger.warning(
            f"Forward fast source fetch transient error ({type(net_err).__name__}) "
            f"chat={source_chat_id} msg={source_message_id}: {net_err}"
        )
        return "network_error", None
    except Exception as err:
        err_name = type(err).__name__
        err_upper = f"{err_name} {err}".upper()
        if any(
            tok in err_upper
            for tok in (
                "CLIENT HAS NOT BEEN STARTED",
                "CONNECTION LOST",
                "CONNECTION",
                "TIMEOUT",
                "TIMED OUT",
                "FLOOD_WAIT",
                "FLOODWAIT",
            )
        ):
            logger.warning(
                f"Forward fast source fetch transient error ({err_name}) "
                f"chat={source_chat_id} msg={source_message_id}: {err}"
            )
            return "network_error", None

        # 仅公开频道冷 peer 缓存（PEER_ID_INVALID / CHANNEL_INVALID）允许单次 username 兜底，网络错严禁重试
        if fwd_username and any(k in err_upper for k in ("PEER_ID_INVALID", "CHANNEL_INVALID")):
            try:
                src_msg = await asyncio.wait_for(
                    user_client.get_messages(fwd_username, source_message_id),
                    timeout=min(eff_timeout, 8.0),
                )
                if src_msg and not getattr(src_msg, "empty", False) and getattr(src_msg, "media", None):
                    return "ok", src_msg
            except (
                asyncio.TimeoutError,
                TimeoutError,
                ConnectionError,
                OSError,
                pyrogram.errors.exceptions.flood_420.FloodWait,
                pyrogram.errors.FloodPremiumWait,
            ) as u_net_err:
                logger.warning(
                    f"Forward fast username fetch transient error ({type(u_net_err).__name__}) "
                    f"user={fwd_username} msg={source_message_id}: {u_net_err}"
                )
                return "network_error", None
            except Exception:
                pass

        logger.info(
            f"Forward fast source fetch unavailable ({err_name}) "
            f"chat={source_chat_id} msg={source_message_id}: {err}"
        )
        return "unavailable", None


async def _finish_forward_media(
    *,
    client: pyrogram.Client,
    message: pyrogram.types.Message,
    ack_message: Any,
    source_chat_id: int,
    source_message_id: int,
    source_chat_title: str,
    fwd_username: str = "",
    source_link: str = "",
) -> None:
    """后台解析转发来源并原地更新 Ack 卡入队；异常时改为明确错误，不留死卡。"""
    ack_bot = _bot.bot or client
    try:
        status, source_msg = await _fetch_forward_source_fast(
            source_chat_id,
            source_message_id,
            fwd_username=fwd_username,
        )

        if status == "ok" and source_msg is not None:
            # 分支 1：User Client 视角，缓存新鲜源消息
            eff_chat_id = (
                getattr(getattr(source_msg, "chat", None), "id", None)
                or source_chat_id
            )
            eff_msg_id = getattr(source_msg, "id", 0) or source_message_id
            src_mgid = getattr(source_msg, "media_group_id", None)
            pm_mgid = getattr(message, "media_group_id", None)
            if (
                _bot.app is not None
                and src_mgid
                and not getattr(source_msg, "caption", None)
                and pm_mgid
                and hasattr(_bot.app, "get_raw_caption_name")
                and hasattr(_bot.app, "set_raw_caption_name")
            ):
                try:
                    pm_chat_id = (
                        getattr(getattr(message, "chat", None), "id", None)
                        or getattr(getattr(message, "from_user", None), "id", None)
                    )
                    pm_group_cap = _bot.app.get_raw_caption_name(source_chat_id, pm_mgid)
                    if not pm_group_cap and pm_chat_id is not None:
                        pm_group_cap = _bot.app.get_raw_caption_name(pm_chat_id, pm_mgid)
                    if pm_group_cap:
                        _bot.app.set_raw_caption_name(eff_chat_id, src_mgid, pm_group_cap)
                except Exception:
                    pass
            # 兜底：单条转发（不带相册照片）时主动拉源相册取 caption，
            # 供 Ack 卡与后续下载命名共用（答案由 ensure_group_caption 缓存）。
            if _bot.app is not None and src_mgid and not (getattr(source_msg, "caption", None) or "").strip():
                try:
                    from module.group_caption import (
                        ensure_group_caption,
                        pick_group_caption_client,
                    )

                    fwd_cap_client = pick_group_caption_client(
                        _bot.client or client,
                        fallback_client=runtime.get_main_client(),
                    )
                    if fwd_cap_client is not None:
                        await ensure_group_caption(
                            fwd_cap_client, eff_chat_id, src_mgid, eff_msg_id, _bot.app
                        )
                except Exception:
                    pass
            await direct_download(
                _bot,
                eff_chat_id,
                message,
                source_msg,
                _bot.client,
                source_chat_id=source_chat_id,
                source_message_id=source_message_id,
                source_chat_title=source_chat_title,
                existing_reply_message=ack_message,
                effective_message_id=eff_msg_id,
                cache_download_message=True,
                source_link=source_link,
                use_bot_client=False,
            )
            return

        if status == "network_error":
            # 分支 2A：User Client 断连/超时 -> User Client 视角延迟拉取入队（不缓存 Bot PM message）
            await direct_download(
                _bot,
                source_chat_id,
                message,
                message,
                _bot.client,
                source_chat_id=source_chat_id,
                source_message_id=source_message_id,
                source_chat_title=source_chat_title,
                existing_reply_message=ack_message,
                effective_message_id=source_message_id,
                cache_download_message=False,
                source_link=source_link,
                use_bot_client=False,
            )
            return

        # 分支 3 (unavailable)：Bot Client 视角下载转发消息，保留源频道元信息
        bot_pm_chat_id = (
            getattr(getattr(message, "chat", None), "id", None)
            or message.from_user.id
        )
        await direct_download(
            _bot,
            bot_pm_chat_id,
            message,
            message,
            ack_bot,
            source_chat_id=source_chat_id,
            source_message_id=source_message_id,
            source_chat_title=source_chat_title,
            existing_reply_message=ack_message,
            effective_message_id=message.id,
            cache_download_message=True,
            source_link=source_link,
            use_bot_client=True,
        )
    except Exception as exc:
        logger.exception(
            f"Forward background enqueue failed for chat={source_chat_id} msg={source_message_id}: {exc}"
        )
        err_text = render_storage_error(exc)
        if ack_message is not None and getattr(ack_message, "id", 0):
            ack_chat_id = (
                getattr(getattr(ack_message, "chat", None), "id", None)
                or message.from_user.id
            )
            if global_edit_gate.should_skip_edit(ack_chat_id, consume=True):
                logger.info(
                    f"Forward error card edit skipped by GlobalEditGate "
                    f"(chat={ack_chat_id} msg={ack_message.id} "
                    f"flood_rem={global_edit_gate.flood_remaining():.0f}s)"
                )
                return
            try:
                await edit_html(
                    ack_bot,
                    ack_chat_id,
                    int(ack_message.id),
                    err_text,
                    reply_markup=None,
                    use_gate=False,
                )
                return
            except Exception as edit_err:
                fw_sec = _extract_flood_wait_seconds(edit_err)
                if fw_sec is not None:
                    global_edit_gate.note_flood_wait(
                        fw_sec,
                        f"forward error card edit FloodWait {fw_sec}s",
                        chat_id=ack_chat_id,
                    )
                logger.warning(f"Forward error card edit failed: {edit_err}")
                if _is_message_deleted_error(edit_err):
                    try:
                        await send_html(
                            ack_bot,
                            message.from_user.id,
                            err_text,
                            reply_to_message_id=message.id,
                        )
                    except Exception:
                        pass
        else:
            try:
                await send_html(
                    ack_bot,
                    message.from_user.id,
                    err_text,
                    reply_to_message_id=message.id,
                )
            except Exception:
                pass


async def download_forward_media(
    client: pyrogram.Client, message: pyrogram.types.Message
):
    """处理转发给机器人的媒体消息（含带网页预览 t.me 链接的兜底分流）。

    时序保证：
    1. 不在发 Ack 前 await 任何 User Client 网络请求；
    2. 本地 dedupe 命中重复时直接秒发 SKIPPED 卡（无需 Ack 与 source fetch）；
    3. 否则立刻用 Bot Client 发轻量 Ack 卡，交给 _spawn_bg_task 后台解析并立即 return。
    """
    if message.text and message.text.strip().startswith(("https://t.me", "http://t.me")):
        await download_from_link(client, message)
        return

    if message.media and getattr(message, message.media.value, None):
        bot_pm_chat_id = (
            getattr(getattr(message, "chat", None), "id", None)
            or message.from_user.id
        )
        # If forwarded from a channel/group, resolve source asynchronously after immediate Ack
        if message.forward_from_chat:
            fwd_chat = message.forward_from_chat
            source_chat_id = fwd_chat.id
            source_message_id = message.forward_from_message_id or 0
            source_chat_title = getattr(fwd_chat, "title", None) or ""
            fwd_username = getattr(fwd_chat, "username", None) or ""

            if not source_message_id:
                await direct_download(
                    _bot,
                    bot_pm_chat_id,
                    message,
                    message,
                    client,
                    source_chat_id=source_chat_id,
                    source_message_id=0,
                    source_chat_title=source_chat_title,
                    use_bot_client=True,
                )
                return

            source_link = build_source_link(
                source_chat_id,
                source_message_id,
                username=fwd_username,
            )

            # 1. 本地零网络元数据提取 + Dedupe 快速预检（<100ms, fail-open）
            local_cand = None
            local_dedupe_res = None
            local_file_name = ""
            try:
                pm_caption = getattr(message, "caption", None)
                pm_mgid = getattr(message, "media_group_id", None)
                if (
                    _bot.app is not None
                    and pm_caption
                    and pm_mgid
                    and bot_pm_chat_id != source_chat_id
                    and hasattr(_bot.app, "set_raw_caption_name")
                ):
                    try:
                        _bot.app.set_raw_caption_name(bot_pm_chat_id, pm_mgid, str(pm_caption))
                    except Exception:
                        pass
                local_cand = extract_media_candidate(
                    message,
                    app=_bot.app,
                    chat_id=source_chat_id,
                    chat_title=source_chat_title,
                    source_link=source_link,
                )
                if local_cand is not None:
                    local_cand.message_id = int(source_message_id)
                    local_file_name = resolve_candidate_display_name(local_cand)
                    local_dedupe_res = get_dedupe_service().precheck(
                        local_cand,
                        bypass_dedupe=False,
                        is_protected_forward=False,
                    )
            except Exception as pre_err:
                logger.warning(
                    f"Forward local dedupe precheck error (fail-open) "
                    f"chat={source_chat_id} msg={source_message_id}: {pre_err}"
                )
                local_dedupe_res = None

            if local_dedupe_res is not None and local_dedupe_res.should_skip:
                await direct_download(
                    _bot,
                    source_chat_id,
                    message,
                    message,
                    _bot.client,
                    source_chat_id=source_chat_id,
                    source_message_id=source_message_id,
                    source_chat_title=source_chat_title,
                    effective_message_id=source_message_id,
                    cache_download_message=False,
                    source_link=source_link,
                    use_bot_client=False,
                    prechecked_dedupe=(local_cand, local_dedupe_res),
                )
                return

            # 2. 立即发轻量 Ack 占位卡（仅走 Bot Client，绝不阻塞在 User Client）
            ack_bot = _bot.bot or client
            ack_msg = None
            try:
                ack_msg = await send_html(
                    ack_bot,
                    message.from_user.id,
                    render_forward_ack(
                        source_title=source_chat_title,
                        file_name=local_file_name,
                    ),
                    reply_to_message_id=message.id,
                )
            except Exception as ack_err:
                logger.warning(
                    f"Forward: failed to send Ack card chat={source_chat_id} msg={source_message_id}: {ack_err}"
                )

            # 3. 后台协程单次短超时解析来源并原地更新 Ack 卡；handler 立刻返回释放 worker
            _spawn_bg_task(
                _finish_forward_media(
                    client=client,
                    message=message,
                    ack_message=ack_msg,
                    source_chat_id=source_chat_id,
                    source_message_id=source_message_id,
                    source_chat_title=source_chat_title,
                    fwd_username=fwd_username,
                    source_link=source_link,
                )
            )
            return

        # Direct upload or forward from user (no source channel info) -> Bot Client perspective
        await direct_download(
            _bot,
            bot_pm_chat_id,
            message,
            message,
            client,
            use_bot_client=True,
        )
        return

    await send_html(client, message.from_user.id, render_error_no_media())


async def download_from_link(client: pyrogram.Client, message: pyrogram.types.Message):
    """通过单条 Telegram 消息链接直接下载。"""
    if not message.text or not message.text.strip().startswith(("https://t.me", "http://t.me")):
        return

    text = message.text.split()
    if len(text) != 1:
        await send_html(client, message.from_user.id, render_error_invalid_link())
        return

    try:
        chat_id, message_id, _ = await parse_link(_bot.client, text[0])
        entity = await _bot.client.get_chat(chat_id) if chat_id else None
    except Exception as e:
        await send_html(
            client,
            message.from_user.id,
            render_error_chat_resolve(e),
            reply_to_message_id=message.id,
        )
        return

    if entity and message_id:
        title = entity.title or entity.first_name or str(entity.id)
        set_chat_title(entity.id, title)
        download_message = await retry(
            _bot.client.get_messages, args=(chat_id, message_id)
        )
        if download_message and not getattr(download_message, "empty", False):
            await direct_download(
                _bot,
                entity.id,
                message,
                download_message,
                _bot.client,
                source_chat_id=entity.id,
                source_message_id=message_id,
                source_chat_title=title,
            )
        else:
            await send_html(
                client,
                message.from_user.id,
                render_error_msg_unavailable(),
                reply_to_message_id=message.id,
            )
        return

    await send_html(
        client,
        message.from_user.id,
        render_error_invalid_link(),
        reply_to_message_id=message.id,
    )


# pylint: disable = R0912, R0915,R0914


async def download_from_bot(client: pyrogram.Client, message: pyrogram.types.Message):
    """批量下载命令 /download。"""
    args = (message.text or "").split(maxsplit=4)
    if not message.text or len(args) < 4:
        await send_html(client, message.from_user.id, render_error_download_usage())
        return

    url = args[1]
    try:
        start_offset_id = int(args[2])
        end_offset_id = int(args[3])
    except Exception:
        await send_html(client, message.from_user.id, render_error_download_usage())
        return

    limit = 0
    if end_offset_id:
        if end_offset_id < start_offset_id:
            await send_html(
                client,
                message.from_user.id,
                render_error_range_invalid(start_offset_id, end_offset_id),
                reply_to_message_id=message.id,
            )
            return

        limit = end_offset_id - start_offset_id + 1

    download_filter = args[4] if len(args) > 4 else None

    if download_filter:
        download_filter = replace_date_time(download_filter)
        res, err = _bot.filter.check_filter(download_filter)
        if not res:
            await send_html(
                client,
                message.from_user.id,
                render_error_filter_syntax(err),
                reply_to_message_id=message.id,
            )
            return None
    entity = None
    try:
        chat_id, _, _ = await parse_link(_bot.client, url)
        if chat_id:
            entity = await _bot.client.get_chat(chat_id)
        if not entity:
            await send_html(client, message.from_user.id, render_error_invalid_link())
            return

        chat_title = entity.title or entity.first_name or str(entity.id)
        set_chat_title(entity.id, chat_title)
        chat_download_config = ChatDownloadConfig()
        chat_download_config.last_read_message_id = start_offset_id
        chat_download_config.download_filter = download_filter
        node = TaskNode(
            chat_id=entity.id,
            from_user_id=message.from_user.id,
            reply_message_id=0,
            replay_message="",
            limit=limit,
            start_offset_id=start_offset_id,
            end_offset_id=end_offset_id,
            bot=_bot.bot,
            task_id=_bot.gen_task_id(),
            task_id_display=get_storage().next_display_id(),
        )
        node.source_chat_title = chat_title
        node.reply_chat_id = message.from_user.id
        last_reply_message = await task_notifier.send_initial_card(
            _bot.bot,
            message.from_user.id,
            node,
            TaskPhase.SCANNING,
            reply_to_message_id=message.id,
        )
        _bot.add_task_node(node)
        try:
            saved_ok = save_task(
                task_id=node.task_id,
                chat_id=entity.id,
                url=url,
                start_offset_id=start_offset_id,
                end_offset_id=end_offset_id,
                limit=limit,
                download_filter=download_filter,
                from_user_id=message.from_user.id,
                task_type="batch_download",
                extra_data={
                    "task_id_display": node.task_id_display,
                    "source_chat_title": chat_title,
                    "reply_message_id": node.reply_message_id,
                    "reply_chat_id": node.reply_chat_id,
                },
                download_state="downloading",
            )
        except Exception as save_err:
            logger.error(f"download_from_bot: save_task failed for task={node.task_id}: {save_err}")
            _bot.remove_task_node(node.task_id)
            if last_reply_message:
                await edit_html(
                    _bot.bot,
                    message.from_user.id,
                    last_reply_message.id,
                    render_storage_error(save_err),
                    reply_markup=None,
                )
            return
        if not saved_ok:
            logger.warning(f"download_from_bot: save_task refused task={node.task_id}")
            _bot.remove_task_node(node.task_id)
            if last_reply_message:
                await edit_html(
                    _bot.bot,
                    message.from_user.id,
                    last_reply_message.id,
                    render_duplicate_task(),
                    reply_markup=None,
                )
            return
        _spawn_bg_task(
            _bot.download_chat_task(_bot.client, chat_download_config, node),
            loop=getattr(_bot.app, "loop", None),
        )
    except Exception as e:
        await send_html(
            client,
            message.from_user.id,
            render_error_chat_resolve(e),
        )
        return


async def get_forward_task_node(
    client: pyrogram.Client,
    message: pyrogram.types.Message,
    task_type: TaskType,
    src_chat_link: str,
    dst_chat_link: str,
    offset_id: int = 0,
    end_offset_id: int = 0,
    download_filter: str = None,
    reply_comment: bool = False,
):
    """创建转发 / 监听转发任务节点并发出初始 HTML 任务卡。"""
    limit: int = 0

    if end_offset_id:
        if end_offset_id < offset_id:
            await send_html(
                client,
                message.from_user.id,
                render_error_range_invalid(offset_id, end_offset_id),
                reply_to_message_id=message.id,
            )
            return None

        limit = end_offset_id - offset_id + 1

    try:
        src_chat_id, _, _ = await parse_link(_bot.client, src_chat_link)
        dst_chat_id, target_msg_id, topic_id = await parse_link(_bot.client, dst_chat_link)
    except Exception as e:
        await send_html(
            client,
            message.from_user.id,
            render_error_chat_resolve(e),
            reply_to_message_id=message.id,
        )
        return None

    if not src_chat_id or not dst_chat_id:
        logger.info(f"{src_chat_id} {dst_chat_id}")
        await send_html(
            client,
            message.from_user.id,
            render_error_invalid_link(),
            reply_to_message_id=message.id,
        )
        return None

    try:
        src_chat = await _bot.client.get_chat(src_chat_id)
        dst_chat = await _bot.client.get_chat(dst_chat_id)
    except Exception as e:
        await send_html(
            client,
            message.from_user.id,
            render_error_chat_resolve(e),
            reply_to_message_id=message.id,
        )
        logger.exception(f"get chat error: {e}")
        return None

    me = await client.get_me()
    if dst_chat.id == me.id:
        await send_html(
            client,
            message.from_user.id,
            render_error_forward_self(),
            reply_to_message_id=message.id,
        )
        return None

    if download_filter:
        download_filter = replace_date_time(download_filter)
        res, err = _bot.filter.check_filter(download_filter)
        if not res:
            await send_html(
                client,
                message.from_user.id,
                render_error_filter_syntax(err),
                reply_to_message_id=message.id,
            )
            return None

    src_title = getattr(src_chat, "title", None) or getattr(src_chat, "first_name", None) or str(src_chat.id)
    dst_title = getattr(dst_chat, "title", None) or getattr(dst_chat, "first_name", None) or str(dst_chat.id)
    set_chat_title(src_chat.id, src_title)
    set_chat_title(dst_chat.id, dst_title)

    node = TaskNode(
        chat_id=src_chat.id,
        from_user_id=message.from_user.id,
        upload_telegram_chat_id=dst_chat_id,
        reply_message_id=0,
        replay_message="",
        has_protected_content=src_chat.has_protected_content,
        download_filter=download_filter,
        limit=limit,
        start_offset_id=offset_id,
        end_offset_id=end_offset_id,
        bot=_bot.bot,
        task_id=_bot.gen_task_id(),
        task_type=task_type,
        topic_id=topic_id,
        task_id_display=get_storage().next_display_id(),
    )
    node.source_chat_title = src_title
    node.dst_chat_title = dst_title
    node.is_reply_comment = bool(reply_comment)
    node.reply_chat_id = message.from_user.id

    if target_msg_id and reply_comment:
        node.reply_to_message = await _bot.client.get_discussion_message(
            dst_chat_id, target_msg_id
        )

    node.upload_user = _bot.client
    if not dst_chat.type is pyrogram.enums.ChatType.BOT:
        has_permission = await check_user_permission(_bot.client, me.id, dst_chat.id)
        if has_permission:
            node.upload_user = _bot.bot

    init_phase = TaskPhase.LISTENING if task_type is TaskType.ListenForward else TaskPhase.SCANNING
    await task_notifier.send_initial_card(
        _bot.bot,
        message.from_user.id,
        node,
        init_phase,
        reply_to_message_id=message.id,
    )

    _bot.add_task_node(node)
    return node


# pylint: disable = R0914
async def forward_message_impl(
    client: pyrogram.Client, message: pyrogram.types.Message, reply_comment: bool
):
    """执行转发命令（/forward 与 /forward_to_comments）。"""
    cmd_name = "forward_to_comments" if reply_comment else "forward"

    args = (message.text or "").split(maxsplit=5)
    if len(args) < 5:
        await send_html(client, message.from_user.id, render_error_forward_usage(cmd_name))
        return

    src_chat_link = args[1]
    dst_chat_link = args[2]

    try:
        offset_id = int(args[3])
        end_offset_id = int(args[4])
    except Exception:
        await send_html(client, message.from_user.id, render_error_forward_usage(cmd_name))
        return

    download_filter = args[5] if len(args) > 5 else None

    node = await get_forward_task_node(
        client,
        message,
        TaskType.Forward,
        src_chat_link,
        dst_chat_link,
        offset_id,
        end_offset_id,
        download_filter,
        reply_comment,
    )

    if not node:
        return

    # Persist forward task for crash recovery (S-03: mark downloading immediately so pending consumer skips it)
    try:
        saved_ok = save_task(
            task_id=node.task_id,
            chat_id=node.chat_id,
            url=src_chat_link,
            start_offset_id=offset_id,
            end_offset_id=end_offset_id,
            limit=node.limit,
            download_filter=download_filter,
            from_user_id=message.from_user.id,
            task_type="forward",
            extra_data={
                "dst_chat_id": node.upload_telegram_chat_id,
                "dst_chat_link": dst_chat_link,
                "dst_chat_title": node.dst_chat_title,
                "source_chat_title": node.source_chat_title,
                "task_id_display": node.task_id_display,
                "reply_message_id": node.reply_message_id,
                "reply_chat_id": node.reply_chat_id,
            },
            download_state="downloading",
        )
    except Exception as save_err:
        logger.error(f"forward_message_impl: save_task failed for task={node.task_id}: {save_err}")
        _bot.remove_task_node(node.task_id)
        if node.reply_message_id:
            await edit_html(
                _bot.bot,
                message.from_user.id,
                node.reply_message_id,
                render_storage_error(save_err),
                reply_markup=None,
            )
        return
    if not saved_ok:
        logger.warning(f"forward_message_impl: save_task refused task={node.task_id}")
        _bot.remove_task_node(node.task_id)
        if node.reply_message_id:
            await edit_html(
                _bot.bot,
                message.from_user.id,
                node.reply_message_id,
                render_duplicate_task(),
                reply_markup=None,
            )
        return

    if not node.has_protected_content:
        node.is_running = True
        forward_failed = False
        try:
            async for item in get_chat_history_v2(  # type: ignore
                _bot.client,
                node.chat_id,
                limit=node.limit,
                max_id=node.end_offset_id,
                offset_id=offset_id,
                reverse=True,
            ):
                if node.is_stop_transmission:
                    break
                await forward_normal_content(_bot.bot, node, item)
                # Update progress for crash recovery
                update_task_progress(node.task_id, item.id)
                if node.is_stop_transmission:
                    break
        except Exception as e:
            forward_failed = True
            node.error_summary = str(e)
            logger.exception(f"forward_message_impl error for task {node.task_id_display}: {e}")
        finally:
            # 按精确终态刷新一次，避免 finally 覆盖错误或停止文案
            if forward_failed:
                await task_notifier.refresh_task_card(
                    node, force=True, force_phase=TaskPhase.FAILED, bot=_bot.bot
                )
                node.stop_transmission()
            elif node.is_stop_transmission:
                await task_notifier.refresh_task_card(
                    node, force=True, force_phase=TaskPhase.CANCELLED, bot=_bot.bot
                )
            else:
                done_total = (
                    node.success_forward_task
                    + node.failed_forward_task
                    + node.skip_forward_task
                )
                final_phase = TaskPhase.EMPTY if done_total == 0 else TaskPhase.COMPLETED
                await task_notifier.refresh_task_card(
                    node, force=True, force_phase=final_phase, bot=_bot.bot
                )
            complete_task(node.task_id)
            _bot.remove_task_node(node.task_id)
    else:
        await forward_msg(node, offset_id)
        complete_task(node.task_id)


async def forward_messages(client: pyrogram.Client, message: pyrogram.types.Message):
    """
    Forwards messages from one chat to another.

    Parameters:
        client (pyrogram.Client): The pyrogram client.
        message (pyrogram.types.Message): The message containing the command.

    Returns:
        None
    """
    return await forward_message_impl(client, message, False)


async def forward_normal_content(
    client: pyrogram.Client, node: TaskNode, message: pyrogram.types.Message
):
    """Forward normal content"""
    forward_ret = ForwardStatus.FailedForward
    caption = message.caption
    if caption:
        caption = validate_title(caption)
        _bot.app.set_caption_name(node.chat_id, message.media_group_id, caption)
    else:
        caption = _bot.app.get_caption_name(node.chat_id, message.media_group_id)

    if caption and _bot.app.is_match_advertisement(caption):
        forward_ret = ForwardStatus.SkipForward
        if message.media_group_id:
            # TODO
            node.upload_status[message.id] = UploadStatus.SkipUpload
        return

    if node.download_filter:
        meta_data = MetaData()
        set_meta_data(meta_data, message, caption)
        _bot.filter.set_meta_data(meta_data)
        if not _bot.filter.exec(node.download_filter):
            forward_ret = ForwardStatus.SkipForward
            if message.media_group_id:
                node.upload_status[message.id] = UploadStatus.SkipUpload
                await proc_cache_forward(_bot.client, node, message, False, _bot.app)
            await report_bot_forward_status(client, node, forward_ret)
            return

    await upload_telegram_chat_message(
        _bot.client, node.upload_user, _bot.app, node, message
    )


async def forward_msg(node: TaskNode, message_id: int):
    """Forward normal message"""

    chat_download_config = ChatDownloadConfig()
    chat_download_config.last_read_message_id = message_id
    chat_download_config.download_filter = node.download_filter  # type: ignore

    await _bot.download_chat_task(_bot.client, chat_download_config, node)


# Global flood wait cooldown is now unified in pyrogram_extension._unified_flood_wait

_consume_claim_lock: Optional[asyncio.Lock] = None
_consume_claim_lock_loop = None


def _get_consume_claim_lock() -> asyncio.Lock:
    """Return an asyncio.Lock bound to the current running event loop to serialize
    the concurrency-guard -> claim_next_pending -> _consuming.add critical section."""
    global _consume_claim_lock, _consume_claim_lock_loop
    loop = asyncio.get_running_loop()
    if _consume_claim_lock is None or _consume_claim_lock_loop is not loop:
        _consume_claim_lock = asyncio.Lock()
        _consume_claim_lock_loop = loop
    return _consume_claim_lock


async def _notify_pending_terminal(
    *,
    task_id,
    display_id: str,
    chat_id,
    msg_id,
    from_user_id,
    extra: dict,
    phase: TaskPhase,
    error_message: str = "",
    source_link: str = "",
    file_name: str = "",
):
    """补齐 pending 消费黑洞路径的终态卡片（失败/取消），避免旧消息永久停留在排队中。"""
    if not _bot or not _bot.bot:
        return
    try:
        node = _bot.find_task_node(task_id) or _bot.find_task_node(display_id)
        if node is None:
            reply_msg_id = int((extra or {}).get("reply_message_id") or 0)
            reply_chat_id = (extra or {}).get("reply_chat_id") or from_user_id
            if not reply_msg_id and not reply_chat_id:
                return
            node = TaskNode(
                chat_id=chat_id or 0,
                from_user_id=from_user_id or reply_chat_id or 0,
                reply_message_id=reply_msg_id,
                limit=1,
                bot=_bot.bot,
                task_id=task_id,
                task_id_display=display_id,
            )
            node.reply_chat_id = reply_chat_id or 0
            node.source_chat_id = (extra or {}).get("source_chat_id", 0) or chat_id or 0
            node.source_message_id = (extra or {}).get("source_message_id", 0) or msg_id or 0
            node.source_chat_title = (extra or {}).get("source_chat_title", "") or (extra or {}).get("chat_title", "") or ""
        if file_name and not node.current_file_name:
            node.current_file_name = file_name
        if error_message:
            node.error_summary = error_message
        if phase is TaskPhase.CANCELLED:
            node.is_stop_transmission = True
        elif phase is TaskPhase.FAILED:
            node.failed_download_task = max(getattr(node, "failed_download_task", 0), 1)
        await task_notifier.refresh_task_card(
            node, force=True, force_phase=phase, bot=_bot.bot
        )
        _bot.remove_task_node(node.task_id)
    except Exception as e:
        logger.debug(f"_notify_pending_terminal failed for task {task_id}: {e}")


async def _consume_one_pending():
    """Consume exactly one pending task via StorageBackend.claim_next_pending().
    Single-shot, no loop. Atomically claims pending -> fetching, releases back to
    pending on any transient error/cooldown, and transitions to downloading on handoff.
    """
    import logging
    logger = logging.getLogger("bot.pending")
    claimed_task_id = None
    handed_off = False
    terminal_failed = False
    in_queue_added = False
    consuming_added = False
    storage = get_storage()
    try:
        from module.task_store import remove_task
        add_download_task = _bot.add_download_task
        client = _bot.client
        if not client:
            return

        async with _get_consume_claim_lock():
            # 并发守卫：通过共享 runtime 读取内存计数器，彻底消除 __main__ 双模块陷阱 (M1)
            in_queue_count = len(getattr(_bot, '_in_queue', set()))
            consuming_count = len(getattr(_bot, '_consuming', set()))
            max_tasks = getattr(_bot.app, 'max_download_task', 5)
            _active = runtime.active_downloads
            _total_active = _active + in_queue_count + consuming_count
            if _total_active >= max_tasks:
                logger.debug(f"Pending consumer: concurrency guard blocked (active={_active} in_queue={in_queue_count} consuming={consuming_count} max={max_tasks})")
                return

            # Check authoritative FloodWait 420 and transient network backoff BEFORE claiming a pending task
            if is_flood_wait_active():
                from module.pyrogram_extension import get_flood_wait_remaining
                remaining = int(get_flood_wait_remaining())
                logger.debug(f"Pending consumer: authoritative FLOOD_WAIT cooldown, {remaining}s remaining")
                return
            from module.pyrogram_extension import is_network_backoff_active, get_network_backoff_remaining
            if is_network_backoff_active():
                remaining = int(get_network_backoff_remaining())
                logger.debug(f"Pending consumer: network backoff active, {remaining}s remaining")
                return

            exclude_ids = set(getattr(_bot, '_in_queue', set())) | set(getattr(_bot, '_consuming', set()))
            # M11: Run blocking storage I/O off the asyncio event loop thread
            claim_ts = time.time()
            claimed = await asyncio.to_thread(storage.claim_next_pending, exclude_task_ids=exclude_ids)
            if claimed is None:
                return

            task_id = claimed.effective_task_id
            claimed_task_id = task_id
            chat_id = claimed.chat_id
            extra = dict(claimed.extra_data or {})
            msg_id = claimed.message_id or extra.get("message_id") or extra.get("source_message_id")
            from_user_id = claimed.from_user_id or ""
            display_id = claimed.display_id or extra.get("task_id_display") or str(task_id)

            if chat_id and msg_id:
                # 认领成功 = 该任务此刻确实在队列中：剪掉早于本次认领的陈旧
                # 取消标记（消息被删过又重新下载的场景），否则新任务会在
                # handoff 或下载中被误判为"已取消"而报废。fetch 期间产生的
                # 实时删除标记时间戳更新，不会被剪掉（F-05 保护保留）。
                prune_stale_cancelled(
                    claim_ts, str(task_id), display_id, f"{chat_id}_{msg_id}"
                )
                # Mark as consuming BEFORE releasing claim lock so concurrent
                # _consume_one_pending() calls cannot bypass max_download_task.
                if not hasattr(_bot, '_consuming'):
                    _bot._consuming = set()
                _bot._consuming.add(task_id)
                consuming_added = True

        # M11: Malformed pending record (missing chat_id/msg_id) must be marked terminal_failed
        # and removed instead of cycling back to pending head-of-line every 2 seconds.
        if not chat_id or not msg_id:
            logger.warning(
                f"Pending consumer: invalid pending record task={task_id} "
                f"(chat_id={chat_id}, msg_id={msg_id}), marking terminal failed"
            )
            terminal_failed = True
            try:
                await asyncio.to_thread(
                    add_failed_download,
                    chat_id=chat_id or 0,
                    msg_id=msg_id or 0,
                    task_id=display_id,
                    file_name=claimed.file_name or "",
                    error_message="无效任务记录（缺少 chat_id 或 message_id）",
                    total_size=claimed.total_size or 0,
                    source_link=claimed.source_link or "",
                    from_user_id=str(from_user_id) if from_user_id else "",
                    internal_task_id=task_id,
                )
            except Exception:
                pass
            try:
                await asyncio.to_thread(remove_task, task_id)
            except Exception:
                pass
            await _notify_pending_terminal(
                task_id=task_id,
                display_id=display_id,
                chat_id=chat_id,
                msg_id=msg_id,
                from_user_id=from_user_id,
                extra=extra,
                phase=TaskPhase.FAILED,
                error_message="无效任务记录（缺少 chat_id 或 message_id）",
                source_link=claimed.source_link or "",
                file_name=claimed.file_name or "",
            )
            cleanup_pending_task_memory(task_id)
            return

        try:
            cid = int(chat_id)
        except (ValueError, TypeError):
            cid = chat_id

        use_bot_client = bool(extra.get("use_bot_client"))
        fetch_client = (_bot.bot or client) if use_bot_client else client

        try:
            # Use cached message from direct_download if available (skip get_messages)
            cached_msg = _bot._cached_messages.pop(task_id, None)
            if cached_msg:
                msg = cached_msg
            else:
                try:
                    msg = None
                    # S4: When source_link is present (e.g. PG retry of a forwarded/linked message),
                    # resolve via parse_link first to obtain a fresh message reference.
                    # For Bot Client perspective tasks (use_bot_client=True), fetch (cid, msg_id)
                    # directly from Bot Client instead of re-resolving an inaccessible source channel link.
                    source_link_val = "" if use_bot_client else (claimed.source_link or "").strip()
                    if source_link_val:
                        try:
                            link_chat_id, link_msg_id, _ = await asyncio.wait_for(
                                parse_link(fetch_client, source_link_val), timeout=60
                            )
                            if link_chat_id and link_msg_id:
                                link_msg = await asyncio.wait_for(
                                    fetch_client.get_messages(link_chat_id, int(link_msg_id)),
                                    timeout=300,
                                )
                                if link_msg and not link_msg.empty:
                                    msg = link_msg
                                    cid = msg.chat.id if msg.chat else link_chat_id
                                    msg_id = msg.id
                        except (
                            asyncio.TimeoutError,
                            TimeoutError,
                            pyrogram.errors.exceptions.flood_420.FloodWait,
                            pyrogram.errors.FloodPremiumWait,
                        ):
                            raise
                        except Exception as link_err:
                            logger.warning(
                                f"Pending consumer: source_link parse fallback failed ({source_link_val}): {link_err}; "
                                f"trying direct get_messages({cid}, {msg_id})"
                            )
                    if msg is None:
                        msg = await asyncio.wait_for(fetch_client.get_messages(cid, int(msg_id)), timeout=300)
                except asyncio.TimeoutError:
                    _pending_timeout_counts[task_id] = _pending_timeout_counts.get(task_id, 0) + 1
                    consecutive = _pending_timeout_counts[task_id]
                    from module.pyrogram_extension import set_network_backoff, record_timeout_error
                    backoff = min(60 * consecutive, 600)
                    set_network_backoff(backoff + 5, f"get_messages 网络超时 chat {cid} msg {msg_id} (第{consecutive}次)")
                    record_timeout_error(f"pending get_messages timeout chat {cid} msg {msg_id}")
                    if consecutive % 5 == 1:
                        logger.warning(
                            f"Pending consumer: get_messages TIMEOUT (300s) x{consecutive} for "
                            f"chat {cid} msg {msg_id}, backoff {backoff}s. "
                            f"Task stays pending (never fails on network)."
                        )
                    return
                except (
                    pyrogram.errors.exceptions.flood_420.FloodWait,
                    pyrogram.errors.FloodPremiumWait,
                ) as e:
                    wait_val = getattr(e, "value", 60)
                    from module.pyrogram_extension import set_flood_wait
                    from module.throttle import global_throttle_state
                    set_flood_wait(wait_val, f"FloodWait {wait_val}s on get_messages chat {cid} msg {msg_id}")
                    logger.warning(
                        f"Pending consumer: FLOOD_WAIT {wait_val}s on get_messages "
                        f"(chat {cid} msg {msg_id}), pausing consumer. Task stays pending."
                    )
                    if from_user_id and _bot and _bot.bot:
                        try:
                            from module.pin_status import throttle_pin_manager
                            from module.pyrogram_extension import get_flood_wait_snapshot

                            target_uid = extra.get("reply_chat_id") or int(from_user_id)
                            notify_on = getattr(_bot.app, "notify_enabled", True) if _bot.app else True
                            pin_act = await throttle_pin_manager.sync_state(
                                _bot.bot,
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
                            if not pin_handled and notify_on:
                                await throttle_notifier.notify_flood_wait(
                                    _bot.bot,
                                    target_uid,
                                    wait_val,
                                    min_notify_sec=global_throttle_state.config.flood_wait_notify_min_sec,
                                )
                        except Exception:
                            pass
                    return
                except Exception as e:
                    if isinstance(e, TimeoutError):
                        _pending_timeout_counts[task_id] = _pending_timeout_counts.get(task_id, 0) + 1
                        consecutive = _pending_timeout_counts[task_id]
                        backoff = min(60 * consecutive, 600)
                        from module.pyrogram_extension import set_network_backoff, record_timeout_error
                        set_network_backoff(backoff + 5, f"get_messages 连接超时 chat {cid} msg {msg_id} (第{consecutive}次)")
                        record_timeout_error(f"pending get_messages TimeoutError chat {cid} msg {msg_id}")
                        if consecutive % 5 == 1:
                            logger.warning(
                                f"Pending consumer: TimeoutError x{consecutive} for chat {cid} msg {msg_id}: {e}, "
                                f"backoff {backoff}s. Task stays pending (never fails on network)."
                            )
                        return
                    _net_err_str = str(e)
                    _is_net_err = (
                        "client has not been started" in _net_err_str.lower()
                        or "connectionerror" in _net_err_str.lower()
                        or "connection" in _net_err_str.lower()
                        or "timeout" in _net_err_str.lower()
                        or "flood" in _net_err_str.lower()
                    )
                    if _is_net_err:
                        _pending_timeout_counts[task_id] = _pending_timeout_counts.get(task_id, 0) + 1
                        consecutive = _pending_timeout_counts[task_id]
                        backoff = min(60 * consecutive, 180)
                        from module.pyrogram_extension import set_network_backoff
                        set_network_backoff(
                            backoff + 5,
                            f"get_messages 网络错误 chat {cid} msg {msg_id} (第{consecutive}次)",
                        )
                        if consecutive % 5 == 1:
                            logger.warning(
                                f"Pending consumer: get_messages network error x{consecutive} "
                                f"for chat {cid} msg {msg_id}: {e}, "
                                f"backoff {backoff}s. Task stays pending (never fails on network)."
                            )
                        return
                    logger.warning(f"Pending consumer: get_messages failed for chat {cid} msg {msg_id}: {e}, moving to failed")
                    terminal_failed = True
                    try:
                        await asyncio.to_thread(
                            add_failed_download,
                            chat_id=cid,
                            msg_id=msg_id,
                            task_id=display_id,
                            file_name="",
                            error_message=f"获取消息失败: {e}",
                            total_size=0,
                            source_link=claimed.source_link or "",
                            from_user_id=str(from_user_id) if from_user_id else "",
                            internal_task_id=task_id,
                        )
                    except Exception:
                        pass
                    await asyncio.to_thread(remove_task, task_id)
                    await _notify_pending_terminal(
                        task_id=task_id,
                        display_id=display_id,
                        chat_id=cid,
                        msg_id=msg_id,
                        from_user_id=from_user_id,
                        extra=extra,
                        phase=TaskPhase.FAILED,
                        error_message=f"获取消息失败: {e}",
                        source_link=claimed.source_link or "",
                    )
                    cleanup_pending_task_memory(task_id)
                    return
            if not msg or msg.empty:
                logger.warning(f"Pending consumer: msg {msg_id} not found in chat {cid}, moving to failed")
                terminal_failed = True
                source_link = claimed.source_link or ""
                if not source_link and (claimed.source_chat_id or extra.get("source_chat_id")) and (claimed.source_message_id or extra.get("source_message_id")):
                    sid = claimed.source_chat_id or extra["source_chat_id"]
                    smid = claimed.source_message_id or extra["source_message_id"]
                    link_id = str(sid)[4:] if str(sid).startswith("-100") else str(sid)
                    source_link = f"https://t.me/c/{link_id}/{smid}"
                try:
                    await asyncio.to_thread(
                        add_failed_download,
                        chat_id=cid,
                        msg_id=msg_id,
                        task_id=display_id,
                        file_name="",
                        error_message="消息不存在或已被删除",
                        total_size=0,
                        source_link=source_link,
                        from_user_id=str(from_user_id) if from_user_id else "",
                        internal_task_id=task_id,
                    )
                except Exception:
                    pass
                await asyncio.to_thread(remove_task, task_id)
                await _notify_pending_terminal(
                    task_id=task_id,
                    display_id=display_id,
                    chat_id=cid,
                    msg_id=msg_id,
                    from_user_id=from_user_id,
                    extra=extra,
                    phase=TaskPhase.FAILED,
                    error_message="消息不存在或已被删除",
                    source_link=source_link,
                )
                cleanup_pending_task_memory(task_id)
                return
            _pending_timeout_counts.pop(task_id, None)
        except Exception:
            raise

        # Abort handoff if the task was cancelled or deleted while fetching
        # Keep task_id in _bot._consuming across this await until atomic handoff to _bot._in_queue
        # so concurrent _consume_one_pending() calls cannot slip past max_download_task.
        still_fetching = await asyncio.to_thread(
            storage.find_task, str(task_id), allowed_statuses=("fetching",)
        )
        if (
            still_fetching is None
            or is_task_cancelled(f"{cid}_{msg_id}")
            or is_task_cancelled(task_id)
            or (display_id and is_task_cancelled(display_id))
        ):
            logger.info(
                f"Pending consumer: task {task_id} (chat {cid} msg {msg_id}) was cancelled/deleted during fetching, aborting handoff"
            )
            terminal_failed = True
            if still_fetching is not None:
                try:
                    await asyncio.to_thread(
                        storage.delete_task, str(task_id), allowed_statuses=("fetching",)
                    )
                except Exception:
                    pass
            await _notify_pending_terminal(
                task_id=task_id,
                display_id=display_id,
                chat_id=cid,
                msg_id=msg_id,
                from_user_id=from_user_id,
                extra=extra,
                phase=TaskPhase.CANCELLED,
            )
            cleanup_pending_task_memory(task_id)
            return

        node = _bot.task_node.get(int(task_id)) if str(task_id).isdigit() else _bot.task_node.get(task_id)
        saved_reply_msg_id = int(extra.get("reply_message_id") or 0)
        saved_reply_chat_id = extra.get("reply_chat_id") or from_user_id or cid
        if not node:
            node = TaskNode(
                chat_id=cid,
                from_user_id=from_user_id or cid,
                reply_message_id=saved_reply_msg_id,
                limit=1,
                bot=_bot.bot,
                task_id=task_id,
                task_id_display=display_id,
            )
            node.reply_chat_id = saved_reply_chat_id
            node.source_chat_id = claimed.source_chat_id or extra.get("source_chat_id", 0) or cid
            node.source_message_id = claimed.source_message_id or extra.get("source_message_id", 0) or int(msg_id)
            if use_bot_client:
                node.source_chat_title = (
                    claimed.chat_title
                    or extra.get("source_chat_title", "")
                    or extra.get("chat_title", "")
                    or getattr(getattr(msg, "chat", None), "title", "")
                    or ""
                )
                node.client = _bot.bot or client
            else:
                node.source_chat_title = (
                    getattr(getattr(msg, "chat", None), "title", "")
                    or claimed.chat_title
                    or extra.get("source_chat_title", "")
                    or extra.get("chat_title", "")
                    or ""
                )
                node.client = _bot.client or client
            node.current_file_name = claimed.file_name or extra.get("filename", "") or ""
            node.bypass_dedupe = bool(extra.get("bypass_dedupe") or extra.get("force_download"))
            if isinstance(extra.get("dedupe_meta"), dict):
                node.dedupe_meta = dict(extra["dedupe_meta"])
            _bot.add_task_node(node)
        else:
            if not node.reply_message_id and saved_reply_msg_id:
                node.reply_message_id = saved_reply_msg_id
            if not node.reply_chat_id and saved_reply_chat_id:
                node.reply_chat_id = saved_reply_chat_id
            if use_bot_client:
                node.client = _bot.bot or client
            elif node.client is None:
                node.client = _bot.client or client
            if extra.get("bypass_dedupe") or extra.get("force_download"):
                node.bypass_dedupe = True
            if isinstance(extra.get("dedupe_meta"), dict) and not node.dedupe_meta:
                node.dedupe_meta = dict(extra["dedupe_meta"])
            if not node.source_chat_title:
                node.source_chat_title = (
                    getattr(getattr(msg, "chat", None), "title", "")
                    or claimed.chat_title
                    or extra.get("source_chat_title", "")
                    or ""
                )

        _bot._in_queue.add(task_id)
        in_queue_added = True
        if consuming_added:
            _bot._consuming.discard(task_id)
            consuming_added = False
        node.is_running = True

        # 消费阶段二次命名兜底（覆盖存量坏名 pending 任务与重启恢复任务）：
        # 在发/刷新 RUNNING 卡片之前，若当前显示名缺失或为坏名，优先用 User Client 补拉相册 caption。
        if _bot.app is not None and msg is not None:
            try:
                from module.group_caption import (
                    pick_group_caption_client,
                    resolve_bad_name_with_group_caption,
                )
                from module.naming import is_bad_name, resolve_chat_config

                _eff_ncfg = resolve_chat_config(
                    getattr(_bot.app, "naming", None),
                    chat_id=node.source_chat_id or cid,
                    chat_title=node.source_chat_title,
                )
                _cur_fname = (node.current_file_name or "").strip()
                if _eff_ncfg.enabled and (
                    not _cur_fname
                    or is_bad_name(_cur_fname, _eff_ncfg)
                    or bool(extra.get("needs_name_fix"))
                ):
                    _cap_cli = pick_group_caption_client(
                        _bot.client or (fetch_client if not use_bot_client else None),
                        fallback_client=runtime.get_main_client(),
                    )
                    _fixed_fname = await resolve_bad_name_with_group_caption(
                        msg,
                        app=_bot.app,
                        client=_cap_cli,
                        chat_id=node.source_chat_id or cid,
                        chat_title=node.source_chat_title,
                        current_name=_cur_fname,
                        timeout=5.0,
                        source_chat_id=node.source_chat_id,
                        source_message_id=node.source_message_id,
                    )
                    if _fixed_fname and not is_bad_name(_fixed_fname, _eff_ncfg):
                        node.current_file_name = _fixed_fname
                        upd_extra = getattr(storage, "update_extra_data", None)
                        if callable(upd_extra):
                            try:
                                await asyncio.to_thread(
                                    upd_extra,
                                    task_id,
                                    {"filename": _fixed_fname, "needs_name_fix": False},
                                )
                            except Exception:
                                pass
            except Exception as _fix_err:
                logger.debug(
                    f"Pending consumer bad-name fix skipped for task {task_id} (msg {msg_id}): {_fix_err}"
                )

        # 重启恢复优先复用已持久化的原任务卡；仅旧任务缺少 reply_message_id 时降级发新卡并回写存储
        if _bot and _bot.bot:
            target_chat = node.reply_chat_id or from_user_id
            if node.reply_message_id:
                try:
                    await task_notifier.refresh_task_card(
                        node, force=True, force_phase=TaskPhase.RUNNING, bot=_bot.bot
                    )
                except Exception as e:
                    logger.debug(f"Pending consumer reuse card refresh failed: {e}")
            elif target_chat:
                try:
                    sent_card = await task_notifier.send_initial_card(
                        _bot.bot,
                        target_chat,
                        node,
                        TaskPhase.RUNNING,
                    )
                    if sent_card is not None and node.reply_message_id:
                        upd_extra = getattr(storage, "update_extra_data", None)
                        if callable(upd_extra):
                            try:
                                await asyncio.to_thread(
                                    upd_extra,
                                    task_id,
                                    {
                                        "reply_message_id": node.reply_message_id,
                                        "reply_chat_id": node.reply_chat_id,
                                    },
                                )
                            except Exception as ue:
                                logger.debug(f"Failed to persist fallback reply_message_id: {ue}")
                except Exception as e:
                    logger.warning(f"Pending consumer notification failed: {e}")

        if (
            is_task_cancelled(f"{cid}_{msg_id}")
            or is_task_cancelled(task_id)
            or (display_id and is_task_cancelled(display_id))
        ):
            logger.info(
                f"Pending consumer: task {task_id} (chat {cid} msg {msg_id}) cancelled before enqueue, aborting"
            )
            terminal_failed = True
            _bot._in_queue.discard(task_id)
            in_queue_added = False
            try:
                await asyncio.to_thread(
                    storage.delete_task, str(task_id), allowed_statuses=("fetching",)
                )
            except Exception:
                pass
            await _notify_pending_terminal(
                task_id=task_id,
                display_id=display_id,
                chat_id=cid,
                msg_id=msg_id,
                from_user_id=from_user_id,
                extra=extra,
                phase=TaskPhase.CANCELLED,
            )
            cleanup_pending_task_memory(task_id)
            return

        queued_ok = await add_download_task(msg, node)
        if not queued_ok:
            # M11 / F-10: Roll back _in_queue slot (and ensure no leaked placeholder) when enqueue fails
            logger.warning(f"Pending consumer: add_download_task returned False for task {task_id} (msg {msg_id})")
            _bot._in_queue.discard(task_id)
            in_queue_added = False
            delete_download_result_entry(cid, int(msg_id))
            if getattr(msg, "empty", False):
                terminal_failed = True
                try:
                    await asyncio.to_thread(
                        add_failed_download,
                        chat_id=cid,
                        msg_id=msg_id,
                        task_id=display_id,
                        file_name="",
                        error_message="消息不存在或已被删除",
                        total_size=0,
                        source_link=claimed.source_link or "",
                        from_user_id=str(from_user_id) if from_user_id else "",
                        internal_task_id=task_id,
                    )
                except Exception:
                    pass
                await asyncio.to_thread(remove_task, task_id)
                await _notify_pending_terminal(
                    task_id=task_id,
                    display_id=display_id,
                    chat_id=cid,
                    msg_id=msg_id,
                    from_user_id=from_user_id,
                    extra=extra,
                    phase=TaskPhase.FAILED,
                    error_message="消息不存在或已被删除",
                    source_link=claimed.source_link or "",
                )
                cleanup_pending_task_memory(task_id)
            return

        if (
            is_task_cancelled(f"{cid}_{msg_id}")
            or is_task_cancelled(task_id)
            or (display_id and is_task_cancelled(display_id))
        ):
            logger.info(
                f"Pending consumer: task {task_id} (chat {cid} msg {msg_id}) cancelled during enqueue, skipping placeholder"
            )
            terminal_failed = True
            node.stop_transmission()
            try:
                await asyncio.to_thread(
                    storage.delete_task, str(task_id), allowed_statuses=("fetching", "downloading")
                )
            except Exception:
                pass
            await _notify_pending_terminal(
                task_id=task_id,
                display_id=display_id,
                chat_id=cid,
                msg_id=msg_id,
                from_user_id=from_user_id,
                extra=extra,
                phase=TaskPhase.CANCELLED,
            )
            cleanup_pending_task_memory(task_id)
            return

        if ensure_placeholder(
            chat_id=cid,
            msg_id=int(msg_id),
            task_id=task_id,
            task_id_display=getattr(node, "task_id_display", str(task_id)),
            source_chat_title=node.source_chat_title or getattr(msg.chat, "title", "") or claimed.chat_title or extra.get("source_chat_title", ""),
            source_chat_id=node.source_chat_id or cid,
            source_message_id=node.source_message_id or int(msg_id),
        ):
            logger.info(f"Placeholder created in _download_result for task {task_id} (chat {cid} msg {msg_id})")

        try:
            await asyncio.to_thread(storage.mark_downloading, task_id)
        except Exception as md_err:
            # Message is already in asyncio.Queue and will be picked up by worker;
            # worker itself also discards _in_queue and updates state. Log warning only.
            logger.warning(f"Pending consumer: mark_downloading warning for task {task_id}: {md_err}")
        handed_off = True
        logger.info(f"Pending consumer: queued task {task_id} (msg {msg_id}) to download queue")
    except Exception as e:
        logger.warning(f"Pending consumer error: {e}")
    finally:
        if consuming_added and claimed_task_id is not None:
            _bot._consuming.discard(claimed_task_id)
        # M11: Roll back _in_queue slot if handoff failed before queuing
        if in_queue_added and not handed_off and claimed_task_id is not None:
            _bot._in_queue.discard(claimed_task_id)
        # Release claimed task back to 'pending' if fetching was aborted by transient error
        if claimed_task_id is not None and not handed_off and not terminal_failed:
            try:
                await asyncio.to_thread(storage.update_download_state, claimed_task_id, "pending")
            except Exception as rel_err:
                logger.warning(f"Failed to release claimed task {claimed_task_id} back to pending: {rel_err}")


async def _pending_consumer_loop():
    """Periodically fill the worker queue with pending tasks.

    Runs every 2s. Uses lightweight O(1) limit=1 check on StorageBackend via
    asyncio.to_thread() so PG latency never blocks the asyncio event loop (M11).
    """
    import logging
    logger = logging.getLogger("bot.pending_loop")
    while True:
        try:
            await asyncio.sleep(2)
            _, total_pending = await asyncio.to_thread(get_storage().list_pending, offset=0, limit=1)
            if total_pending > 0:
                await _consume_one_pending()
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.warning(f"Pending consumer loop error: {e}")


async def set_listen_forward_msg(
    client: pyrogram.Client, message: pyrogram.types.Message
):
    """开启实时监听转发。"""
    args = (message.text or "").split(maxsplit=3)

    if len(args) < 3:
        await send_html(
            client,
            message.from_user.id,
            render_error_forward_usage("listen_forward"),
        )
        return

    src_chat_link = args[1]
    dst_chat_link = args[2]
    download_filter = args[3] if len(args) > 3 else None

    node = await get_forward_task_node(
        client,
        message,
        TaskType.ListenForward,
        src_chat_link,
        dst_chat_link,
        download_filter=download_filter,
    )

    if not node:
        return

    if node.chat_id in _bot.listen_forward_chat:
        old_node = _bot.listen_forward_chat[node.chat_id]
        old_node.is_running = False
        old_node.stop_transmission()
        try:
            await task_notifier.refresh_task_card(
                old_node, force=True, force_phase=TaskPhase.CANCELLED, bot=_bot.bot or client
            )
        except Exception as e:
            logger.debug(f"Failed to refresh replaced listen_forward card: {e}")
        _bot.remove_task_node(old_node.task_id)

    node.is_running = True
    _bot.listen_forward_chat[node.chat_id] = node

    # 用事件驱动替代轮询：注册 NewMessage handler 实时监听
    _bot._register_listen_handler()


def _is_node_terminal(node: Optional[TaskNode]) -> bool:
    """判断任务节点是否已进入终态（已发终态通知或非监听任务已完成）。"""
    if node is None:
        return True
    return bool(
        getattr(node, "final_notified", False)
        or (node.task_type is not TaskType.ListenForward and node.is_finish())
    )


def _build_light_node_from_record(
    rec: Any,
    *,
    bot: Any = None,
    fallback_reply_mid: int = 0,
    fallback_reply_cid: Any = 0,
) -> Optional[TaskNode]:
    """从存储 TaskRecord 重建轻量 TaskNode，保留批量/转发类型、msg_limit=0 与目标群路由信息。"""
    if rec is None:
        return None
    extra = dict(getattr(rec, "extra_data", None) or {})
    reply_mid = int(extra.get("reply_message_id") or 0) or int(fallback_reply_mid or 0)
    reply_cid = extra.get("reply_chat_id") or getattr(rec, "from_user_id", 0) or fallback_reply_cid
    if not reply_mid or not reply_cid:
        return None

    rec_task_type = str(getattr(rec, "task_type", "") or "")
    rec_status = str(getattr(rec, "status", "") or "")
    eff_tid = getattr(rec, "effective_task_id", None)
    disp_id = getattr(rec, "display_id", "") or str(eff_tid if eff_tid is not None else "")

    if rec_task_type in ("batch_download", "forward"):
        node_limit = int(getattr(rec, "msg_limit", 0) or 0)
    else:
        node_limit = int(getattr(rec, "msg_limit", 0) or 1)

    node_kwargs: Dict[str, Any] = {
        "chat_id": getattr(rec, "chat_id", 0),
        "from_user_id": getattr(rec, "from_user_id", 0) or reply_cid,
        "reply_message_id": reply_mid,
        "limit": node_limit,
        "bot": bot,
        "task_id": eff_tid,
        "task_id_display": disp_id,
    }
    if rec_task_type == "forward":
        node_kwargs["task_type"] = TaskType.Forward
        dst_chat_id = extra.get("dst_chat_id")
        if dst_chat_id not in (None, ""):
            node_kwargs["upload_telegram_chat_id"] = dst_chat_id
    elif rec_task_type == "listen_forward":
        node_kwargs["task_type"] = TaskType.ListenForward
        dst_chat_id = extra.get("dst_chat_id")
        if dst_chat_id not in (None, ""):
            node_kwargs["upload_telegram_chat_id"] = dst_chat_id

    node = TaskNode(**node_kwargs)
    node.reply_chat_id = reply_cid
    node.source_chat_id = (
        getattr(rec, "source_chat_id", None)
        or extra.get("source_chat_id")
        or getattr(rec, "chat_id", 0)
    )
    node.source_message_id = (
        getattr(rec, "source_message_id", None)
        or getattr(rec, "message_id", None)
        or extra.get("source_message_id")
        or extra.get("message_id")
        or 0
    )
    node.source_chat_title = (
        getattr(rec, "chat_title", "")
        or extra.get("source_chat_title", "")
        or extra.get("chat_title", "")
        or ""
    )
    if rec_task_type in ("forward", "listen_forward"):
        node.dst_chat_title = str(extra.get("dst_chat_title", "") or "")
    node.current_file_name = getattr(rec, "file_name", "") or extra.get("filename", "") or ""
    node.start_offset_id = int(getattr(rec, "start_offset_id", 0) or 0)
    node.end_offset_id = int(getattr(rec, "end_offset_id", 0) or 0)
    if rec_status in ("fetching", "downloading"):
        node.phase = TaskPhase.RUNNING.value
    else:
        node.phase = TaskPhase.QUEUED.value
    return node


async def _cancel_or_stop_node_and_refresh(node: TaskNode) -> bool:
    """统一停止单个活跃节点、清理待执行/监听状态并立即更新其 Telegram 任务卡。"""
    if _is_node_terminal(node):
        return False

    tid = node.task_id
    node.stop_transmission()
    _bot.stop_task(str(tid))
    if node.task_type is TaskType.ListenForward:
        await task_notifier.refresh_task_card(
            node, force=True, force_phase=TaskPhase.CANCELLED, bot=_bot.bot
        )
        _bot.remove_task_node(tid)
        return True

    if node.total_task > 0:
        # 已有下载条目：先记录未完成项为“手动终止”并移除其活跃进度，绝不误删已完成历史
        _cleanup_stopped_task(node)
        try:
            storage = get_storage()
            await asyncio.to_thread(
                storage.delete_task,
                str(tid),
                allowed_statuses=("pending", "fetching", "interrupted"),
            )
        except Exception:
            pass
        if node.limit == 1 and getattr(node, "chat_id", 0) and getattr(node, "source_message_id", 0):
            # 若仍存在未完成占位条目则清理，不删除 completed 历史
            _delete_download_progress(
                f"{node.chat_id}_{node.source_message_id}",
                allowed_statuses=("pending", "fetching", "downloading"),
            )
    else:
        # 未开始下载的排队占位任务：直接清理待执行记录与未完成占位，不动已完成历史
        try:
            storage = get_storage()
            await asyncio.to_thread(
                storage.delete_task,
                str(tid),
                allowed_statuses=("pending", "fetching", "interrupted"),
            )
        except Exception:
            pass
        if node.limit == 1 and getattr(node, "chat_id", 0) and getattr(node, "source_message_id", 0):
            _delete_download_progress(
                f"{node.chat_id}_{node.source_message_id}",
                allowed_statuses=("pending", "fetching", "downloading"),
            )

    await task_notifier.refresh_task_card(
        node, force=True, force_phase=TaskPhase.CANCELLED, bot=_bot.bot
    )
    if node.total_task == 0:
        complete_task(tid)
        _bot.remove_task_node(tid)
    return True


_ACTIVE_SYNC_STATUSES = ("pending", "fetching", "downloading", "interrupted")


async def sync_task_card_for_webui(action: str, identifier, *, fallback_rec=None) -> None:
    """由 WebUI 跨线程调度到主事件循环，实时同步 Telegram 任务卡状态（P1）。"""
    if not _bot or not _bot.bot or identifier in (None, ""):
        return
    try:
        is_delete_action = action in ("delete", "cancel", "remove_pending")
        if is_delete_action and fallback_rec is not None:
            rec_status = str(getattr(fallback_rec, "status", "") or "")
            if rec_status not in _ACTIVE_SYNC_STATUSES:
                return

        node = _bot.find_task_node(identifier)
        if node is not None and is_delete_action:
            if getattr(node, "final_notified", False) or (
                node.task_type is not TaskType.ListenForward and node.is_finish()
            ):
                return

        fallback_reply_mid = 0
        fallback_reply_cid: Any = 0
        if node is not None and action in ("retry_queued", "force_queued") and _is_node_terminal(node):
            # PG 重试/强制下载会原地复用同一 task_id；若旧终态节点仍在内存，必须先取消其终态补偿并移除，
            # 再基于 fallback_rec 重建全新轻量节点，避免 update_reply_message 误判 is_finish() 删除新 pending 任务。
            fallback_reply_mid = int(getattr(node, "reply_message_id", 0) or 0)
            fallback_reply_cid = getattr(node, "reply_chat_id", 0) or getattr(node, "from_user_id", 0)
            task_notifier.cancel_pending_final(node.task_id)
            _bot.remove_task_node(node.task_id)
            node = None

        if node is None:
            # 待执行任务可能仅在存储中（如重启恢复后未加载 TaskNode），优先用预读快照或查存储
            rec = fallback_rec
            if rec is None:
                allowed = _ACTIVE_SYNC_STATUSES if is_delete_action else None
                rec = await asyncio.to_thread(
                    get_storage().find_task, str(identifier), allowed_statuses=allowed
                )
            if rec is not None:
                rec_status = str(getattr(rec, "status", "") or "")
                if is_delete_action and rec_status not in _ACTIVE_SYNC_STATUSES:
                    return
                node = _build_light_node_from_record(
                    rec,
                    bot=_bot.bot,
                    fallback_reply_mid=fallback_reply_mid,
                    fallback_reply_cid=fallback_reply_cid,
                )
        if node is None:
            return

        if action == "pause":
            await task_notifier.refresh_task_card(
                node, force=True, force_phase=TaskPhase.PAUSED, is_paused=True, bot=_bot.bot
            )
        elif action == "resume":
            await task_notifier.refresh_task_card(
                node, force=True, force_phase=None, is_paused=False, bot=_bot.bot
            )
        elif action == "retry_queued":
            task_notifier.reset_for_retry(node)
            node.bypass_dedupe = True
            await task_notifier.refresh_task_card(
                node, force=True, force_phase=TaskPhase.QUEUED, bot=_bot.bot
            )
        elif action == "force_queued":
            task_notifier.reset_for_retry(node)
            node.is_retry = False
            node.bypass_dedupe = True
            await task_notifier.refresh_task_card(
                node, force=True, force_phase=TaskPhase.QUEUED, bot=_bot.bot
            )
        elif is_delete_action:
            node.stop_transmission()
            await task_notifier.refresh_task_card(
                node, force=True, force_phase=TaskPhase.CANCELLED, bot=_bot.bot
            )
            if action == "remove_pending":
                _bot.remove_task_node(node.task_id)
    except Exception as e:
        logger.debug(f"sync_task_card_for_webui({action}, {identifier}) failed: {e}")


def schedule_webui_card_sync(action: str, identifier, *, fallback_rec=None) -> bool:
    """线程安全投递：从 Flask 线程异步刷新对应 Telegram 任务卡。"""
    def _kick():
        try:
            _spawn_bg_task(
                sync_task_card_for_webui(action, identifier, fallback_rec=fallback_rec)
            )
        except Exception:
            pass

    try:
        return runtime.call_soon_threadsafe(_kick)
    except Exception:
        return False


async def stop(client: pyrogram.Client, message: pyrogram.types.Message):
    """发送精简 /stop 面板（直接展示活跃任务 #display_id 与文件/群名）。"""
    active = _bot.get_active_tasks()
    text, markup = build_stop_panel(active)
    await send_html(client, message.chat.id, text, reply_markup=markup)


async def _safe_answer_query(query: pyrogram.types.CallbackQuery, text: str = ""):
    try:
        await query.answer(text)
    except Exception:
        pass


async def _clear_query_keyboard(client: pyrogram.Client, query: pyrogram.types.CallbackQuery):
    try:
        msg = getattr(query, "message", None)
        if msg is not None and getattr(msg, "chat", None) is not None:
            if global_edit_gate.should_skip_edit(msg.chat.id, consume=True):
                return
            await client.edit_message_reply_markup(msg.chat.id, msg.id, reply_markup=None)
    except Exception as exc:
        fw_sec = _extract_flood_wait_seconds(exc)
        if fw_sec is not None:
            msg = getattr(query, "message", None)
            cid = getattr(getattr(msg, "chat", None), "id", None) if msg is not None else None
            global_edit_gate.note_flood_wait(
                fw_sec,
                f"edit_reply_markup FloodWait {fw_sec}s",
                chat_id=cid,
            )


async def _handle_card_retry_callback(
    client: pyrogram.Client, query: pyrogram.types.CallbackQuery, tid_str: str
):
    """处理单文件失败卡上的 [🔄 重试] 按钮：复用原任务卡并防连点。"""
    msg = getattr(query, "message", None)
    card_msg_id = getattr(msg, "id", 0) if msg else 0
    card_chat_id = getattr(getattr(msg, "chat", None), "id", 0) if msg else 0

    storage = get_storage()
    # 先尝试按内部 task_id、display_id 或原 node 查找对应失败记录
    candidates = [tid_str]
    existing_node = _bot.find_task_node(tid_str)
    if existing_node is not None:
        if getattr(existing_node, "task_id_display", ""):
            candidates.append(str(existing_node.task_id_display))
        if getattr(existing_node, "chat_id", 0) and getattr(existing_node, "source_message_id", 0):
            candidates.append(f"{existing_node.chat_id}_{existing_node.source_message_id}")

    retried = None
    for cand in candidates:
        retried = await asyncio.to_thread(storage.retry_failed, cand)
        if retried is not None:
            break

    if retried is None:
        await _safe_answer_query(query, notify_text("toast_retry_unavailable"))
        # 连续双击失败卡重试时，若该 card_msg_id 已被刚创建的活跃 TaskNode 接管，绝不清空其键盘
        has_active_bound = bool(card_msg_id) and any(
            getattr(n, "reply_message_id", 0) == card_msg_id
            and not getattr(n, "final_notified", False)
            and not getattr(n, "is_stop_transmission", False)
            for n in list(_bot.task_node.values())
        )
        if not has_active_bound:
            await _clear_query_keyboard(client, query)
        return

    new_tid = retried.effective_task_id
    new_did = retried.display_id or str(new_tid)
    if existing_node is not None:
        task_notifier.cancel_pending_final(existing_node.task_id)
        _bot.remove_task_node(existing_node.task_id)
    # 持久化原卡 message_id / chat_id 到 extra_data，重启也能复用同一张卡
    if card_msg_id and card_chat_id:
        upd_extra = getattr(storage, "update_extra_data", None)
        if callable(upd_extra):
            try:
                await asyncio.to_thread(
                    upd_extra,
                    new_tid,
                    {"reply_message_id": card_msg_id, "reply_chat_id": card_chat_id},
                )
            except Exception:
                pass

    clear_cancelled_task(
        retried.composite_key,
        str(new_tid),
        str(new_did),
        tid_str,
    )

    # 绑定同一张任务卡并立即刷新为“重试排队中”，避免重复点击
    node = TaskNode(
        chat_id=retried.chat_id,
        from_user_id=retried.from_user_id or card_chat_id,
        reply_message_id=card_msg_id,
        limit=1,
        bot=_bot.bot or client,
        task_id=new_tid,
        task_id_display=new_did,
    )
    node.reply_chat_id = card_chat_id or retried.from_user_id or 0
    node.source_chat_id = retried.source_chat_id or retried.chat_id
    node.source_message_id = retried.source_message_id or retried.message_id or 0
    node.source_chat_title = retried.chat_title or ""
    node.current_file_name = retried.file_name or ""
    retried_extra = getattr(retried, "extra_data", None) or {}
    node.client = (_bot.bot or client) if bool(retried_extra.get("use_bot_client")) else _bot.client
    task_notifier.reset_for_retry(node)
    node.bypass_dedupe = True
    node.is_running = True
    _bot.add_task_node(node)

    await _safe_answer_query(query, notify_text("toast_retry_queued"))
    await task_notifier.refresh_task_card(
        node, force=True, force_phase=TaskPhase.QUEUED, bot=_bot.bot or client
    )


async def _handle_card_force_callback(
    client: pyrogram.Client, query: pyrogram.types.CallbackQuery, tid_str: str
):
    """处理跳过卡上的 [⬇️ 强制下载] 按钮：写排除记录、原子转入 pending、复用原卡并防连点。"""
    msg = getattr(query, "message", None)
    card_msg_id = getattr(msg, "id", 0) if msg else 0
    card_chat_id = getattr(getattr(msg, "chat", None), "id", 0) if msg else 0
    from_uid = getattr(getattr(query, "from_user", None), "id", 0) or card_chat_id

    storage = get_storage()
    candidates = [tid_str]
    existing_node = _bot.find_task_node(tid_str)
    if existing_node is not None:
        if getattr(existing_node, "task_id_display", ""):
            candidates.append(str(existing_node.task_id_display))
        if getattr(existing_node, "chat_id", 0) and getattr(existing_node, "source_message_id", 0):
            candidates.append(f"{existing_node.chat_id}_{existing_node.source_message_id}")

    # Pre-read skipped record to capture file_unique_id / chat_id / message_id for exclusion
    skipped_rec = None
    for cand in candidates:
        skipped_rec = await asyncio.to_thread(
            storage.find_task, cand, allowed_statuses=("skipped",)
        )
        if skipped_rec is not None:
            break

    forced = None
    for cand in candidates:
        forced = await asyncio.to_thread(storage.force_download_skipped, cand)
        if forced is not None:
            break

    if forced is None:
        await _safe_answer_query(query, notify_text("toast_force_unavailable"))
        has_active_bound = bool(card_msg_id) and any(
            getattr(n, "reply_message_id", 0) == card_msg_id
            and not getattr(n, "final_notified", False)
            and not getattr(n, "is_stop_transmission", False)
            for n in list(_bot.task_node.values())
        )
        if not has_active_bound:
            await _clear_query_keyboard(client, query)
        return

    # Write dedupe exclusion (PG with JSON fallback) so future runs do not re-block this item
    try:
        rec_extra = dict(getattr(forced, "extra_data", None) or {})
        dm = rec_extra.get("dedupe_meta") if isinstance(rec_extra.get("dedupe_meta"), dict) else {}
        fuid = (
            str(rec_extra.get("file_unique_id") or "")
            or str((dm.get("current") or {}).get("file_unique_id") or "")
            or (
                str((getattr(skipped_rec, "extra_data", None) or {}).get("file_unique_id") or "")
                if skipped_rec is not None
                else ""
            )
        )
        await asyncio.to_thread(
            get_dedupe_service().record_force_exclusion,
            file_unique_id=fuid,
            chat_id=forced.chat_id,
            message_id=forced.message_id,
            reason="force_download",
            created_by=f"tg:{from_uid}",
            task_id=forced.id if isinstance(forced.id, int) else None,
        )
    except Exception as exc:
        logger.warning(f"Failed to record force_download exclusion for {tid_str}: {exc}")

    new_tid = forced.effective_task_id
    new_did = forced.display_id or str(new_tid)
    if existing_node is not None:
        task_notifier.cancel_pending_final(existing_node.task_id)
        _bot.remove_task_node(existing_node.task_id)

    if card_msg_id and card_chat_id:
        upd_extra = getattr(storage, "update_extra_data", None)
        if callable(upd_extra):
            try:
                await asyncio.to_thread(
                    upd_extra,
                    new_tid,
                    {
                        "reply_message_id": card_msg_id,
                        "reply_chat_id": card_chat_id,
                        "bypass_dedupe": True,
                        "force_download": True,
                    },
                )
            except Exception:
                pass

    clear_cancelled_task(
        forced.composite_key,
        str(new_tid),
        str(new_did),
        tid_str,
    )

    node = TaskNode(
        chat_id=forced.chat_id,
        from_user_id=forced.from_user_id or card_chat_id,
        reply_message_id=card_msg_id,
        limit=1,
        bot=_bot.bot or client,
        task_id=new_tid,
        task_id_display=new_did,
    )
    node.reply_chat_id = card_chat_id or forced.from_user_id or 0
    node.source_chat_id = forced.source_chat_id or forced.chat_id
    node.source_message_id = forced.source_message_id or forced.message_id or 0
    node.source_chat_title = forced.chat_title or ""
    node.current_file_name = forced.file_name or ""
    forced_extra = getattr(forced, "extra_data", None) or {}
    node.client = (_bot.bot or client) if bool(forced_extra.get("use_bot_client")) else _bot.client
    task_notifier.reset_for_retry(node)
    node.is_retry = False
    node.bypass_dedupe = True
    node.is_running = True
    _bot.add_task_node(node)

    await _safe_answer_query(query, notify_text("toast_force_queued"))
    await task_notifier.refresh_task_card(
        node, force=True, force_phase=TaskPhase.QUEUED, bot=_bot.bot or client
    )


async def on_query_handler(
    client: pyrogram.Client, query: pyrogram.types.CallbackQuery
):
    """统一处理任务卡按钮（t:）、/stop 面板（s:）及旧版本按钮优雅过期提示。"""
    data = str(getattr(query, "data", "") or "")
    msg = getattr(query, "message", None)
    chat_id = getattr(getattr(msg, "chat", None), "id", 0) if msg else 0
    msg_id = getattr(msg, "id", 0) if msg else 0

    # 1. 任务卡轻交互按钮：t:<action>:<task_id>
    if data.startswith("t:"):
        parts = data.split(":", 2)
        if len(parts) != 3:
            await _safe_answer_query(query, notify_text("toast_invalid_action"))
            return
        action, tid_str = parts[1], parts[2]

        if action == "retry":
            await _handle_card_retry_callback(client, query, tid_str)
            return

        if action == "force":
            await _handle_card_force_callback(client, query, tid_str)
            return

        node = _bot.find_task_node(tid_str)
        if node is None and action in ("pause", "resume"):
            storage = get_storage()
            rec = await asyncio.to_thread(
                storage.find_task,
                tid_str,
                allowed_statuses=_ACTIVE_SYNC_STATUSES,
            )
            if rec is not None:
                eff_tid = rec.effective_task_id
                disp_id = rec.display_id or str(eff_tid)
                if action == "pause":
                    _pause_download_task(str(eff_tid))
                    if disp_id and disp_id != str(eff_tid):
                        _pause_download_task(str(disp_id))
                    if rec.composite_key:
                        _pause_download_task(rec.composite_key)
                    await _safe_answer_query(query, notify_text("toast_paused"))
                else:
                    _resume_download_task(str(eff_tid))
                    if disp_id and disp_id != str(eff_tid):
                        _resume_download_task(str(disp_id))
                    if rec.composite_key:
                        _resume_download_task(rec.composite_key)
                    await _safe_answer_query(query, notify_text("toast_resumed"))
                light_node = _build_light_node_from_record(
                    rec,
                    bot=_bot.bot or client,
                    fallback_reply_mid=msg_id,
                    fallback_reply_cid=chat_id,
                )
                if light_node is not None:
                    if action == "pause":
                        await task_notifier.refresh_task_card(
                            light_node,
                            force=True,
                            force_phase=TaskPhase.PAUSED,
                            is_paused=True,
                            bot=_bot.bot or client,
                        )
                    else:
                        await task_notifier.refresh_task_card(
                            light_node,
                            force=True,
                            force_phase=None,
                            is_paused=False,
                            bot=_bot.bot or client,
                        )
                return

        if node is None and action in ("cancel", "stop"):
            storage = get_storage()
            pending_rec = await asyncio.to_thread(
                storage.find_task,
                tid_str,
                allowed_statuses=("pending", "fetching", "interrupted"),
            )
            if pending_rec is not None:
                eff_tid = pending_rec.effective_task_id
                disp_id = pending_rec.display_id or str(eff_tid)
                cancel_keys = [tid_str, str(eff_tid)]
                if disp_id:
                    cancel_keys.append(str(disp_id))
                if pending_rec.composite_key:
                    cancel_keys.append(pending_rec.composite_key)
                mark_task_cancelled(*cancel_keys)
                try:
                    await asyncio.to_thread(
                        storage.delete_task,
                        str(eff_tid),
                        allowed_statuses=("pending", "fetching", "interrupted"),
                    )
                except Exception:
                    pass
                cleanup_pending_task_memory(eff_tid)
                if pending_rec.chat_id and pending_rec.message_id:
                    _delete_download_progress(
                        f"{pending_rec.chat_id}_{pending_rec.message_id}",
                        allowed_statuses=("pending", "fetching", "downloading"),
                    )
                await _safe_answer_query(
                    query,
                    notify_text("toast_cancelled" if action == "cancel" else "toast_stopped"),
                )
                light_node = _build_light_node_from_record(
                    pending_rec,
                    bot=_bot.bot or client,
                    fallback_reply_mid=msg_id,
                    fallback_reply_cid=chat_id,
                )
                if light_node is not None:
                    light_node.stop_transmission()
                    await task_notifier.refresh_task_card(
                        light_node, force=True, force_phase=TaskPhase.CANCELLED, bot=_bot.bot or client
                    )
                else:
                    await _clear_query_keyboard(client, query)
                return

        if _is_node_terminal(node):
            await _safe_answer_query(query, notify_text("toast_task_finished"))
            await _clear_query_keyboard(client, query)
            return

        if action == "pause":
            _pause_download_task(str(node.task_id))
            if node.chat_id and node.source_message_id:
                _pause_download_task(f"{node.chat_id}_{node.source_message_id}")
            await _safe_answer_query(query, notify_text("toast_paused"))
            await task_notifier.refresh_task_card(
                node, force=True, force_phase=TaskPhase.PAUSED, is_paused=True, bot=_bot.bot or client
            )
            return

        if action == "resume":
            _resume_download_task(str(node.task_id))
            if node.chat_id and node.source_message_id:
                _resume_download_task(f"{node.chat_id}_{node.source_message_id}")
            await _safe_answer_query(query, notify_text("toast_resumed"))
            await task_notifier.refresh_task_card(
                node, force=True, force_phase=None, is_paused=False, bot=_bot.bot or client
            )
            return

        if action in ("cancel", "stop"):
            await _safe_answer_query(
                query,
                notify_text("toast_cancelled" if action == "cancel" else "toast_stopped"),
            )
            await _cancel_or_stop_node_and_refresh(node)
            return

        await _safe_answer_query(query, notify_text("toast_unsupported"))
        return

    # 2. /stop 面板按钮：s:<action>[:<task_id>]
    if data.startswith("s:"):
        parts = data.split(":", 2)
        action = parts[1] if len(parts) >= 2 else ""

        if action == "close":
            await _safe_answer_query(query, notify_text("toast_closed"))
            if chat_id and msg_id:
                try:
                    await edit_html(
                        client, chat_id, msg_id, notify_text("panel_closed_msg"), reply_markup=None
                    )
                except Exception:
                    pass
            return

        if action == "all":
            active = _bot.get_active_tasks()
            text, markup = build_stop_panel(active, confirm_all=True)
            await _safe_answer_query(query, notify_text("toast_confirm_stop_all"))
            if chat_id and msg_id:
                try:
                    await edit_html(client, chat_id, msg_id, text, reply_markup=markup)
                except Exception:
                    pass
            return

        if action == "back":
            active = _bot.get_active_tasks()
            text, markup = build_stop_panel(active, confirm_all=False)
            await _safe_answer_query(query)
            if chat_id and msg_id:
                try:
                    await edit_html(client, chat_id, msg_id, text, reply_markup=markup)
                except Exception:
                    pass
            return

        if action == "all_ok":
            active = _bot.get_active_tasks()
            await _safe_answer_query(query, notify_text("toast_all_stopped"))
            for node in active:
                await _cancel_or_stop_node_and_refresh(node)
            if chat_id and msg_id:
                try:
                    await edit_html(
                        client,
                        chat_id,
                        msg_id,
                        notify_text("panel_all_stopped_msg", n=len(active)),
                        reply_markup=None,
                    )
                except Exception:
                    pass
            return

        if action == "one" and len(parts) == 3:
            tid_str = parts[2]
            node = _bot.find_task_node(tid_str)
            if node is not None and not _is_node_terminal(node):
                await _safe_answer_query(query, notify_text("toast_stopped"))
                await _cancel_or_stop_node_and_refresh(node)
            else:
                await _safe_answer_query(query, notify_text("toast_task_finished"))
            active = _bot.get_active_tasks()
            text, markup = build_stop_panel(active, confirm_all=False)
            if chat_id and msg_id:
                try:
                    await edit_html(client, chat_id, msg_id, text, reply_markup=markup)
                except Exception:
                    pass
            return

        await _safe_answer_query(query, notify_text("toast_invalid_action"))
        return

    # 3. 升级前旧按钮优雅过期兜底（如 stop_download / stop_forward / stop_listen_forward）
    legacy_prefixes = tuple(QueryHandlerStr.get_str(it.value) for it in QueryHandler)
    if any(p in data for p in legacy_prefixes):
        await _safe_answer_query(query, notify_text("toast_btn_expired_stop"))
        await _clear_query_keyboard(client, query)
        return

    await _safe_answer_query(query, notify_text("toast_btn_expired"))
    await _clear_query_keyboard(client, query)


async def forward_to_comments(client: pyrogram.Client, message: pyrogram.types.Message):
    """
    Forwards specified media to a designated comment section.

    Usage: /forward_to_comments <source_chat_link> <destination_chat_link> <msg_start_id> <msg_end_id>

    Parameters:
        client (pyrogram.Client): The pyrogram client.
        message (pyrogram.types.Message): The message containing the command.
    """
    return await forward_message_impl(client, message, True)
