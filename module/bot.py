"""Bot for media downloader"""

import asyncio
import os
import time
from collections import OrderedDict
from datetime import datetime
from typing import Callable, List, Optional, Union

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
    ForwardStatus,
    QueryHandler,
    QueryHandlerStr,
    TaskNode,
    TaskType,
    UploadStatus,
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
    set_chat_title,
    snapshot_download_result,
    snapshot_failed_downloads,
)
from module.filter import Filter
from module.runtime import runtime
from module.storage import get_storage
from module.storage.base import parse_seq_from_display
from module.task_store import save_task, complete_task, get_running_tasks, update_task_progress, get_pending_tasks, update_download_state
from module.get_chat_history_v2 import get_chat_history_v2
from module.language import Language, _t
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

    def stop_task(self, task_id: str):
        """Stop task"""
        if task_id == "all":
            for value in self.task_node.values():
                value.stop_transmission()
        else:
            try:
                task = self.task_node.get(int(task_id))
                if task:
                    task.stop_transmission()
            except Exception:
                return

    async def update_reply_message(self):
        """Update reply message"""
        while self.is_running:
            try:
                for key, value in self.task_node.copy().items():
                    if value.is_running:
                        await report_bot_status(self.bot, value)

                pending_ids_cache = None

                for key, value in self.task_node.copy().items():
                    if value.is_running and value.is_finish():
                        # Send final status update before completing
                        await report_bot_status(self.bot, value, immediate_reply=True)
                        # If stopped by user, move download progress to failed list and clear data
                        if value.is_stop_transmission:
                            _cleanup_stopped_task(value)
                        # Record any failed download_status entries that weren't caught by
                        # download_task (e.g. messages that were queued but never processed)
                        if not value.is_stop_transmission and value.failed_download_task > 0:
                            _record_pending_failures(value)
                        # Safety net: if media_downloader's immediate complete_task failed,
                        # ensure task is marked complete before removal
                        from module.task_store import complete_task
                        complete_task(value.task_id)
                        self.remove_task_node(key)
                        if get_pending_tasks():
                            _bot.app.loop.create_task(_consume_one_pending())
                    elif value.is_running and not value.is_finish() and not value.is_stop_transmission:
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
                            complete_task(value.task_id)
                            self.remove_task_node(key)
                            if get_pending_tasks():
                                _bot.app.loop.create_task(_consume_one_pending())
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
                self.app.loop.create_task(_consume_one_pending())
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
                        await forward_normal_content(client, node, message)
                        from module.pyrogram_extension import report_bot_status
                        await report_bot_status(client, node, immediate_reply=True)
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

        # Command list
        commands = [
            types.BotCommand("help", _t("Help")),
            types.BotCommand(
                "get_info", _t("Get group and user info from message link")
            ),
            types.BotCommand(
                "download",
                _t(
                    "To download the video, use the method to directly enter /download to view"
                ),
            ),
            types.BotCommand(
                "forward",
                _t("Forward video, use the method to directly enter /forward to view"),
            ),
            types.BotCommand(
                "forward_to_comments",
                "Forward media to post comment section",
            ),
            types.BotCommand(
                "listen_forward",
                _t(
                    "Listen forward, use the method to directly enter /listen_forward to view"
                ),
            ),
            types.BotCommand("add_ad", "Add advertisement filter (keyword to skip on forward)"),
            types.BotCommand("remove_ad", "Remove advertisement filter"),
            types.BotCommand("add_replace_ad", "Add replace advertisement (message_link keyword)"),
            types.BotCommand("remove_replace_ad", "Remove replace advertisement (message_link keyword)"),
            types.BotCommand("set_ad", "Set group advertisement (message_link advertisement)"),
            types.BotCommand("set_language", _t("Set language")),
            types.BotCommand("stop", _t("Stop bot download or forward")),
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

        try:
            await send_help_str(self.bot, admin.id)
        except Exception as e:
            logger.warning(f"Failed to send help message: {e}")

        self.reply_task = _bot.app.loop.create_task(_bot.update_reply_message())

        # S-02: Synchronously complete local task state/ID/counter recovery first (zero sleep),
        # then unconditionally start _pending_consumer_loop() so cold starts consume immediately.
        self._sync_local_tasks_on_startup()
        if not self.pending_loop_task or self.pending_loop_task.done():
            self.pending_loop_task = self.app.loop.create_task(_pending_consumer_loop())
            self._pending_loop_started = True

        # Trigger background post-start recovery hook if needed
        _bot.app.loop.create_task(_bot.recover_tasks())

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
        self.bot.add_handler(
            MessageHandler(
                download_forward_media,
                filters=pyrogram.filters.media
                & pyrogram.filters.user(self.allowed_user_ids),
            )
        )
        self.bot.add_handler(
            MessageHandler(
                download_from_link,
                filters=pyrogram.filters.regex(r"^https://t.me.*")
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
    if _bot.bot:
        await _bot.bot.stop()


async def send_help_str(client: pyrogram.Client, chat_id):
    """
    Sends a help string to the specified chat ID using the provided client.

    Parameters:
        client (pyrogram.Client): The Pyrogram client used to send the message.
        chat_id: The ID of the chat to which the message will be sent.

    Returns:
        str: The help string that was sent.

    Note:
        The help string includes information about the Telegram Media Downloader bot,
        its version, and the available commands.
    """

    update_keyboard = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(
                    "Github",
                    url="https://github.com/tangyoha/telegram_media_downloader/releases",
                ),
                InlineKeyboardButton(
                    "Join us", url="https://t.me/TeegramMediaDownload"
                ),
            ]
        ]
    )
    latest_release_str = ""
    # try:
    #     latest_release = get_latest_release(_bot.app.proxy)

    #     latest_release_str = (
    #         f"{_t('New Version')}: [{latest_release['name']}]({latest_release['html_url']})\an"
    #         if latest_release
    #         else ""
    #     )
    # except Exception:
    #     latest_release_str = ""

    msg = (
            f"`\n🤖 {_t('Telegram Media Downloader')}\n"
            f"🌐 {_t('Version')}: {utils.__version__}`\n"
            f"{latest_release_str}\n"
            f"{_t('Available commands:')}\n"
            f"/help - {_t('显示帮助信息')}\n"
            f"/start - {_t('显示帮助信息')}\n"
            f"/get_info <link> - {_t('从消息链接获取群组/频道信息')}\n"
            f"/download <link> <start_id> <end_id> [filter] - {_t('批量下载消息')}\n"
            f"/forward <src_link> <dst_link> <start_id> <end_id> [filter] - {_t('转发消息到目标群组')}\n"
            f"/forward_to_comments <src_link> <dst_link> <start_id> <end_id> - {_t('转发媒体到评论区')}\n"
            f"/listen_forward <src_link> <dst_link> [filter] - {_t('实时监听并自动转发新消息')}\n"
            f"/stop - {_t('停止下载/转发/监听转发（交互式按钮选择）')}\n"
            f"/set_language en|ru|zh|ua - {_t('设置语言')}\n\n"
            f"{_t('**快捷操作（无需命令）：**')}\n"
            f"• {_t('发送 Telegram 消息链接')} - {_t('下载单条消息')}\n"
            f"• {_t('转发一条媒体消息给机器人')} - {_t('下载或重新上传该媒体')}\n\n"
            f"{_t('**说明**')}\n"
            f"• `[option]` {_t('表示可选参数，非必填')}\n"
            f"• {_t('start_id=1 表示从头开始，end_id=0 表示直到末尾')}\n"
        )

    await client.send_message(chat_id, msg, reply_markup=update_keyboard)


async def help_command(client: pyrogram.Client, message: pyrogram.types.Message):
    """
    Sends a message with the available commands and their usage.

    Parameters:
        client (pyrogram.Client): The client instance.
        message (pyrogram.types.Message): The message object.

    Returns:
        None
    """

    await send_help_str(client, message.chat.id)


async def set_language(client: pyrogram.Client, message: pyrogram.types.Message):
    """
    Set the language of the bot.

    Parameters:
        client (pyrogram.Client): The pyrogram client.
        message (pyrogram.types.Message): The message containing the command.

    Returns:
        None
    """

    if len(message.text.split()) != 2:
        await client.send_message(
            message.from_user.id,
            _t("Invalid command format. Please use /set_language en/ru/zh/ua"),
        )
        return

    language = message.text.split()[1]

    try:
        language = Language[language.upper()]
        _bot.app.set_language(language)
        await client.send_message(
            message.from_user.id, f"{_t('Language set to')} {language.name}"
        )
    except KeyError:
        await client.send_message(
            message.from_user.id,
            _t("Invalid command format. Please use /set_language en/ru/zh/ua"),
        )


async def get_info(client: pyrogram.Client, message: pyrogram.types.Message):
    """
    Async function that retrieves information from a group message link.
    """

    msg = _t("Invalid command format. Please use /get_info group_message_link")

    args = message.text.split()
    if len(args) != 2:
        await client.send_message(
            message.from_user.id,
            msg,
        )
        return

    chat_id, message_id, _ = await parse_link(_bot.client, args[1])

    entity = None
    if chat_id:
        entity = await _bot.client.get_chat(chat_id)

    if entity:
        if message_id:
            _message = await retry(_bot.client.get_messages, args=(chat_id, message_id))
            if _message:
                meta_data = MetaData()
                set_meta_data(meta_data, _message)
                msg = (
                    f"`\n"
                    f"{_t('Group/Channel')}\n"
                    f"├─ {_t('id')}: {entity.id}\n"
                    f"├─ {_t('first name')}: {entity.first_name}\n"
                    f"├─ {_t('last name')}: {entity.last_name}\n"
                    f"└─ {_t('name')}: {entity.username}\n"
                    f"{_t('Message')}\n"
                )

                for key, value in meta_data.data().items():
                    if key == "send_name":
                        msg += f"└─ {key}: {value or None}\n"
                    else:
                        msg += f"├─ {key}: {value or None}\n"

                msg += "`"
    await client.send_message(
        message.from_user.id,
        msg,
    )


async def add_filter_advertisement_filter(
    client: pyrogram.Client, message: pyrogram.types.Message
):
    """
    Set the download filter of the bot.

    Parameters:
        client (pyrogram.Client): The pyrogram client.
        message (pyrogram.types.Message): The message containing the command.

    Returns:
        None
    """

    args = message.text.split(maxsplit=1)
    if len(args) != 2:
        await client.send_message(
            message.from_user.id,
            _t("Invalid command format. Please use /add_ad filter"),
        )
        return

    filter_str = args[1]

    if filter_str in _bot.app.filter_advertisement_list:
        await client.send_message(message.from_user.id, f"Filter already exists: {filter_str}")
        return

    _bot.app.filter_advertisement_list.append(filter_str)
    await client.send_message(message.from_user.id, f"Add filter: {filter_str}")
    _bot.app.update_config(True)


async def remove_filter_advertisement_filter(
    client: pyrogram.Client, message: pyrogram.types.Message
):
    """
    Add or remove advertisement filter
    """

    args = message.text.split(maxsplit=1)
    if len(args) != 2:
        await client.send_message(
            message.from_user.id,
            _t("Invalid command format. Please use /remove_ad filter"),
        )
        return

    filter_str = args[1]
    if filter_str in _bot.app.filter_advertisement_list:
        _bot.app.filter_advertisement_list.remove(filter_str)
        await client.send_message(
            message.from_user.id, f"{_t('Remove filter')} : {args[1]}"
        )

        _bot.app.update_config(True)
    else:
        await client.send_message(
            message.from_user.id, f"{_t('Filter')} : {args[1]} {_t('not exist')}"
        )


async def set_add_advertisement(
    client: pyrogram.Client, message: pyrogram.types.Message
):
    """
    Add or remove advertisement filter
    """

    args = message.text.split(maxsplit=2)
    if len(args) < 2:
        await client.send_message(
            message.from_user.id,
            _t("Invalid command format. Please use /set_ad mesage_link advertisement"),
        )
        return

    mesage_link = args[1]
    advertisement_str = None if len(args) < 3 else args[2]

    try:
        chat_id, _, _ = await parse_link(_bot.client, mesage_link)
        if advertisement_str:
            _bot.app.group_add_advertisement[chat_id] = advertisement_str
            _bot.app.update_config(True)
            await client.send_message(
                message.from_user.id, f"Set advertisement : {advertisement_str}"
            )
        else:
            if chat_id in _bot.app.group_add_advertisement:
                del _bot.app.group_add_advertisement[chat_id]
                _bot.app.update_config(True)
                await client.send_message(
                    message.from_user.id, f"Removed advertisement for chat {chat_id}"
                )
            else:
                await client.send_message(
                    message.from_user.id, f"No advertisement set for chat {chat_id}"
                )
    except Exception as e:
        await client.send_message(
            message.from_user.id, f"{_t('Parse link error')}: {e}"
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
    """
    Set the download filter of the bot.

    Parameters:
        client (pyrogram.Client): The pyrogram client.
        message (pyrogram.types.Message): The message containing the command.

    Returns:
        None
    """

    args = message.text.split(maxsplit=2)
    if len(args) != 3:
        await client.send_message(
            message.from_user.id,
            _t("Invalid command format. Please use /add_replace_ad your filter"),
        )
        return

    mesage_link = args[1]
    filter_str = args[2]

    try:
        filter_str = await proc_replace_advertisement(mesage_link, filter_str)
        _bot.app.replace_advertisement_list.append(filter_str)
        _bot.app.update_config(True)
        await client.send_message(
            message.from_user.id, f"{_t('Add filter')} : {filter_str}"
        )
    except Exception as e:
        await client.send_message(
            message.from_user.id, f"{_t('Add filter')} : {filter_str}\n{e}"
        )
        return


async def remove_replace_advertisement_filter(
    client: pyrogram.Client, message: pyrogram.types.Message
):
    """
    Set the download filter of the bot.

    Parameters:
        client (pyrogram.Client): The pyrogram client.
        message (pyrogram.types.Message): The message containing the command.

    Returns:
        None
    """

    args = message.text.split(maxsplit=2)
    if len(args) != 3:
        await client.send_message(
            message.from_user.id,
            _t(
                "Invalid command format. Please use /remove_replace_ad mesage_link advertisement_filter"
            ),
        )
        return

    mesage_link = args[1]
    filter_str = args[2]

    try:
        filter_str = await proc_replace_advertisement(mesage_link, filter_str)

        if filter_str in _bot.app.replace_advertisement_list:
            _bot.app.replace_advertisement_list.remove(filter_str)
            await client.send_message(
                message.from_user.id, f"{_t('Remove filter')} : {filter_str}"
            )
        else:
            await client.send_message(
                message.from_user.id,
                f"{_t('Filter not found')}: {filter_str}",
            )
        _bot.app.update_config(True)
    except Exception as e:
        await client.send_message(
            message.from_user.id, f"{_t('Add filter')} : {filter_str}\n{e}"
        )
        return


async def direct_download(
    download_bot: DownloadBot,
    chat_id: Union[str, int],
    message: pyrogram.types.Message,
    download_message: pyrogram.types.Message,
    client: pyrogram.Client = None,
    source_chat_id: int = 0,
    source_message_id: int = 0,
    source_chat_title: str = "",
):
    """Direct Download

    Args:
        source_chat_id: Original source channel ID (for forwarded messages recovery)
        source_message_id: Original source message ID (for forwarded messages recovery)
        source_chat_title: Source channel title (for web display)
    """

    replay_message = "Direct download..."
    last_reply_message = await download_bot.bot.send_message(
        message.from_user.id, replay_message, reply_to_message_id=message.id
    )

    node = TaskNode(
        chat_id=chat_id,
        from_user_id=message.from_user.id,
        reply_message_id=last_reply_message.id,
        replay_message=replay_message,
        limit=1,
        bot=download_bot.bot,
        task_id=_bot.gen_task_id(),
        task_id_display=get_storage().next_display_id(),
    )

    # node.client = client
    # ↑ 注释掉以统一使用 HookClient（设置了 max_concurrent_transmissions=25 的 client），
    #   让 worker 走 media_downloader.py:466 的 download_task(client, ...) 分支。
    #   否则 bot handler 的 client 默认 max_concurrent_transmissions=1，导致单线程下载。
    #   如需恢复旧行为，取消注释即可。
    node.source_chat_title = source_chat_title
    node.source_chat_id = source_chat_id
    node.source_message_id = source_message_id

    _bot.add_task_node(node)

    extra_data = {
        "message_id": download_message.id,
        "task_id_display": node.task_id_display,
    }
    if source_chat_id and source_message_id:
        extra_data["source_chat_id"] = source_chat_id
        extra_data["source_message_id"] = source_message_id
    if source_chat_title:
        extra_data["source_chat_title"] = source_chat_title

    # S2: Check save_task() return value & exceptions — never silently drop a task
    try:
        saved_ok = save_task(
            task_id=node.task_id,
            chat_id=chat_id,
            url="",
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
            f"direct_download: save_task raised for chat={chat_id} msg={download_message.id} "
            f"task={node.task_id}: {save_err}"
        )
        _bot.remove_task_node(node.task_id)
        try:
            await download_bot.bot.edit_message_text(
                message.from_user.id,
                last_reply_message.id,
                f"❌ 创建下载任务失败（存储异常）：{save_err}",
            )
        except Exception:
            pass
        return

    if not saved_ok:
        logger.warning(
            f"direct_download: save_task returned False (duplicate active task) "
            f"chat={chat_id} msg={download_message.id} task={node.task_id}"
        )
        _bot.remove_task_node(node.task_id)
        try:
            await download_bot.bot.edit_message_text(
                message.from_user.id,
                last_reply_message.id,
                "⚠️ 该消息已在下载或待下载队列中，已跳过重复创建",
            )
        except Exception:
            pass
        return

    # Clear any stale cancelled flag before enqueuing (L-04(3))
    clear_cancelled_task(f"{chat_id}_{download_message.id}", str(node.task_id))

    # Cache the message in bounded LRU so consumer can skip get_messages (L-04(4)).
    # Do NOT queue directly — consumer controls when to feed workers.
    _bot.cache_message(node.task_id, download_message)
    node.is_running = True

    # Do NOT trigger _consume_one_pending directly — let the periodic
    # _pending_consumer_loop (every 2s) pick it up. This ensures the
    # concurrency guard is always respected.


async def download_forward_media(
    client: pyrogram.Client, message: pyrogram.types.Message
):
    """
    Downloads the media from a forwarded message.

    Parameters:
        client (pyrogram.Client): The client instance.
        message (pyrogram.types.Message): The message object.

    Returns:
        None
    """

    if message.media and getattr(message, message.media.value):
        # If forwarded from a channel/group, download from source
        if message.forward_from_chat:
            source_chat_id = message.forward_from_chat.id
            source_message_id = message.forward_from_message_id or 0
            source_chat_title = message.forward_from_chat.title or ""

            download_message = None
            if source_message_id:
                source_msg = await retry(
                    _bot.client.get_messages,
                    args=(source_chat_id, source_message_id),
                )
                if source_msg and source_msg.media:
                    await direct_download(
                        _bot, source_chat_id, message, source_msg, client,
                        source_chat_id=source_chat_id,
                        source_message_id=source_message_id,
                        source_chat_title=source_chat_title,
                    )
                    return
                # Source message deleted or no media — try link-based fetch
                # The forwarded message's file reference may be stale. Construct
                # a link and use parse_link → get_messages to get a fresh copy.
                logger.info(
                    f"Forward: source msg {source_message_id} has no media, "
                    f"trying link-based fetch"
                )
                try:
                    from module.pyrogram_extension import parse_link
                    # Build source link: private channels use /c/, public use /username/
                    fwd_chat = message.forward_from_chat
                    if fwd_chat.username:
                        link_str = f"https://t.me/{fwd_chat.username}/{source_message_id}"
                    else:
                        link_id = str(source_chat_id)
                        if link_id.startswith("-100"):
                            link_id = link_id[4:]
                        link_str = f"https://t.me/c/{link_id}/{source_message_id}"
                    link_chat_id, link_msg_id, _ = await parse_link(_bot.client, link_str)
                    if link_chat_id and link_msg_id:
                        download_message = await retry(
                            _bot.client.get_messages,
                            args=(link_chat_id, link_msg_id),
                        )
                        if download_message and download_message.media:
                            logger.info(
                                f"Forward: link-based fetch succeeded for "
                                f"{link_chat_id}/{link_msg_id}"
                            )
                            await direct_download(
                                _bot, link_chat_id, message, download_message, client,
                                source_chat_id=source_chat_id,
                                source_message_id=source_message_id,
                                source_chat_title=source_chat_title,
                            )
                            return
                except Exception as e:
                    logger.warning(f"Forward: link-based fetch failed: {e}")

            # All fallbacks failed — fall through to direct download with the
            # original forwarded message (last resort)
            await direct_download(_bot, message.from_user.id, message, message, client)
            return

        # Direct upload or forward from user (no source channel info)
        await direct_download(_bot, message.from_user.id, message, message, client)
        return

    await client.send_message(
        message.from_user.id,
        f"1. {_t('Direct download, directly forward the message to your robot')}\n\n",
        parse_mode=pyrogram.enums.ParseMode.HTML,
    )


async def download_from_link(client: pyrogram.Client, message: pyrogram.types.Message):
    """
    Downloads a single message from a Telegram link.

    Parameters:
        client (pyrogram.Client): The pyrogram client.
        message (pyrogram.types.Message): The message containing the Telegram link.

    Returns:
        None
    """

    if not message.text or not message.text.startswith("https://t.me"):
        return

    msg = (
        f"1. {_t('Directly download a single message')}\n"
        "<i>https://t.me/12000000/1</i>\n\n"
    )

    text = message.text.split()
    if len(text) != 1:
        await client.send_message(
            message.from_user.id, msg, parse_mode=pyrogram.enums.ParseMode.HTML
        )
        return

    chat_id, message_id, _ = await parse_link(_bot.client, text[0])

    entity = None
    if chat_id:
        entity = await _bot.client.get_chat(chat_id)
    if entity:
        title = entity.title or entity.first_name or str(entity.id)
        set_chat_title(entity.id, title)
        if message_id:
            download_message = await retry(
                _bot.client.get_messages, args=(chat_id, message_id)
            )
            if download_message:
                await direct_download(_bot, entity.id, message, download_message)
            else:
                await client.send_message(
                    message.from_user.id,
                    f"{_t('From')} {entity.title} {_t('download')} {message_id} {_t('error')}!",
                    reply_to_message_id=message.id,
                )
        return

    await client.send_message(
        message.from_user.id, msg, parse_mode=pyrogram.enums.ParseMode.HTML
    )


# pylint: disable = R0912, R0915,R0914


async def download_from_bot(client: pyrogram.Client, message: pyrogram.types.Message):
    """Download from bot"""

    msg = (
        f"{_t('Parameter error, please enter according to the reference format')}:\n\n"
        f"1. {_t('Download all messages of common group')}\n"
        "<i>/download https://t.me/fkdhlg 1 0</i>\n\n"
        f"{_t('The private group (channel) link is a random group message link')}\n\n"
        f"2. {_t('The download starts from the N message to the end of the M message')}. "
        f"{_t('When M is 0, it means the last message. The filter is optional')}\n"
        f"<i>/download https://t.me/12000000 N M [filter]</i>\n\n"
    )

    args = message.text.split(maxsplit=4)
    if not message.text or len(args) < 4:
        await client.send_message(
            message.from_user.id, msg, parse_mode=pyrogram.enums.ParseMode.HTML
        )
        return

    url = args[1]
    try:
        start_offset_id = int(args[2])
        end_offset_id = int(args[3])
    except Exception:
        await client.send_message(
            message.from_user.id, msg, parse_mode=pyrogram.enums.ParseMode.HTML
        )
        return

    limit = 0
    if end_offset_id:
        if end_offset_id < start_offset_id:
            await client.send_message(
                message.from_user.id,
                f"end_offset_id({end_offset_id}) < start_offset_id({start_offset_id}), "
                f"end_offset_id {_t('must be greater than')} start_offset_id",
                reply_to_message_id=message.id,
            )
            return

        limit = end_offset_id - start_offset_id + 1

    download_filter = args[4] if len(args) > 4 else None

    if download_filter:
        download_filter = replace_date_time(download_filter)
        res, err = _bot.filter.check_filter(download_filter)
        if not res:
            await client.send_message(
                message.from_user.id, err, reply_to_message_id=message.id
            )
            return None
    entity = None
    try:
        chat_id, _, _ = await parse_link(_bot.client, url)
        if chat_id:
            entity = await _bot.client.get_chat(chat_id)
        if entity:
            chat_title = entity.title or entity.first_name or str(entity.id)
            set_chat_title(entity.id, chat_title)
            reply_message = f"from {chat_title} "
            chat_download_config = ChatDownloadConfig()
            chat_download_config.last_read_message_id = start_offset_id
            chat_download_config.download_filter = download_filter
            reply_message += (
                f"download message id = {start_offset_id} - {end_offset_id} !"
            )
            last_reply_message = await client.send_message(
                message.from_user.id, reply_message, reply_to_message_id=message.id
            )
            node = TaskNode(
                chat_id=entity.id,
                from_user_id=message.from_user.id,
                reply_message_id=last_reply_message.id,
                replay_message=reply_message,
                limit=limit,
                start_offset_id=start_offset_id,
                end_offset_id=end_offset_id,
                bot=_bot.bot,
                task_id=_bot.gen_task_id(),
                task_id_display=get_storage().next_display_id(),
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
                    extra_data={"task_id_display": node.task_id_display},
                    download_state="downloading",
                )
            except Exception as save_err:
                logger.error(f"download_from_bot: save_task failed for task={node.task_id}: {save_err}")
                _bot.remove_task_node(node.task_id)
                await client.edit_message_text(
                    message.from_user.id,
                    last_reply_message.id,
                    f"❌ 批量下载任务持久化失败：{save_err}",
                )
                return
            if not saved_ok:
                logger.warning(f"download_from_bot: save_task refused task={node.task_id}")
                _bot.remove_task_node(node.task_id)
                await client.edit_message_text(
                    message.from_user.id,
                    last_reply_message.id,
                    "⚠️ 创建批量下载任务失败（任务冲突或重复），请稍后重试",
                )
                return
            _bot.app.loop.create_task(
                _bot.download_chat_task(_bot.client, chat_download_config, node)
            )
    except Exception as e:
        await client.send_message(
            message.from_user.id,
            f"{_t('chat input error, please enter the channel or group link')}\n\n"
            f"{_t('Error type')}: {e.__class__}"
            f"{_t('Exception message')}: {e}",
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
    """Get task node"""
    limit: int = 0

    if end_offset_id:
        if end_offset_id < offset_id:
            await client.send_message(
                message.from_user.id,
                f" end_offset_id({end_offset_id}) < start_offset_id({offset_id}),"
                f" end_offset_id{_t('must be greater than')} offset_id",
            )
            return None

        limit = end_offset_id - offset_id + 1

    src_chat_id, _, _ = await parse_link(_bot.client, src_chat_link)
    dst_chat_id, target_msg_id, topic_id = await parse_link(_bot.client, dst_chat_link)

    if not src_chat_id or not dst_chat_id:
        logger.info(f"{src_chat_id} {dst_chat_id}")
        await client.send_message(
            message.from_user.id,
            _t("Invalid chat link") + f"{src_chat_id} {dst_chat_id}",
            reply_to_message_id=message.id,
        )
        return None

    try:
        src_chat = await _bot.client.get_chat(src_chat_id)
        dst_chat = await _bot.client.get_chat(dst_chat_id)
    except Exception as e:
        await client.send_message(
            message.from_user.id,
            f"{_t('Invalid chat link')} {e}",
            reply_to_message_id=message.id,
        )
        logger.exception(f"get chat error: {e}")
        return None

    me = await client.get_me()
    if dst_chat.id == me.id:
        # TODO: when bot receive message judge if download
        await client.send_message(
            message.from_user.id,
            _t("Cannot be forwarded to this bot, will cause an infinite loop"),
            reply_to_message_id=message.id,
        )
        return None

    if download_filter:
        download_filter = replace_date_time(download_filter)
        res, err = _bot.filter.check_filter(download_filter)
        if not res:
            await client.send_message(
                message.from_user.id, err, reply_to_message_id=message.id
            )
            return None

    last_reply_message = await client.send_message(
        message.from_user.id,
        "Forwarding message, please wait...",
        reply_to_message_id=message.id,
    )

    node = TaskNode(
        chat_id=src_chat.id,
        from_user_id=message.from_user.id,
        upload_telegram_chat_id=dst_chat_id,
        reply_message_id=last_reply_message.id,
        replay_message=last_reply_message.text,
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

    if target_msg_id and reply_comment:
        node.reply_to_message = await _bot.client.get_discussion_message(
            dst_chat_id, target_msg_id
        )

    _bot.add_task_node(node)

    node.upload_user = _bot.client
    if not dst_chat.type is pyrogram.enums.ChatType.BOT:
        has_permission = await check_user_permission(_bot.client, me.id, dst_chat.id)
        if has_permission:
            node.upload_user = _bot.bot

    if node.upload_user is _bot.client:
        await client.edit_message_text(
            message.from_user.id,
            last_reply_message.id,
            "Note that the robot may not be in the target group,"
            " use the user account to forward",
        )

    return node


# pylint: disable = R0914
async def forward_message_impl(
    client: pyrogram.Client, message: pyrogram.types.Message, reply_comment: bool
):
    """
    Forward message
    """

    async def report_error(client: pyrogram.Client, message: pyrogram.types.Message):
        """Report error"""

        await client.send_message(
            message.from_user.id,
            f"{_t('Invalid command format')}."
            f"{_t('Please use')} "
            "/forward https://t.me/c/src_chat https://t.me/c/dst_chat "
            f"1 400 `[`{_t('Filter')}`]`\n",
        )

    args = message.text.split(maxsplit=5)
    if len(args) < 5:
        await report_error(client, message)
        return

    src_chat_link = args[1]
    dst_chat_link = args[2]

    try:
        offset_id = int(args[3])
        end_offset_id = int(args[4])
    except Exception:
        await report_error(client, message)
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
            extra_data={"dst_chat_id": node.upload_telegram_chat_id, "dst_chat_link": dst_chat_link, "task_id_display": node.task_id_display},
            download_state="downloading",
        )
    except Exception as save_err:
        logger.error(f"forward_message_impl: save_task failed for task={node.task_id}: {save_err}")
        _bot.remove_task_node(node.task_id)
        await client.edit_message_text(
            message.from_user.id,
            node.reply_message_id,
            f"❌ 转发任务持久化失败：{save_err}",
        )
        return
    if not saved_ok:
        logger.warning(f"forward_message_impl: save_task refused task={node.task_id}")
        _bot.remove_task_node(node.task_id)
        await client.edit_message_text(
            message.from_user.id,
            node.reply_message_id,
            "⚠️ 转发任务创建失败（任务冲突或重复）",
        )
        return

    if not node.has_protected_content:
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
                await forward_normal_content(client, node, item)
                # Update progress for crash recovery
                update_task_progress(node.task_id, item.id)
                if node.is_stop_transmission:
                    await client.edit_message_text(
                        message.from_user.id,
                        node.reply_message_id,
                        f"{_t('Stop Forward')}",
                    )
                    break
        except Exception as e:
            forward_failed = True
            await client.edit_message_text(
                message.from_user.id,
                node.reply_message_id,
                f"{_t('Error forwarding message')} {e}",
            )
        finally:
            await report_bot_status(client, node, immediate_reply=True)
            # Only mark as stopped if forward threw an exception
            if forward_failed:
                node.stop_transmission()
            complete_task(node.task_id)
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

            # Check unified flood wait cooldown BEFORE claiming a pending task
            if is_flood_wait_active():
                from module.pyrogram_extension import get_flood_wait_remaining
                remaining = int(get_flood_wait_remaining())
                logger.debug(f"Pending consumer: unified FLOOD_WAIT cooldown, {remaining}s remaining")
                return

            exclude_ids = set(getattr(_bot, '_in_queue', set())) | set(getattr(_bot, '_consuming', set()))
            # M11: Run blocking storage I/O off the asyncio event loop thread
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
                from module.download_stat import add_failed_download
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
            cleanup_pending_task_memory(task_id)
            return

        try:
            cid = int(chat_id)
        except (ValueError, TypeError):
            cid = chat_id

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
                    source_link_val = (claimed.source_link or "").strip()
                    if source_link_val:
                        try:
                            link_chat_id, link_msg_id, _ = await asyncio.wait_for(
                                parse_link(client, source_link_val), timeout=60
                            )
                            if link_chat_id and link_msg_id:
                                link_msg = await asyncio.wait_for(
                                    client.get_messages(link_chat_id, int(link_msg_id)),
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
                        msg = await asyncio.wait_for(client.get_messages(cid, int(msg_id)), timeout=300)
                except asyncio.TimeoutError:
                    _pending_timeout_counts[task_id] = _pending_timeout_counts.get(task_id, 0) + 1
                    consecutive = _pending_timeout_counts[task_id]
                    from module.pyrogram_extension import _unified_flood_wait
                    backoff = min(60 * consecutive, 600)
                    _unified_flood_wait["until"] = time.time() + backoff + 5
                    _unified_flood_wait["reason"] = f"get_messages 超时疑似限速 chat {cid} msg {msg_id} (第{consecutive}次)"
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
                    from module.pyrogram_extension import _unified_flood_wait
                    _unified_flood_wait["until"] = time.time() + wait_val + 5
                    _unified_flood_wait["reason"] = f"FloodWait {wait_val}s on get_messages chat {cid} msg {msg_id}"
                    logger.warning(
                        f"Pending consumer: FLOOD_WAIT {wait_val}s on get_messages "
                        f"(chat {cid} msg {msg_id}), pausing consumer. Task stays pending."
                    )
                    if from_user_id and _bot and _bot.bot:
                        try:
                            notify_text = (
                                f"⏸️ TG 限速暂停\n"
                                f"需要等待 {wait_val} 秒\n"
                                f"任务: {display_id} 保持待执行\n"
                                f"原因: FloodWait (get_messages)"
                            )
                            await _bot.bot.send_message(int(from_user_id), notify_text)
                        except Exception:
                            pass
                    return
                except Exception as e:
                    if isinstance(e, TimeoutError):
                        _pending_timeout_counts[task_id] = _pending_timeout_counts.get(task_id, 0) + 1
                        consecutive = _pending_timeout_counts[task_id]
                        backoff = min(60 * consecutive, 600)
                        from module.pyrogram_extension import _unified_flood_wait
                        _unified_flood_wait["until"] = time.time() + backoff + 5
                        _unified_flood_wait["reason"] = f"get_messages 连接超时疑似限速 chat {cid} msg {msg_id} (第{consecutive}次)"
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
                        from module.pyrogram_extension import _unified_flood_wait
                        _unified_flood_wait["until"] = time.time() + backoff + 5
                        _unified_flood_wait["reason"] = (
                            f"get_messages 网络错误 chat {cid} msg {msg_id} (第{consecutive}次)"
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
                        from module.download_stat import add_failed_download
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
                    cleanup_pending_task_memory(task_id)
                    return
            if not msg or msg.empty:
                logger.warning(f"Pending consumer: msg {msg_id} not found in chat {cid}, moving to failed")
                terminal_failed = True
                try:
                    from module.download_stat import add_failed_download
                    source_link = claimed.source_link or ""
                    if not source_link and (claimed.source_chat_id or extra.get("source_chat_id")) and (claimed.source_message_id or extra.get("source_message_id")):
                        sid = claimed.source_chat_id or extra["source_chat_id"]
                        smid = claimed.source_message_id or extra["source_message_id"]
                        link_id = str(sid)[4:] if str(sid).startswith("-100") else str(sid)
                        source_link = f"https://t.me/c/{link_id}/{smid}"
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
                cleanup_pending_task_memory(task_id)
                return
            _pending_timeout_counts.pop(task_id, None)
        finally:
            _bot._consuming.discard(task_id)
            consuming_added = False

        # Abort handoff if the task was cancelled or deleted while fetching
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
            cleanup_pending_task_memory(task_id)
            return

        node = _bot.task_node.get(int(task_id)) if str(task_id).isdigit() else _bot.task_node.get(task_id)
        if not node:
            from module.app import TaskNode
            node = TaskNode(
                chat_id=cid,
                from_user_id=from_user_id or cid,
                reply_message_id=0,
                limit=1,
                bot=_bot.bot,
                task_id=task_id,
                task_id_display=display_id,
            )
            node.source_chat_id = claimed.source_chat_id or extra.get("source_chat_id", 0) or 0
            node.source_message_id = claimed.source_message_id or extra.get("source_message_id", 0) or 0
            node.source_chat_title = claimed.chat_title or extra.get("source_chat_title", "") or ""
            _bot.add_task_node(node)

        _bot._in_queue.add(task_id)
        in_queue_added = True
        node.is_running = True

        if from_user_id and _bot and _bot.bot and not node.reply_message_id:
            try:
                chat_name = getattr(msg.chat, "title", str(cid))
                notify_text = (
                    "📥 待下载任务开始下载\n"
                    f"消息: {msg_id}\n"
                    f"任务: {node.task_id_display}\n"
                    f"群组: {chat_name}"
                )
                recovery_msg = await _bot.bot.send_message(int(from_user_id), notify_text)
                node.reply_message_id = recovery_msg.id
                node.last_edit_msg = ""
                node.last_progress_pct = -1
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
            cleanup_pending_task_memory(task_id)
            return

        if ensure_placeholder(
            chat_id=cid,
            msg_id=int(msg_id),
            task_id=task_id,
            task_id_display=getattr(node, "task_id_display", str(task_id)),
            source_chat_title=getattr(msg.chat, "title", "") or claimed.chat_title or extra.get("source_chat_title", ""),
            source_chat_id=cid,
            source_message_id=int(msg_id),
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
    """
    Set the chat to listen for forwarded messages.
    """
    args = message.text.split(maxsplit=3)

    if len(args) < 3:
        await client.send_message(
            message.from_user.id,
            f"{_t('Invalid command format')}. {_t('Please use')} /listen_forward "
            f"https://t.me/c/src_chat https://t.me/c/dst_chat [{_t('Filter')}]\n",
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
        _bot.remove_task_node(_bot.listen_forward_chat[node.chat_id].task_id)

    node.is_running = True
    _bot.listen_forward_chat[node.chat_id] = node

    # 用事件驱动替代轮询：注册 NewMessage handler 实时监听
    _bot._register_listen_handler()


async def stop(client: pyrogram.Client, message: pyrogram.types.Message):
    """Stops listening for forwarded messages."""

    await client.send_message(
        message.chat.id,
        _t("Please select:"),
        reply_markup=InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton(
                        _t("Stop Download"), callback_data="stop_download"
                    ),
                    InlineKeyboardButton(
                        _t("Stop Forward"), callback_data="stop_forward"
                    ),
                ],
                [  # Second row
                    InlineKeyboardButton(
                        _t("Stop Listen Forward"), callback_data="stop_listen_forward"
                    )
                ],
            ]
        ),
    )


async def stop_task(
    client: pyrogram.Client,
    query: pyrogram.types.CallbackQuery,
    queryHandler: str,
    task_type: TaskType,
):
    """Stop task"""
    try:
        await query.answer()
    except Exception:
        pass
    if query.data == queryHandler:
        buttons: List[InlineKeyboardButton] = []
        temp_buttons: List[InlineKeyboardButton] = []
        for key, value in _bot.task_node.copy().items():
            if not value.is_finish() and value.task_type is task_type:
                if len(temp_buttons) == 3:
                    buttons.append(temp_buttons)
                    temp_buttons = []
                temp_buttons.append(
                    InlineKeyboardButton(
                        f"{key}", callback_data=f"{queryHandler} task {key}"
                    )
                )
        if temp_buttons:
            buttons.append(temp_buttons)

        if buttons:
            buttons.insert(
                0,
                [
                    InlineKeyboardButton(
                        _t("all"), callback_data=f"{queryHandler} task all"
                    )
                ],
            )
            await client.edit_message_text(
                query.message.chat.id,
                query.message.id,
                f"{_t('Stop')} {_t(task_type.name)}...",
                reply_markup=InlineKeyboardMarkup(buttons),
            )
        else:
            await client.edit_message_text(
                query.message.chat.id,
                query.message.id,
                f"{_t('No Task')}",
            )
    else:
        task_id = query.data.split(" ")[2]
        await client.edit_message_text(
            query.message.chat.id,
            query.message.id,
            f"{_t('Stop')} {_t(task_type.name)}...",
        )
        _bot.stop_task(task_id)


async def on_query_handler(
    client: pyrogram.Client, query: pyrogram.types.CallbackQuery
):
    """
    Asynchronous function that handles query callbacks.

    Parameters:
        client (pyrogram.Client): The Pyrogram client object.
        query (pyrogram.types.CallbackQuery): The callback query object.

    Returns:
        None
    """

    for it in QueryHandler:
        queryHandler = QueryHandlerStr.get_str(it.value)
        if queryHandler in query.data:
            await stop_task(client, query, queryHandler, TaskType(it.value))


async def forward_to_comments(client: pyrogram.Client, message: pyrogram.types.Message):
    """
    Forwards specified media to a designated comment section.

    Usage: /forward_to_comments <source_chat_link> <destination_chat_link> <msg_start_id> <msg_end_id>

    Parameters:
        client (pyrogram.Client): The pyrogram client.
        message (pyrogram.types.Message): The message containing the command.
    """
    return await forward_message_impl(client, message, True)
