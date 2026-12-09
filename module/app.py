"""Application module"""

import asyncio
import errno
import functools
import io
import os
import tempfile
import threading
import time
from asyncio import Lock
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Callable, List, Optional, Tuple, Union

from loguru import logger
from ruamel import yaml

from module.cloud_drive import CloudDrive, CloudDriveConfig
from module.dedupe.config import DedupeConfig
from module.filter import Filter
from module.language import Language, set_language
from module.naming import NamingConfig
from module.throttle import RateLimitConfig, global_throttle_state
from utils.format import replace_date_time, validate_title
from utils.meta_data import MetaData

_yaml = yaml.YAML()
# pylint: disable = R0902


class DownloadStatus(Enum):
    """Download status"""

    SkipDownload = 1
    SuccessDownload = 2
    FailedDownload = 3
    Downloading = 4


class ForwardStatus(Enum):
    """Forward status"""

    SkipForward = 1
    SuccessForward = 2
    FailedForward = 3
    Forwarding = 4
    StopForward = 5
    CacheForward = 6


class UploadStatus(Enum):
    """Upload status"""

    SkipUpload = 1
    SuccessUpload = 2
    FailedUpload = 3
    Uploading = 4


class TaskType(Enum):
    """Task Type"""

    Download = 1
    Forward = 2
    ListenForward = 3


class QueryHandler(Enum):
    """Query handler"""

    StopDownload = 1
    StopForward = 2
    StopListenForward = 3


@dataclass
class UploadProgressStat:
    """Upload task"""

    file_name: str
    total_size: int
    upload_size: int
    start_time: float
    last_stat_time: float
    upload_speed: float


@dataclass
class CloudDriveUploadStat:
    """Cloud drive upload task"""

    file_name: str
    transferred: str
    total: str
    percentage: str
    speed: str
    eta: str


class QueryHandlerStr:
    """Query handler"""

    _strMap = {
        QueryHandler.StopDownload.value: "stop_download",
        QueryHandler.StopForward.value: "stop_forward",
        QueryHandler.StopListenForward.value: "stop_listen_forward",
    }

    @staticmethod
    def get_str(value):
        """
        Get the string value associated with the given value.

        Parameters:
            value (any): The value for which to retrieve the string value.

        Returns:
            str: The string value associated with the given value.
        """
        return QueryHandlerStr._strMap[value]


class TaskNode:
    """Task node"""

    def __init__(
        self,
        chat_id: Union[int, str],
        from_user_id: Union[int, str] = None,
        reply_message_id: int = 0,
        replay_message: str = None,
        upload_telegram_chat_id: Union[int, str] = None,
        has_protected_content: bool = False,
        download_filter: str = None,
        limit: int = 0,
        start_offset_id: int = 0,
        end_offset_id: int = 0,
        bot=None,
        task_type: TaskType = TaskType.Download,
        task_id: int = 0,
        topic_id: int = 0,
        task_id_display: str = "",
    ):
        self.chat_id = chat_id
        self.from_user_id = from_user_id
        self.upload_telegram_chat_id = upload_telegram_chat_id
        self.reply_message_id = reply_message_id
        self.reply_message = replay_message
        self.has_protected_content = has_protected_content
        self.download_filter = download_filter
        self.limit = limit
        self.start_offset_id = start_offset_id
        self.end_offset_id = end_offset_id
        self.bot = bot
        self.task_id = task_id
        self.task_type = task_type
        self.total_task = 0
        self.total_download_task = 0
        self.failed_download_task = 0
        self.success_download_task = 0
        self.skip_download_task = 0
        self.last_reply_time = time.time()
        self.last_edit_msg: str = ""
        self.last_progress_pct: int = -1  # Last reported progress percentage (0-100), -1 = never reported
        self.next_edit_pct: int = 20  # Next progress percentage step threshold that triggers a card edit
        self.initial_progress_reported: bool = False  # Whether first progress report has been sent
        self.flood_wait_until: float = 0  # Non-blocking FLOOD_WAIT cooldown
        self.total_download_byte = 0
        self.forward_msg_detail_str: str = ""
        self.upload_user = None
        self.total_forward_task: int = 0
        self.success_forward_task: int = 0
        self.failed_forward_task: int = 0
        self.skip_forward_task: int = 0
        self.is_running: bool = False
        self.client = None
        self.upload_success_count: int = 0
        self.is_stop_transmission = False
        self.media_group_ids: dict = {}
        self.media_group_ids_lock: Lock = Lock()
        self.download_status: dict = {}
        self.upload_status: dict = {}
        self.upload_stat_dict: dict = {}
        self.topic_id = topic_id
        self.reply_to_message = None
        self.cloud_drive_upload_stat_dict: dict = {}
        self.source_chat_title: str = ""
        self.source_chat_id: int = 0
        self.source_message_id: int = 0

        # 通知卡片状态机字段（全部带默认值，兼容旧数据恢复）
        self.reply_chat_id: Union[int, str] = 0
        self.phase: str = "queued"
        self.final_notified: bool = False
        self.card_deleted: bool = False
        self.last_keyboard_sig: str = ""
        self.last_progress_key = None
        self.skip_reason: str = ""
        self.error_summary: str = ""
        self.dst_chat_title: str = ""
        self.is_reply_comment: bool = False
        self.is_retry: bool = False
        self.created_at: float = time.time()
        self.last_card_edit_time: float = 0.0
        self.current_file_name: str = ""
        self.forward_failed_items: list = []

        # 去重预检与强制下载上下文（全部带默认值，兼容旧数据恢复）
        self.bypass_dedupe: bool = False
        self.dedupe_meta: dict = {}
        self.dedupe_upgrade_of = None
        self.dedupe_candidate = None

        # M5: Display ID is assigned explicitly by task creation entry points
        # via storage.next_display_id() — never burn task_counter inside __init__.
        self.task_id_display: str = task_id_display or ""

    def skip_msg_id(self, msg_id: int):
        """Skip if message id out of range"""
        if self.start_offset_id and msg_id < self.start_offset_id:
            return True

        if self.end_offset_id and msg_id > self.end_offset_id:
            return True

        return False

    def is_finish(self):
        """If is finish"""
        return self.is_stop_transmission or (
            self.is_running
            and self.task_type != TaskType.ListenForward
            and self.total_task > 0
            and self.total_task == self.total_download_task
        )

    def stop_transmission(self):
        """Stop task"""
        self.is_stop_transmission = True

    def stat(self, status: DownloadStatus):
        """
        Updates the download status of the task.

        Args:
            status (DownloadStatus): The status of the download task.

        Returns:
            None
        """
        self.total_download_task += 1
        if status is DownloadStatus.SuccessDownload:
            self.success_download_task += 1
        elif status is DownloadStatus.SkipDownload:
            self.skip_download_task += 1
        else:
            self.failed_download_task += 1

    def stat_forward(self, status: ForwardStatus, count: int = 1):
        """Stat upload"""
        self.total_forward_task += count
        if status is ForwardStatus.SuccessForward:
            self.success_forward_task += count
        elif status is ForwardStatus.SkipForward:
            self.skip_forward_task += count
        else:
            self.failed_forward_task += count

    def can_reply(self):
        """
        Checks if the bot can reply to a message
            based on the time elapsed since the last reply.

        Returns:
            True if the time elapsed since
                the last reply is greater than 5 seconds, False otherwise.
        """
        cur_time = time.time()
        # Check FLOOD_WAIT cooldown
        if cur_time < self.flood_wait_until:
            return False
        if cur_time - self.last_reply_time > 5.0:
            self.last_reply_time = cur_time
            return True

        return False


class LimitCall:
    """Limit call"""

    def __init__(
        self,
        max_limit_call_times: int = 0,
        limit_call_times: int = 0,
        last_call_time: float = 0,
    ):
        """
        Initializes the object with the given parameters.

        Args:
            max_limit_call_times (int): The maximum limit of call times allowed.
            limit_call_times (int): The current limit of call times.
            last_call_time (int): The time of the last call.

        Returns:
            None
        """
        self.max_limit_call_times = max_limit_call_times
        self.limit_call_times = limit_call_times
        self.last_call_time = last_call_time

    async def wait(self, node: TaskNode):
        """
        Wait for a certain period of time before continuing execution.

        This function does not take any parameters.

        This function does not return anything.
        """
        while True:
            now = time.time()
            time_span = now - self.last_call_time
            if node.is_stop_transmission:
                break

            if time_span > 60:
                self.limit_call_times = 0
                self.last_call_time = now

            if self.limit_call_times + 1 <= self.max_limit_call_times:
                self.limit_call_times += 1
                break

            # logger.debug("Waiting for 10 seconds...")
            await asyncio.sleep(1)


class ChatDownloadConfig:
    """Chat Message Download Status"""

    def __init__(self):
        self.ids_to_retry_dict: dict = {}

        # need storage
        self.download_filter: str = None
        self.ids_to_retry: list = []
        self.last_read_message_id = 0
        self.total_task: int = 0
        self.finish_task: int = 0
        self.need_check: bool = False
        self.upload_telegram_chat_id: Union[int, str] = None
        self.node: TaskNode = TaskNode(0, task_id_display="placeholder")


def get_config(config, key, default=None, val_type=str, verbose=True):
    """
    Retrieves a configuration value from the given `config` dictionary
    based on the specified `key`.

    Args:
        config (dict): A dictionary containing the configuration values.
        key (str): The key of the configuration value to retrieve.
        default (Any, optional): The default value to be returned
            if the `key` is not found.
        val_type (type, optional): The data type of the configuration value.
        verbose (bool, optional): A flag indicating whether to print
            a warning message if the `key` is not found.

    Returns:
        The configuration value associated with the specified `key`,
         converted to the specified `type`. If the `key` is not found,
         the `default` value is returned.
    """
    val = config.get(key, default)
    if isinstance(val, val_type):
        return val

    if verbose:
        logger.warning(f"{key} is not {val_type.__name__}")

    return default


class Application:
    """Application load config and update config."""

    def __init__(
        self,
        config_file: str,
        app_data_file: str,
        application_name: str = "UndefineApp",
    ):
        """
        Init and update telegram media downloader config

        Parameters
        ----------
        config_file: str
            Config file name

        app_data_file: str
            App data file

        application_name: str
            Application Name

        """
        self.config_file: str = config_file
        self.app_data_file: str = app_data_file
        self.application_name: str = application_name
        self.download_filter = Filter()
        self.is_running = True

        self.total_download_task = 0

        self.chat_download_config: dict = {}

        self.save_path = os.path.join(os.path.abspath("."), "downloads")
        self.temp_save_path = os.path.join(os.path.abspath("."), "temp")
        self.api_id: str = ""
        self.api_hash: str = ""
        self.bot_token: str = ""
        self._chat_id: str = ""
        self.media_types: List[str] = []
        self.file_formats: dict = {}
        self.proxy: dict = {}
        self.storage_config: dict = {}
        self.restart_program = False
        self.config: dict = {}
        self.app_data: dict = {}
        self.file_path_prefix: List[str] = ["chat_title", "media_datetime"]
        self.file_name_prefix: List[str] = ["message_id", "file_name"]
        self.file_name_prefix_split: str = " - "
        self.log_file_path = os.path.join(os.path.abspath("."), "log")
        self.session_file_path = os.path.join(os.path.abspath("."), "sessions")
        self.cloud_drive_config = CloudDriveConfig()
        self.hide_file_name = False
        self._max_caption_cache: int = 10000
        self.caption_name_dict: OrderedDict = OrderedDict()
        self.raw_caption_name_dict: OrderedDict = OrderedDict()
        self.naming: NamingConfig = NamingConfig()
        self.dedupe: DedupeConfig = DedupeConfig()
        self.rate_limit: RateLimitConfig = RateLimitConfig()
        self.notify_enabled: bool = True
        self.max_concurrent_transmissions: int = 1
        self.web_host: str = "0.0.0.0"
        self.web_port: int = 5000
        self.max_download_task: int = 5
        self.language = Language.ZH
        self.after_upload_telegram_delete: bool = True
        self.debug_web: bool = False
        self.log_level: str = "INFO"
        self.start_timeout: int = 60
        self.allowed_user_ids: yaml.comments.CommentedSeq = yaml.comments.CommentedSeq(
            []
        )
        self.date_format: str = "%Y_%m"
        self.drop_no_audio_video: bool = False
        self.enable_download_txt: bool = False
        self.filter_advertisement_list: yaml.comments.CommentedSeq = (
            yaml.comments.CommentedSeq([])
        )
        self.replace_advertisement_list: yaml.comments.CommentedSeq = (
            yaml.comments.CommentedSeq([])
        )
        self.group_add_advertisement: dict = {}
        self.forward_limit_call = LimitCall(max_limit_call_times=33)

        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)

        self._config_lock = threading.RLock()

        self.executor = ThreadPoolExecutor(
            min(32, (os.cpu_count() or 0) + 4), thread_name_prefix="multi_task"
        )

    # pylint: disable = R0915
    def assign_config(self, _config: dict) -> bool:
        """assign config from str.

        Parameters
        ----------
        _config: dict
            application config dict

        Returns
        -------
        bool
        """
        # pylint: disable = R0912
        # TODO: judge the storage if enough,and provide more path
        if _config.get("save_path") is not None:
            self.save_path = _config["save_path"]

        self.api_id = _config["api_id"]
        self.api_hash = _config["api_hash"]
        self.bot_token = _config.get("bot_token", "")

        self.media_types = _config["media_types"]
        self.file_formats = _config["file_formats"]

        self.hide_file_name = _config.get("hide_file_name", False)

        # option
        if _config.get("proxy"):
            self.proxy = _config["proxy"]
        if isinstance(_config.get("storage"), dict):
            self.storage_config = dict(_config["storage"])
        else:
            self.storage_config = {}
        self.naming = NamingConfig.from_dict(
            _config.get("naming") if isinstance(_config.get("naming"), dict) else None
        )
        self.dedupe = DedupeConfig.from_dict(
            _config.get("dedupe") if isinstance(_config.get("dedupe"), dict) else None
        )
        self.rate_limit = RateLimitConfig.from_dict(
            _config.get("rate_limit") if isinstance(_config.get("rate_limit"), dict) else None
        )
        notify_cfg = _config.get("notify")
        try:
            from module.notify import NotifyConfig, global_edit_gate, task_notifier

            self.notify_config = NotifyConfig.from_dict(
                notify_cfg if isinstance(notify_cfg, dict) else None
            )
            self.notify_enabled = self.notify_config.enabled
            global_edit_gate.configure(max_per_min=self.notify_config.edit_global_per_min)
            task_notifier.configure(self.notify_config)
        except Exception:
            if isinstance(notify_cfg, dict) and "enabled" in notify_cfg:
                raw_ne = notify_cfg.get("enabled")
                if isinstance(raw_ne, bool):
                    self.notify_enabled = raw_ne
                elif isinstance(raw_ne, str):
                    self.notify_enabled = raw_ne.strip().lower() not in ("false", "0", "no", "off")
                else:
                    self.notify_enabled = bool(raw_ne)
            else:
                self.notify_enabled = True
        global_throttle_state.configure(self.rate_limit)
        try:
            from module.pin_status import throttle_pin_manager

            throttle_pin_manager.configure(
                self.rate_limit.pin_status,
                notify_enabled=self.notify_enabled,
            )
        except Exception:
            pass
        if _config.get("restart_program"):
            self.restart_program = _config["restart_program"]
        if _config.get("file_path_prefix"):
            self.file_path_prefix = _config["file_path_prefix"]
        if _config.get("file_name_prefix"):
            self.file_name_prefix = _config["file_name_prefix"]

        if _config.get("upload_drive"):
            upload_drive_config = _config["upload_drive"]
            if upload_drive_config.get("enable_upload_file"):
                self.cloud_drive_config.enable_upload_file = upload_drive_config[
                    "enable_upload_file"
                ]

            if upload_drive_config.get("rclone_path"):
                self.cloud_drive_config.rclone_path = upload_drive_config["rclone_path"]

            if upload_drive_config.get("remote_dir"):
                self.cloud_drive_config.remote_dir = upload_drive_config["remote_dir"]

            if upload_drive_config.get("before_upload_file_zip"):
                self.cloud_drive_config.before_upload_file_zip = upload_drive_config[
                    "before_upload_file_zip"
                ]

            if upload_drive_config.get("after_upload_file_delete"):
                self.cloud_drive_config.after_upload_file_delete = upload_drive_config[
                    "after_upload_file_delete"
                ]

            if upload_drive_config.get("upload_adapter"):
                self.cloud_drive_config.upload_adapter = upload_drive_config[
                    "upload_adapter"
                ]

        self.file_name_prefix_split = _config.get(
            "file_name_prefix_split", self.file_name_prefix_split
        )
        self.web_host = _config.get("web_host", self.web_host)
        self.web_port = _config.get("web_port", self.web_port)

        # TODO: add check if expression exist syntax error

        self.max_download_task = _config.get(
            "max_download_task", self.max_download_task
        )

        self.max_concurrent_transmissions = self.max_download_task * 5

        self.max_concurrent_transmissions = _config.get(
            "max_concurrent_transmissions", self.max_concurrent_transmissions
        )

        language = _config.get("language") or "ZH"

        try:
            self.language = Language[str(language).upper()]
        except KeyError:
            self.language = Language.ZH

        self.after_upload_telegram_delete = _config.get(
            "after_upload_telegram_delete", self.after_upload_telegram_delete
        )

        self.debug_web = _config.get("debug_web", self.debug_web)
        self.log_level = _config.get("log_level", self.log_level)

        self.start_timeout = get_config(
            _config, "start_timeout", self.start_timeout, int
        )

        self.allowed_user_ids = get_config(
            _config,
            "allowed_user_ids",
            self.allowed_user_ids,
            yaml.comments.CommentedSeq,
        )

        self.date_format = get_config(
            _config,
            "date_format",
            self.date_format,
            str,
        )

        self.drop_no_audio_video = get_config(
            _config, "drop_no_audio_video", self.drop_no_audio_video, bool
        )

        self.enable_download_txt = get_config(
            _config, "enable_download_txt", self.enable_download_txt, bool
        )

        self.filter_advertisement_list = get_config(
            _config,
            "filter_advertisement_list",
            self.filter_advertisement_list,
            yaml.comments.CommentedSeq,
        )

        self.replace_advertisement_list = get_config(
            _config,
            "replace_advertisement_list",
            self.replace_advertisement_list,
            yaml.comments.CommentedSeq,
        )

        if _config.get("group_add_advertisement"):
            self.group_add_advertisement = _config["group_add_advertisement"]
        try:
            date = datetime(2023, 10, 31)
            date.strftime(self.date_format)
        except Exception as e:
            logger.warning(f"config date format error: {e}")
            self.date_format = "%Y_%m"

        forward_limit = _config.get("forward_limit", None)
        if forward_limit:
            try:
                forward_limit = int(forward_limit)
                self.forward_limit_call.max_limit_call_times = forward_limit
            except ValueError:
                pass

        if _config.get("chat"):
            chat = _config["chat"]
            for item in chat:
                if "chat_id" in item:
                    self.chat_download_config[item["chat_id"]] = ChatDownloadConfig()
                    self.chat_download_config[
                        item["chat_id"]
                    ].last_read_message_id = item.get("last_read_message_id", 0)
                    self.chat_download_config[
                        item["chat_id"]
                    ].download_filter = item.get("download_filter", "")
                    self.chat_download_config[
                        item["chat_id"]
                    ].upload_telegram_chat_id = item.get(
                        "upload_telegram_chat_id", None
                    )
        elif _config.get("chat_id"):
            # Compatible with lower versions
            self._chat_id = _config["chat_id"]

            self.chat_download_config[self._chat_id] = ChatDownloadConfig()

            if _config.get("ids_to_retry"):
                self.chat_download_config[self._chat_id].ids_to_retry = _config[
                    "ids_to_retry"
                ]
                for it in self.chat_download_config[self._chat_id].ids_to_retry:
                    self.chat_download_config[self._chat_id].ids_to_retry_dict[
                        it
                    ] = True

            self.chat_download_config[self._chat_id].last_read_message_id = _config[
                "last_read_message_id"
            ]
            download_filter_dict = _config.get("download_filter", None)

            self.config["chat"] = [
                {
                    "chat_id": self._chat_id,
                    "last_read_message_id": self.chat_download_config[
                        self._chat_id
                    ].last_read_message_id,
                }
            ]

            if download_filter_dict and self._chat_id in download_filter_dict:
                self.chat_download_config[
                    self._chat_id
                ].download_filter = download_filter_dict[self._chat_id]
                self.config["chat"][0]["download_filter"] = download_filter_dict[
                    self._chat_id
                ]

        # pylint: disable = R1733
        for key, value in self.chat_download_config.items():
            self.chat_download_config[key].download_filter = replace_date_time(
                value.download_filter
            )

        return True

    def assign_app_data(self, app_data: dict) -> bool:
        """Assign config from str.

        Parameters
        ----------
        app_data: dict
            application data dict

        Returns
        -------
        bool
        """
        if app_data.get("ids_to_retry"):
            if self._chat_id:
                self.chat_download_config[self._chat_id].ids_to_retry = app_data[
                    "ids_to_retry"
                ]
                for it in self.chat_download_config[self._chat_id].ids_to_retry:
                    self.chat_download_config[self._chat_id].ids_to_retry_dict[
                        it
                    ] = True
                self.app_data.pop("ids_to_retry")
        else:
            if app_data.get("chat"):
                chats = app_data["chat"]
                for chat in chats:
                    if (
                        "chat_id" in chat
                        and chat["chat_id"] in self.chat_download_config
                    ):
                        chat_id = chat["chat_id"]
                        self.chat_download_config[chat_id].ids_to_retry = chat.get(
                            "ids_to_retry", []
                        )
                        for it in self.chat_download_config[chat_id].ids_to_retry:
                            self.chat_download_config[chat_id].ids_to_retry_dict[
                                it
                            ] = True
        return True

    async def upload_file(
        self,
        local_file_path: str,
        progress_callback: Callable = None,
        progress_args: tuple = (),
    ) -> bool:
        """Upload file"""

        if not self.cloud_drive_config.enable_upload_file:
            return False

        ret: bool = False
        if self.cloud_drive_config.upload_adapter == "rclone":
            ret = await CloudDrive.rclone_upload_file(
                self.cloud_drive_config,
                self.save_path,
                local_file_path,
                progress_callback,
                progress_args,
            )
        elif self.cloud_drive_config.upload_adapter == "aligo":
            ret = await self.loop.run_in_executor(
                self.executor,
                functools.partial(
                    CloudDrive.aligo_upload_file,
                    self.cloud_drive_config, self.save_path, local_file_path
                ),
            )

        return ret

    def get_file_save_path(
        self, media_type: str, chat_title: str, media_datetime: str
    ) -> str:
        """Get file save path prefix.

        Parameters
        ----------
        media_type: str
            see config.yaml media_types

        chat_title: str
            see channel or group title

        media_datetime: str
            media datetime

        Returns
        -------
        str
            file save path prefix
        """

        res: str = self.save_path
        for prefix in self.file_path_prefix:
            if prefix == "chat_title":
                res = os.path.join(res, chat_title)
            elif prefix == "media_datetime":
                res = os.path.join(res, media_datetime)
            elif prefix == "media_type":
                res = os.path.join(res, media_type)
        return res

    def get_file_name(
        self, message_id: int, file_name: Optional[str], caption: Optional[str]
    ) -> str:
        """Get file save path prefix.

        Parameters
        ----------
        message_id: int
            Message id

        file_name: Optional[str]
            File name

        caption: Optional[str]
            Message caption

        Returns
        -------
        str
            File name
        """

        res: str = ""
        for prefix in self.file_name_prefix:
            if prefix == "message_id":
                if res != "":
                    res += self.file_name_prefix_split
                res += f"{message_id}"
            elif prefix == "file_name" and file_name:
                if res != "":
                    res += self.file_name_prefix_split
                res += f"{file_name}"
            elif prefix == "caption" and caption:
                if res != "":
                    res += self.file_name_prefix_split
                res += f"{caption}"
        if res == "":
            res = f"{message_id}"

        return validate_title(res)

    def need_skip_message(
        self, download_config: ChatDownloadConfig, message_id: int
    ) -> bool:
        """if need skip download message.

        Parameters
        ----------
        chat_id: str
            Config.yaml defined

        message_id: int
            Readily to download message id
        Returns
        -------
        bool
        """
        if message_id in download_config.ids_to_retry_dict:
            return True

        return False

    def exec_filter(self, download_config: ChatDownloadConfig, meta_data: MetaData):
        """
        Executes the filter on the given download configuration.

        Args:
            download_config (ChatDownloadConfig): The download configuration object.
            meta_data (MetaData): The meta data object.

        Returns:
            bool: The result of executing the filter.
        """
        if download_config.download_filter:
            self.download_filter.set_meta_data(meta_data)
            return self.download_filter.exec(download_config.download_filter)

        return True

    def _atomic_write_yaml(self, file_path: str, data):
        """Serialize YAML to memory first, then write atomically with EBUSY/EXDEV fallback.

        Docker single-file bind mounts (e.g. ./config.yaml:/app/config.yaml) reject
        os.replace() with errno.EBUSY/EXDEV; in that case safely fall back to in-place
        overwrite + flush + fsync while holding self._config_lock.
        """
        buf = io.StringIO()
        _yaml.dump(data, buf)
        content = buf.getvalue()

        abs_path = os.path.abspath(file_path)
        parent_dir = os.path.dirname(abs_path) or "."
        os.makedirs(parent_dir, exist_ok=True)
        tmp_path = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=parent_dir,
                prefix=f".{os.path.basename(abs_path)}.",
                suffix=".tmp",
                delete=False,
            ) as tmp_f:
                tmp_path = tmp_f.name
                tmp_f.write(content)
                tmp_f.flush()
                os.fsync(tmp_f.fileno())
            os.replace(tmp_path, abs_path)
            tmp_path = None
        except OSError as e:
            if tmp_path and os.path.exists(tmp_path):
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass
                tmp_path = None
            if e.errno in (errno.EBUSY, errno.EXDEV):
                with open(abs_path, "w", encoding="utf-8") as yaml_file:
                    yaml_file.write(content)
                    yaml_file.flush()
                    os.fsync(yaml_file.fileno())
            else:
                raise
        finally:
            if tmp_path and os.path.exists(tmp_path):
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass

    # pylint: disable = R0912
    def update_config(self, immediate: bool = True):
        """update config

        Parameters
        ----------
        immediate: bool
            If update config immediate,default True
        """
        with self._config_lock:
            if self.chat_download_config:
                if not isinstance(self.config.get("chat"), list):
                    self.config["chat"] = []
                if not isinstance(self.app_data.get("chat"), list):
                    self.app_data["chat"] = []

            config_chat_by_id = {}
            for item in self.config.get("chat") or []:
                if isinstance(item, dict) and "chat_id" in item:
                    config_chat_by_id[item["chat_id"]] = item

            app_data_chat_by_id = {}
            for item in self.app_data.get("chat") or []:
                if isinstance(item, dict) and "chat_id" in item:
                    app_data_chat_by_id[item["chat_id"]] = item

            # pylint: disable = R1733
            for key, value in self.chat_download_config.items():
                # pylint: disable = W0201
                unfinished_ids = set(value.ids_to_retry)

                for it in value.ids_to_retry:
                    if value.node.download_status.get(
                        it, DownloadStatus.FailedDownload
                    ) in [DownloadStatus.SuccessDownload, DownloadStatus.SkipDownload]:
                        unfinished_ids.remove(it)

                for _idx, _value in value.node.download_status.items():
                    if _value not in (
                        DownloadStatus.SuccessDownload,
                        DownloadStatus.SkipDownload,
                    ):
                        unfinished_ids.add(_idx)

                self.chat_download_config[key].ids_to_retry = list(unfinished_ids)

                # M-10: Match by chat_id (not positional index) and persist
                # last_read_message_id idempotently (without +1).
                cfg_entry = config_chat_by_id.get(key)
                if cfg_entry is None:
                    cfg_entry = {"chat_id": key}
                    self.config["chat"].append(cfg_entry)
                    config_chat_by_id[key] = cfg_entry
                cfg_entry["last_read_message_id"] = value.last_read_message_id

                data_entry = app_data_chat_by_id.get(key)
                if data_entry is None:
                    data_entry = {"chat_id": key}
                    self.app_data["chat"].append(data_entry)
                    app_data_chat_by_id[key] = data_entry
                data_entry["chat_id"] = key
                data_entry["ids_to_retry"] = value.ids_to_retry

            self.config["save_path"] = self.save_path
            self.config["file_path_prefix"] = self.file_path_prefix

            if self.config.get("ids_to_retry"):
                self.config.pop("ids_to_retry")

            if self.config.get("chat_id"):
                self.config.pop("chat_id")

            if self.config.get("download_filter"):
                self.config.pop("download_filter")

            if self.config.get("last_read_message_id"):
                self.config.pop("last_read_message_id")

            self.config["max_download_task"] = self.max_download_task

            self.config["language"] = self.language.name
            self.config["filter_advertisement_list"] = self.filter_advertisement_list
            self.config["replace_advertisement_list"] = self.replace_advertisement_list
            self.config["group_add_advertisement"] = self.group_add_advertisement

            if immediate:
                self._atomic_write_yaml(self.config_file, self.config)
                self._atomic_write_yaml(self.app_data_file, self.app_data)

    def set_language(self, language: Language):
        """Set Language"""
        self.language = language
        set_language(language)

    def load_config(self):
        """Load user config"""
        with open(
            os.path.join(os.path.abspath("."), self.config_file), encoding="utf-8"
        ) as f:
            config = _yaml.load(f.read())
            if config:
                self.config = config
                self.assign_config(self.config)

        if os.path.exists(os.path.join(os.path.abspath("."), self.app_data_file)):
            with open(
                os.path.join(os.path.abspath("."), self.app_data_file),
                encoding="utf-8",
            ) as f:
                app_data = _yaml.load(f.read())
                if app_data:
                    self.app_data = app_data
                    self.assign_app_data(self.app_data)

    def pre_run(self):
        """before run application do"""
        self.cloud_drive_config.pre_run()
        if not os.path.exists(self.session_file_path):
            os.makedirs(self.session_file_path)
        set_language(self.language)

    def is_match_advertisement(self, caption) -> bool:
        """is match advertisement

        Parameters
        ----------
        caption: str
        """
        for ad in self.filter_advertisement_list:
            if ad in caption:
                return True

        return False

    @staticmethod
    def _caption_cache_key(
        chat_id: Union[int, str], media_group_id: Optional[Union[int, str]]
    ) -> Optional[Tuple[str, str]]:
        """Normalize (chat_id, media_group_id) cache key so int/str callers always match."""
        if media_group_id is None:
            return None
        mgid = str(media_group_id).strip()
        if not mgid:
            return None
        cid = "" if chat_id is None else str(chat_id).strip()
        if not cid:
            return None
        return (cid, mgid)

    def set_caption_name(
        self, chat_id: Union[int, str], media_group_id: Optional[Union[int, str]], caption: str
    ):
        """set caption name map (bounded LRU cache)

        Parameters
        ----------
        chat_id: int | str
            Unique identifier for this chat.

        media_group_id: Optional[int | str]
            The unique identifier of a media message group this message belongs to.

        caption: str
            Caption for the audio, document, photo, video or voice, 0-1024 characters.
        """
        key = self._caption_cache_key(chat_id, media_group_id)
        if key is None:
            return

        self.caption_name_dict[key] = caption
        self.caption_name_dict.move_to_end(key)
        while len(self.caption_name_dict) > self._max_caption_cache:
            self.caption_name_dict.popitem(last=False)

    def get_caption_name(
        self, chat_id: Union[int, str], media_group_id: Optional[Union[int, str]]
    ) -> Optional[str]:
        """get caption name from bounded LRU cache"""
        key = self._caption_cache_key(chat_id, media_group_id)
        if key is None:
            return None

        if key not in self.caption_name_dict:
            return None

        self.caption_name_dict.move_to_end(key)
        return str(self.caption_name_dict[key])

    def set_raw_caption_name(
        self, chat_id: Union[int, str], media_group_id: Optional[Union[int, str]], caption: str
    ):
        """Cache raw (un-sanitized) media_group caption for bad-filename naming."""
        if not caption:
            return
        key = self._caption_cache_key(chat_id, media_group_id)
        if key is None:
            return

        self.raw_caption_name_dict[key] = str(caption)
        self.raw_caption_name_dict.move_to_end(key)
        while len(self.raw_caption_name_dict) > self._max_caption_cache:
            self.raw_caption_name_dict.popitem(last=False)

    def get_raw_caption_name(
        self, chat_id: Union[int, str], media_group_id: Optional[Union[int, str]]
    ) -> Optional[str]:
        """Retrieve raw media_group caption from bounded LRU cache."""
        key = self._caption_cache_key(chat_id, media_group_id)
        if key is None:
            return None

        if key not in self.raw_caption_name_dict:
            return None

        self.raw_caption_name_dict.move_to_end(key)
        return str(self.raw_caption_name_dict[key])

    def set_download_id(
        self, node: TaskNode, message_id: int, download_status: DownloadStatus
    ):
        """Set Download status"""
        if download_status is DownloadStatus.SuccessDownload:
            self.total_download_task += 1

        if node.chat_id not in self.chat_download_config:
            return

        self.chat_download_config[node.chat_id].finish_task += 1

        self.chat_download_config[node.chat_id].last_read_message_id = max(
            self.chat_download_config[node.chat_id].last_read_message_id, message_id
        )
