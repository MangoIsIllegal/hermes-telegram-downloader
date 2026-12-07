"""Pyrogram ext"""

import asyncio
import html
import os
import secrets
import struct
import time
from collections import deque
from copy import deepcopy
from datetime import datetime
from functools import wraps
from io import BytesIO, StringIO
from mimetypes import MimeTypes
from typing import Callable, Iterable, List, Optional, Tuple, Union

import pyrogram
from loguru import logger
from pyrogram import enums, parser, types, utils
from pyrogram.client import Cache
from pyrogram.enums import MessageEntityType
from pyrogram.file_id import (
    FILE_REFERENCE_FLAG,
    PHOTO_TYPES,
    WEB_LOCATION_FLAG,
    FileType,
    b64_decode,
    rle_decode,
)
from pyrogram.mime_types import mime_types

from module.app import (
    Application,
    CloudDriveUploadStat,
    DownloadStatus,
    ForwardStatus,
    TaskNode,
    UploadProgressStat,
    UploadStatus,
)
from module.download_stat import (
    _norm_id,
    get_download_result,
)
from module.notify import (
    FailedItem,
    build_source_link,
    humanize_error,
    task_notifier,
    throttle_notifier,
)
from module.patches.pyrogram_patches import HookClient, HookSession
from module.send_media_group_v2 import cache_media, send_media_group_v2
from utils.format import (
    extract_info_from_link,
)
from utils.meta_data import MetaData

_mimetypes = MimeTypes()
_mimetypes.readfp(StringIO(mime_types))
_download_cache = Cache(10000)


def remove_download_cache(chat_id, message_id):
    """Remove a specific entry from download cache."""
    try:
        _download_cache.store.pop((_norm_id(chat_id), _norm_id(message_id)), None)
    except Exception as e:
        logger.warning(f"Failed to remove download cache ({chat_id}, {message_id}): {e}")


def _guess_extension(mime_type: Optional[str]) -> Optional[str]:
    """Guess extension"""
    if not mime_type:
        return None
    return _mimetypes.guess_extension(mime_type)


def get_utf16_length(text: str) -> int:
    """
    Returns the length of UTF-16 units for the string text.

    Notes:
      - Using 'utf-16-le' encoding (without BOM), dividing the number of bytes by 2 gives the number of UTF-16 units in the string.
      - This correctly counts both regular characters (1 unit) and emoji characters outside the BMP (2 units).
    """
    # After encoding to utf-16-le, every 2 bytes represent 1 UTF-16 unit
    return len(text.encode("utf-16-le")) // 2


def get_media_obj(
    message: pyrogram.types.Message,
    media: str = None,
    caption: str = None,
    caption_entities: List[pyrogram.types.MessageEntity] = None,
    parse_mode: Optional[enums.ParseMode] = None,
) -> Union[
    types.InputMediaPhoto,
    types.InputMediaVideo,
    types.InputMediaAudio,
    types.InputMediaDocument,
    types.InputMediaAnimation,
]:
    """Get media object"""
    media_type = message.media
    if media_type == pyrogram.enums.MessageMediaType.PHOTO:
        return types.InputMediaPhoto(
            media,
            caption=caption,
            caption_entities=caption_entities,
            parse_mode=parse_mode,
        )

    if media_type == pyrogram.enums.MessageMediaType.VIDEO:
        return types.InputMediaVideo(
            media,
            caption=caption,
            caption_entities=caption_entities,
            width=message.video.width,
            height=message.video.height,
            duration=message.video.duration,
            parse_mode=parse_mode,
        )

    if media_type in [
        pyrogram.enums.MessageMediaType.AUDIO,
        pyrogram.enums.MessageMediaType.VOICE,
    ]:
        return types.InputMediaAudio(
            media,
            caption=caption,
            caption_entities=caption_entities,
            parse_mode=parse_mode,
        )

    if media_type == pyrogram.enums.MessageMediaType.DOCUMENT:
        return types.InputMediaDocument(
            media,
            caption=caption,
            caption_entities=caption_entities,
            parse_mode=parse_mode,
        )

    if media_type == pyrogram.enums.MessageMediaType.ANIMATION:
        return types.InputMediaAnimation(
            media,
            caption=caption,
            caption_entities=caption_entities,
            parse_mode=parse_mode,
        )

    return None


def _get_file_type(file_id: str):
    """Get file type"""
    decoded = rle_decode(b64_decode(file_id))

    # File id versioning. Major versions lower than 4 don't have a minor version
    major = decoded[-1]

    if major < 4:
        buffer = BytesIO(decoded[:-1])
    else:
        buffer = BytesIO(decoded[:-2])

    file_type, _ = struct.unpack("<ii", buffer.read(8))

    file_type &= ~WEB_LOCATION_FLAG
    file_type &= ~FILE_REFERENCE_FLAG

    try:
        file_type = FileType(file_type)
    except ValueError as exc:
        raise ValueError(f"Unknown file_type {file_type} of file_id {file_id}") from exc

    return file_type


def get_extension(file_id: str, mime_type: str, dot: bool = True) -> str:
    """Get extension"""

    if not file_id:
        if dot:
            return ".unknown"
        return "unknown"

    file_type = _get_file_type(file_id)

    guessed_extension = _guess_extension(mime_type)

    if file_type in PHOTO_TYPES:
        extension = "jpg"
    elif file_type == FileType.VOICE:
        extension = guessed_extension or "ogg"
    elif file_type in (FileType.VIDEO, FileType.ANIMATION, FileType.VIDEO_NOTE):
        extension = guessed_extension or "mp4"
    elif file_type == FileType.DOCUMENT:
        extension = guessed_extension or "zip"
    elif file_type == FileType.STICKER:
        extension = guessed_extension or "webp"
    elif file_type == FileType.AUDIO:
        extension = guessed_extension or "mp3"
    else:
        extension = "unknown"

    if dot:
        extension = "." + extension
    return extension


async def download_thumbnail(
    client: pyrogram.Client,
    temp_path: str,
    message: pyrogram.types.Message,
):
    """Downloads the thumbnail of a video message to a temporary file.

    Args:
        client: A Pyrogram client instance.
        temp_path: The path to a temporary directory where the thumbnail file
                   will be stored.
        message: A Pyrogram Message object representing the video message.

    Returns:
        A string representing the path of the thumbnail file, or None if the
        download failed.

    Raises:
        ValueError: If the downloaded thumbnail file size doesn't match the
                    expected file size.
    """
    thumbnail_file = None
    if message.video.thumbs:
        message = await fetch_message(client, message)
        thumbnail = message.video.thumbs[0] if message.video.thumbs else None
        unique_name = os.path.join(
            temp_path,
            "thumbnail",
            f"thumb-{int(time.time())}-{secrets.token_hex(8)}.jpg",
        )

        max_attempts = 3
        for attempt in range(1, max_attempts + 1):
            try:
                thumbnail_file = await client.download_media(
                    thumbnail, file_name=unique_name
                )

                if os.path.getsize(thumbnail_file) == thumbnail.file_size:
                    break

                raise ValueError(
                    f"Thumbnail file size is {os.path.getsize(thumbnail_file)}"
                    f" bytes, actual {thumbnail.file_size}: {thumbnail_file}"
                )

            except Exception as e:
                if attempt == max_attempts:
                    logger.exception(
                        f"Failed to download thumbnail after {max_attempts}"
                        f" attempts: {e}"
                    )
                    thumbnail = None
                    thumbnail_file = None
                else:
                    message = await fetch_message(client, message)
                    thumbnail = message.video.thumbs[0] if message.video.thumbs else None
                    if not thumbnail:
                        break
                    logger.warning(
                        f"Attempt {attempt} to download thumbnail failed: {e}"
                    )
                    # Wait 2 seconds before retrying
                    await asyncio.sleep(2)
    return thumbnail_file


async def upload_telegram_chat(
    client: pyrogram.Client,
    upload_user: pyrogram.Client,
    app: Application,
    node: TaskNode,
    message: pyrogram.types.Message,
    download_status: DownloadStatus,
    file_name: str = None,
):
    """Upload telegram chat"""
    # upload telegram
    if node.upload_telegram_chat_id:
        if download_status is DownloadStatus.SkipDownload and message.media:
            node.stat_forward(ForwardStatus.SkipForward)
            if message.media_group_id:
                await proc_cache_forward(client, node, message, True, app)
            return

        if download_status is DownloadStatus.SuccessDownload or (
            download_status is DownloadStatus.SkipDownload and not message.media
        ):
            try:
                await upload_telegram_chat_message(
                    client,
                    upload_user,
                    app,
                    node,
                    message,
                    file_name,
                )
            except Exception as e:
                logger.exception(f"Upload file {file_name} error: {e}")
            finally:
                if file_name and app.after_upload_telegram_delete:
                    os.remove(file_name)

            # forward text
            # FIXME: fix upload text
            # if (
            #     download_status is DownloadStatus.SkipDownload
            #     and message.text
            #     and bot
            # ):
            #     await upload_telegram_chat(
            #         client, app, node.upload_telegram_chat_id, message, file_name
            #     )


async def upload_telegram_chat_message(
    client: pyrogram.Client,
    upload_user: pyrogram.Client,
    app: Application,
    node: TaskNode,
    message: pyrogram.types.Message,
    file_name: str = None,
) -> ForwardStatus:
    """See upload telegram_chat"""
    forward_status = ForwardStatus.FailedForward
    last_error = ""
    max_attempts = 3
    msg_id = getattr(message, "id", None)
    try:
        for _ in range(1, max_attempts + 1):
            try:
                forward_status = await _upload_telegram_chat_message(
                    client, upload_user, app, node, message, file_name
                )
                break
            except pyrogram.errors.exceptions.flood_420.FloodWait as wait_err:
                set_flood_wait(wait_err.value, f"upload FloodWait {wait_err.value}s (msg {message.id})")
                if node and node.bot:
                    target_uid = getattr(node, "reply_chat_id", 0) or getattr(node, "from_user_id", 0)
                    if target_uid:
                        pin_handled = False
                        try:
                            from module.pin_status import throttle_pin_manager
                            from module.throttle import global_throttle_state

                            pin_act = await throttle_pin_manager.sync_state(
                                node.bot,
                                target_uid,
                                flood_snapshot=get_flood_wait_snapshot(),
                                throttle_snapshot=global_throttle_state.get_snapshot(),
                                flood_min_notify_sec=global_throttle_state.config.flood_wait_notify_min_sec,
                                notify_enabled=getattr(app, "notify_enabled", True),
                            )
                            pin_handled = (
                                throttle_pin_manager.config.replace_enter_notify
                                and pin_act in ("pinned", "edited", "degraded")
                            )
                        except Exception:
                            pin_handled = False
                        if not pin_handled and getattr(app, "notify_enabled", True):
                            await throttle_notifier.notify_flood_wait(
                                node.bot,
                                target_uid,
                                wait_err.value,
                            )
                await asyncio.sleep(wait_err.value * 2)
                last_error = f"FloodWait {wait_err.value}s"
                logger.warning(
                    "Upload Message[{}]: FlowWait {}", message.id, wait_err.value
                )
            except Exception as e:
                last_error = str(e)
                logger.exception(f"Upload file {file_name} error: {e}")
                forward_status = ForwardStatus.FailedForward
                break
    finally:
        if node is not None and msg_id is not None:
            node.upload_stat_dict.pop(msg_id, None)

    if forward_status == ForwardStatus.FailedForward and message is not None:
        # P2: 补记转发/上传失败的 msg_id 与归一化原因，便于转发部分失败展示明细
        chat_obj = getattr(message, "chat", None)
        username = getattr(chat_obj, "username", "") if chat_obj else ""
        src_cid = getattr(chat_obj, "id", None) if chat_obj else getattr(node, "chat_id", 0)
        src_link = build_source_link(src_cid, getattr(message, "id", 0), username=username or "")
        node.forward_failed_items.append(
            FailedItem(
                msg_id=str(getattr(message, "id", "")),
                file_name=file_name or "",
                error_message=humanize_error(last_error or "转发失败", max_len=60),
                source_link=src_link,
            )
        )

    if forward_status != ForwardStatus.CacheForward:
        node.stat_forward(forward_status)
        if node.bot:
            await task_notifier.on_progress(node)
    return forward_status


# pylint: disable=R0912
async def _upload_signal_message(
    client: pyrogram.Client,
    upload_user: pyrogram.Client,
    app: Application,
    node: TaskNode,
    upload_telegram_chat_id: Union[int, str, None],
    message: pyrogram.types.Message,
    file_name: Optional[str],
    caption: Optional[str] = None,
    text: Optional[str] = None,
):
    """
    Uploads a video or message to a Telegram chat.

    Parameters:
        client (pyrogram.Client): The pyrogram client.
        upload_telegram_chat_id (Union[int, str]): The ID of the chat to upload to.
        message (pyrogram.types.Message): The message to upload.
        file_name (str): The name of the file to upload.
    """
    ui_file_name = file_name
    if file_name:
        ui_file_name = (
            f"****{os.path.splitext(file_name)[-1]}"
            if app.hide_file_name
            else file_name
        )

    if message.video:
        # Download thumbnail
        thumbnail_file = await download_thumbnail(client, app.temp_save_path, message)
        try:
            # TODO(tangyoha): add more log when upload video more than 2000MB failed
            # Send video to the destination chat
            if node.reply_to_message:
                await node.reply_to_message.reply_video(
                    file_name,
                    caption=caption,
                    message_thread_id=node.topic_id,
                    thumb=thumbnail_file,
                    width=message.video.width,
                    height=message.video.height,
                    duration=message.video.duration,
                    parse_mode=pyrogram.enums.ParseMode.HTML,
                )
            else:
                await upload_user.send_video(
                    upload_telegram_chat_id,
                    file_name,
                    thumb=thumbnail_file,
                    width=message.video.width,
                    height=message.video.height,
                    duration=message.video.duration,
                    caption=caption,
                    parse_mode=pyrogram.enums.ParseMode.HTML,
                    progress=update_upload_stat,
                    progress_args=(
                        message.id,
                        ui_file_name,
                        time.time(),
                        node,
                        upload_user,
                    ),
                    message_thread_id=node.topic_id,
                )
        except Exception as e:
            raise e
        finally:
            if thumbnail_file:
                os.remove(str(thumbnail_file))

    elif message.photo:
        if node.reply_to_message:
            await node.reply_to_message.reply_photo(
                file_name,
                caption=caption,
                message_thread_id=node.topic_id,
            )
        else:
            await upload_user.send_photo(
                upload_telegram_chat_id,
                file_name,
                caption=caption,
                progress=update_upload_stat,
                progress_args=(
                    message.id,
                    ui_file_name,
                    time.time(),
                    node,
                    upload_user,
                ),
                message_thread_id=node.topic_id,
            )
    elif message.document:
        if node.reply_to_message:
            await node.reply_to_message.reply_document(
                file_name,
                caption=caption,
                message_thread_id=node.topic_id,
            )
        else:
            await upload_user.send_document(
                upload_telegram_chat_id,
                file_name,
                caption=caption,
                progress=update_upload_stat,
                progress_args=(
                    message.id,
                    ui_file_name,
                    time.time(),
                    node,
                    upload_user,
                ),
                message_thread_id=node.topic_id,
            )
    elif message.voice:
        if node.reply_to_message:
            await node.reply_to_message.reply_voice(
                file_name,
                caption=caption,
                message_thread_id=node.topic_id,
            )
        else:
            await upload_user.send_voice(
                upload_telegram_chat_id,
                file_name,
                caption=caption,
                progress=update_upload_stat,
                progress_args=(
                    message.id,
                    ui_file_name,
                    time.time(),
                    node,
                    upload_user,
                ),
                message_thread_id=node.topic_id,
            )
    elif message.video_note:
        if node.reply_to_message:
            await node.reply_to_message.reply_video_note(
                file_name,
                caption=caption,
                message_thread_id=node.topic_id,
            )
        else:
            await upload_user.send_video_note(
                upload_telegram_chat_id,
                file_name,
                caption=caption,
                progress=update_upload_stat,
                progress_args=(
                    message.id,
                    ui_file_name,
                    time.time(),
                    node,
                    upload_user,
                ),
                message_thread_id=node.topic_id,
            )
    elif message.text:
        if node.reply_to_message:
            await node.reply_to_message.reply(
                message.text if text is None else text, message_thread_id=node.topic_id
            )
        else:
            await upload_user.send_message(
                upload_telegram_chat_id,
                message.text if text is None else text,
                message_thread_id=node.topic_id,
            )


def truncate_caption(
    text: str,
    entities: Optional[List[pyrogram.raw.base.MessageEntity]] = None,
    limit: int = 1024,
) -> Tuple[str, Optional[List[pyrogram.types.MessageEntity]]]:
    """
    Truncate caption to ensure it doesn't exceed Telegram limits

    Args:
        text: Original text
        entities: List of text entities
        limit: UTF-16 encoding unit limit (default 1024)

    Returns:
        Tuple[str, Optional[List[pyrogram.raw.types.MessageEntity]]]: Truncated text and corresponding entity list
    """
    if not text:
        return text, entities

    # Calculate UTF-16 length
    utf16_length = get_utf16_length(text)

    if utf16_length <= limit:
        return text, entities

    # If exceeds limit, need to truncate
    # Use binary search to find suitable truncation position
    left, right = 0, len(text)
    while left < right:
        mid = (left + right + 1) // 2
        if get_utf16_length(text[:mid]) <= limit:
            left = mid
        else:
            right = mid - 1

    truncated_text = text[:left]
    truncated_utf16_len = get_utf16_length(truncated_text)

    # If there are entities, need to adjust entity list
    if entities:
        truncated_entities = []
        for entity in entities:
            if entity.offset >= truncated_utf16_len:
                continue
            if entity.offset + entity.length <= truncated_utf16_len:
                truncated_entities.append(entity)
            else:
                # For entities that cross the truncation point, adjust length
                new_entity = deepcopy(entity)
                new_entity.length = truncated_utf16_len - entity.offset
                truncated_entities.append(new_entity)
        return truncated_text, truncated_entities

    return truncated_text, None


async def process_caption(
    client,
    app,
    upload_telegram_chat_id,
    caption: str,
    caption_entities: Optional[List[pyrogram.types.MessageEntity]],
):
    """
    Process message caption: Use plain text without formatting for ad filtering and synchronously update caption_entities.
    After removing matched ad text, remove or adjust corresponding MessageEntity objects.

    Args:
        client: Pyrogram client instance
        app: Application object containing replace_advertisement_list property
            caption: Original caption text
            caption_entities: List of MessageEntity objects

        Returns:
        str: Cleaned caption
    """
    if not caption:
        return None

    update_caption = caption
    if caption and caption_entities:
        update_caption = pyrogram.parser.Parser.unparse(caption, caption_entities, True)

    for ad_text in app.replace_advertisement_list:
        update_caption = update_caption.replace(ad_text, "")

    advertisement = app.group_add_advertisement.get(upload_telegram_chat_id, "")

    ad_length = get_utf16_length(f"\n{advertisement}" if advertisement else "")

    max_caption_length = 4096 if client.me and client.me.is_premium else 1024
    available_length = max_caption_length - ad_length

    try:
        new_caption, new_entities = await convect_caption_entities(
            client, update_caption
        )
    except Exception as e:
        logger.exception(f"Error parsing caption: {e}")
        new_caption = update_caption
        new_entities = None

    truncated_caption, truncated_entities = truncate_caption(
        new_caption, new_entities, available_length
    )

    if advertisement:
        truncated_caption += f"\n{advertisement}"

    try:
        if truncated_entities:
            truncated_entities = convert_entities(truncated_entities)
            return pyrogram.parser.Parser.unparse(
                truncated_caption, truncated_entities, True
            )
    except Exception as e:
        logger.exception(f"Error unparsing caption: {e}")
        return truncated_caption

    return truncated_caption


def convert_message_entity(client, entity: "pyrogram.raw.base.MessageEntity") -> Optional["pyrogram.types.MessageEntity"]:
    # Special case for InputMessageEntityMentionName -> MessageEntityType.TEXT_MENTION
    # This happens in case of UpdateShortSentMessage inside send_message() where entities are parsed from the input
    if isinstance(entity, pyrogram.raw.types.InputMessageEntityMentionName):
        entity_type = enums.MessageEntityType.TEXT_MENTION
        user_id = entity.user_id.user_id
    else:
        entity_type = enums.MessageEntityType(entity.__class__)
        user_id = getattr(entity, "user_id", None)

    return pyrogram.types.MessageEntity(
        type=entity_type,
        offset=entity.offset,
        length=entity.length,
        url=getattr(entity, "url", None),
        user=types.User(id=user_id),
        language=getattr(entity, "language", None),
        custom_emoji_id=getattr(entity, "document_id", None),
        expandable=getattr(entity, "collapsed", None),
        client=client
    )

def convert_entities(
    entities: List[pyrogram.raw.base.MessageEntity],
) -> List[pyrogram.types.MessageEntity]:
    """Convert raw message entities to types message entities"""
    if not entities:
        return []

    try:
        return [
            convert_message_entity(None, entity) for entity in entities
        ]
    except Exception as e:
        logger.warning(f"Failed to convert entities: {e}")
        return []


async def convect_caption_entities(client, text):
    # Convert back to entities format
    try:
        return (await client.parser.parse(text, None)).values()
    except Exception as e:
        print(f"Error parsing markdown: {e}")
        # If parsing fails, return cleaned text without entities
        return text, None


async def _upload_telegram_chat_message(
    client: pyrogram.Client,
    upload_user: pyrogram.Client,
    app: Application,
    node: TaskNode,
    message: pyrogram.types.Message,
    file_name: str = None,
):
    """
    Uploads a Telegram chat message to the destination chat.

    Args:
        client (pyrogram.Client): The client used to interact with the Telegram API.
        upload_user (pyrogram.Client): The client used to upload the message.
        app (Application): The application instance.
        node (TaskNode): The task node associated with the message.
        message (pyrogram.types.Message): The Telegram chat message to be uploaded.
        file_name (str): The name of the file to be uploaded.

    Returns:
        None
    """
    await app.forward_limit_call.wait(node)

    caption = await process_caption(
        client,
        app,
        node.upload_telegram_chat_id,
        message.caption,
        message.caption_entities,
    )

    new_text = None
    # proc only text
    if not message.media and message.text:
        new_text = await process_caption(
            client, app, node.upload_telegram_chat_id, message.text, message.entities
        )

    if message.caption and message.media_group_id:
        app.set_caption_name(node.chat_id, message.media_group_id, message.caption)

    if not message.media_group_id:
        if not node.has_protected_content:
            if node.reply_to_message:
                if message.text:
                    await node.reply_to_message.reply(
                        message.text,
                        message_thread_id=node.topic_id,
                    )
                elif message.photo:
                    await node.reply_to_message.reply_photo(
                        message.photo.file_id,
                        caption=caption,
                        message_thread_id=node.topic_id,
                    )
                elif message.video:
                    await node.reply_to_message.reply_video(
                        message.video.file_id,
                        caption=caption,
                        message_thread_id=node.topic_id,
                    )
                elif message.document:
                    await node.reply_to_message.reply_document(
                        message.document.file_id,
                        caption=caption,
                        message_thread_id=node.topic_id,
                    )
                elif message.audio:
                    await node.reply_to_message.reply_audio(
                        message.audio.file_id,
                        caption=caption,
                        message_thread_id=node.topic_id,
                    )
            else:
                if new_text:
                    await client.send_message(
                        node.upload_telegram_chat_id,
                        new_text,
                        parse_mode=enums.ParseMode.HTML,
                    )
                else:
                    await message.copy(
                        node.upload_telegram_chat_id,
                        caption=caption,
                        parse_mode=enums.ParseMode.HTML,
                    )
        else:
            await _upload_signal_message(
                client,
                upload_user,
                app,
                node,
                node.upload_telegram_chat_id,
                message,
                file_name,
                caption,
                new_text,
            )
        return ForwardStatus.SuccessForward

    return await forward_multi_media(
        client, upload_user, app, node, message, caption, file_name
    )


# pylint: disable=R0912
async def forward_multi_media(
    client: pyrogram.Client,
    _: pyrogram.Client,
    app: Application,
    node: TaskNode,
    message: pyrogram.types.Message,
    caption: Optional[str] = None,
    file_name: Optional[str] = None,
):
    """Forward multi media by cache"""
    media_obj = get_media_obj(
        message, file_name, caption
    )  # , parse_mode=enums.ParseMode.HTML)
    if not node.has_protected_content:
        media = getattr(message, message.media.value)
        if not media:
            return ForwardStatus.SkipForward
        media_obj.media = media.file_id if media else ""

    need_upload = False
    async with node.media_group_ids_lock:
        if not node.media_group_ids.get(message.media_group_id):
            node.media_group_ids[message.media_group_id] = {}

        if not node.media_group_ids[message.media_group_id]:
            media_group = await get_media_group_with_retry(
                client, node.chat_id, message.id, 5
            )
            if not media_group:
                logger.error("Get Media Group Error! message id: {}", message.id)
                return ForwardStatus.FailedForward

            for it in media_group:
                node.media_group_ids[message.media_group_id][it.id] = None
                node.upload_status.setdefault(it.id, None)

        if not node.media_group_ids[message.media_group_id][message.id]:
            node.upload_status[message.id] = UploadStatus.Uploading
            need_upload = True

    _media = None
    if need_upload:
        try:
            ui_file_name = file_name
            if file_name:
                ui_file_name = (
                    f"****{os.path.splitext(file_name)[-1]}"
                    if app.hide_file_name
                    else file_name
                )
                media_obj.thumb = (
                    await download_thumbnail(client, app.temp_save_path, message)
                    if message.video
                    else None
                )

            _media = await cache_media(
                client,
                node.upload_telegram_chat_id,  # type: ignore
                media_obj,
                progress=update_upload_stat,
                progress_args=(
                    message.id,
                    ui_file_name,
                    time.time(),
                    node,
                    client,
                ),
            )
        except Exception as e:
            logger.exception(f"{e}")
        finally:
            if node is not None:
                node.upload_stat_dict.pop(message.id, None)
            if file_name and message.video and media_obj.thumb:
                os.remove(str(media_obj.thumb))

        async with node.media_group_ids_lock:
            if not _media:
                node.upload_status[message.id] = UploadStatus.FailedUpload
                return ForwardStatus.FailedForward

            node.media_group_ids[message.media_group_id][message.id] = _media
            node.upload_status[message.id] = UploadStatus.SuccessUpload

    return await proc_cache_forward(client, node, message, bool(file_name), app)


async def proc_cache_forward(
    client: pyrogram.Client,
    node: TaskNode,
    message: pyrogram.types.Message,
    check_download_status: bool,
    app: Application,
):
    """Process other cache forward"""
    multi_media: List[pyrogram.raw.types.InputSingleMedia] = []

    async with node.media_group_ids_lock:
        # Check if the message's media group is valid
        media_group = node.media_group_ids.get(message.media_group_id)
        if not media_group:
            return

        # Check if all items are in a valid state for forwarding
        for key, media_item in media_group.items():
            download_status = node.download_status.get(key, DownloadStatus.Downloading)
            upload_status = node.upload_status.get(key, UploadStatus.Uploading)

            # Skip if download is not needed or failed
            if node.skip_msg_id(key) or download_status in {
                DownloadStatus.SkipDownload,
                DownloadStatus.FailedDownload,
            }:
                continue

            # Return if any media is still downloading or uploading
            if (
                (
                    check_download_status
                    and download_status == DownloadStatus.Downloading
                )
                or upload_status in (None, UploadStatus.Uploading, UploadStatus.SkipUpload)
            ):
                return ForwardStatus.CacheForward

            # Collect the media items that are valid for forwarding
            if media_item:
                multi_media.append(media_item)

        if len(multi_media) > 1:
            caption_item = None
            for item in multi_media:
                if item.message:
                    caption_item = item
                    break
            if caption_item:
                for item in multi_media:
                    if item is not caption_item:
                        item.message = ""
                        item.entities = None

        node.media_group_ids.pop(message.media_group_id)

    forward_status = ForwardStatus.SuccessForward

    reply_to_message_id = None
    message_thread_id = node.topic_id
    business_connection_id = None
    upload_telegram_chat_id = node.upload_telegram_chat_id
    if node.reply_to_message:
        if node.reply_to_message.chat.type != pyrogram.enums.ChatType.PRIVATE:
            reply_to_message_id = node.reply_to_message.id
        message_thread_id = node.reply_to_message.message_thread_id
        business_connection_id = node.reply_to_message.business_connection_id
        upload_telegram_chat_id = node.reply_to_message.chat.id
    if not await send_media_group_v2(
        client,
        upload_telegram_chat_id,  # type: ignore
        multi_media,
        message_thread_id=message_thread_id,
        reply_to_message_id=reply_to_message_id,
    ):
        forward_status = ForwardStatus.FailedForward

    node.stat_forward(forward_status, len(multi_media))

    return ForwardStatus.CacheForward


def record_download_status(func):
    """Record download status"""

    @wraps(func)
    async def inner(
        client: pyrogram.client.Client,
        message: pyrogram.types.Message,
        media_types: List[str],
        file_formats: dict,
        node: TaskNode,
    ):
        cache_key = (_norm_id(node.chat_id), _norm_id(message.id))
        if _download_cache[cache_key] is DownloadStatus.Downloading:
            return DownloadStatus.Downloading, None, ""

        _download_cache[cache_key] = DownloadStatus.Downloading
        try:
            return await func(client, message, media_types, file_formats, node)
        finally:
            remove_download_cache(node.chat_id, message.id)

    return inner


async def report_bot_download_status(
    client: pyrogram.Client,
    node: TaskNode,
    download_status: DownloadStatus,
    download_size: int = 0,
):
    """
    Sends a message with the current status of the download bot.

    Parameters:
        client (pyrogram.Client): The client instance.
        node (TaskNode): The download task node.
        download_status (DownloadStatus): The current download status.

    Returns:
        None
    """
    node.stat(download_status)
    node.total_download_byte += download_size
    await report_bot_status(client, node)


async def report_bot_forward_status(
    client: pyrogram.Client,
    node: TaskNode,
    status: ForwardStatus,
):
    """
    Sends a message with the current status of the download bot.

    Parameters:
        client (pyrogram.Client): The client instance.
        node (TaskNode): The download task node.
        status (ForwardStatus): The current forward status.

    Returns:
        None
    """
    node.stat_forward(status)
    await report_bot_status(client, node)


# Authoritative FloodWait 420 cooldown shared across download_media, upload, and pending
# consumer. ONLY official Telegram 420 FloodWait/FloodPremiumWait may write to this dict.
_unified_flood_wait = {"until": 0.0, "reason": "", "started_at": 0.0, "wait_seconds": 0.0}

# Independent network/proxy backoff & consecutive timeout tracker (NEVER pollutes _unified_flood_wait)
_network_backoff = {
    "until": 0.0,
    "reason": "",
    "consecutive_timeouts": 0,
    "last_timeout_at": 0.0,
}


def set_flood_wait(wait_seconds: float, reason: str = "") -> float:
    """Record an authoritative Telegram 420 FloodWait/FloodPremiumWait cooldown."""
    now = time.time()
    wait_val = max(1.0, float(wait_seconds))
    was_active = now < float(_unified_flood_wait.get("until", 0.0) or 0.0)
    new_until = now + wait_val + 5.0
    if not was_active or float(_unified_flood_wait.get("started_at", 0.0) or 0.0) <= 0.0:
        _unified_flood_wait["started_at"] = now
        _unified_flood_wait["wait_seconds"] = wait_val
    else:
        _unified_flood_wait["wait_seconds"] = max(
            float(_unified_flood_wait.get("wait_seconds", 0.0) or 0.0), wait_val
        )
    if new_until >= _unified_flood_wait.get("until", 0.0):
        _unified_flood_wait["until"] = new_until
        if reason:
            _unified_flood_wait["reason"] = reason
    elif reason and not _unified_flood_wait.get("reason"):
        _unified_flood_wait["reason"] = reason
    return _unified_flood_wait["until"]


def is_flood_wait_active() -> bool:
    """Check if authoritative global FloodWait 420 cooldown is active."""
    return time.time() < _unified_flood_wait["until"]


def get_flood_wait_remaining() -> float:
    """Get remaining seconds of authoritative FloodWait 420 cooldown (0 if expired)."""
    return max(0.0, _unified_flood_wait["until"] - time.time())


def get_flood_wait_snapshot(now: Optional[float] = None) -> dict:
    """Return read-only snapshot of authoritative FloodWait 420 state."""
    ts_now = time.time() if now is None else float(now)
    until = float(_unified_flood_wait.get("until", 0.0) or 0.0)
    active = ts_now < until
    remaining = max(0.0, until - ts_now) if active else 0.0
    return {
        "active": active,
        "remaining": remaining,
        "started_at": float(_unified_flood_wait.get("started_at", 0.0) or 0.0) if active else 0.0,
        "wait_seconds": float(_unified_flood_wait.get("wait_seconds", 0.0) or 0.0) if active else 0.0,
        "reason": str(_unified_flood_wait.get("reason", "") or "") if active else "",
    }


def set_network_backoff(backoff_seconds: float, reason: str = "") -> float:
    """Record a transient network/proxy backoff without polluting _unified_flood_wait."""
    now = time.time()
    new_until = now + max(1.0, float(backoff_seconds))
    if new_until >= _network_backoff.get("until", 0.0):
        _network_backoff["until"] = new_until
        if reason:
            _network_backoff["reason"] = reason
    return _network_backoff["until"]


def is_network_backoff_active() -> bool:
    """Check if transient network/proxy backoff is active."""
    return time.time() < _network_backoff["until"]


def get_network_backoff_remaining() -> float:
    """Get remaining seconds of transient network/proxy backoff."""
    return max(0.0, _network_backoff["until"] - time.time())


def record_timeout_error(reason: str = "", *, window_sec: float = 180.0, now: Optional[float] = None) -> int:
    """Track consecutive timeout errors within ``window_sec`` and return current count."""
    ts_now = time.time() if now is None else float(now)
    last_ts = float(_network_backoff.get("last_timeout_at", 0.0) or 0.0)
    if last_ts > 0.0 and (ts_now - last_ts) <= window_sec:
        count = int(_network_backoff.get("consecutive_timeouts", 0) or 0) + 1
    else:
        count = 1
    _network_backoff["consecutive_timeouts"] = count
    _network_backoff["last_timeout_at"] = ts_now
    if reason:
        _network_backoff["reason"] = reason
    return count


def reset_timeout_errors() -> None:
    """Reset consecutive timeout counter once downloads succeed/recover."""
    _network_backoff["consecutive_timeouts"] = 0
    _network_backoff["last_timeout_at"] = 0.0


async def report_bot_status(
    client: pyrogram.Client,
    node: TaskNode,
    immediate_reply=False,
):
    """兼容入口：委托统一通知模块 TaskNotifier 刷新任务卡（per-task 锁，无全局阻塞）。"""
    try:
        return await _report_bot_status(client, node, immediate_reply)
    except Exception as e:
        logger.debug(f"report_bot_status failed: {e}")


async def _report_bot_status(
    client: pyrogram.Client,
    node: TaskNode,
    immediate_reply=False,
):
    """委托 module.notify.task_notifier 统一渲染、节流、编辑与终态补偿。"""
    if node is None:
        return False
    if getattr(node, "bot", None) is None and not getattr(node, "reply_message_id", 0):
        return False
    eff_bot = getattr(node, "bot", None) or client
    if eff_bot is None:
        return False
    return await task_notifier.refresh_task_card(
        node,
        force=bool(immediate_reply),
        bot=eff_bot,
    )


class _ResizableSemaphore:
    """Asyncio semaphore wrapper whose concurrency limit can be adjusted in-place
    on the event loop thread without replacing the object held by in-flight tasks."""

    def __init__(self, limit: int):
        self._limit = max(1, int(limit))
        self._in_use = 0
        self._waiters: deque = deque()

    def _wake_up_next(self):
        while self._waiters and self._in_use < self._limit:
            waiter = self._waiters.popleft()
            if not waiter.done():
                waiter.set_result(None)
                return

    def set_limit(self, new_limit: int):
        self._limit = max(1, int(new_limit))
        woken = 0
        while self._waiters and (self._in_use + woken) < self._limit:
            waiter = self._waiters.popleft()
            if not waiter.done():
                waiter.set_result(None)
                woken += 1

    async def acquire(self):
        while self._in_use >= self._limit:
            fut = asyncio.get_running_loop().create_future()
            self._waiters.append(fut)
            try:
                await fut
            except BaseException:
                if not fut.done():
                    fut.cancel()
                elif not fut.cancelled():
                    self._wake_up_next()
                raise
        self._in_use += 1
        return True

    def release(self):
        self._in_use = max(0, self._in_use - 1)
        self._wake_up_next()

    async def __aenter__(self):
        await self.acquire()
        return self

    async def __aexit__(self, exc_type, exc, tb):
        self.release()


def set_max_concurrent_transmissions(
    client: pyrogram.Client, max_concurrent_transmissions: int
):
    """Set maximum concurrent transmissions (must be called on the client's event loop thread)."""
    if getattr(client, "max_concurrent_transmissions", None) is not None:
        limit = max(1, int(max_concurrent_transmissions))
        client.max_concurrent_transmissions = limit
        if isinstance(getattr(client, "save_file_semaphore", None), _ResizableSemaphore):
            client.save_file_semaphore.set_limit(limit)
        else:
            client.save_file_semaphore = _ResizableSemaphore(limit)
        if isinstance(getattr(client, "get_file_semaphore", None), _ResizableSemaphore):
            client.get_file_semaphore.set_limit(limit)
        else:
            client.get_file_semaphore = _ResizableSemaphore(limit)


async def fetch_message(client: pyrogram.Client, message: pyrogram.types.Message):
    """
    This function retrieves a message from a specified chat using the Pyrogram library.
     Args:
        client (pyrogram.Client): A client instance created using Pyrogram.
        message (pyrogram.types.Message): A message instance returned from Pyrogram.
     Returns:
        pyrogram.types.Message: A message object retrieved from the specified chat.

    加 60s 超时保护 — 半死 TCP 上 get_messages 会 hang TCP.TIMEOUT(900s)，
    导致 download_media 重试循环永久阻塞、worker 被永久占用。
    正常 get_messages 1-2 秒返回，60s 超时极其宽松。
    """
    return await asyncio.wait_for(
        client.get_messages(
            chat_id=message.chat.id,
            message_ids=message.id,
        ),
        timeout=60,
    )


async def retry(
    func: Callable,
    args: tuple = (),
    max_attempts: int = 3,
    wait_second: int = 15,
    timeout: Optional[float] = None,
):
    """
    Asynchronously retries the provided function
    a specified number of times with a specified wait time between retries.

    :param func: The function to be retried.
    :param args: The arguments to be passed to the function.
    :param max_attempts: The maximum number of attempts to retry the function.
        Defaults to 3.
    :param wait_second: The wait time in seconds between each retry attempt.
        Defaults to 15.
    :param timeout: Optional per-attempt timeout in seconds.

    :return: The result of the function
    if it succeeds within the maximum number of attempts, otherwise None.
    """
    attempts = max(1, int(max_attempts))
    for attempt in range(1, attempts + 1):
        try:
            coro = func(*args)
            if timeout is not None and timeout > 0:
                return await asyncio.wait_for(coro, timeout=timeout)
            return await coro
        except pyrogram.errors.exceptions.flood_420.FloodWait as wait_err:
            logger.warning("bad call retry: FlowWait {}", wait_err.value)
            if attempt < attempts:
                await asyncio.sleep(wait_err.value)
        except Exception as e:
            logger.exception("Error: {}", e)
            if attempt < attempts:
                await asyncio.sleep(wait_second)

    logger.error("Failed after {} attempts", attempts)
    return None


async def get_media_group_with_retry(
    client: pyrogram.Client,
    chat_id: Union[int, str],
    message_id: int,
    max_attempts: int = 3,
    wait_second: int = 15,
):
    """
    get_media_group_with_retry
    """
    for attempt in range(1, max_attempts + 1):
        try:
            return await client.get_media_group(chat_id, message_id)
        except Exception as e:
            if attempt == max_attempts:
                logger.error("Failed Get Media Group[{}]", message_id)
                return types.List()

            logger.exception("Get Message[{}]: Error {}", message_id, e)
            await asyncio.sleep(wait_second)
    return types.List()


async def check_user_permission(
    client: pyrogram.Client, user_id: Union[int, str], chat_id: Union[int, str]
) -> bool:
    """
    Check if the user has permission to send videos in the group.

    Args:
        client (pyrogram.Client): A client instance created using Pyrogram.
        user_id (Union[int, str]): User Id
        chat_id (Union[int, str]): Chat Id

     Returns:
        if can_send_media_messages return True
    """
    try:
        member = await client.get_chat_member(chat_id, user_id)
        return member and (
            not member.permissions or member.permissions.can_send_media_messages
        )
    except Exception as e:
        logger.warning(f"Failed to check user permission: {e}")

    return False


def set_meta_data(
    meta_data: MetaData, message: pyrogram.types.Message, caption: str = None
):
    """Get all meta data"""
    # message
    meta_data.message_date = getattr(message, "date", None)
    if caption:
        meta_data.message_caption = caption
    else:
        meta_data.message_caption = getattr(message, "caption", None) or ""
    meta_data.message_id = getattr(message, "id", None)

    from_user = getattr(message, "from_user")
    meta_data.sender_id = from_user.id if from_user else 0
    meta_data.sender_name = (from_user.username if from_user else "") or ""
    meta_data.reply_to_message_id = getattr(
        message, "reply_to_message_id", 1
    )  # 1 for General

    meta_data.message_thread_id = getattr(message, "message_thread_id", 1)
    # media
    for kind in meta_data.AVAILABLE_MEDIA:
        media_obj = getattr(message, kind, None)
        if media_obj is not None:
            meta_data.media_type = kind
            break
    else:
        return
    meta_data.media_file_name = getattr(media_obj, "file_name", None) or ""
    meta_data.media_file_size = getattr(media_obj, "file_size", None)
    meta_data.media_width = getattr(media_obj, "width", None)
    meta_data.media_height = getattr(media_obj, "height", None)
    meta_data.media_duration = getattr(media_obj, "duration", None)
    meta_data.file_extension = get_extension(
        media_obj.file_id, getattr(media_obj, "mime_type", ""), False
    )


async def parse_link(client: pyrogram.Client, link_str: str):
    """Parse link"""
    link = extract_info_from_link(link_str)
    if link.comment_id:
        chat = await client.get_chat(link.group_id)
        if chat:
            return chat.linked_chat.id, link.comment_id, link.topic_id

    return link.group_id, link.post_id, link.topic_id


async def update_cloud_upload_stat(
    transferred: str,
    total: str,
    percentage: str,
    speed: str,
    eta: str,
    node: TaskNode,
    message_id: int,
    file_name: str,
):
    """
    Update the cloud upload statistics with the given information.

    Args:
        transferred (str): The amount of data transferred.
        total (str): The total size of the file.
        percentage (str): The percentage of the file uploaded.
        speed (str): The upload speed.
        eta (str): The estimated time of arrival for the upload to complete.
        node (TaskNode): The task node associated with the upload.
        message_id (int): The ID of the message.
        file_name (str): The name of the file being uploaded.

    Returns:
        None
    """
    is_new = message_id not in node.cloud_drive_upload_stat_dict
    node.cloud_drive_upload_stat_dict[message_id] = CloudDriveUploadStat(
        file_name=file_name,
        transferred=transferred,
        total=total,
        percentage=percentage,
        speed=speed,
        eta=eta,
    )
    node.last_reply_time = time.time()
    if getattr(node, "bot", None):
        await task_notifier.on_progress(node, force=is_new)


async def update_upload_stat(
    upload_size: int,
    total_size: int,
    message_id: int,
    file_name: str,
    start_time: float,
    node: TaskNode,
    client: pyrogram.Client,
):
    """update_upload_status"""
    cur_time = time.time()

    if node.is_stop_transmission:
        client.stop_transmission()

    # TODO(tyh): web control upload stop

    is_new = message_id not in node.upload_stat_dict
    if not is_new:
        upload_stat = node.upload_stat_dict[message_id]
        elapsed = cur_time - upload_stat.last_stat_time
        is_final = total_size > 0 and upload_size >= total_size

        if elapsed >= 1.0 or is_final:
            if elapsed > 0:
                upload_stat.upload_speed = max(
                    int((upload_size - upload_stat.upload_size) / elapsed),
                    0,
                )
            elif is_final and cur_time > start_time:
                upload_stat.upload_speed = max(
                    int(upload_size / (cur_time - start_time)),
                    0,
                )
            upload_stat.last_stat_time = cur_time
            upload_stat.upload_size = upload_size

        node.upload_stat_dict[message_id] = upload_stat
    else:
        duration = cur_time - start_time
        upload_stat = UploadProgressStat(
            file_name=file_name,
            total_size=total_size,
            upload_size=upload_size,
            start_time=start_time,
            last_stat_time=cur_time,
            upload_speed=upload_size / (duration if duration > 0 else 1),
        )
        node.upload_stat_dict[message_id] = upload_stat
    node.last_reply_time = cur_time
    if getattr(node, "bot", None):
        up_pct = (
            max(0, min(100, int(upload_size * 100 / total_size)))
            if total_size > 0
            else 0
        )
        await task_notifier.on_progress(
            node, force=is_new, progress_pct=None if is_new else up_pct
        )


# pylint: enable=W0201
# HookSession / HookClient are centralized in module.patches.pyrogram_patches (M2)
# and re-exported at module top level for backwards compatibility.


# pylint: disable=R0914,R0913
async def forward_messages(
    client: pyrogram.Client,
    chat_id: Union[int, str, None],
    from_chat_id: Union[int, str],
    message_ids: Union[int, Iterable[int]],
    disable_notification: bool = None,
    schedule_date: datetime = None,
    protect_content: bool = None,
    drop_author: bool = None,
    topic_id: int = None,
    caption: str = None,
    caption_entities: List[pyrogram.types.MessageEntity] = None,
) -> Union["types.Message", List["types.Message"]]:
    """Forward messages of any kind."""

    is_iterable = not isinstance(message_ids, int)
    message_ids = list(message_ids) if is_iterable else [message_ids]  # type: ignore

    r = await client.invoke(
        pyrogram.raw.functions.messages.ForwardMessages(
            to_peer=await client.resolve_peer(chat_id),
            from_peer=await client.resolve_peer(from_chat_id),
            id=message_ids,
            silent=disable_notification or None,
            random_id=[client.rnd_id() for _ in message_ids],
            schedule_date=pyrogram.utils.datetime_to_timestamp(schedule_date),
            noforwards=protect_content,
            drop_author=drop_author,
            top_msg_id=topic_id,
        )
    )

    forwarded_messages = []

    users = {i.id: i for i in r.users}
    chats = {i.id: i for i in r.chats}

    for i in r.updates:
        if isinstance(
            i,
            (
                pyrogram.raw.types.UpdateNewMessage,
                pyrogram.raw.types.UpdateNewChannelMessage,
                pyrogram.raw.types.UpdateNewScheduledMessage,
            ),
        ):
            forwarded_messages.append(
                # pylint: disable=W0212
                await types.Message._parse(client, i.message, users, chats)
            )

    if caption and not is_iterable and forwarded_messages:
        is_bot_client = bool(getattr(client, "is_bot", False))
        if is_bot_client:
            from module.notify import _extract_flood_wait_seconds, global_edit_gate

            if global_edit_gate.should_skip_edit(chat_id, consume=True):
                return forwarded_messages[0]
            try:
                await client.edit_message_caption(
                    chat_id,
                    forwarded_messages[0].id,
                    caption=caption,
                    caption_entities=caption_entities,
                )
            except Exception as exc:
                fw_sec = _extract_flood_wait_seconds(exc)
                if fw_sec is not None:
                    global_edit_gate.note_flood_wait(
                        fw_sec,
                        f"edit_caption FloodWait {fw_sec}s",
                        chat_id=chat_id,
                    )
                raise
        else:
            await client.edit_message_caption(
                chat_id,
                forwarded_messages[0].id,
                caption=caption,
                caption_entities=caption_entities,
            )

    return types.List(forwarded_messages) if is_iterable else forwarded_messages[0]

