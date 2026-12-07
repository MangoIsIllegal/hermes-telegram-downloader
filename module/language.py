"""Multi language support (默认中文 ZH，兼容 EN/RU/UA 配置读取)。"""

# disable pylint: disable = C0301
from enum import Enum


class Language(Enum):
    """Language for ui & logs"""

    EN = 1  # english
    ZH = 2  # chinese (default)
    RU = 3  # russian (legacy config compat)
    UA = 4  # ukrainian (legacy config compat)


_language = Language.ZH


def set_language(language: Language):
    """设置当前语言。"""
    # pylint: disable = W0603
    global _language
    if isinstance(language, Language):
        _language = language


def get_language() -> Language:
    """获取当前语言。"""
    return _language


# 仅保留核心日志与底层流程仍使用的翻译键；Bot 用户通知文案已统一收口至 module/notify.py
translations = {
    "file reference expired, refetching": ["文件引用过期,重新获取中"],
    "file reference expired for 3 retries, download skipped.": [
        "文件引用过期重试超过3次,跳过下载"
    ],
    "FloodWait total timeout exceeded, download skipped.": [
        "频率限制累计等待超时,跳过下载"
    ],
    "could not be downloaded due to following exception": ["无法下载,因为以下异常"],
    "Downloading files failed during last run": ["下载最后一次运行失败的文件"],
    "Successfully started (Press Ctrl+C to stop)": ["成功启动(按Ctrl+C停止)"],
    "KeyboardInterrupt": ["键盘中断"],
    "update config": ["更新配置"],
    "Updated last read message_id to config file": ["更新最后阅读消息ID到配置文件"],
    "total download": ["总下载"],
    "total upload file": ["总上传文件"],
    "Stopped!": ["已停止!"],
    "already download,download skipped": ["已下载,已跳过下载"],
    "File exists but size mismatch": ["文件已存在但大小不符"],
    "re-downloading": ["重新下载中"],
    "Media downloaded with wrong size": ["媒体下载错误的大小"],
    "actual": ["实际"],
    "file name": ["文件名"],
    "Successfully downloaded": ["成功下载"],
}


def _t(text: str) -> str:
    """获取日志/遗留兼容翻译文本。"""
    if _language is Language.EN:
        return text

    entry = translations.get(text)
    if not entry:
        return text

    idx = _language.value - 2
    if 0 <= idx < len(entry):
        return entry[idx]
    return entry[0]
