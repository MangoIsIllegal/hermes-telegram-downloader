# tgdown Bot 通知系统重构设计

> **审计基准**：基于当前工作区代码逐行核对，范围覆盖 [module/bot.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py)、[module/pyrogram_extension.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py)、[module/download_stat.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/download_stat.py)、[module/language.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/language.py)、[module/app.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/app.py)、[media_downloader.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/media_downloader.py)、[utils/format.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/utils/format.py)、[module/web.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/web.py)、[module/task_store.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/task_store.py)、[module/storage/base.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/storage/base.py)。本轮仅做审计与方案设计，不改动任何代码。

---

## A. 现状全景（Current State）

### A.1 全量用户可见事件清单

按功能域穷举当前代码库中所有向用户发送/编辑 Telegram 消息的路径（通过全仓检索 `send_message` / `edit_message_text` / `report_bot_status` / `send_help_str` 交叉核对）：

#### 1) 启动、帮助与基础命令

| 事件 | 触发条件 | 发送位置（文件:行号） | 消息类型 | 当前模板原文（关键内容） | 可重复 | 重复/异常说明 |
|---|---|---|---|---|---|---|
| 启动自动推送帮助 | Bot 启动完成时主动发给 `admin.id` | [module/bot.py:577-580](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L577-L580) → [module/bot.py:777-840](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L777-L840) | 一次性 + 外链按钮 | `` `\n🤖 电报媒体下载器\n🌐 版本: ...` `` + 命令列表 + 快捷操作 + `Github`/`Join us` 外链按钮 | 每次重启均发 | 每次容器重启都刷屏推菜单；外链指向原上游仓库与群组 |
| `/start`、`/help` | 用户发送命令 | [module/bot.py:637-656](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L637-L656) → [module/bot.py:843-855](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L843-L855) | 一次性 + 外链按钮 | 同上 | 是 | 与 `set_bot_commands` 菜单不一致（缺少 5 个广告命令） |
| `/set_language` 成功/格式错误 | 参数数量≠2、非法语言或成功切换 | [module/bot.py:870-889](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L870-L889) | 一次性 | `无效的命令格式。请使用 /set_language en/ru/zh/ua` / `语言设置为 ZH` | 是 | 切换后仅更新内存，**未调用 `update_config()` 持久化**（重启失效） |
| `/get_info` 成功/格式错误 | 参数≠2 或解析链接返回元数据 | [module/bot.py:892-939](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L892-L939) | 一次性 | `` `\nGroup/Channel\n├─ id: ...\n├─ first name: None...` `` + 19 个 `meta_data` 字段（含 5 组重复别名） | 是 | 缺翻译键；`send_name` 拼写错导致树未闭合；链接无效时回落发送“格式错误”文案 |
| 广告过滤命令（`/add_ad` `/remove_ad` `/add_replace_ad` `/remove_replace_ad` `/set_ad`） | 用户操作广告过滤规则 | [module/bot.py:942-1045](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L942-L1045)、[module/bot.py:1134-1219](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1134-L1219) | 一次性 | 全英文硬编码：`Add filter: ...`、`Filter already exists: ...`、`Set advertisement : ...` 等 | 是 | `remove_replace_ad` 异常分支错印 `Add filter`（[module/bot.py:1216](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1216)）；多处拼写错 `mesage_link` |

#### 2) 单文件下载（直发链接 / 转发媒体 / WebUI 重试 / 队列恢复）

| 事件 | 触发条件 | 发送位置（文件:行号） | 消息类型 | 当前模板原文（关键内容） | 可重复 | 重复/异常说明 |
|---|---|---|---|---|---|---|
| 直接发链接：格式错误/无效链接 | 含空格多段、或解析不到 chat | [module/bot.py:1440-1450](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1440-L1450)、[module/bot.py:1474-1476](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1474-L1476) | 一次性 | `1. 直接下载单条消息\n<i>https://t.me/12000000/1</i>\n\n` | 是 | 不说哪里错了，直接抛带编号 `1.` 的示例；仅群链接无 `message_id` 时静默 `return` 无回复（[module/bot.py:1460-1472](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1460-L1472)） |
| 直接发链接：消息获取失败 | `get_messages` 返回空 | [module/bot.py:1467-1471](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1467-L1471) | 一次性（reply） | `从 {entity.title} 下载 {message_id} 错误!` | 是 | 私聊时 `entity.title` 为 `None` |
| 转发媒体：无媒体回落 | `filters.media` 命中但 `getattr(message, media.value)` 为假 | [module/bot.py:1418-1422](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1418-L1422) | 一次性 | `1. 直接下载，直接转发消息给你的机器人\n\n` | 几乎不可达 | **高危误拦截**：`download_forward_media` 注册在 `download_from_link` 之前（[module/bot.py:616-628](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L616-L628)），若用户发带网页预览的 `https://t.me/...` 链接，`filters.media` 会匹配 `web_page` 并误走 `direct_download` |
| 单文件任务创建（初始占位） | `direct_download` 创建 `TaskNode` | [module/bot.py:1239-1242](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1239-L1242) | 持续编辑（起点） | `Direct download...` | 每任务 1 条 | 纯英文；`reply_message_id` 未持久化 |
| 单文件创建失败（存储异常） | `save_task` 抛异常 | [module/bot.py:1297-1301](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1297-L1301) | 编辑起点消息 | `❌ 创建下载任务失败（存储异常）：{save_err}` | 否 | 暴露原始异常文本 |
| 单文件重复任务拦截 | `save_task` 返回 `False` | [module/bot.py:1313-1317](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1313-L1317) | 编辑起点消息 | `⚠️ 该消息已在下载或待下载队列中，已跳过重复创建` | 否 | 较合理，编辑原占位消息 |
| 待下载任务开始（重启恢复/无原卡） | `_consume_one_pending` 消费到无 `reply_message_id` 的任务 | [module/bot.py:2238-2252](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2238-L2252) | 持续编辑（新起点） | `📥 待下载任务开始下载\n消息: {msg_id}\n任务: {display_id}\n群组: {chat_name}` | 重启后可能重发 | **与原 `Direct download...` 重复**：因原 `reply_message_id` 未落库，重启后必发第二条消息 |
| WebUI 触发重试 | `module/web.py` `_async_retry_download` | [module/web.py:1316-1326](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/web.py#L1316-L1326) | 持续编辑（起点） | `🔄 重试任务已加入下载队列\n消息: ...\n任务: ...\n群组: ...` | 每次重试 1 条 | 在 `node.is_running=True` 之后发消息，与 `_pending_consumer_loop` 存在竞态，可能再发一条“待下载任务开始下载” |

#### 3) 批量下载（`/download`）

| 事件 | 触发条件 | 发送位置（文件:行号） | 消息类型 | 当前模板原文（关键内容） | 可重复 | 重复/异常说明 |
|---|---|---|---|---|---|---|
| `/download` 参数不足/非数字 | `len(args) < 4` 或 `int()` 失败 | [module/bot.py:1485-1510](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1485-L1510) | 一次性 | `参数错误,请根据参考格式输入:\n\n1. 下载公共群组...\n<i>/download https://t.me/fkdhlg 1 0</i>...` | 是 | 带有无意义第三方示例群名 `fkdhlg` |
| `/download` ID 范围倒挂 | `end_offset_id < start_offset_id` | [module/bot.py:1515-1520](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1515-L1520) | 一次性（reply） | `end_offset_id(5) < start_offset_id(10), end_offset_id must be greater than start_offset_id` | 是 | `must be greater than` 缺失翻译键，全英文 |
| `/download` 过滤器语法错误 | `_bot.filter.check_filter` 失败 | [module/bot.py:1531-1533](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1531-L1533) | 一次性（reply） | 原始 PLY 异常如 `Syntax error at '...'` / `Undefined name ...` | 是 | 纯英文底层解析报错 |
| `/download` 开始 | 解析到目标群后 | [module/bot.py:1543-1552](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1543-L1552) | 持续编辑（起点） | `from {chat_title} download message id = {start} - {end} !` | 每任务 1 条 | 纯英文；若范围内 0 条媒体，`total_task==0` 导致 `is_finish()` 永假，卡住 1 小时后静默消失 |
| `/download` 持久化失败/重复冲突 | `save_task` 异常或返回 `False` | [module/bot.py:1583-1596](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1583-L1596) | 编辑起点消息 | `❌ 批量下载任务持久化失败：...` / `⚠️ 创建批量下载任务失败（任务冲突或重复），请稍后重试` | 否 | 合理 |
| `/download` 链接/群解析异常 | `try` 块抛异常 | [module/bot.py:1601-1607](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1601-L1607) | 一次性 | `chat输入错误...\n\n错误类型: <class '...'>异常消息: ...` | 是 | 缺换行，直接暴露 Python 异常类 repr |

#### 4) 转发与实时监听（`/forward`、`/forward_to_comments`、`/listen_forward`）

| 事件 | 触发条件 | 发送位置（文件:行号） | 消息类型 | 当前模板原文（关键内容） | 可重复 | 重复/异常说明 |
|---|---|---|---|---|---|---|
| `/forward`、`/forward_to_comments` 格式错误 | `len(args) < 5` 或 ID 非数字 | [module/bot.py:1735-1744](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1735-L1744) | 一次性 | `无效的命令格式.请使用 /forward https://t.me/c/src_chat ...` | 是 | `/forward_to_comments` 也错提示 `/forward` |
| `/listen_forward` 格式错误 | `len(args) < 3` | [module/bot.py:2384-2390](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2384-L2390) | 一次性 | `无效的命令格式. 请使用 /listen_forward ...` | 是 | — |
| 转发参数校验失败（ID倒挂/链接无效/转发给Bot自身/过滤器错） | `get_forward_task_node` 校验 | [module/bot.py:1625-1677](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1625-L1677) | 一次性 | `无效的聊天链接None -100...` / `不能转发给该机器人...` / 过滤器原始错 | 是 | `无效的聊天链接` 后无空格拼接 `None` |
| 转发任务启动（初始+立刻覆盖） | `get_forward_task_node` 创建节点 | [module/bot.py:1679-1683](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1679-L1683) + [module/bot.py:1716-1722](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1716-L1722) | 持续编辑（起点） | 先发 `Forwarding message, please wait...`，若 Bot 不在目标群立刻编辑为 `Note that the robot may not be in the target group, use the user account to forward` | 否 | `/listen_forward` 也复用此文案，完全看不出已开启监听；发完即改纯属多余 |
| 转发持久化失败/冲突 | `save_task` 异常或 `False` | [module/bot.py:1796-1809](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1796-L1809) | 编辑起点消息 | `❌ 转发任务持久化失败：...` / `⚠️ 转发任务创建失败（任务冲突或重复）` | 否 | — |
| 转发中止 / 转发异常 | `forward_message_impl` 非受保护分支 | [module/bot.py:1827-1839](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1827-L1839) | 编辑起点消息 | `Stop Forward` / `失败的转发消息 {e}` | 否 | **立刻被 `finally` 覆盖**（[module/bot.py:1841](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1841)）：刚编辑完错误/停止文案，下一行 `report_bot_status(immediate_reply=True)` 就把错误信息彻底抹掉 |
| 监听转发新消息触发状态刷新 | `_on_new_message` 收到监听频道媒体 | [module/bot.py:444-445](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L444-L445) | 持续编辑（实际失效） | 调用 `report_bot_status(client, node, immediate_reply=True)` | 每次新消息 | **Bug（实际不可达）**：传入了 user `client` 而非 `self.bot`，用户号无法编辑 Bot 消息，异常被静默吞掉 |

#### 5) 进度更新、完成、失败、跳过与上传（核心任务卡）

| 事件 | 触发条件 | 发送位置（文件:行号） | 消息类型 | 当前模板原文（关键内容） | 可重复 | 重复/异常说明 |
|---|---|---|---|---|---|---|
| 任务状态卡（下载/转发/上传/网盘统一模板） | 1. 定时轮询 3s：[module/bot.py:275](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L275)<br>2. 进度回调：[module/download_stat.py:956,961,981](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/download_stat.py#L956-L981)<br>3. 单文件结束：[media_downloader.py:747,752](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/media_downloader.py#L747-L752)<br>4. 轮询完成收尾：[module/bot.py:282](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L282)<br>5. 转发统计：[module/bot.py:1841,1893](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1841) | [module/pyrogram_extension.py:1073-1344](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1073-L1344) | 持续编辑（单条任务卡） | `` `\n🆔 task: {display_id}\n`` + `📥 下载`(树状总数/成功/失败/跳过) + `🔄 转发` + `☁️ Upload` + `📤 上传进度:` + `📥 下载进度:`(树状 Message ID/文件名/大小/速度/进度条) + `📄 Files:`(含大小) + `❌ 失败:`(含原因+纯文本链接) + `` \n` `` | 同一消息反复编辑 | 存在 **bucket 双重拦截导致进度卡死**、**统计错位**、**终态暴露文件大小**、**链接在代码块内不可点击**、**4096 字符超限静默失败**等 10 余个严重缺陷（详见 A.2） |

#### 6) 限速、超时与恢复告警

| 事件 | 触发条件 | 发送位置（文件:行号） | 消息类型 | 当前模板原文（关键内容） | 可重复 | 重复/异常说明 |
|---|---|---|---|---|---|---|
| 下载遇到 FloodWait | `download_media` 捕获 `FloodWait`/`FloodPremiumWait` 且 `total_wait == wait_err.value` | [media_downloader.py:1269-1279](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/media_downloader.py#L1269-L1279) | 一次性新消息 | `⏳ 下载遇到 TG 限速\n任务: ...\n文件: ...\n需等待 {N} 秒后自动重试` | 多 worker 并发刷屏 | 未全局去重；且与下面 3 种限速文案完全不统一 |
| FloodWait 等待结束恢复 | `download_media` FloodWait `sleep` 结束 | [media_downloader.py:1284-1293](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/media_downloader.py#L1284-L1293) | 一次性新消息 | `✅ 限速恢复，继续下载\n任务: ...\n文件: ...` | **每次重试必发** | 无去重且无 `total_wait` 门控，反复限速时连续刷屏；且 sleep 完并未验证真恢复 |
| 连接超时疑似限速 | `download_media` `TimeoutError` 且 `retry == 0` | [media_downloader.py:1317-1328](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/media_downloader.py#L1317-L1328) | 一次性新消息 | `⏸️ TG 连接超时，疑似限速\n任务: ...\n文件: ...\n暂停 {N} 秒后自动重试\n原因: Request timed out (非FloodWait)` | 多 worker 并发刷屏 | 只有暂停提示，无恢复提示；含技术术语 `(非FloodWait)` |
| 待下载消费者遇到 FloodWait | `_consume_one_pending` `get_messages` 捕获 `FloodWait` | [module/bot.py:2089-2099](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2089-L2099) | 一次性新消息 | `⏸️ TG 限速暂停\n需要等待 {N} 秒\n任务: {display_id} 保持待执行\n原因: FloodWait (get_messages)` | 每次冷却后重触发 | 无去重；与 `download_media` 的 FloodWait 通知重复 |
| 静默限速告警 | 单文件速度持续 `< 200KB/s` 达 120s | [module/download_stat.py:926-941](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/download_stat.py#L926-L941) | 一次性新消息 | `🐌 TG 下载疑似被限速\n任务: ...\n文件: ...\n速度持续低于 200.0KB/s 达 120 秒` | 暂停/恢复重置后会重发 | 判据是**单文件速度**而非全局总速；并发下 1 个小/慢文件即可误报 |
| 静默限速解除 | 速度恢复 `>= 200KB/s` 持续 15s | [module/download_stat.py:942-951](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/download_stat.py#L942-L951) | 一次性新消息 | `✅ TG 限速已解除\n任务: ...\n下载速度恢复正常` | 对应上面 | 若下载结束/取消，状态静默清空，不发解除通知 |

#### 7) 停止与控制（`/stop` 及回调）

| 事件 | 触发条件 | 发送位置（文件:行号） | 消息类型 | 当前模板原文（关键内容） | 可重复 | 重复/异常说明 |
|---|---|---|---|---|---|---|
| `/stop` 入口菜单 | 用户发送 `/stop` | [module/bot.py:2418-2441](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2418-L2441) | 一次性 + Inline 按钮 | `Please select:` + `[Stop Download] [Stop Forward]` / `[Stop Listen Forward]` | 是 | 缺翻译键，全英文；即便无运行中任务仍弹出 3 个大类按钮 |
| `/stop` 二级选择任务 | 点击大类按钮 | [module/bot.py:2455-2491](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2455-L2491) | 编辑菜单消息 | `Stop Download...` + `[all]` + `[142] [143] ...`；无任务时显示 `No Task` | 是 | 按钮只显示**内部自增数字 ID**（如 `142`），不是 `1205-3` 也不是文件名，用户根本分不清 |
| `/stop` 执行停止 | 点击 `all` 或某个 ID | [module/bot.py:2492-2499](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2492-L2499) | 编辑菜单消息 | `Stop Download...` | 否 | 1) 停止后只显示 `Stop Download...` 无完成态确认；2) 点 `all` 会误杀所有类型的任务（[module/bot.py:258-260](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L258-L260)）；3) **无法真正停止 `ListenForward`**（未清 `listen_forward_chat` 且未置 `is_running=False`）；4) 被停的下载任务卡最终会误报为 **`⏩ 跳过: 1`** |

#### 8) 缺失通知的“黑洞路径”（静默失败/残留）

以下路径状态已终结，但**完全不更新 Telegram 任务卡**，导致旧消息永久停留在 `Direct download...` 或中间进度：

- `_consume_one_pending` 标记任务 `terminal_failed`（无效记录 / `get_messages` 非网络异常 / 消息已删除 / 队列取消）：[module/bot.py:1990-2017](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1990-L2017)、[module/bot.py:2139-2187](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2139-L2187)、[module/bot.py:2254-2319](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2254-L2319)。
- `worker()` 僵尸 watchdog 超限判死或未知异常调用 `_move_task_to_failed`：[media_downloader.py:1594-1601](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/media_downloader.py#L1594-L1601)、[media_downloader.py:1684](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/media_downloader.py#L1684)。
- `update_reply_message()` 1 小时无进展僵尸清理：[module/bot.py:324-333](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L324-L333)。
- WebUI `/pause_task`、`/resume_task`、`/remove_pending` 操作：[module/web.py:562-582](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/web.py#L562-L582)、[module/web.py:1135-1156](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/web.py#L1135-L1156)。

---

### A.2 机制审计（6 大核心维度）

#### 1. 一任务一消息是否成立？是否存在刷屏？
**不成立，存在多处双发与刷屏**：
- **单任务双消息**：`direct_download` 发 `"Direct download..."` 后未把 `reply_message_id` 写入 `extra_data`/存储（[module/bot.py:1240-1289](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1240-L1289)），容器重启后 `_consume_one_pending` 再发一条 `"📥 待下载任务开始下载..."`（[module/bot.py:2241-2248](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2241-L2248)），原消息永久孤立。WebUI 重试（[module/web.py:1316-1326](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/web.py#L1316-L1326)）在 `node.is_running=True` 后异步发卡，同样存在竞态双发。
- **限速刷屏**：存在 **4 套互不协调的限速通知**（`download_media` FloodWait、`download_media` TimeoutError、`_consume_one_pending` FloodWait、`download_stat` 静默限速），且前 3 套没有全局去重，多 worker 并发遇到限速时会同时轰炸多条消息；`media_downloader.py:1284-1293` 的恢复通知甚至没有任何节流或去重门控。
- **启动刷屏**：每次进程重启给管理员推一整屏帮助菜单（[module/bot.py:578](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L578)）。

#### 2. 编辑频率、节流 bucket 与 FloodWait 处理是否合理？
**存在致命逻辑 Bug，导致正常进度几乎不更新**：
- **Bucket 双重抢写 Bug（最严重）**：
  - [module/download_stat.py:977-981](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/download_stat.py#L977-L981) 先检查 `bucket != prev`，然后**提前改写 `node.last_progress_pct = pct`**，再调用 `report_bot_status(node.bot, node)`。
  - 进入 [module/pyrogram_extension.py:1307-1310](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1307-L1310) 后，`_report_bot_status` 再次比较 `bucket == prev_bucket` —— 由于调用方已把 `node.last_progress_pct` 改成新值，**这里永远相等并直接 `return`**！结果所有由进度回调触发的编辑 100% 被吞，且后续 3 秒轮询也因为 `last_progress_pct` 已被更新而继续跳过。
- **转发/上传进度被 0% bucket 永久锁死**：
  - `_report_bot_status:1294-1310` 只按 `_download_result` 计算 `current_pct`。对非受保护转发或纯上传任务，`total == 0 → current_pct = 0 → bucket = 0`。第一次编辑把 `last_progress_pct` 设为 `0` 后，后续所有非 `immediate_reply` 更新都命中 `bucket == prev_bucket (0 == 0)` 直接丢弃，导致上传进度条和转发计数在执行中**完全不刷新**。
- **`_placeholder_resolved` 误用 `immediate_reply=True`**：
  - [module/download_stat.py:953-956](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/download_stat.py#L953-L956) 在刚解析出真实文件名时以 `immediate_reply=True` 调用，误触发“终态汇总区”渲染（批量任务还没下完就出现 `总数/成功/失败/跳过`）。
- **FloodWait 处理缺陷**：
  - 捕获 `FloodWait` 后虽然设置了 `node.flood_wait_until` 和 `_unified_flood_wait`（[module/pyrogram_extension.py:1327-1337](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1327-L1337)），但如果**终态编辑（`immediate_reply=True`）**恰好撞上 FloodWait，当前逻辑只打一行 warning 就丢弃了，**没有任何重试/延迟补发**，任务随即被 `remove_task_node` 移除，用户永远收不到完成/失败卡！
  - 全局 `_report_lock = asyncio.Lock()`（[module/pyrogram_extension.py:1042](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1042)）在模块导入时实例化，且所有任务共享同一把锁包住最长 30 秒的 HTTP/MTProto 编辑调用，单任务网络抖动会卡住全部任务的通知更新。

#### 3. 完成/失败后是否继续编辑？是否残留“下载中”旧消息？
- **正常完成**：[media_downloader.py:747-752](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/media_downloader.py#L747-L752) 会先调一次 `report_bot_download_status`（非 immediate），紧接着调 `report_bot_status(immediate_reply=True)`；最多 3 秒后 [module/bot.py:279-282](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L279-L282) 又调一次 `immediate_reply=True` 才移除节点。虽有 `new_msg_str != node.last_edit_msg` 去重，但若两次之间内容变化会多编辑一次；移除后不会再编辑。
- **严重残留场景**：
  1. 手动 `/stop` 或 WebUI 删除：下载中止返回 `SkipDownload`，终态卡错显 `⏩ 跳过: 1`；且 `_cleanup_stopped_task` 在最终 `report_bot_status` **之后**运行（[module/bot.py:282-285](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L282-L285)），卡片既不显示“已取消”也不显示失败列表。
  2. Watchdog 判死 / pending 获取失败 / 1h 僵尸回收 / WebUI 移除 pending：直接遗弃，Telegram 永久残留 `Direct download...` 或下载中进度卡。
  3. 批量下载扫描结果 0 条媒体：`download_chat_task` 结束后 `node.total_task == 0`，`is_finish()` 永远为 `False`，原消息 `from xxx download message id = ...` 残留 1 小时后被静默清理。
  4. 转发异常/手动停止：[module/bot.py:1827-1841](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1827-L1841) 刚编辑的报错文案立刻被 `finally` 的 `report_bot_status` 覆盖掉。

#### 4. 单文件、批量、转发、上传是否共用模板？字段是否错位？
**完全硬塞在同一个 `_report_bot_status` 函数里，严重错位**：
- 标题永远写 `📥 下载`（`_t('Downloading')`），哪怕任务已完成、已失败，或是纯 `/forward` 转发任务。
- 转发任务（含单条转发）因 `is_single = (node.limit == 1 and not node.upload_telegram_chat_id)` 为 `False`，被迫在 `🔄 转发` 上方展示 4 行全为 0 的 `📥 下载（总数:0/成功:0/失败:0/跳过:0）`（[module/pyrogram_extension.py:1254-1282](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1254-L1282)）。
- 上传进度（`upload_result_str`）和网盘上传（`upload_msg_detail_str`）用 `truncate_filename(..., 10)` 按 **10 字节**截断（[module/pyrogram_extension.py:1114,1163](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1114)），中文文件名仅剩 2 个字 + 扩展名；而下载进度完全不截断。
- 网盘进度拼接 `({value.percentage})%` 产生双百分号如 `(50%)%`（[module/pyrogram_extension.py:1122](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1122)）。

#### 5. 统计口径是否统一？是否存在总数/成功/失败/跳过对不上？
**存在明显口径冲突与算术错误**：
- **删除与重算矛盾**：`download_task` 在失败和跳过分支会调用 `_ddre(node.chat_id, message_id)` **把条目从 `_download_result` 删除**（[media_downloader.py:719,736](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/media_downloader.py#L719)），所以 `_download_result` 里最终只剩“成功”条目（以及尚未结束的条目）。
- **`display_total` 公式错误**：[module/pyrogram_extension.py:1237](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1237) 写 `display_total = max(actual_total, actual_failed)`。当一个 10 文件批量任务出现「6 成功 + 2 失败 + 2 跳过」时：`actual_total=6, actual_success=6, actual_failed=2, display_skipped=2`，结果输出 **`总数: 6 / 成功: 6 / 失败: 2 / 跳过: 2`**（`6 ≠ 6+2+2`）！
- **ID 匹配口径不一致**：下载进度循环（[module/pyrogram_extension.py:1135](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1135)）同时比对 `task_id` 和 `task_id_display`；但完成列表与重算循环（[module/pyrogram_extension.py:1187,1220](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1187)）只比对 `str(task_id) == str(node.task_id)`，且只查 `download_result[norm_chat_id]`。
- **失败列表查询门控过死**：`snapshot_failed_downloads()` 仅在 `node.failed_download_task > 0` 时查询（[module/pyrogram_extension.py:1192,1225](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1192)）。若失败来自 `_move_task_to_failed` 或 `_cleanup_stopped_task`（未走 `node.stat`），将完全查不到。
- **终态暴露文件大小**：[module/pyrogram_extension.py:1189-1190](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1189-L1190) 在 `completed_files_str` 中硬拼 `({fsize})`，违背用户明确需求。

#### 6. ParseMode、转义、截断、空字段、`None`、中英混杂
- **Markdown 单反引号包裹整条消息**：[module/pyrogram_extension.py:1248,1289,1320](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1248) 把整条任务卡包在 `` `...` `` 里并以 `ParseMode.MARKDOWN` 发送：
  - 导致 `failed_files_str` 里的 `https://t.me/...` **全部变成不可点击的纯文本**；
  - 任意文件名、群名、异常信息只要含反引号 `` ` ``，整条消息格式就会断裂甚至编辑报错；
  - 窄屏手机上全等宽字体搭配 `├─ │ └─` 树状缩进极易折行错位。
- **未设 `parse_mode` 混用 HTML 与 Markdown**：`send_help_str`（[module/bot.py:818-840](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L818-L840)）同时使用 `` ` ``、`**`、`<link>` 且依赖 Pyrogram 默认混合解析，极不稳定。
- **无 4096 字符长度保护**：批量任务的 `completed_files_str` 和 `failed_files_str` 没有任何上限，几十个文件即可超 4096 字符触发 `MESSAGE_TOO_LONG`，被 `except Exception: logger.debug(...)` 静默吞掉，用户彻底丢失终态通知。
- **空字段与 `None` 泄漏**：
  - `/get_info` 输出大量 `None`（频道无 `first_name`/`last_name`/`username`，消息无 `caption`/`width` 等，[module/bot.py:922-934](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L922-L934)）。
  - `download_from_link` 私聊报错输出 `从 None 下载 123 错误!`（[module/bot.py:1469](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1469)）。
  - `get_forward_task_node` 链接错输出 `无效的聊天链接None -100...`（[module/bot.py:1643](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1643)）。
- **严重中英混杂**：[module/language.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/language.py) 缺失 20+ 个已在 `bot.py` / `pyrogram_extension.py` 中调用的 `_t(...)` 键（如 `Please select:`、`Stop Download`、`No Task`、`Files`、`Upload`、`must be greater than`、`Stop Forward` 等），加上大量直接硬编码英文的初始消息（`Direct download...`、`Forwarding message, please wait...`、`from ... download message id = ...`、`Note that the robot may not be in the target group...`），导致中文界面呈现割裂的“中英混合拼接感”。

---

### A.3 “没用的东西”清理清单

#### 直接删除（零信息增量或纯噪声）

| 类别 | 具体内容 | 位置 | 删除理由 |
|---|---|---|---|
| 上游外链按钮 | `Github`（tangyoha 仓库）与 `Join us`（上游 TG 群）按钮 | [module/bot.py:793-805](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L793-L805) | 自用工具，上游外链按钮毫无用处且容易误触 |
| 废弃版本检查注释 | 注释掉的 `latest_release` / `New Version` 逻辑与 `🌐 版本: ...` 栏 | [module/bot.py:806-821](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L806-L821) | 自用容器由自己部署，每次菜单展示版本号无意义 |
| 启动自动推菜单 | 启动时给 admin 自动发 `send_help_str` | [module/bot.py:577-580](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L577-L580) | 重启就刷屏，需要时用户会自己输 `/start` 或 `/help` |
| 树状字符与反引号框 | `├─`、`│`、`└─` 嵌套树与整条消息的 `` `...` `` 包裹 | [module/pyrogram_extension.py:1095-1289](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1095-L1289)、[module/bot.py:920-935](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L920-L935) | 窄屏折行丑陋、浪费 4-8 字符宽度、破坏链接可点击性 |
| 终态文件大小 | 完成列表里的 `({fsize})` | [module/pyrogram_extension.py:1189-1190](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1189-L1190) | **用户明确要求最终通知不显示文件大小** |
| 冗余的 `Message ID` 行 | 进度块里单独占一行的 `🆔 消息ID: 12345` | [module/pyrogram_extension.py:1116,1145,1170](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1116) | 普通下载关注文件名/进度/速度，消息 ID 仅在无文件名或失败链接中需要 |
| 转发中间提示 | `Note that the robot may not be in the target group, use the user account to forward` | [module/bot.py:1716-1722](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1716-L1722) | 内部实现细节，一闪而过毫无用户价值 |
| 内部数字 `task_id` | `/stop` 按钮上的内部自增 ID（如 `142`） | [module/bot.py:2465](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L2465) | 用户只认识 `task_id_display`（如 `1205-3`）和群名/文件名 |
| `/get_info` 重复别名字段 | `meta_data.data()` 中的 5 组同义重复键及全部 `None` 行 | [module/bot.py:929-934](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L929-L934)、[utils/meta_data.py:80-102](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/utils/meta_data.py#L80-L102) | `id`/`message_id`、`caption`/`message_caption` 等重复打印，且 `None` 刷屏 |
| 冗余示例/编号前缀 | `1. 直接下载...`、`fkdhlg` 示例群名、`(非FloodWait)` 技术注释 | [module/bot.py:1420,1441,1488](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1420)、[media_downloader.py:1324](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/media_downloader.py#L1324) | 遗留粗糙文案 |
| 未用/错位翻译项 | `language.py` 中俄语/乌克兰语（自用无需维护 4 套全量文案）、未使用的 `"Language set to English"` | [module/language.py:26-275](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/language.py#L26-L275) | 维护负担大且中文缺失严重（注：下文设计保留 `ZH`/`EN` 轻量化接口） |
| 过度冗长的命令菜单项 | `set_bot_commands` 中的 5 个低频广告命令 | [module/bot.py:536-540](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L536-L540) | 命令保留可用，但不必占满 Bot 菜单栏；或合并折叠到 `/help` 末行提示 |

#### 必须保留但应折叠/降噪

| 内容 | 保留原因 | 折叠/降噪方式 |
|---|---|---|
| 任务编号 `task_id_display`（如 `1205-3`） | 与 WebUI 一一对应，排查/检索必需 | 放到标题同行右侧或次行 `#1205-3`，不用单独占一整行 `🆔 task: ...` |
| 来源群组/频道名 | 辨别任务来源，尤其批量/转发/重试 | 仅在有真实群名（非空且不等于 user_id）时单行紧凑展示 |
| 错误原因（`error_message`） | 用户需要知道“为什么失败”（删除/引用过期/限速超时/权限） | 映射为简短中文摘要（≤60 字），不打印 Python 类名 `<class '...'>` 或完整堆栈 |
| 失败消息源链接（`source_link`） | 方便点回原消息核对或重新转发 | HTML `<a href="...">原消息</a>` 嵌入文件名同行或次行，可一键点击 |
| 批量完成文件清单 | 单文件直接显示文件名；批量 100 个文件不能全铺 | 单文件直接展示文件名；批量成功仅展示汇总数字，失败最多展示前 5 条 + “还有 N 条，请在 WebUI 查看” |
| 高级/低频命令（广告过滤、`/get_info`、`/set_language`） | 功能仍在代码中被支持 | 不放在 `/start` 主菜单里，仅在 `/help` 底部一行带过 |

---

## B. 目标设计（Target Design）

### B.1 信息架构与任务卡生命周期

#### 核心原则：一任务一卡（Single Live Task Card）
每个用户发起的任务（单文件下载、批量下载、转发、监听转发、WebUI 重试）只维护 **1 条 Telegram 消息**（`reply_message_id` 写入持久化 `extra_data`，重启后继续编辑同一条卡）。

```mermaid
stateDiagram-v2
    [*] --> Queued: 创建任务(发卡/绑定 reply_message_id)
    Queued --> Scanning: 批量/转发开始拉取历史
    Queued --> Running: Worker 领走/开始下载或转发
    Scanning --> Running: 发现媒体入队
    Scanning --> Empty: 范围内无匹配媒体
    Running --> Paused: 用户暂停(卡按钮或 WebUI)
    Paused --> Running: 用户恢复
    Running --> Uploading: 受保护频道下载完→上传TG / 网盘上传
    Running --> Completed: 全部成功或部分成功(批量)
    Uploading --> Completed: 上传完成
    Running --> Skipped: 单文件已存在/过滤跳过
    Running --> Failed: 终态失败(含 watchdog / get_messages 失败)
    Queued --> Cancelled: 队列中取消/WebUI 删除
    Running --> Cancelled: 手动停止 / WebUI 删除
    Paused --> Cancelled: 暂停中取消
```

#### 各阶段字段显示/隐藏矩阵

| 字段 | 排队 (`Queued`) | 扫描 (`Scanning`) | 进行中 (`Running`/`Uploading`) | 已暂停 (`Paused`) | 完成 (`Completed`) | 跳过 (`Skipped`) | 失败 (`Failed`) | 已取消 (`Cancelled`) |
|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| 状态图标 + 标题 + `#任务号` | 显示 | 显示 | 显示 | 显示 | 显示 | 显示 | 显示 | 显示 |
| 来源（群组/频道名） | 有则显示 | 显示 | 有则显示 | 有则显示 | 有则显示 | 有则显示 | 有则显示 | 有则显示 |
| 目标群组（仅转发/监听） | 显示 | 显示 | 显示 | 显示 | 显示 | — | 显示 | 显示 |
| 文件名（单文件） | 有则显示 | — | 显示（截断） | 显示 | 显示（无大小） | 显示（无大小） | 有则显示 | 有则显示 |
| 进度条 + 百分比 | 隐藏 | 隐藏（显已扫描数） | 显示 | 显示（冻结%） | 隐藏 | 隐藏 | 隐藏 | 隐藏 |
| 实时速率（`MB/s`） | 隐藏 | 隐藏 | 显示（仅活跃时） | 隐藏（显“已暂停”） | 隐藏 | 隐藏 | 隐藏 | 隐藏 |
| **文件大小** | 隐藏 | 隐藏 | **可选/极简**（见下注） | 隐藏 | **严禁显示** | **严禁显示** | **严禁显示** | **严禁显示** |
| 汇总计数（总数/成功/失败/跳过） | 隐藏 | 隐藏 | 批量/转发显示已完成比 | 批量显示 | 批量/转发显示（0 项折叠） | 单文件不显示四行 | 批量显示 | 显示已完成数（若>0） |
| 失败原因 + 可点击链接 | 隐藏 | 隐藏 | 隐藏 | 隐藏 | 仅部分失败时显示摘要 | 隐藏 | 显示 | 隐藏 |
| 耗时（可选，≥60s 时） | 隐藏 | 隐藏 | 隐藏 | 隐藏 | 可选显示（如 `用时 2分15秒`） | 隐藏 | 隐藏 | 隐藏 |
| Inline 按钮 | `[取消]` | `[停止]` | `[暂停] [取消]`（批量/转发仅 `[停止]`） | `[继续] [取消]` | **清空按钮** | **清空按钮** | `[重试]`（单文件） | **清空按钮** |

> **文件大小规则说明**：用户明确要求**最终通知不显示文件大小**。为了视觉统一简洁，建议**全周期（含终态）均不在通知中堆砌文件大小**；仅在进行中显示 `进度条 + 百分比 + 速度`（例如 `▓▓▓▓▓░░░░░ 52% · 3.4 MB/s`），彻底告别 `📏 : 1.24GB` 的视觉噪点。

---

### B.2 统一视觉规范

#### 1. Parse Mode 选型：统一采用 `ParseMode.HTML`
为什么从 `Markdown` 彻底迁到 `HTML`：
1. **转义确定且极简**：只需 `html.escape(text, quote=False)`（仅转义 `&` `<` `>`），文件名里的 `_`、`*`、`` ` ``、`[`、`(` 全部天然安全，绝不会破坏格式或报错。
2. **链接真正可点击**：支持 `<a href="...">原消息</a>`，摆脱把链接塞进反引号导致无法点击的顽疾。
3. **局部排版清晰**：`<b>标题</b>`、`<code>#1205-3</code>`、`<i>提示</i>` 层次分明，不再整条消息套在等宽代码块里。
4. **兼容 Pyrogram 现有能力**：项目中 `download_from_link` / `download_from_bot` 本来就已经在用 `ParseMode.HTML`（[module/bot.py:1448,1498](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L1448)）。

#### 2. 视觉元素与窄屏规范（适配 32~36 个中文宽度的手机屏幕）
- **标题行规范（第 1 行固定结构）**：
  `{状态图标} <b>{动作/状态}</b>  <code>#{display_id}</code>`
  - 每条卡片最多 **1 个**状态 emoji 在行首，正文不再给每行配图标（杜绝 `🆔 📁 📏 ⏬ 📊` 彩虹墙）。
- **状态图标词典（全局唯一语义）**：
  - `⏳` 排队中 / 扫描中
  - `⬇️` 下载中
  - `⬆️` 上传中（TG / 网盘）
  - `➡️` 转发中
  - `📡` 监听转发中
  - `⏸` 已暂停 / 限速等待
  - `✅` 已完成 / 限速恢复
  - `⏭` 已跳过（文件已存在 / 过滤跳过）
  - `⚠️` 部分失败 / 警告 / 重复任务
  - `❌` 失败 / 参数错误
  - `⏹` 已取消 / 已停止
- **进度条规范**：
  - 固定 **10 格**（手机窄屏一行绝不折行），统一使用 `▓`（已完）和 `░`（未完），去掉冗余方括号 `[...]`：
    `▓▓▓▓▓░░░░░ 52% · 3.4 MB/s`
  - `utils/format.py:create_progress_bar` 同步支持 `filled="▓", empty="░"` 并把 `progress` 钳制在 `[0, 100]` 防止越界。
- **字段标签与分隔符**：
  - 不用 `├─`、`│`、`└─`，也不用 `━━━━━━` 长分隔线。
  - 字段采用「短标签 + 空格」或中点 `·` 合并短信息：
    - `来源：`、`目标：`、`文件：`、`进度：`、`结果：`、`原因：`
    - 多项统计同行用中点分隔，且**为 0 的次要项不展示**（例：`成功 8 · 失败 2`，而不是占 4 行写 `跳过: 0`）。
  - 段落之间最多 1 个空行；总行数控制在：单文件 2~4 行，批量/转发 3~6 行（含失败摘要最多 12 行）。
- **语言与多语言策略**：
  - 默认 `Language.ZH`（若 `config.yaml` 未配置 `language` 或为 `ZH`）。
  - 不在模板层按语言维护 4 份代码；改为在 `module/notify.py` 内部提供轻量词表 `_S(key, lang)`，仅保留 **`ZH`（主）+ `EN`（备）**，确保 100% 覆盖所有用户可见字符串，彻底消除中英混杂。

---

### B.3 全事件中文 HTML 模板规范

以下模板均为**可直接写入代码的最终中文文案**（所有动态变量进入模板前均经过 `esc()` 即 `html.escape(..., quote=False)` 处理；文件名经过 `short_name()` 截断）。

#### 1) 单文件下载

**① 排队中（创建任务卡 / WebUI 重试入队）**
```html
⏳ <b>排队中</b>  <code>#{display_id}</code>
来源：{chat_title}
```
> 若尚无群名（私聊直接发给 Bot），省略 `来源` 行；若 WebUI 重试，标题可写 `⏳ <b>重试排队中</b>  <code>#{display_id}</code>`。

**② 下载中（进度更新）**
```html
⬇️ <b>下载中</b>  <code>#{display_id}</code>
{short_file_name}
{bar} {pct}% · {speed}/s
```
> 刚开始尚未测出速度（`speed <= 0`）时，第 3 行仅显示 `{bar} {pct}%`；若处于解析元数据占位阶段，第 2 行显示 `<i>正在获取文件信息…</i>`。

**③ 已暂停**
```html
⏸ <b>已暂停</b>  <code>#{display_id}</code>
{short_file_name}
{bar} {pct}%
```

**④ 下载成功（终态 — 不显示文件大小）**
```html
✅ <b>下载完成</b>  <code>#{display_id}</code>
{short_file_name}
来源：{chat_title}
```
> 严格不显示文件大小；若来自私聊无群名，省略 `来源` 行；若启用了网盘自动上传且成功，追加 `已上传至网盘`。

**⑤ 下载失败（终态 — 带原因 + 可点击链接，不显示文件大小）**
```html
❌ <b>下载失败</b>  <code>#{display_id}</code>
{short_file_name_or_msg_ref}
原因：{short_error}
<a href="{source_link}">查看原消息</a>
```
> 若 `file_name` 为空（如获取消息失败），第 2 行显示 `消息 #{msg_id}（{chat_title}）`；若无 `source_link`，省略链接行。

**⑥ 已跳过 / 文件已存在（终态 — 不显示文件大小）**
```html
⏭ <b>已跳过（文件已存在）</b>  <code>#{display_id}</code>
{short_file_name}
```
> 区分具体跳过原因：`文件已存在` / `格式不在下载范围` / `消息无媒体` / `未匹配过滤规则`（需要在 `download_media` 返回 `skip_reason`，详见 B.8）。

---

#### 2) 批量下载（`/download`）

**① 扫描中 / 开始**
```html
⏳ <b>批量下载 · 扫描中</b>  <code>#{display_id}</code>
来源：{chat_title}（#{start_id} → {end_label}）
```
> `end_label`：当 `end_offset_id == 0` 时显示 `最新`，否则显示 `#{end_offset_id}`。

**② 批量下载中（汇总进度，不逐文件刷屏）**
```html
⬇️ <b>批量下载中</b>  <code>#{display_id}</code>
来源：{chat_title}
进度：{done}/{total}  ({pct}%)
{bar} {speed}/s
当前：{current_short_file_name}
```
> 多个 worker 并行处理同一批量任务时，第 5 行显示 `进行中：{active_cnt} 个文件`（单文件进行中则显示文件名），避免多条进度树刷爆屏幕。

**③ 批量完成（全部成功 / 含跳过 — 不显示文件大小）**
```html
✅ <b>批量下载完成</b>  <code>#{display_id}</code>
来源：{chat_title}
结果：共 {total} · 成功 {success}{skipped_part}
```
> `{skipped_part}`：仅当 `skipped > 0` 时拼接 ` · 跳过 {skipped}`；若扫描结果 `total == 0`，显示：
> ```html
> ⏭ <b>批量下载结束</b>  <code>#{display_id}</code>
> 来源：{chat_title}
> 范围内无符合条件的媒体
> ```

**④ 批量完成（部分失败或全部失败 — 带失败摘要）**
```html
⚠️ <b>批量下载完成（有失败）</b>  <code>#{display_id}</code>
来源：{chat_title}
结果：共 {total} · 成功 {success} · 失败 {failed}{skipped_part}

<b>失败明细</b>
1. {fname_1} — {err_1} (<a href="{link_1}">原消息</a>)
2. {fname_2} — {err_2} (<a href="{link_2}">原消息</a>)
… 还有 {remain} 条，请在 WebUI 查看
```
> 当 `success == 0` 且 `failed > 0` 时，标题改为 `❌ <b>批量下载失败</b>  <code>#{display_id}</code>`。

---

#### 3) 转发与实时监听（`/forward`、`/forward_to_comments`、`/listen_forward`）

**① 转发开始 / 扫描中**
```html
⏳ <b>转发准备中</b>  <code>#{display_id}</code>
{src_title} → {dst_title}
范围：#{start_id} → {end_label}
```
> 若为 `/forward_to_comments`，标题写 `转发至评论区`。

**② 转发中（普通转发 / 受保护频道转发通用）**
```html
➡️ <b>转发中</b>  <code>#{display_id}</code>
{src_title} → {dst_title}
已处理：{done}{total_part}（成功 {success}{failed_part}{skipped_part}）
```
> 若处于受保护频道“先下后传”且有活跃传输，追加第 4 行 `{bar} {pct}% · {speed}/s`（下载或上传阶段自动标明 `下载中` / `上传中`）。

**③ 转发完成**
```html
✅ <b>转发完成</b>  <code>#{display_id}</code>
{src_title} → {dst_title}
结果：共 {total} · 成功 {success}{failed_part}{skipped_part}
```
> 若有失败（`failed > 0`），图标改为 `⚠️`，并复用失败明细折叠规则（仅受保护频道有下载失败记录时展示；非受保护转发需记录失败 msg_id 与简要原因）。

**④ 转发失败（整体异常中断）**
```html
❌ <b>转发中断</b>  <code>#{display_id}</code>
{src_title} → {dst_title}
已完成：{success} · 失败：{failed}
原因：{short_error}
```

**⑤ 实时监听转发（`/listen_forward`）**
- 启动时：
```html
📡 <b>已开启监听转发</b>  <code>#{display_id}</code>
{src_title} → {dst_title}
已转发：0
```
- 运行中每转发成功/失败自动更新计数（走统一节流，用 `self.bot` 而非 user `client`）：
```html
📡 <b>监听转发运行中</b>  <code>#{display_id}</code>
{src_title} → {dst_title}
已转发：{success}{failed_part}{skipped_part}
```
- 停止后：
```html
⏹ <b>监听转发已停止</b>  <code>#{display_id}</code>
{src_title} → {dst_title}
累计转发：{success}{failed_part}{skipped_part}
```

---

#### 4) 上传阶段（上传到 Telegram / 网盘 rclone）

上传是任务的子阶段（不是孤立任务），在**同一张任务卡**内切换状态标题，不再单独拼 `📤 上传进度:` + `☁️ Upload` 树状块：

- **上传到 Telegram（受保护频道转发时）**：
```html
⬆️ <b>上传至 Telegram</b>  <code>#{display_id}</code>
{short_file_name}
{bar} {pct}% · {speed}/s
```
- **上传至网盘（`enable_upload_file` 开启时）**：
```html
⬆️ <b>上传至网盘</b>  <code>#{display_id}</code>
{short_file_name}
{bar} {pct}% · {speed}
```
> 修复原 `({value.percentage})%` 双百分号问题和 `truncate_filename(..., 10)` 10 字节截断问题。
- 上传完成 → 自动切回 `✅ <b>转发完成</b>` 或 `✅ <b>下载完成</b>（已上传网盘）`。
- 上传失败 → 切为 `❌ <b>上传失败</b>` 并附简要原因。

---

#### 5) 限速与恢复（全局单通道去重通知）

将原来分散在 4 处的 FloodWait / 连接超时 / 静默限速合并为**同一套全局告警状态机**，一次限速事件只发 **1 条告警**，恢复后再发 **1 条恢复**（可选：直接编辑原限速通知或在静默解除时发 1 条轻量恢复）：

**① 明确限速（Telegram 返回 `FloodWait`）**
```html
⏸ <b>Telegram 限速暂停</b>
需等待 {wait_human}，到期后自动继续
影响：{scope_hint}
```
> `wait_human` 格式化为可读中文（如 `45 秒`、`3 分 20 秒`）；`scope_hint` 为 `任务 #1205-3` 或 `下载队列（受全局冷却保护）`。

**② 疑似限速（静默低速持续 120s 或连续连接超时）**
```html
⚠️ <b>下载疑似被限速</b>
全局速率持续低于 {threshold}/s 已达 {sustain_min} 分钟，已尝试重连
任务保持等待，恢复后将通知你
```

**③ 限速恢复（仅当此前真正发出过限速告警，且恢复持续 ≥15s 或冷却后成功下载）**
```html
✅ <b>限速已恢复</b>
下载速度恢复正常（当前 {current_speed}/s）
```
> FloodWait 睡眠刚结束**不立即发恢复消息**（避免刚睡醒又中 FloodWait 造成假恢复刷屏），而是等实际恢复下载进度或冷却自然结束且无新 FloodWait 时发一次，或直接把原限速卡编辑为 `✅ <b>限速冷却结束，继续处理中</b>`。

---

#### 6) 任务取消 / 停止

- **手动停止（卡片按钮 / `/stop` / WebUI 删除进行中任务）** — 直接编辑原任务卡：
```html
⏹ <b>任务已取消</b>  <code>#{display_id}</code>
{short_file_name_or_chat}
```
> 批量/转发任务若已部分完成，补充一行：`已处理：{done}/{total}（成功 {success}）`。
> **彻底消除**此前“手动取消却显示 `⏩ 跳过: 1`”的误导。

- **全局 `/stop` 面板**：
  - 无任何运行中任务时：
    ```html
    当前没有运行中的任务
    ```
  - 有运行中任务时（直接列出当前活跃任务，去掉多余的一级分类选择）：
    ```html
    ⏹ <b>选择要停止的任务</b>
    当前运行中：{count} 个
    ```

---

#### 7) 参数错误 / 链接无效 / 重复任务 / 过滤器错误

统一简洁两行结构：**说明问题 + 给出正确示例**，不再打印 Python 异常类名：

- **单条链接无效 / 缺消息 ID**：
  ```html
  ❌ <b>链接无效</b>
  请发送完整的消息链接，例如：
  <code>https://t.me/channel/123</code> 或 <code>https://t.me/c/123456/78</code>
  ```
- **消息不存在或无权访问**：
  ```html
  ❌ <b>无法获取该消息</b>
  消息可能已删除，或账号未加入该群组/频道
  ```
- **重复任务**（直接编辑占位卡或不发新卡，用 reply 轻提示）：
  ```html
  ⚠️ <b>已在队列中</b>  <code>#{existing_display_id}</code>
  该消息正在下载或排队，无需重复提交
  ```
- **`/download` 参数错误**：
  ```html
  ❌ <b>参数格式错误</b>
  用法：<code>/download 群链接 起始ID 结束ID [过滤条件]</code>
  示例：<code>/download https://t.me/c/123456/1 1 0</code>
  <i>结束ID 填 0 表示直到最新消息</i>
  ```
- **`/download` / `/forward` ID 范围倒挂**：
  ```html
  ❌ <b>消息范围无效</b>
  结束 ID（{end_id}）不能小于起始 ID（{start_id}）
  ```
- **`/forward` / `/forward_to_comments` / `/listen_forward` 参数错误**：
  - 各自提示**对应自己的命令名**（修复 `/forward_to_comments` 错提示 `/forward` 的 Bug）：
    - `/forward`：`用法：<code>/forward 源链接 目标链接 起始ID 结束ID [过滤条件]</code>`
    - `/forward_to_comments`：`用法：<code>/forward_to_comments 源链接 目标帖子链接 起始ID 结束ID</code>`
    - `/listen_forward`：`用法：<code>/listen_forward 源链接 目标链接 [过滤条件]</code>`
- **目标为 Bot 自身**：
  ```html
  ❌ <b>目标无效</b>
  不能转发给当前机器人，会导致循环触发
  ```
- **过滤条件语法错误**：
  ```html
  ❌ <b>过滤条件语法错误</b>
  <code>{short_err}</code>
  ```

---

#### 8) `/start` 与 `/help` 精简菜单

- **`/start` 与 `/help` 统一为一张干净菜单**（去掉版本号、上游外链按钮、废弃注释；将 5 个广告命令折叠到底部一行）：
```html
<b>tgdown 媒体下载助手</b>

<b>快捷操作</b>
• 直接发送消息链接 → 下载单条
• 转发媒体给机器人 → 下载该媒体

<b>常用命令</b>
/download <code>链接 起始ID 结束ID [过滤]</code> 批量下载
/forward <code>源 目标 起始ID 结束ID [过滤]</code> 批量转发
/forward_to_comments <code>源 目标 起始ID 结束ID</code> 转发到评论区
/listen_forward <code>源 目标 [过滤]</code> 实时监听转发
/stop 管理/停止运行中的任务
/get_info <code>链接</code> 查看群组与消息信息

<i>其他：/set_language zh|en · 广告规则 /add_ad /remove_ad /set_ad</i>
```
- **Bot 快捷菜单 `set_bot_commands` 同步精简为 7 个核心命令**：
  `help`、`download`、`forward`、`forward_to_comments`、`listen_forward`、`stop`、`get_info`（广告命令与语言命令仍注册 handler 可正常输入，但不污染 `/` 弹窗）。
- **`/get_info` 精简模板**（剔除重复别名与全部 `None` 字段）：
```html
<b>消息信息</b>
群组：{chat_title}（<code>{chat_id}</code>）
消息：<code>#{msg_id}</code> · {media_type}
文件：{file_name}
时间：{msg_date}
```
> 仅输出非空字段（无用户名不显、无宽高/时长不显），彻底消灭 `first name: None` 刷屏。

---

### B.4 交互按钮设计

#### 关键产品决策：任务卡内嵌按钮 vs 全局 `/stop`

**结论：采用「单卡轻操作按钮 + 精简全局 `/stop` 兜底」双轨制。**

| 维度 | 仅靠全局 `/stop`（现状） | 每张任务卡带按钮 + 全局 `/stop` 兜底（推荐） |
|---|---|---|
| 操作路径 | 输 `/stop` → 选大类 → 猜数字 ID `142` → 点停止（4 步且极易误停） | 在正在看的任务卡上直接点 1 下 `[取消]` 或 `[暂停]`（1 步、零歧义） |
| 重试失败任务 | 只能切去 WebUI 点重试 | 单文件失败卡直接点 `[重试]`，无需切浏览器 |
| 历史卡片被顶走后 | 仍可用 `/stop` 找回并一键全停 | 保留简化版 `/stop`（直接列 `#1205-3 文件名` + `[全部停止]`）解决找卡痛点 |
| 按钮噪声控制 | — | **终态（成功/跳过/取消）全部清空键盘**，聊天记录保持绝对干净，只在活跃态和单文件失败态出现 1~2 个按钮 |

#### 按钮矩阵与 `callback_data` 命名规范

统一前缀 `t:`（短小，严控 Telegram 64 字节上限），格式：`t:<action>:<task_id>`（内部数字 `task_id` 唯一定位，不暴露给用户看）：

| 场景 / 状态 | 按钮布局（每行最多 2 个） | `callback_data` | 行为与反馈 |
|---|---|---|---|
| 单文件 · 排队中 | `[取消]` | `t:cancel:{tid}` | 标取消、删队列、任务卡即时改为 `⏹ 任务已取消` 并清空按钮；toast `已取消` |
| 单文件 · 下载中 | `[暂停] [取消]` | `t:pause:{tid}` / `t:cancel:{tid}` | 暂停调用 `pause_task(tid)`，卡即时改为 `⏸ 已暂停` 按钮切换为 `[继续] [取消]` |
| 单文件 · 已暂停 | `[继续] [取消]` | `t:resume:{tid}` / `t:cancel:{tid}` | 恢复调用 `resume_task(tid)`，卡切回 `⬇️ 下载中` |
| 单文件 · 失败 | `[重试]` | `t:retry:{tid}` | 直接触发与 WebUI 同源的重试逻辑，复用**同一张任务卡**（重置为 `⏳ 重试排队中`），不发新消息 |
| 批量 / 转发 / 监听 · 运行中 | `[停止]` | `t:stop:{tid}` | 调用精确停止（含 `ListenForward` 清理 `listen_forward_chat` 与 `is_running=False`），卡改为 `⏹ 已取消/已停止` 并清空按钮 |
| 终态（成功 / 跳过 / 取消 / 批量完成） | **无按钮**（`reply_markup=None`） | — | 清除一切可误触按钮 |
| `/stop` 面板（任务 ≤ 8 个） | 每行 1 个：`[⏹ #1205-3 文件/群名]`<br>末行：`[全部停止] [关闭]` | `s:one:{tid}`<br>`s:all` / `s:close` | 去掉多余一级分类；点某任务直接停并刷新面板；点 `全部停止` 加二次确认 `s:all_ok` 防误触 |
| `/start`、`/help`、限速通知 | **无按钮** | — | 拒绝无用外链和装饰按钮 |

> **安全边界**：回调校验 `query.from_user.id in _bot.allowed_user_ids`（现已有 filter）；所有回调**必须**调用 `await query.answer(toast_text)`；点击已结束任务的旧按钮时，返回 toast `该任务已结束` 并自动清空该消息的 `reply_markup`。

---

### B.5 失败详情与截断策略

#### 1. 错误原因归一化（Error Normalizer）
在 `module/notify.py` 内置 `humanize_error(raw: str) -> str`，不向用户透传原始堆栈或冗长英文异常：
- 已知中文原因（如 `消息不存在或已被删除`、`文件引用过期（重试3次后失败）`、`频率限制总超时...`）直接透传并限长 **60 字符**。
- 常见英文/底层异常映射：
  - `CHANNEL_PRIVATE` / `CHAT_ADMIN_REQUIRED` → `无权访问该频道/群组`
  - `MESSAGE_ID_INVALID` → `消息不存在或已删除`
  - `FILE_REFERENCE_EXPIRED` → `文件引用已过期`
  - `TimeoutError` / `timed out` → `网络连接超时`
  - `FloodWait` → `触发 Telegram 限速`
  - 其余未知异常：剥离 `<class '...'>` 与换行，仅保留首行前 **60 字符**。

#### 2. 单条 vs 批量失败展示规则
- **单条失败**：完整显示截断后文件名 + 归一化原因 + `<a href="...">查看原消息</a>`（有 `source_link` 时）。
- **批量失败**：
  - 最多显示 **前 5 条**（`MAX_FAILED_ITEMS = 5`），每条严格单行：
    `{i}. {short_fname(24)} — {short_err(32)} (<a href="{link}">原消息</a>)`（无链接则省略括号段）。
  - 超过 5 条时追加一行：`… 还有 {total_failed - 5} 条失败，请在 WebUI 查看`。
  - **4096 字符硬预算保护**：渲染前计算最终纯文本+标签长度，若超过 **3800 字符**，按顺序逐条削减失败明细条数，直至 ≤3800 字符，绝不触发 `MESSAGE_TOO_LONG` 导致终态静默丢失。

#### 3. 文件名截断规则（替换 10 字节截断 Bug）
- **显示用截断**（独立函数 `format_display_filename(path_or_name, max_width=28)`，不复用磁盘落盘的 `utils.format.truncate_filename`）：
  1. 先取 `os.path.basename`，若为空回落 `消息 #{msg_id}`；
  2. 按**视觉显示宽度**计算（ASCII/数字计 1，CJK 宽字符计 2，使用 `unicodedata.east_asian_width`）；
  3. 未超 `max_width`（单文件默认 36，批量明细默认 24）原样返回；
  4. 超长时**保留扩展名**（如 `.mp4`），中间省略：`前段…后4字符.mp4`（避免把同名序列文件如 `EP01.mp4` / `EP02.mp4` 的尾号截掉！）。

---

### B.6 消息节流、并发与生命周期机制

#### 1. 彻底重构节流机制（修复双重 bucket Bug）
**核心原则：节流状态只归 `TaskNotifier`（`module/notify.py`）唯一持有，`download_stat.py` 和 `bot.py` 只负责“触发事件通知”，严禁在外部私自改写 `last_progress_pct`！**

| 维度 | 策略 |
|---|---|
| 最小编辑间隔 | 同一任务卡非终态编辑最小间隔 **`MIN_EDIT_INTERVAL = 5.0` 秒** |
| 百分比 bucket | 改为 **10% 一档**（0, 10, 20, …, 90），或**兜底时间保活 30 秒**（大文件慢速下载超过 30 秒未跨 10% 也刷新一次速度，让用户知道没卡死） |
| 转发 / 上传进度判据 | 统一计算 `progress_key`：下载按百分比 bucket，批量按 `(done_count, pct_bucket)`，转发/监听按 `done_count`（受 5s 节流），上传按上传字节百分比 bucket —— **不再用下载字节 bucket 拦截转发和上传！** |
| 状态切换强制刷新 | 状态枚举发生跃迁（`Queued → Running → Paused → Running → Uploading → Terminal`）时，**忽略 5s 间隔和 bucket，立即编辑** |
| 终态强制投递（Guaranteed Delivery） | `Completed / Failed / Skipped / Cancelled` 必须送达：若撞上 `FloodWait` 或临时超时，记录 `pending_final_state` 进入**终态重试队列**（最多重试 3 次，等待 `min(wait_val + 1, 120)` 秒），成功送达后才真正释放通知上下文 |
| 文本去重 | 比较 `(rendered_html, keyboard_signature)` 与上次成功编辑值，完全一致直接跳过，避免 `MessageNotModified` |

#### 2. FloodWait 与异常退避
- **全局与单卡分级冷却**：
  - `edit_message_text` 命中 `FloodWait(X)` 时：设置本卡 `edit_cooldown_until = now + X + 1`；若 `X >= 30` 才联动更新 `_unified_flood_wait`（避免 bot 端轻微编辑限流误暂停 user client 下载！现代码 [module/pyrogram_extension.py:1332](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py#L1332) 会直接用 Bot API 的 FloodWait 阻塞 user client 消费队列）。
  - 非终态编辑在冷却期内直接跳过；终态编辑挂起至冷却结束后补偿一次。
- **消息被删 / 不可编辑（`MessageIdInvalid` / `MessageDeleteForbidden`）**：
  - 非终态：标记 `node.card_deleted = True`，停止后续编辑，不再无效重试。
  - 终态：若原卡已被用户手动删掉，终态改用 `send_message` 补发一条最终结果卡（确保失败/完成不静默丢失）。

#### 3. 统计口径统一（权威重算，杜绝 `总数 < 成功+失败+跳过`）
将统计逻辑收敛到单一纯函数 `compute_task_stats(node, download_result, failed_downloads) -> TaskStats`：
- **单文件任务（`limit == 1` 且非转发）**：
  - 状态优先级：`is_stop_transmission / cancelled` → `Cancelled`；`failed > 0`（核对 `failed_downloads` 中命中 `node.task_id` 或 `node.task_id_display`）→ `Failed`；`success > 0`（核对 `_download_result` 或 `node.success_download_task`）→ `Completed`；`skipped > 0` → `Skipped`。
- **批量下载任务**：
  - 以 **消息维度集合（`msg_id` 去重）** 计算，而非 `max(actual_total, actual_failed)`：
    - `success_ids`：`_download_result` 中属于本任务（同时匹配 `task_id` 与 `task_id_display`）且 `total_size > 0 and down_byte >= total_size` 的 `msg_id` 集合，并集 `node.download_status` 中为 `SuccessDownload` 的 `msg_id`；
    - `failed_items`：`_failed_downloads` 中命中本任务（`task_id` / `task_id_display` / `db_id`）的记录（按 `msg_id` 去重），无视 `node.failed_download_task` 门控；
    - `skipped_ids`：`node.download_status` 中为 `SkipDownload` 且不在 `success_ids` / `failed_ids` 中的 `msg_id` 集合；
    - `total = max(node.total_task, len(success_ids | failed_ids | skipped_ids))`。
  - 数学恒等式保证：`success + failed + skipped <= total`，终态时 `total == success + failed + skipped` 严格相等！
- **转发 / 监听任务**：
  - 独立使用 `node.success_forward_task`、`node.failed_forward_task`、`node.skip_forward_task`、`total = success + failed + skipped`；不再混用下载计数器。

#### 4. 重启恢复与多 Worker 并发防串消息
- **重启恢复复用旧卡**：
  - `direct_download`、`download_from_bot`、`forward_message_impl`、`web.py` 重试在 `send_message` 发卡后，立刻将 `reply_message_id` 和 `reply_chat_id` 存入 `extra_data`（落库/写 JSON）。
  - 容器重启后 `_consume_one_pending` 重建 `TaskNode` 时，优先从 `extra_data.get("reply_message_id")` 恢复 `node.reply_message_id`，直接**编辑原卡片**转为 `⬇️ 下载中`，不再发第二条“待下载任务开始下载”消息；仅当旧记录缺少该字段时才发新卡。
- **多 Worker 并发防串消息 / 防阻塞**：
  - 将全局 `_report_lock` 替换为 **按 `task_id` 粒度的锁池**（`Dict[Any, asyncio.Lock]`，随任务结束清理），A 任务网络慢绝不阻塞 B 任务刷新。
  - 所有编辑统一显式使用 `node.bot`（修复 [module/bot.py:445](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py#L445) 错传 user `client` 的 Bug）。
  - 卡片编辑按 `node` 对象快照渲染，同一 `task_id` 串行编辑，并维护单调状态序（进入终态后设置 `node.final_notified = True`，任何迟到的进度回调或 3s 轮询直接丢弃，绝不把已完成的卡倒退回“下载中”）。

---

### B.7 删除 / 合并清单与模块架构

#### 新建统一通知模块：`module/notify.py`
将散落在 `bot.py`、`pyrogram_extension.py`、`download_stat.py`、`media_downloader.py`、`web.py` 中所有面向用户的文案拼装、按钮构建、节流、限速告警去重收口到一个纯职责模块：

| 子组件（位于 `module/notify.py`） | 职责 |
|---|---|
| `TaskPhase` 枚举 + `TaskStats` / `FailedItem` 数据类 | 统一描述任务卡状态机与统计快照 |
| `render_*` 纯函数族（无 I/O、无 Pyrogram 依赖） | 渲染全部 HTML 模板、进度条、`format_display_filename`、`humanize_error`、4096 预算裁剪 |
| `build_task_keyboard` / `build_stop_panel` | 构建 InlineKeyboard 与 `t:` / `s:` callback_data |
| `compute_task_stats(node, download_result, failed_list)` | 权威统计重算（按 `msg_id` 集合去重） |
| `TaskNotifier`（管理 per-task 锁、节流、终态补偿队列、消息被删兜底） | 唯一调用 `bot.send_message` / `bot.edit_message_text` 更新任务卡的入口 |
| `ThrottleNotifier`（全局限速/恢复告警单通道去重） | 合并 FloodWait / 连接超时 / 静默限速 4 处告警，严格保证“限速发一次、恢复发一次” |

#### 各现有文件删除 / 保留 / 合并对照

| 文件 | 删除 / 移除 | 合并到 `module/notify.py` | 保持原地 |
|---|---|---|---|
| [module/pyrogram_extension.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py) | 删除 `_report_bot_status` 内全部树状拼装、Markdown 反引号包裹、`display_total = max(...)` 错算、10 字节截断、`({fsize})`、双百分号、`last_progress_pct` 重复 bucket 逻辑 | 保留 `report_bot_status` / `report_bot_download_status` / `report_bot_forward_status` 作为薄封装（委托给 `notify.TaskNotifier`），保持外部调用兼容 | 上传/转发/缓存/信号量/重连/链接解析等 Pyrogram 底层能力 |
| [module/bot.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py) | 删除启动自动推菜单（`577-580`）、外链按钮 `update_keyboard`（`793-805`）、废弃 `latest_release` 注释、`Note that the robot may not be in the target group...`（`1716-1722`）、`Direct download...` 等散落中英文案、`/stop` 一级大类弹窗、`_consume_one_pending` 内联 FloodWait/恢复文本 | 所有命令提示、`/start` & `/help`、`/get_info` 格式化、任务卡发卡、`/stop` 面板与 `t:` 回调调度移入 `module/notify.py`（handler 留原地调 `notify`） | 命令路由注册、`DownloadBot` 生命周期、`_pending_consumer_loop`、任务入队与监听 handler |
| [module/download_stat.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/download_stat.py) | 删除 `926-951` 内联限速/解除 `send_message`；删除 `953-981` 里**提前改写 `node.last_progress_pct`** 及误用 `immediate_reply=True` 的逻辑 | 进度回调只调 `notify.on_progress(node)`；限速检测改用全局总速 `get_total_download_speed()` 并只调 `notify.on_throttle(...)` / `notify.on_throttle_clear(...)` | `_download_result` 读写、心跳、暂停/取消集合、存储门面 |
| [media_downloader.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/media_downloader.py) | 删除 `1269-1293`、`1317-1328` 内联 FloodWait/恢复/超时 `send_message` | 改为调用 `notify.on_flood_wait(...)` / `notify.on_timeout_throttle(...)`；在 `_move_task_to_failed` 补调 `notify.on_terminal(node, Failed, reason)`；在 `download_chat_task` 结束且 `total_task==0` 时补调 `notify.on_terminal(node, Empty)` | Worker 池、断点续传、下载重试与重连逻辑 |
| [module/web.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/web.py) | 删除 `1316-1326` 内联重试文本拼装 | 改为调用 `notify.create_or_update_card(...)`；并在 `/pause_task`、`/resume_task`、`/delete_task`、`/remove_pending` 同步通知 `notify` 刷新对应 Telegram 任务卡 | Flask 路由与 WebUI JSON API |
| [module/language.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/language.py) | 清理不再使用的重复键；停止向 Bot 通知层扩散缺失键 | Bot 通知文案收口到 `module/notify.py`（支持 `ZH`/`EN`，默认 `ZH`）；`language.py` 仅保留日志/遗留兼容或统一代理 | `Language` 枚举与 `set_language` |
| [utils/format.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/utils/format.py) | — | 新增 `format_display_filename`、`format_duration_zh`；升级 `create_progress_bar` 默认 `▓`/`░` 并钳制边界 | `format_byte`、`truncate_filename`（磁盘路径截断，不动其行为）、`extract_info_from_link` |

---

### B.8 实现计划（按文件改动点、风险与验证）

#### 1. 分阶段改动清单

1. **基础工具与数据模型**
   - [utils/format.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/utils/format.py)：`create_progress_bar` 支持 `▓`/`░` 与 `[0, 100]` 钳制；新增 `format_display_filename(name, max_width)`（视觉宽度 + 保扩展名与尾号）、`format_duration_zh(seconds)`。
   - [module/app.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/app.py)：
     - `TaskNode` 新增轻量通知状态字段（全部带默认值，零破坏）：`phase: str = "queued"`、`final_notified: bool = False`、`card_deleted: bool = False`、`last_keyboard_sig: str = ""`、`last_progress_key: Any = None`、`skip_reason: str = ""`、`error_summary: str = ""`、`dst_chat_title: str = ""`、`created_at: float`。
     - `Application.language` 默认可保留配置兼容，但 `/set_language` 调用 `update_config(True)` 持久化。
2. **新建通知中心**
   - `module/notify.py`（新建）：实现 `render_*` 纯函数、`compute_task_stats`、`humanize_error`、`build_task_keyboard`、`TaskNotifier`（per-task 锁、节流、终态补偿）、`ThrottleNotifier`（全局限速/恢复去重）。
3. **接入核心引擎与修复已发现 Bug**
   - [module/pyrogram_extension.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/pyrogram_extension.py)：将 `_report_bot_status` 瘦身为委托调用 `notify.refresh_task_card(node, force=immediate_reply)`；分离 Bot 编辑 FloodWait 与 user client 下载 FloodWait 冷却（避免轻度编辑限流误伤下载）。
   - [module/download_stat.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/download_stat.py)：移除外部 `last_progress_pct` 抢写与 `immediate_reply=True` 误用；静默限速改为基于全局 `get_total_download_speed()` 判定并接入 `ThrottleNotifier`。
   - [media_downloader.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/media_downloader.py)：
     - `download_media` 返回取消/停止与真正跳过的区分（如 `is_stop_transmission` / `is_task_cancelled` 时明确走取消终态，不再伪装成 `SkipDownload`；真正跳过记录 `node.skip_reason`）；
     - `_move_task_to_failed` 和 `download_chat_task` 零媒体结束时触发 `notify.finish_task_card`；
     - 3 处内联 FloodWait/超时 `send_message` 接入 `ThrottleNotifier`。
   - [module/bot.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/bot.py)：
     - 修复 `download_from_link` 与 `download_forward_media` 的 handler 注册顺序/过滤条件（避免带网页预览的 `t.me` 链接被 `filters.media` 截胡）；
     - 修复 `_on_new_message`（`445` 行）错传 user `client` 的 Bug，改为 `self.bot`；
     - 修复 `/stop` `all` 跨类型误杀与 `ListenForward` 停不掉（清 `listen_forward_chat` + 置 `is_running=False`）；
     - 修复 `forward_message_impl` `finally` 覆盖错误/停止文案的 Bug；
     - 持久化 `reply_message_id` 到 `extra_data`，重启恢复时复用原卡；
     - 新增 `t:*` 与 `s:*` 回调分发处理；精简 `set_bot_commands`、去掉启动自动推菜单、接入 `notify` 文案。
   - [module/web.py](file:///D:/Hermes/projects/hermes-telegram-downloader/hermes-telegram-downloader/module/web.py)：
     - `_async_retry_download` 复用 `notify` 发卡，并确保在 `node.is_running = True` 之前写好 `reply_message_id` 消除竞态；
     - `/pause_task`、`/resume_task`、`/delete_task`、`/remove_pending` 触发线程安全的 `runtime.call_soon_threadsafe` 异步刷新对应 Telegram 任务卡。

#### 2. 风险评估与迁移兼容

| 风险点 | 影响 | 缓解 / 兼容方案 |
|---|---|---|
| **旧任务恢复无 `reply_message_id`**（升级前已写入 PG / `bot_tasks.json` 的 pending 任务） | `extra_data` 里没有 `reply_message_id` 或新字段 | 全部新字段用 `.get()` 设默认空值；`_consume_one_pending` 发现 `reply_message_id == 0` 时自动降级发新卡并回写内存，100% 向后兼容，无需 DB schema migration（复用现有 `extra_data` JSON 列） |
| **用户点击升级前旧消息上的老按钮**（如旧 `/stop` 的 `stop_download`） | 回调无法识别或报错 | `on_query_handler` 保留旧前缀兜底分支：回复 toast `该按钮已过期，请重新发送 /stop` 并清空旧消息键盘 |
| **HTML 标签拼装遗漏转义** | 特殊文件名（含 `<` `>` `&`）导致 `BadRequest: Can't parse entities` | 强制封装 `esc()` 辅助函数，所有外部文本（文件名、群名、错误信息、命令参数）统一经 `esc()`；发送层兜底若抛 HTML 解析错则剥标签降级纯文本重试一次 |
| **单任务卡点击 `[重试]` 并发双点** | 连点两次按钮创建两个重试任务 | 回调入口先校验 `node` 状态并立刻清空 `[重试]` 按钮切换为 `⏳ 重试排队中`，同时依赖现有 `save_task` 幂等防重 |
| **WebUI（Flask 线程）触发 Bot 卡片刷新** | 跨线程操作 asyncio loop | 统一经 `runtime.call_soon_threadsafe(asyncio.create_task, ...)` 投递至主事件循环，且内部捕获全部异常，不影响 WebUI HTTP 响应 |

#### 3. 测试点清单（纯单测，无需真实 Telegram 网络）

1. **纯文本渲染快照单测**：覆盖全部 8 类场景 × 各状态（排队/进行中/暂停/成功/失败/跳过/取消/空结果），断言：
   - 终态渲染结果**绝对不包含文件大小字符串**（`B`/`KB`/`MB`/`GB`）；
   - 不包含 `├─`、`└─`、`` ` `` 包裹、`None`、未翻译英文残余；
   - 失败卡包含可点击 `<a href="...">` 标签；
   - 批量部分失败严格 ≤ 5 条明细 + `还有 N 条`。
2. **HTML 转义与截断边界单测**：
   - 文件名含 `<script>&"_'`、`[1080p]`、emoji、纯中文 80 字、无扩展名、带编号后缀 `EP12.mp4`；
   - 100 条失败明细触发 3800 字符硬预算裁剪，保证输出总长 `< 4096` 且 HTML 标签完整闭合。
3. **统计口径单测（`compute_task_stats`）**：
   - 批量 10 文件（6 成功 + 2 失败已从 `_download_result` 删除 + 2 跳过）→ 断言 `total=10, success=6, failed=2, skipped=2`；
   - `task_id` 与 `task_id_display` 混用命中；
   - `_move_task_to_failed` 路径（`node.failed_download_task == 0` 但 `failed_downloads` 有记录）仍能正确计入失败并输出原因。
4. **节流与状态机单测**：
   - 模拟 0%→5%→12%→18%→25% 高频进度回调 → 验证 10% bucket + 5s 节流生效且**不会像旧版那样自我吞掉更新**；
   - 转发/上传（`_download_result` 为空）→ 验证进度能按计数/上传百分比正常刷新；
   - 终态撞上 `FloodWait` → 验证进入延迟补偿队列并最终送达；
   - 终态后迟到的进度回调 → 验证被 `final_notified` 拦截不倒退。
5. **限速去重单测（`ThrottleNotifier`）**：
   - 5 个并发 worker 同时触发 FloodWait / Timeout / 静默低速 → 断言仅发 **1 条**告警；
   - 恢复持续 <15s 抖动不发恢复，持续 ≥15s 仅发 **1 条**恢复；
   - 未发过告警时不会凭空发“限速已解除”。
6. **交互回调与旧数据兼容单测**：
   - 暂停→继续→取消按钮状态切换；
   - 旧任务无 `reply_message_id` 恢复路径不崩溃；
   - 旧 `stop_download` callback_data 优雅过期提示。

---

## C. 视觉 Mockup（Telegram 手机窄屏效果）

以下按手机窄屏（约 34 字符宽）模拟实际渲染效果（加粗以 `**` 示意，等宽编号以 `#1205-3` 示意，按钮以 `[ 按钮 ]` 示意）。

### 1. 单文件下载中
```text
┌────────────────────────────────────┐
│ ⬇️ 下载中  #1205-3                  │
│ 2026_旅行Vlog完整版…最终剪辑.mp4     │
│ ▓▓▓▓▓░░░░░ 52% · 3.4 MB/s          │
├─────────────────┬──────────────────┤
│     ⏸ 暂停      │     ⏹ 取消       │
└─────────────────┴──────────────────┘
```
- **动态变化行**：
  - 第 1 行：`⏳ 排队中` → `⬇️ 下载中` → `⏸ 已暂停` → `✅ 下载完成` / `❌ 下载失败` / `⏹ 任务已取消`
  - 第 2 行：排队时显示 `来源：…` 或 `正在获取文件信息…`，拿到元数据后替换为截断文件名
  - 第 3 行：随 10% bucket / 30s 保活刷新进度条与速度；暂停时去掉速度；终态隐藏此行
  - 按钮区：暂停时切换为 `[ ▶ 继续 ] [ ⏹ 取消 ]`；终态清空（失败时换为 `[ 🔄 重试 ]`）

### 2. 单文件成功（无文件大小、无按钮）
```text
┌────────────────────────────────────┐
│ ✅ 下载完成  #1205-3                │
│ 2026_旅行Vlog完整版…最终剪辑.mp4     │
│ 来源：摄影精选频道                   │
└────────────────────────────────────┘
```
- **动态变化行**：由上面“单文件下载中”同一条消息原位编辑而来；第 3 行进度条消失，仅保留简洁来源（私聊则省略），不显示文件大小，按钮区彻底清空。

### 3. 单文件失败（含原因 + 可点击链接 + 重试）
```text
┌────────────────────────────────────┐
│ ❌ 下载失败  #1205-4                │
│ 纪录片_第03集_4K.mkv                │
│ 原因：文件引用已过期（重试3次失败）  │
│ 查看原消息 ↗                        │
├────────────────────────────────────┤
│              🔄 重试               │
└────────────────────────────────────┘
```
- **动态变化行**：`查看原消息` 为 HTML 超链接可直接跳转；点击 `[ 🔄 重试 ]` 后原卡立刻变为 `⏳ 重试排队中 #1205-4`，按钮变为 `[ ⏹ 取消 ]`，不产生新消息。

### 4. 批量下载中
```text
┌────────────────────────────────────┐
│ ⬇️ 批量下载中  #1205-5              │
│ 来源：纪录片合集                     │
│ 进度：14/40  (35%)                  │
│ ▓▓▓░░░░░░░ 4.8 MB/s                │
│ 进行中：2 个文件                     │
├────────────────────────────────────┤
│              ⏹ 停止                │
└────────────────────────────────────┘
```
- **动态变化行**：
  - 第 1 行：`⏳ 批量下载 · 扫描中` → `⬇️ 批量下载中` → `✅ 批量下载完成` / `⚠️ 批量下载完成（有失败）`
  - 第 3~5 行：实时更新已完成数、进度条、聚合总速率与当前活跃文件数/文件名；终态折叠为汇总行。

### 5. 批量完成（含失败摘要，无文件大小）
```text
┌────────────────────────────────────┐
│ ⚠️ 批量下载完成（有失败）  #1205-5   │
│ 来源：纪录片合集                     │
│ 结果：共 40 · 成功 33 · 失败 6 · 跳过 1│
│                                    │
│ 失败明细                            │
│ 1. 第08集_4K.mkv — 消息已删除 (原消息)│
│ 2. 第12集_4K.mkv — 连接超时 (原消息) │
│ 3. 第19集_4K.mkv — 引用过期 (原消息) │
│ 4. 第27集_4K.mkv — 限速超时 (原消息) │
│ 5. 第31集_4K.mkv — 引用过期 (原消息) │
│ … 还有 1 条，请在 WebUI 查看        │
└────────────────────────────────────┘
```
- **动态变化行**：由“批量下载中”原位编辑变成终态卡；进度条与 `[ ⏹ 停止 ]` 按钮移除；失败列表严格封顶 5 条并受 3800 字符硬预算保护，每个 `(原消息)` 均可点击。

### 6. 转发中 → 转发完成（同一张卡演变）
```text
【转发中】
┌────────────────────────────────────┐
│ ➡️ 转发中  #1205-6                  │
│ 频道A → 备份归档群                  │
│ 已处理：28/100（成功 26 · 跳过 2）   │
│ ⬆️ 上传中 ▓▓▓▓▓▓░░░░ 60% · 2.1 MB/s │
├────────────────────────────────────┤
│              ⏹ 停止                │
└────────────────────────────────────┘

【完成后原位编辑为】
┌────────────────────────────────────┐
│ ✅ 转发完成  #1205-6                │
│ 频道A → 备份归档群                  │
│ 结果：共 100 · 成功 95 · 跳过 5      │
└────────────────────────────────────┘
```
- **动态变化行**：第 4 行仅受保护频道“先下后传”时显示实时下载/上传进度（普通直转省略此行）；完成后去掉过程行与停止按钮，不再出现无意义的 4 行全 0 `📥 下载` 区块。

### 7. 限速通知与恢复（全局唯一通道）
```text
【触发限速（全局仅发 1 条）】
┌────────────────────────────────────┐
│ ⏸ Telegram 限速暂停                │
│ 需等待 2 分 15 秒，到期后自动继续    │
│ 影响：下载队列（全局冷却保护中）     │
└────────────────────────────────────┘

【真正恢复后（全局仅发 1 条）】
┌────────────────────────────────────┐
│ ✅ 限速已恢复                       │
│ 下载速度恢复正常（当前 4.2 MB/s）   │
└────────────────────────────────────┘
```
- **动态变化行**：一次性全局告警（不附带任何按钮）；无论是哪个 worker 触发 FloodWait、连接超时还是静默低速，全局状态机保证同一波限速只发 1 条，彻底根治并发刷屏。

### 8. `/start` / `/help` 精简菜单
```text
┌────────────────────────────────────┐
│ tgdown 媒体下载助手                 │
│                                    │
│ 快捷操作                            │
│ • 直接发送消息链接 → 下载单条        │
│ • 转发媒体给机器人 → 下载该媒体      │
│                                    │
│ 常用命令                            │
│ /download 链接 起始 结束 [过滤]      │
│   批量下载历史媒体                  │
│ /forward 源 目标 起始 结束 [过滤]    │
│   批量转发到目标群                  │
│ /forward_to_comments 源 目标 起始 结束│
│   转发媒体到帖子评论区               │
│ /listen_forward 源 目标 [过滤]      │
│   实时监听并自动转发                │
│ /stop  管理或停止运行中的任务        │
│ /get_info 链接  查看群组与消息信息   │
│                                    │
│ 其他：/set_language · 广告规则命令   │
└────────────────────────────────────┘
```
- **动态变化行**：静态菜单，无版本号、无上游外链按钮、启动时不自动推送。

---

## D. 结论与建议优先级

### 当前最影响使用的 3 个核心问题

1. **进度与终态机制存在多处“静默失效/错乱”Bug**
   - `download_stat.py:980` 提前改写 `node.last_progress_pct` 导致 `_report_bot_status:1309` 把所有进度回调 100% 拦截；转发/上传被 0% bucket 永久锁死；终态遇 FloodWait 或超 4096 字符直接静默丢失；watchdog 判死/pending 失败/取消任务要么永久残留旧消息、要么把手动取消错报为 `⏩ 跳过: 1`。
2. **统计口径冲突且终态通知杂乱、不符合需求**
   - `_download_result` 删除失败/跳过记录后用 `max(actual_total, actual_failed)` 算总数导致账目对不上；四类任务硬塞进树状单反引号模板，链接无法点击、终态仍带文件大小、转发上方堆 4 行全 0 下载统计、中英混杂严重。
3. **限速刷屏 + 交互控制断层**
   - 4 套限速通知互不协调，并发限速时连续刷屏且恢复通知无去重；重启后不复用原任务卡导致双发；`/stop` 只能盲选内部数字 ID 且 `all` 会跨类型误杀、`ListenForward` 根本停不掉。

---

### 重构实施优先级

| 优先级 | 事项 | 对应收益 |
|---|---|---|
| **P0（必须立刻改）** | 1. 新建 `module/notify.py`，全面切换 `ParseMode.HTML` 并统一 4 类任务模板（**终态移除文件大小**、去掉树状字符与反引号、链接可点击、3800 字符硬预算）<br>2. 修复 `last_progress_pct` 双重 bucket 吞进度 Bug、转发/上传 0% 锁死 Bug、终态 FloodWait 补偿投递<br>3. 统一 `compute_task_stats` 按 `msg_id` 集合重算，彻底消除总数错位；区分“已取消”与“已跳过”<br>4. 补齐所有“黑洞路径”终态通知（pending 失败、watchdog 判死、0 媒体批量结束、转发异常不再被 `finally` 覆盖）<br>5. 合并 4 处限速告警为全局 `ThrottleNotifier` 去重单通道 | 解决 90% 的可读性、准确性和刷屏痛点，通知从“不可信、不好看”变成“准、稳、干净” |
| **P1（强烈建议紧接着改）** | 1. 持久化 `reply_message_id` 到 `extra_data`，重启恢复与 WebUI 重试复用同一张任务卡（杜绝一任务双卡）<br>2. 上线任务卡轻交互按钮（`[暂停]/[取消]/[重试]`）+ 精简 `/stop` 面板，修复 `all` 误杀、`ListenForward` 停不掉与 `_on_new_message` 错传 user client 的 Bug<br>3. WebUI 暂停/恢复/删除同步刷新 Telegram 任务卡<br>4. 精简 `/start` `/help` `/get_info` 与 `set_bot_commands`，取消启动自动推菜单、删除上游外链按钮、修复带预览链接被 `filters.media` 截胡的 handler 顺序 | 交互体验质变：手机端直接控制单任务，Bot 与 WebUI 状态完全同步 |
| **P2（后续锦上添花）** | 1. 清理 `module/language.py` 废弃翻译键并落盘 `/set_language` 配置<br>2. 补齐非受保护转发单条失败的 `msg_id` 与原因收集，使转发部分失败也能展示明细<br>3. 为单文件/批量终态增加可选耗时展示（如仅耗时 ≥60s 时展示 `用时 X分Y秒`）<br>4. 补充全量纯单测（渲染快照、HTML 转义、统计口径、节流、限速去重）并接入 CI | 长期可维护性与回归防护 |
