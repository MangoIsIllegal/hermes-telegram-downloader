# Round 5 独立代码审计报告（第三方复审）

> 审计基线：commit `ef935fb`（round0–4.1 重构收尾） · 审计模式：只读复审（未修改任何源码）

## 核心摘要（最关键的 5 个问题）

1. **[P0] 自动化测试污染运行态 `./log` 目录**：`scripts/test_storage_backends.py:509` 调用 `init_storage({})` 打开默认 `./log`，随后 `close()` 强制刷盘，实测直接创建/覆写工作目录 `./log/download_history.json` 与 `paused_tasks.json`，在挂载真实数据的环境中运行测试会危及线上文件。
2. **[P1] Worker 重入队漏补 `_bot._in_queue` 击穿并发守卫**：`media_downloader.py:1524/1561/1593/1610/1623` 在 watchdog/网络/FloodWait 回队时直接 `queue.put` 并递减 `active_downloads`，未将任务加回 `_in_queue`，并发计数漏算 1 并同步破坏多消息批量任务 `TaskNode` 状态。
3. **[P1] 存储层双后端契约与发号存在多处实质漂移**：`FileStorageBackend.retry_failed()` 弹出失败项后不写入 `bot_tasks`（PG 原地转为 `pending`）；File `next_task_id()` 在清空活跃任务重启后从 `1` 回绕碰撞历史记录；PG `create_task` 序列推进非原子存在并发回拨竞态，且 `mark_failed()` 缺少重复失败去重。
4. **[P1] 取消/移出与迁移脚本存在状态机与数据完整性漏洞**：WebUI 删除 `fetching` 阶段任务未设 `_cancelled_tasks` 且消费者完成后无条件清空取消标记导致任务“诈尸”继续下载；单条 `/remove_pending` 绕过状态门禁且残留暂停标记；`migrate_json_to_pg.py:483` 按旧数字 ID 匹配新 `BIGSERIAL id` 会误暂停无关任务。
5. **[P1] 续传 FloodWait 正则永不匹配 + 失败链接 XSS 注入**：`media_downloader.py:1030` 用 `WAIT_(\d+)` 匹配 Pyrogram 实际输出 `FLOOD_WAIT_X` 永远失效；`index.html:3101` 未校验 `source_link` 协议，允许 `javascript:` 存储型 XSS 并联动同源写接口。

---

## 一、审计发现清单

### F-01【P0】测试套件 `init_storage({})` 污染并覆写工作目录真实 `./log/*.json`

- **文件:行**：`scripts/test_storage_backends.py:508-511`、`module/storage/file_backend.py:137-146`
- **现象**：本地执行 `python scripts/test_storage_backends.py` 后，仓库根目录被实际创建并写入了 `./log/download_history.json`（62B）与 `./log/paused_tasks.json`（2B）。若在挂载了生产 `./log` 的容器或宿主机实例目录中运行单测，测试 `tearDown` 会直接覆盖或并发竞写线上 JSON 持久化文件。
- **根因**：
  1. `test_default_file_does_not_import_psycopg` 第 509 行调用 `init_storage({})` 未传 `data_dir`，回退到默认 `./log`。
  2. `tearDown()` 调用 `shutdown_storage()` → `FileStorageBackend.close()`（第 141-143 行）**无论内存状态是否发生修改**都无条件执行 `_flush_history()` 与 `_flush_paused()`。
- **修复建议**：
  1. 在 `test_default_file_does_not_import_psycopg` 中先切换到临时目录（如 `os.chdir(tmp)` 或 monkeypatch `FileStorageBackend` 默认 `data_dir`）再调用 `init_storage({})`，禁止任何用例触碰仓库根目录 `./log`。
  2. 为 `FileStorageBackend` 增加 `_history_dirty` / `_paused_dirty` 脏标记，`close()` 仅在存在未落盘变更时执行刷盘。
- **验证方法**：在空工作目录下运行 `python scripts/test_storage_backends.py`，确认结束后仓库根目录不生成 `log/`；在已有 `log/download_history.json` 的目录运行测试，校验文件 `mtime` 与内容哈希完全不变。
- **【修复状态】**：已修复 — `test_default_file_does_not_import_psycopg` 已切入临时目录执行 `init_storage({})` 并先 `shutdown_storage()`，且 `FileStorageBackend` 新增 `_history_dirty`/`_paused_dirty` 脏标记，`close()` 仅在有未落盘变更时刷盘。

---

### F-02【P1】`StorageBackend.retry_failed()` 在 File 与 PG 后端契约完全不一致

- **文件:行**：`module/storage/file_backend.py:741-768` vs `module/storage/pg_backend.py:1038-1081`、`module/web.py:839, 910`
- **现象**：
  - `PostgresStorageBackend.retry_failed(identifier)` 在数据库事务内原地将 `failed` 行更新为 `status='pending'`，返回后 `list_pending()` 立即包含该任务且 `claim_next_pending()` 可消费。
  - `FileStorageBackend.retry_failed(identifier)` 仅从 `self._failed` 弹出记录并刷盘 `download_history.json`，构造一个未持久化的 `TaskRecord(status="pending")` 返回，**从未写入 `self._bot_tasks`（`bot_tasks.json`）**。调用后 `list_pending()` 为空、`list_failed()` 也为空，该任务彻底丢失。
- **根因**：`web.py` 的 `/retry_task` 和 `/batch_retry` 仍用 `if storage.backend_name == "postgres":` 分叉处理，File 路径绕过了 `retry_failed()`；契约测试 `scripts/test_storage_backends.py:226-231` 仅断言返回值 `retried.status == "pending"` 与 `list_failed == 0`，未断言 `list_pending` / `claim_next_pending`。
- **修复建议**：让 `FileStorageBackend.retry_failed()` 在同一锁内校验 `(chat_id, msg_id)` 活跃冲突并把任务写入 `self._bot_tasks`（分配 `next_task_id()` 并保留原 `display_id` / `source_link` / `from_user_id`），冲突时不弹出 `self._failed` 并返回 `None`，使双后端语义完全对齐。
- **验证方法**：在 `StorageContractMixin.test_05_failed_retry_and_recovery` 中补充断言：`retry_failed()` 后 `list_pending()` 计数增加 1 且 `claim_next_pending()` 能取出该消息；重复 active 冲突时 `retry_failed()` 返回 `None` 且失败记录保留。
- **【修复状态】**：已修复 — `FileStorageBackend.retry_failed()` 已改为在同锁内校验有效 `chat_id/msg_id` 与活跃 `(chat_id, msg_id)` 冲突，无冲突时分配新 `task_id` 写入 `self._bot_tasks`（保留 `display_id`/`source_link`/`from_user_id` 并清暂停标记）再弹出 `self._failed`，与 PG 契约完全对齐。

---

### F-03【P1】File 后端 `next_task_id()` 重启后回绕归零，与历史已完成任务 ID 碰撞

- **文件:行**：`module/storage/file_backend.py:67, 133-135, 401-415, 1164` vs `module/storage/pg_backend.py:448-468`
- **现象**：PG 后端使用 `BIGSERIAL` 序列，即使表内所有活跃任务完成或重启，新发号始终严格递增且不与历史已完成/失败行冲突。而 File 后端在所有活跃任务完成后（`bot_tasks.json` 变空）重启，`get_max_task_id()` 返回 `0`，`next_task_id()` 从 `1` 重新发号，与 `download_history.json` 中既有完成记录的 `task_id: "1"` 发生碰撞。
- **根因**：`FileStorageBackend.get_max_task_id()`（第 401-408 行）仅扫描 `self._bot_tasks`，既未扫描 `self._completed` / `self._failed`，也未持久化 `_next_task_id`。碰撞后，若调用无 `allowed_statuses` 的 `find_task("1")` / `delete_task("1")` / `batch_delete(["1"])`，`file_backend.py:1164` 会同时命中并误删历史已完成记录。
- **修复建议**：
  1. `FileStorageBackend.get_max_task_id()` 同时扫描 `self._bot_tasks`、`self._completed`（`safe_int(v.get("task_id"))`）与 `self._failed`。
  2. 在 `task_counter.json` 中额外持久化 `last_task_id`（向后兼容旧格式，缺省为 0），并在 `next_task_id()` / `create_task()` 时单调推进。
- **验证方法**：新增双后端契约测试：创建 task_id=1 并 `mark_completed()`（此时活跃列表为空）→ 重建同目录 `FileStorageBackend` 实例 → 断言 `next_task_id() > 1` 且新任务删除不影响已完成记录。
- **【修复状态】**：已修复 — `FileStorageBackend.get_max_task_id()` 现同时扫描 `_bot_tasks`/`_completed`/`_failed` 与 `task_counter.json` 的 `last_task_id`，并在 `next_task_id()`/`create_task()` 时单调推进持久化 `last_task_id`（向后兼容旧格式且保持锁序）。

---

### F-04【P1】Worker 异常/Watchdog 回队未回补 `_bot._in_queue`，击穿并发守卫并破坏批量任务计数

- **文件:行**：`media_downloader.py:600-605, 1454-1461, 1520-1526, 1554-1563, 1587-1595, 1605-1612, 1617-1625, 1628-1629`、`module/bot.py:1948-1955`
- **现象**：当 worker 遇到以下 5 种情况回队重下时：
  1. 30min zombie watchdog 取消重连后回队（第 1524 行）
  2. 意外 `CancelledError` 重连回队（第 1561 行）
  3. Worker 级 `FloodWait` 退避回队（第 1593 行）
  4. 网络异常重连成功回队（第 1610 行）
  5. 网络异常重连失败 60s 后回队（第 1623 行）

  worker 执行 `await queue.put((message, node))` 后直接 `continue` 触发 `finally: runtime.active_downloads -= 1`，**但未把 `node.task_id` 加回 `_bot._in_queue`**。
- **根因**：
  1. `_consume_one_pending()` 并发守卫依赖 `_total_active = runtime.active_downloads + len(_bot._in_queue) + len(_bot._consuming)`（`bot.py:1948-1953`）。回队任务既不在 `active_downloads` 也不在 `_in_queue`，pending consumer 会立即多认领新任务塞入 `queue`，突破 `max_download_task` 并发上限。
  2. 上述 5 处均调用 `_reset_task_for_retry(node, message)`（将 `node.total_task = 0`、`node.download_status = {}` 清空）并硬编码 `node.total_task = 1`，若回队的是 `/download` 或 `/forward` 批量任务中的一条子消息，会清零整批进度并导致 `node.is_finish()` 误判。
- **修复建议**：
  1. 封装统一的 `_requeue_item(message, node)`：在 `await queue.put((message, node))` 前对单消息 `node.task_id` 执行 `_bot._in_queue.add(node.task_id)`。
  2. `_reset_task_for_retry()` 区分单消息（`node.limit == 1`）与多消息批量任务：批量任务仅重置 `node.download_status[message.id] = DownloadStatus.Downloading`，不重置 `total_task` 与其他消息状态。
- **验证方法**：构造 `max_download_task=1` 的单元测试，模拟 worker 触发 network requeue 期间并发调用 `_consume_one_pending()`，断言 `len(_bot._in_queue) == 1` 且 consumer 被守卫拦截不认领第二个任务。
- **【修复状态】**：已修复 — `media_downloader.py` 封装统一 `_requeue_item()` 在入队前对单消息任务回补 `_bot._in_queue` 并替换 5 处直接 `queue.put`，同时 `_reset_task_for_retry()` 区分 `limit == 1` 与批量任务，批量任务仅重置当前消息状态不破坏 `total_task` 与同批进度。

---

### F-05【P1】WebUI 删除 `fetching` 阶段任务无法取消在途消费，任务“诈尸”继续下载

- **文件:行**：`module/download_stat.py:458-518, 621-672`、`module/bot.py:2060, 2207-2254`、`module/web.py:489-527, 632-705`
- **现象**：`web.py:489-527` 将存储层处于 `fetching` 状态的任务展示在「下载中」列表。若用户在 `_consume_one_pending()` 阻塞于 `client.get_messages()`（超时最长 300s，`bot.py:2060`）期间点击删除：
  - 前端收到删除成功、任务从存储删除；
  - `get_messages()` 返回后，消费者仍创建 placeholder、将消息入队并完整下载，最后 `mark_completed()` 作为新记录写回已完成列表，已删除任务“复活”。
- **根因**：
  1. `download_stat.delete_task()`（第 476-505 行）与 `batch_delete_tasks()`（第 635-657 行）仅在 `_download_result` 命中条目时才写入 `_cancelled_tasks`；`fetching` 阶段尚未执行 `ensure_placeholder()`，导致 `_cancelled_tasks` 未记录该任务。
  2. `bot.py:2207` 在 `get_messages()` 返回后**无条件调用 `clear_cancelled_task(...)`**，且未复核任务是否被取消或已从存储层删除。
- **修复建议**：
  1. `download_stat.delete_task()` / `batch_delete_tasks()` 在 `deleted_rec is not None` 且 `deleted_rec.status in ("pending", "fetching", "downloading")` 时，同样写入 `_cancelled_tasks`（记录 `task_id`、`composite_key`、`effective_task_id`）。
  2. `_consume_one_pending()` 在 `get_messages()` 返回后、`ensure_placeholder()` 之前，检查 `is_task_cancelled(f"{cid}_{msg_id}") or is_task_cancelled(task_id)` 且复核 `storage.find_task(str(task_id), allowed_statuses=("fetching",))` 仍存在；若已取消或已删除，置 `terminal_failed = True` 直接退出并清理内存，且不再无条件调用 `clear_cancelled_task()`。
- **验证方法**：在异步测试中让 `get_messages` 阻塞于 `asyncio.Event`，期间调用 `POST /delete_task?task_id=<chat>_<msg>&scope=active`，随后放行 `get_messages`，断言 `add_download_task` 未被调用且 `_download_result` 与存储均无残留。
- **【修复状态】**：已修复 — `download_stat.delete_task()`/`batch_delete_tasks()` 对存储删除的 `pending`/`fetching`/`downloading` 任务同步写入 `_cancelled_tasks`，`_consume_one_pending()` 在 `get_messages()` 返回后复核 `is_task_cancelled` 与 `storage.find_task(..., allowed_statuses=("fetching",))` 并在取消/删除时置 `terminal_failed=True` 退出且移除无条件 `clear_cancelled_task()`。

---

### F-06【P1】单条 `/remove_pending` 绕过状态门禁（可误删下载中任务）且残留暂停标记

- **文件:行**：`module/web.py:1128-1145`、`module/storage/file_backend.py:1028-1040`、`module/storage/pg_backend.py:1411-1433`
- **现象**：Round 4.1a #4 修复了批量删除 `POST /batch_delete`（`scope="pending"`），但「待下载」页每行右侧的单个移除按钮（`index.html:2814, 2861, 3687`）仍调用 `POST /remove_pending?task_id=...`：
  1. 若任务刚好在点击前被 consumer 抢占为 `fetching`/`downloading`，`remove_task()` 会删除存储行并清空 `_in_queue`/`_consuming`，但不停止/取消 worker 与 `_download_result`，造成孤儿下载继续运行。
  2. 若移除的是暂停态的待下载任务，`file_backend.remove_bot_task()` 与 `web_remove_pending()` 均未清理 `paused_tasks.json` 与 `download_stat._paused_tasks`，暂停标记永久残留，后续重下同消息会直接卡在暂停态。
  3. 忽略 `remove_task()` 的布尔返回值，目标不存在或已非 pending 时仍返回 `{"code": "1", "message": "removed"}`。
- **修复建议**：将 `web_remove_pending` 改为调用 `delete_task(task_id_int, allowed_statuses=("pending", "interrupted"))`（同步清理 `_paused_tasks` 与 File `_paused`），仅在删除成功且任务未进入 `fetching`/`downloading` 时调用 `cleanup_pending_task_memory`，否则返回 `{"code": "0", "message": "任务已开始下载或不存在"}`。
- **验证方法**：补充 Web 单测：构造 1 条 `pending`（带暂停标记）和 1 条 `downloading` 任务，分别调用 `POST /remove_pending`，断言前者被删且暂停标记清空，后者返回 `code="0"` 且记录与暂停状态保持不变。
- **【修复状态】**：已修复 — `web_remove_pending` 改为调用 `delete_task(task_id_int, allowed_statuses=("pending", "interrupted"))`（同步清理 `_paused_tasks` 与 File `_paused`），仅在删除成功且任务未进入 `fetching`/`downloading` 时清理内存，否则返回 `code="0"`。

---

### F-07【P1】`scripts/migrate_json_to_pg.py` 暂停标记按旧数字 ID 匹配新主键会误暂停无关任务，且 `bot_tasks` 缺少状态/空 ID 过滤

- **文件:行**：`scripts/migrate_json_to_pg.py:178-189, 218-256, 477-498, 517-525, 575-583`
- **现象**：
  1. **误暂停无关任务并导致 `--verify` 失败**（第 477-498 行）：`import_to_pg()` 插入任务时由 PG `BIGSERIAL` 重新分配 `id`（先插 `completed`、再 `failed`、再 `pending`），原 `bot_tasks.json` 的 `task_id` 仅存于 `extra_data->>'legacy_task_id'`。但步骤 4 同步 `paused_tasks.json` 时，对纯数字项额外拼接了 `OR id = %s`（第 482-484 行），会错误命中新主键 `id` 碰巧相等的**其他 pending 任务**，导致错误任务被暂停且 `verify_migration()`（第 575-583 行）因 `pg_paused != expected_paused` 报错退出。
  2. **`bot_tasks.json` 缺少 `status == "running"` 过滤与 `task_id` 空值/重复防护**（第 218-256 行）：`FileStorageBackend` 在所有查询与恢复中仅处理 `status == "running"` 且 `task_id is not None` 的条目，但迁移脚本未过滤非 `running` 条目，也未跳过 `task_id is None` 或重复 `task_id`；一旦存在两条 `task_id=None`，`legacy_key="json:task:None"` 冲突被 `ON CONFLICT DO NOTHING` 吞掉，导致 `--verify` 计数不符。
  3. **`failed` 去重策略不一致**（第 178-189 行）：`completed` 已按 L17 改为后入优先（`last-wins`），但 `failed` 仍使用 `seen_failed` 先入优先（`first-wins`），同一消息多次失败时保留的是旧错误信息而非最新记录。
  4. **空表 `setval` 跳过 ID 1**（第 517-525 行）：硬编码 `is_called=TRUE`（应与 `pg_backend.py:226` 一致，用 `(SELECT EXISTS (SELECT 1 FROM tgdown_tasks))`）。
- **修复建议**：
  1. 步骤 4 移除 `id = %s` 条件，仅通过 `display_id`、`extra_data->>'legacy_task_id'`、`(chat_id, message_id)` 匹配暂停项。
  2. `load_json_sources()` 中对 `bot_tasks` 过滤 `t.get("status", "running") == "running"` 且跳过 `tid is None` 或重复 `legacy_key`；将 `failed` 改为 `failed_by_key[lkey] = ...` 后入优先。
- **验证方法**：在 `test_pg_migration_idempotent_and_verify` 中构造 `completed` 2 条 + `pending` 2 条（原 `task_id=100`、`101`，其中 `paused_tasks.json` 含 `"3"`——恰等于第 1 条 `pending` 在 PG 中获得的 `BIGSERIAL id=3`），验证迁移后不会误暂停 `id=3` 且 `--verify` 通过。
- **【修复状态】**：已修复 — `scripts/migrate_json_to_pg.py` 步骤 4 已移除 `id = %s` 暂停匹配，`load_json_sources()` 对 `bot_tasks` 增加 `status == "running"` / 非空 `task_id` / 重复 `legacy_key` 过滤，将 `failed` 去重改为后入优先，并修正空表 `setval` 的 `is_called` 为 `EXISTS(...)`。

---

### F-08【P1】PG `create_task()` 序列推进存在并发回拨竞态，且 `mark_failed()` 缺少重复失败去重

- **文件:行**：`module/storage/pg_backend.py:566-585, 636-653, 945-1035`
- **现象**：
  1. **序列并发回拨竞态**（第 566-585 行）：`create_task(explicit_id)` 插入显式主键后执行 `SELECT setval(..., %s, TRUE) WHERE %s > COALESCE((SELECT s.last_value FROM pg_sequences ...), 0)`。在并发环境下，读 `pg_sequences.last_value` 与执行 `setval` 并非原子操作：若事务 A 读到 `last_value=10` 准备执行 `setval(11)`，期间事务 B 调用 `next_task_id()`（`nextval`）将序列推到 `12`，事务 A 的 `setval(11, TRUE)` 随即把序列**倒拨回 11**，后续 `next_task_id()` 再次发出 `12` 并在插入时抛出主键 `UniqueViolation`（被包装为 `StorageError`）。
  2. **`mark_failed()` 累积重复失败行**（第 945-1035 行）：当传入 `task_id`（`internal_task_id`）时，步骤 1 仅更新 `WHERE id = tid_int`，**未删除同一 `(chat_id, message_id)` 下既有的旧 `status='failed'` 行**（对比 `mark_completed()` 第 900-911 行专门做了去重）。当同一消息失败后被用户重新转发并再次失败，PG 会产生多条相同 `(chat_id, message_id)` 的失败记录，破坏与 `FileStorageBackend`（`file_backend.py:709-712`）的行为一致性。
  3. **`create_task()` 显式同 ID 重写行为不一致**（第 636-653 行 vs `file_backend.py:456-487`）：File 后端允许相同 `task_id` 且相同 `(chat_id, msg_id)` 覆盖写入，而 PG 直接抛出 `StorageError`。
- **修复建议**：
  1. 将 `next_task_id()` 与 `create_task(explicit_id)` 中的序列推进用同一事务级咨询锁（`SELECT pg_advisory_xact_lock(hashtext('tgdown_tasks_id_seq'))`）串行化，或在 `create_task` 中仅在 `explicit_id` 非来自 `nextval` 时加锁推进 `GREATEST(curr, explicit_id)`。
  2. 在 `PostgresStorageBackend.mark_failed()` 的步骤 1/2/3 中加上 `RETURNING id`，随后参照 `mark_completed()` 步骤 4 执行 `DELETE FROM tgdown_tasks WHERE chat_id = %s AND message_id = %s AND status = 'failed' AND id <> %s`。
- **验证方法**：
  1. 在 PG 集成测试中并发起 10 线程交替执行 `next_task_id()` 与 `create_task(id=...)`，断言零 `UniqueViolation` / `StorageError`。
  2. 对同一 `(chat_id, msg_id)` 连续两次创建新任务并调用 `mark_failed(tid, ...)`，断言 `list_failed()` 仅返回 1 条最新记录。
- **【修复状态】**：已修复 — `PostgresStorageBackend.next_task_id()` 与 `create_task()` 统一加 `pg_advisory_xact_lock(hashtext('tgdown_tasks_id_seq'))` 并以 `GREATEST` 原子推进序列，同时 `mark_failed()` 补充 `RETURNING id` 与步骤 4 按 `(chat_id, message_id)` 删除旧失败行去重。

---

### F-09【P1】断点续传 pre-loop 的 `FloodWait` 正则永不匹配 Pyrogram 实际异常格式，限速期持续撞墙

- **文件:行**：`media_downloader.py:1010-1056, 1177-1184`
- **现象**：当 `.temp >= 1MB` 走 pre-loop 续传且触发 Telegram `FloodWait` / `FloodPremiumWait` 时，代码无法识别真实限速秒数，既不设置 `_unified_flood_wait`，也不按 `wait_err.value` 冷却，而是落入 15s→30s→60s 短退避持续请求 Telegram，加重限速风险。
- **根因**：
  1. 第 1010 行直接 `except Exception as resume_err:`，未单独捕获 `(FloodWait, FloodPremiumWait)`。
  2. 第 1029-1032 行使用正则 `r"FLOOD_(?:PREMIUM_)?WAIT_(\d+).*?wait of (\d+) seconds?"` 匹配异常字符串；而 Pyrogram 的 `FloodWait` 字符串格式为 `Telegram says: [420 FLOOD_WAIT_X] - A wait of 30 seconds is required`——错误码中为字面量 `X` 而非 `\d+`，导致正则**恒定失配**。
  3. 另：`except BadRequest` 分支内的二次内联续传（第 1177-1184 行）捕获所有异常仅 `sleep(3)` 并继续推进 `retry`，若发生在 `retry == 2` 时遭遇瞬时网络断流或 `FloodWait`，会直接消耗掉最后一次重试并将已有数百 MB `.temp` 的任务判死为失败，与 pre-loop “网络错误不消耗重试次数”的保护语义冲突。
- **修复建议**：
  1. 在 `media_downloader.py:1010` 之前增加显式 `except (pyrogram.errors.exceptions.flood_420.FloodWait, pyrogram.errors.FloodPremiumWait) as fw_err:`，直接取 `int(getattr(fw_err, "value", 60))` 更新 `_unified_flood_wait` 并调用 `_heartbeat_sleep`，执行 `retry -= 1; continue`。
  2. 在 `except BadRequest` 内联续传（第 1177 行）对 `FloodWait` 与网络异常同样走退避 + `retry -= 1`，或直接 `continue` 交由下一轮 pre-loop 统一续传处理（消除重复实现）。
- **验证方法**：构造单测模拟 `_resume_download_from_temp` 抛出 `FloodWait(value=120)`，断言 `_unified_flood_wait["until"] >= now + 120`、调用了 `_heartbeat_sleep` 且未消耗 `retry`。
- **【修复状态】**：已修复 — `media_downloader.py` pre-loop 与 `BadRequest` 内联续传均新增显式 `except (FloodWait, FloodPremiumWait)` 直接取 `fw_err.value` 更新 `_unified_flood_wait` 并 `_heartbeat_sleep` + `retry -= 1; continue`，同时修复降级正则以兼容 `FLOOD_WAIT_X` 且为内联续传补充网络错误退避保护。

---

### F-10【P1】`_consume_one_pending()` 入队失败泄漏 `_download_result` 占位符，造成双列表错乱与 2 秒自旋

- **文件:行**：`module/bot.py:2213-2246, 2260-2269`、`module/web.py:445, 1043-1049`
- **现象**：当 `add_download_task(msg, node)` 返回 `False`（`message.empty` 或 `queue is None`）时，`_consume_one_pending()` 回滚了 `_in_queue` 并在 `finally` 将存储状态还原为 `pending`，但**未清理第 2213 行已写入的 `_download_result` 占位符**。后果：
  1. 「下载中」页永久残留一条 `获取文件信息中...`（0%）；
  2. 「待下载」页因 `web.py:1043-1049` 检测到 `_download_result` 中有未完成条目而将该任务隐藏；
  3. `_pending_consumer_loop` 每 2 秒重复认领该队头任务并失败放回，形成自旋。
- **修复建议**：将 `ensure_placeholder()` 移至 `queued_ok` 为 `True` 之后（或在 `if not queued_ok:` 及 `except` 回滚路径调用 `delete_download_result_entry(cid, int(msg_id))`）；若因 `msg.empty` 失败应直接标记 `terminal_failed` 并移入失败列表，避免死循环。
- **验证方法**：单测中让 mock `add_download_task` 返回 `False`，断言调用 `_consume_one_pending()` 后 `_download_result` 中不存在该 `(cid, msg_id)` 占位符。
- **【修复状态】**：已修复 — `_consume_one_pending()` 将 `ensure_placeholder()` 移至 `add_download_task()` 成功之后，并在 `not queued_ok` 回滚路径清理占位符且对 `msg.empty` 直接转 `terminal_failed` 移入失败列表避免自旋。

---

### F-11【P1】前端失败列表 `source_link` 未校验 URL 协议，存在存储型 XSS 风险

- **文件:行**：`module/templates/index.html:3098-3103`
- **现象**：`failedRowHtml()` 直接将 `t.source_link` 经 `esc()` 转义后填入 `<a href="${esc(t.source_link)}" target="_blank" rel="noopener">`。
- **根因**：`esc()` 仅转义 `&<>"'`，不阻止 `javascript:alert(1)` 等危险协议。若 `download_history.json` / `tgdown_tasks.source_link` 中混入恶意链接（例如从外部导入或历史异常数据），用户点击后即在 WebUI 同源下执行任意脚本，可直接调用受同源 CSRF 放行的 `/delete_task?delete_file=true`、`/clear_completed` 等破坏性接口。
- **修复建议**：新增 `safeHttpUrl(u)` 校验函数，仅当 `/^https?:\/\//i.test(String(u || '').trim())` 时才渲染 `<a href="...">`，否则仅以纯文本 `<span>` 展示。
- **验证方法**：在 mock 失败项中注入 `source_link: "javascript:alert(1)"`，确认页面不渲染 `javascript:` `<a>` 链接且点击无脚本执行。
- **【修复状态】**：已修复 — `module/templates/index.html` 新增 `safeHttpUrl(u)` 仅允许 `http(s)://` 渲染 `<a href="..." rel="noopener noreferrer">`，其余协议降级为纯文本 `<span>` 展示。

---

### F-12【P2】前端多处并发竞态与状态泄漏（弹窗串数据、轮询无锁乱序、已选集合泄漏、全局暂停误报成功）

- **文件:行**：
  - `module/templates/index.html:3340-3374`（删除弹窗 `/check_file_exists` 竞态）
  - `module/templates/index.html:2733-2781, 2960-3045`（`pollPendingRefresh` / `fetchPending` / `loadMoreCompleted` / `pollCompletedCount` 乱序覆盖）
  - `module/templates/index.html:2664-2728, 2845-2857, 3113-3124, 3159-3185`（`state.selected` 未随列表刷新清理）
  - `module/templates/index.html:3211-3224`（`toggleGlobalPause()` 未检查 `res.ok`）
- **现象与根因**：
  1. **删除弹窗串数据**：点击删除已完成任务 A 后迅速按 Esc 关闭并点删除任务 B，若 A 的 `/check_file_exists` 响应晚到，因缺少请求序号/目标 ID 校验，会直接覆盖任务 B 弹窗中的 `filename`/`filePath`/`fileExists`/`deleteFile` 并解锁确认按钮，存在误删本地文件的风险。
  2. **轮询与重置乱序覆盖**：`pollPendingRefresh()` 与 `pollCompletedCount()` 均无 `inFlight` 锁；`fetchPending(true)` 直接置 `state.pendingLoading = false` 且无代际计数，旧请求晚到会将已移除项写回；`loadMoreCompleted()` 仅校验 `reqSearch`，在清空已完成记录后旧请求晚到仍会把已清空记录写回页面。
  3. **已选集合泄漏**：任务完成或状态流转消失后，`state.selected` 从未剔除已不存在的 ID；当列表变空时，底部批量操作栏仍悬浮显示「已选 N 项」。
  4. **全局暂停误报成功**：`toggleGlobalPause()` 未判断 `res.ok`，后端返回 403/500 JSON 时因响应文本不等于 `'pause'`，强行将 `state.isDownloading` 改为 `false` 并弹成功 Toast。
- **修复建议**：
  1. 为 `openDeleteModal`、`fetchPending` / `pollPendingRefresh`、`loadMoreCompleted` / `pollCompletedCount` 引入单调递增的请求代际号（`seq`）及 `inFlight` 锁，丢弃过期响应。
  2. 在 `renderActive` / `renderPending` / `renderFailed`（及非分页清空后）按当前可见列表剪枝 `state.selected`（或在 `updateBatchBar` 中对非分页列表做同步裁剪）。
  3. `toggleGlobalPause()` 校验 `res.ok` 且响应体严格属于 `'pause'`/`'continue'`，否则报错并回拉真实状态。
- **验证方法**：用浏览器 DevTools Network 限速分别复现：① 快速切换两个已完成项删除弹窗；② 勾选下载中任务待其完成观察批量栏自动消失；③ 拦截 `/set_download_state` 返回 403 验证弹出错误 Toast 且按钮状态不翻转。
- **【修复状态】**：已修复 — `index.html` 为删除弹窗与待下载/已完成拉取及轮询新增 `seq` 代际号与 `inFlight` 锁丢弃过期响应，新增 `pruneSelectedForTab()` 在列表渲染时自动剪枝 `state.selected`，并让 `toggleGlobalPause()` 严格校验 `res.ok` 与响应体 `'pause'`/`'continue'`。

---

### F-13【P2】双后端查询/搜索/分页/暂停/重试存在多处语义偏差与性能隐患

- **文件:行**：
  - `module/storage/pg_backend.py:1301-1307` vs `module/storage/file_backend.py:934-936`（`list_completed` 搜索）
  - `module/storage/file_backend.py:899, 946, 968` & `module/web.py:1121-1124` vs `module/storage/pg_backend.py:1243, 1320, 1368`（负 `offset`）
  - `module/storage/file_backend.py:623-685, 692-739, 831-880` vs `module/storage/pg_backend.py:807, 950, 1128-1200`（`pause_task` / `is_paused` / 终态清暂停）
  - `module/web.py:839-849, 910-930` vs `module/web.py:867`（PG 重试未校验 `chat_id`/`message_id`）
  - `module/web.py:1031` & `module/task_store.py:113`（`/get_pending_list` 未下推 PG 分页）
- **现象与根因**：
  1. **搜索语义不一致**：PG `list_completed` 直接拼接 `f"%{q}%"` 进 `ILIKE`，**未转义 `%`、`_`、`\`**，搜索文件名中极为常见的 `_` 会匹配全部已完成记录；且 PG 搜索含目录前缀的 `file_name`/`save_path`（搜索 `"downloads"` 命中全表），而 File 后端仅搜索 `os.path.basename` 的字面子串。
  2. **负 `offset` 行为不一致**：PG 对所有分页做了 `max(0, int(offset))`，而 File 后端与 `web_get_pending_list` 未钳制负数，传入 `offset=-5` 时 Python 负切片返回空或错位结果。
  3. **暂停契约不一致**：File `pause_task()` 对任意不存在或已完成的 ID 都写入 `_paused` 并返回 `True`（PG 返回 `False`）；File `is_paused()` 不做别名解析（以 `chat_id_msg_id` 暂停后查 `is_paused(str(task_id))` 在 PG 为 `True`、在 File 为 `False`）；File `mark_completed()` 与 `mark_failed()` 不清理 `_paused`（PG 均置 `is_paused=FALSE`）。
  4. **PG 重试缺字段产生永久僵尸待下载**：若历史迁移的失败记录 `message_id IS NULL`，PG `/retry_task` 无条件将其置为 `pending`，但 `claim_next_pending()`（`pg_backend.py:678` `AND message_id IS NOT NULL`）永不认领，任务永久滞留待下载队列。
  5. **PG 待下载分页未下推**：`/get_pending_list` 每 5 秒轮询调用 `get_pending_tasks()`（`limit=0` 全表拉取）再在 Python 切片，当队列有上千条记录时持续产生全量序列化与网络开销。
- **修复建议**：
  1. PG `list_completed` 转义 `\`/`%`/`_` 并加 `ESCAPE '\'`，且对 `file_name`/`save_path` 提取 basename（如 `regexp_replace(save_path, '^.*/', '')`）与 File 保持一致。
  2. `file_backend.py` 与 `web.py` 统一 `offset = max(0, int(offset))`。
  3. File `mark_completed`/`mark_failed` 清理对应暂停键；`is_paused` 对齐别名解析；`pause_task` 校验存在未完成任务（或显式记录差异）。
  4. `pg_backend.retry_failed()` 增加 `AND chat_id <> 0 AND message_id IS NOT NULL AND message_id > 0` 门禁。
  5. `/get_pending_list` 仅在内存中过滤少量 `_download_result` 活跃项，结合 `storage.list_pending(offset, limit)` 下推分页。
- **验证方法**：在 `StorageContractMixin` 中补充 `_` 字符搜索、`offset=-1`、`pause_task` 后按 `task_id` 查 `is_paused`、`message_id=None` 失败项拒绝重试等跨后端对比用例。
- **【修复状态】**：已修复 — PG `list_completed` 已转义通配符并按 basename 搜索、`retry_failed` 增补 `chat_id/message_id` 门禁；File 后端与 `web.py` 统一钳制负 `offset`，File 终态清暂停且 `is_paused` 对齐别名解析；`/get_pending_list` 已下推分页至 `storage.list_pending`。

---

### F-14【P2】`Dockerfile` 运行时阶段缺少 `tzdata`，导致 `TZ=Asia/Shanghai` 静默失效并与 PG 时区偏差 8 小时

- **文件:行**：`Dockerfile:16-29`、`docker-compose.yaml:13`、`module/storage/migrations/001_init.sql:20`、`module/storage/pg_backend.py:127, 401`、`module/storage/file_backend.py:373`
- **现象**：`docker-compose.yaml` 配置了 `TZ=Asia/Shanghai`，PG 会话也设置 `-c timezone=Asia/Shanghai`，但 `Dockerfile` 第二阶段基于 `python:3.11.9-alpine` 未安装 `tzdata`。
- **根因**：Alpine 官方镜像默认不包含 `/usr/share/zoneinfo`，musl libc 在缺少 zoneinfo 时会静默回退到 UTC。容器内 Python 的 `time.strftime("%m%d")`（生成 `MMDD-N` 编号与启动日计数同步）以及 `web.py` 的 `datetime.fromtimestamp()` 展示时间均按 UTC 输出，每天北京时间 00:00–08:00 会与 PG 时区和用户本地日期差 1 天 / 8 小时。
- **修复建议**：在 `Dockerfile` 的 `runtime` 阶段补充 `RUN apk add --no-cache tzdata`（若启用 rclone 同步 HTTPS 远端，同时确认 `ca-certificates` 是否需一并安装）。
- **验证方法**：构建镜像后执行 `docker run --rm -e TZ=Asia/Shanghai <image> python -c "import time; print(time.tzname, time.strftime('%Y-%m-%d %H:%M:%S %z'))"`，确认输出 `CST` 与 `+0800`。
- **【修复状态】**：已修复 — `Dockerfile` 的 `runtime` 阶段已添加 `RUN apk add --no-cache tzdata ca-certificates`，确保 `TZ=Asia/Shanghai` 生效且 rclone HTTPS 证书可用。

---

### F-15【P2】Flask 工作线程无锁直接修改事件循环持有的 `OrderedDict` 与 `set`

- **文件:行**：`module/web.py:807, 1142`、`module/bot.py:229-232, 729-743, 1964, 1983, 2024`
- **现象**：`web_batch_delete` 与 `web_remove_pending` 在 Flask 请求线程内直接调用 `cleanup_pending_task_memory(tid)`，无锁执行 `_bot._cached_messages.pop(...)`（`OrderedDict`）和 `_bot._in_queue.discard(...)` / `_bot._consuming.discard(...)`（`set`），而 asyncio 主线程同时在 `cache_message`（`OrderedDict.popitem`）和 `_consume_one_pending`（`set(_bot._in_queue)`）中迭代和修改同一容器。
- **根因**：未通过 `runtime.call_soon_threadsafe(...)` 将清理操作切回主事件循环线程。高频批量删除与 pending 消费并发时可能触发 `RuntimeError: OrderedDict mutated during iteration` 或集合竞态。
- **修复建议**：在 `web.py` 中优先使用 `runtime.call_soon_threadsafe(cleanup_pending_task_memory, tid)`，仅在事件循环未运行时回退同步调用。
- **验证方法**：压测脚本在双线程中高频交替调用 `cache_message` / `set(_bot._in_queue)` 与 `cleanup_pending_task_memory`，切换为 `call_soon_threadsafe` 后零异常。
- **【修复状态】**：已修复 — `module/web.py` 中 `web_batch_delete` 与 `web_remove_pending` 均改为优先经 `runtime.call_soon_threadsafe(cleanup_pending_task_memory, ...)` 切回主事件循环线程，仅在事件循环未运行时回退同步调用。

---

## 二、确认无问题项

以下关键改动经逐行核验，确认实现正确、逻辑闭环：

1. **存储层旁路检查（范围 2）**：全仓扫描 `bot_tasks.json`、`download_history.json`、`paused_tasks.json`、`task_counter.json`、`json.load`/`json.dump`，除 `module/storage/file_backend.py`、`scripts/migrate_json_to_pg.py`、`scripts/test_storage_backends.py` 与 `run_local.py`（开发 mock）外，业务代码（`media_downloader.py`、`module/bot.py`、`module/web.py`、`module/download_stat.py`、`module/task_store.py`）已全部收敛至 `module.storage`，无绕过存储层直接读写 4 份 JSON 的残留。
2. **默认 `file` 后端零 `psycopg` 强依赖（范围 1 / 7）**：`module/storage/__init__.py:80-81` 与 `pg_backend.py:70-90` 均严格惰性导入 `psycopg` / `psycopg_pool`，默认 `backend=file` 不加载驱动，启动失败策略 `fail_fast`（2s/4s/8s 退避 + 脱敏日志）与 `fallback_file` 逻辑正确。
3. **`complete_bot_task()` 不再污染已完成历史（范围 1 / 2）**：`pg_backend.py:916-926` 与 `file_backend.py:687-690` 语义一致，仅删除活跃任务行，绝不写入 `status='completed'`；已完成记录仅在 `media_downloader.py:705` 文件校验和归位成功后经 `record_completed_download()` → `mark_completed()` 写入。
4. **`_consume_one_pending()` 认领临界区锁（范围 5）**：`module/bot.py:1915-1985` 通过 `_get_consume_claim_lock()` 串行化“并发守卫检查 → `asyncio.to_thread(claim_next_pending)` → `_consuming.add`”，防止多协程同时穿透并发守卫（但回队路径见 F-04）。
5. **心跳 Watchdog / 1h Zombie 兜底与静默限速重启器（范围 5）**：`download_stat.py:323-362` 维护 `composite_key` 与 `task_id` 双维度心跳；暂停等待循环（`download_stat.py:771-785`）与 `_heartbeat_sleep`（`media_downloader.py:570-580`）持续续期心跳；`bot.py:298-320` 豁免 `pending`/`_in_queue`/`_consuming` 与 1h 内有心跳的任务；`_throttle_restart_loop`（`media_downloader.py:1952-2000`）经 `runtime.record_progress()` 与 `has_active_download()` 联动 Single-Flight 重连，无冲突。
6. **`.temp` 断点保护底层补丁（范围 5）**：`module/patches/pyrogram_patches.py:166-252` 的 `handle_download_keep_temp` 仅删 0 字节空壳、非空 `.temp` 以 `r+b` 打开避免截断，仅 `StopTransmission` 返回 `None`，其余异常原样抛出；`media_downloader.py:379-468` 启动清理仅删除 0 字节或已在 `save_path` 存在 ≥ 同尺寸成品文件的 `.temp`，安全保护断点。
7. **`module/web.py` CSRF 覆盖面与路径白名单（范围 3）**：
   - 全局 `@_flask_app.before_request`（`web.py:187-212`）覆盖全部 **11 个 `POST` 写/探测端点**（无 `GET` 写端点）：
     1. `POST /set_download_state`（第 268 行）
     2. `POST /set_max_workers`（第 301 行）
     3. `POST /pause_task`（第 562 行）
     4. `POST /resume_task`（第 572 行）
     5. `POST /check_file_exists`（第 584 行）
     6. `POST /delete_task`（第 632 行）
     7. `POST /batch_delete`（第 708 行）
     8. `POST /clear_completed`（第 820 行）
     9. `POST /retry_task`（第 830 行）
     10. `POST /batch_retry`（第 897 行）
     11. `POST /remove_pending`（第 1128 行）
   - 校验优先级：`Origin` 优先于 `Referer` 优先于 `X-Requested-With: fetch`，跨源 `Origin` 无法被 `X-Requested-With` 绕过，默认端口规范化（`http:80` / `https:443`）未放宽非默认端口或跨协议匹配。
   - `_is_safe_download_file()`（`web.py:94-109`）结合 `islink` + `realpath` + `commonpath` 严格限制在 `_app.save_path` 内；`DEPLOY.md:109` 已明确无内置登录认证的定位边界。
8. **安全与部署脚本门禁（范围 6）**：
   - `scripts/deploy_whitelist.py` 严格单向白名单（39 文件，含 `runtime.py`、`patches/`、`storage/`、`001_init.sql`、`templates/`、`static/`），无 `--delete` 选项，支持 `--dry-run`，发布前默认调用 `check_secrets.py`，硬屏蔽 `config.yaml`/`data.yaml`/`docker-compose.yaml`/`sessions/`/`log/`/`temp/`。
   - `scripts/check_secrets.py --all` 实测 0 违规通过；`scripts/test_storage_backends.py:1139-1228` 对 PG 测试库具备双重门禁（导入期 `conninfo_to_dict` 解析库名强制 `*_test`/`test_*` + `TRUNCATE` 前服务端 `SELECT current_database()` 二次断言），无法误清空生产 PG 库（但本地 `./log` 污染见 F-01）。
9. **依赖瘦身与纯镜像部署路径（范围 7）**：AST 扫描全仓第三方导入仅包含 `flask`、`loguru`、`ply`、`psycopg`、`psycopg_pool`、`pyrogram`、`rich`、`ruamel`，均在 `requirements.txt` 中（`aligo` 仅在配置 `upload_adapter == "aligo"` 时按需动态导入）；`index.html` 无 Node 构建步骤、无外链 CDN，所有静态图标与 `manifest.json` 均已就位并纳入镜像与发布白名单（仅缺 `tzdata` 见 F-14）。

---

## 三、测试缺口

1. **PG 集成测试、Flask Web 测试与 Bot 并发测试在当前默认环境全部被跳过**：实测 `python scripts/test_storage_backends.py` 共 38 项中跳过 15 项（13 项 `TestPostgresBackend` + `test_m10_m12_web_csrf_cache_and_pending_resume` + `test_round41a_bot_consume_lock_and_stopped_cleanup`），建议在 CI 或 Docker 构建验证阶段强制运行完整依赖 + 独立 `*_test` PG 库套件。
2. **双后端契约测试缺口**：
   - 缺少 `retry_failed()` 之后验证 `list_pending()` 与 `claim_next_pending()` 的强契约断言（导致 F-02 漏网）。
   - 缺少“清空活跃任务后重启实例再 `next_task_id()`”测试（导致 F-03 漏网）。
   - 缺少同 `(chat_id, msg_id)` 二次 `mark_failed()` 去重测试（导致 F-08-2 漏网）。
   - 缺少 `list_completed(search="_")`、目录名搜索、`offset=-1`、`is_paused` 别名一致性测试（导致 F-13 漏网）。
   - 缺少 `migrate_json_to_pg.py` 在 `paused_tasks.json` 含纯数字旧 `task_id` 时的回归测试（导致 F-07 漏网）。
3. **运行时协作与前端回归缺口**：
   - 缺少 worker 回队并发守卫与批量任务 `TaskNode` 完整性单测（F-04）。
   - 缺少 `fetching` 期间删除任务防复活单测（F-05）与 `/remove_pending` 状态门禁/暂停清理单测（F-06）。
   - 缺少 `download_media()` 断点续传遇到真实 `FloodWait` 异常对象的单测（F-09）。
   - 缺少前端（Playwright/JSDOM）对 XSS 协议过滤、删除弹窗竞态、轮询乱序、空列表批量栏的自动化回归测试（F-11、F-12）。
