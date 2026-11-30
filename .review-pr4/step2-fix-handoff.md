# 三项审计修复交接

## 结果与差异入口

三项修复已落地，待独立复核。查看本步提交，或比较 `e655ad504c562f81fd1070b406f1be172cafe88a..HEAD`。本步开始时无未提交修改；没有重置工作树或改动其他人的工作。

当前交接是第三轮：开始版本 `25e4e70d945747bf3ffc2c12bf5965743dbf4658`（包含候选 `866f36c` 的独立复核记录），开始时无未提交修改。当前补修差异见 `25e4e70..HEAD`；本轮未改解析代码。第二轮从 `c9ebae959e0c72aed4ccb2d5e767637013332931` 补齐无赋值键边界的记录保留在下文。

三轮累计生产改动在 `tgdl/gui.py`、`tgdl/multi_runtime.py`、`tgdl/history.py`、`tgdl/config.py`、`tgdl/accounts_gui.py`、`tgdl/accounts.py`。

### 超时轮次和限流等待一起保留

- 两个 worker 先置媒体超时标记，再 await 元数据复查。复查抛原始 FLOOD_WAIT / FLOOD_PREMIUM_WAIT 时，finally 仍计入超时；复查确认消息不可读取时仍走原 unreadable 路径。
- `finish_media_timeout(..., cooldown=0)` 新增可选参数，不改变既有调用。有效租约的释放、轮次和账号私有等待在一个 SQLite 事务中保存；过期租约不能写入。
- 不用较短的超时退避替换服务端等待。队列查询和领取同时检查两份等待，第四轮保持停止；账号私有等待不禁止其他账号原有的首轮备用尝试，备用超时仍属于同一轮。
- 第三轮将两个 worker 的实际 `server_wait` 与通用失败 `cooldown` 分开，超时记账只接收真实 FLOOD 等待。正常复查的第四轮停止后，手动重试可立即领取；有真实限流时仍须等待到期，不修改手动重试本身的等待记录。

### 解析只允许一个未完成的操作

- `_button_tasks` 以 Future 跟踪 `_run_task` 管理的操作；`on_parse` 和 `_run_task` 分别防重，未提交协程会关闭。
- 切换账号照常进行，按钮由所选账号和实际任务状态恢复。完成回调只释放自己拥有的记录，旧回调不会启用新任务的按钮。
- 完成、异常、取消和提交失败后均可再用。未改动 parser 的输出格式和覆盖语义；阻止同一 GUI 解析操作产生两个并行写入者。

### 恢复旧默认配置输入，保留隔离

- 已用 `git show 2ab8f90:tgdl/config.py` 核对基线：有赋值的文件键覆盖进程环境，合并后凭据不足才使用打包整对凭据。无赋值的 `KEY` 不做覆盖，显式 `KEY=` 则覆盖为空。
- `_account_env` 只在实际默认 ENV_PATH（含显式传入的相同路径）补入旧环境键；其他账号只读文件。所有合并均在私有字典进行，不修改 os.environ，也不做 dotenv 插值。
- 无参 `load_settings()`、默认凭据发现、显式默认路径的已保存 Session 恢复、原 CLI 入口全部保留。
- `read_env_values` 对默认账号也反映同一组有效输入，避免 GUI 登录仍拒绝环境凭据。第三轮补齐读写区分：GUI 部分保存只写用户修改的字段，不把有效输入整体固化；新增账号复制默认值时使用文件输入。副账号表单仍只读自己的文件。
- `MONITOR_AUTO_THROTTLE` 是后加的账号显式开关，不从进程环境继承。

## 第三轮补修与验证

### 保存只写改动，环境轮换仍生效

`update_env(..., partial=True)` 是显式选择的部分写入，保留旧完整调用的凭据/手机号/下载目录默认值契约；字面编码、注释、换行、原子替换及写入前回读校验沿用原实现。空改动不创建或重写文件。

- GUI 登录记住手机号仅写 `TELEGRAM_PHONE`，不落盘进程 API Hash 或代理密码。
- 目录、并发/下载设置和两个设置窗口只写实际改动；显式保存凭据仅写用户提供的 API ID/Hash，不附带其他有效配置。
- `AccountRegistry.add` 通过 `read_env_values(..., include_process=False)` 复制文件中保存的默认值，不把进程秘密复制到新账号文件；运行时读取默认仍包含进程输入。
- `_account_env` 只裁剪进程来源的 `DOWNLOAD_DIR`、`TEMP_DOWNLOAD_DIR`、`SOCKS5_USERNAME`，随后叠加字面文件值。文件路径/用户名和所有来源密码不裁剪，不修改 os.environ。

新测试 `tests/test_config_partial_save.py` 检查无参/显式默认路径的空白和带空白输入、默认/副账号的文件字面值、真实 GUI 保存入口的实际落盘键，以及环境轮换后的重新加载。还检查未改动字段不写入、新账号不复制进程秘密。既有登录测试增强为检查真实 remember 回调落盘键并轮换环境；配置写入测试检查部分保存保留原字段和 CRLF，不添加隐式核心字段。

### 无 FLOOD 可立即手动重试，有 FLOOD 等到期

`tests/test_timeout_recheck_flood.py` 保留真实重试包装、复查、两种 worker 和 SQLite，以及 1 小时 / 6 小时 / 24 小时和第四轮停止断言。新增在第四轮后立即重开数据库、手动重试：无 FLOOD 当时即可领取；两种 FLOOD 的 120 秒和 100000 秒等待在到期前仍拒绝，到期时允许。停止记录仍经未来 30 天查询保持停止；该检查仅传查询时间，不推进手动重试时钟。

### 本轮运行记录

解释器均为原仓库虚拟环境；以下命令从本工作树执行，每次使用新的 basetemp，禁用 pytest 缓存。修复前：

```powershell
& I:\code\telegram-downloader\.venv\Scripts\python.exe -B -m pytest -q -p no:cacheprovider tests/test_config_partial_save.py tests/test_default_process_env.py::test_gui_default_login_and_remember_phone_keep_effective_process_settings tests/test_timeout_recheck_flood.py -k 'not longer and not flood-short and not premium-short' --basetemp=.review-pr4/step2-round3-red-20261201a --tb=short
```

结果：**13 failed, 2 passed, 8 deselected in 4.87s**，退出码 1。失败为 4 个进程空白、6 个 GUI 部分保存、1 个手机号保存、2 个无 FLOOD 手动重试；两个文件字面值对照通过。

修复后操作路径（最后新增的账号复制用例单独运行于下方）：

```powershell
& I:\code\telegram-downloader\.venv\Scripts\python.exe -B -m pytest -q -p no:cacheprovider tests/test_config_partial_save.py tests/test_default_process_env.py::test_gui_default_login_and_remember_phone_keep_effective_process_settings tests/test_timeout_recheck_flood.py --basetemp=.review-pr4/step2-round3-paths-20261201a --tb=short
```

结果：**23 passed in 17.46s**，退出码 0。

```powershell
& I:\code\telegram-downloader\.venv\Scripts\python.exe -B -m pytest -q -p no:cacheprovider tests/test_default_process_env.py tests/test_config_env.py tests/test_default_env_migration.py tests/test_multi_account.py tests/test_main_account_switch.py tests/test_accounts_gui_consistency.py tests/test_monitor_worker.py tests/test_unified_login_dialog.py tests/test_media_retry.py --basetemp=.review-pr4/step2-round3-related-20261201a --tb=short
```

结果：**116 passed in 9.36s**，退出码 0。覆盖配置读写旧调用、bare KEY/KEY=、CLI、账号隔离、保存原子失败、并发设置、账号设置与登录相邻入口。原监控设置测试的写入 mock 改为接受并检查部分保存，真实文件保留由新测试验证。

```powershell
& I:\code\telegram-downloader\.venv\Scripts\python.exe -B -m pytest -q -p no:cacheprovider tests/test_throttle_workers.py::test_long_media_flood_keeps_claim_in_account_cooldown --basetemp=.review-pr4/step2-round3-flood-20261201a --tb=short
```

结果：**4 passed in 2.51s**，退出码 0；两账号 × 两种限流，非超时路径原有等待不变。

最后补齐新增账号只复制文件值的相邻路径后：

```powershell
& I:\code\telegram-downloader\.venv\Scripts\python.exe -B -m pytest -q -p no:cacheprovider tests/test_config_partial_save.py::test_new_account_copies_saved_defaults_not_process_secrets tests/test_multi_account.py tests/test_main_account_switch.py::test_dropdown_adds_and_selects_account_without_changing_active_account --basetemp=.review-pr4/step2-round3-copy-20261201a --tb=short
```

结果：**18 passed in 1.43s**，退出码 0。新增的 file-only 参数不改变既有运行时读取默认值。各次检查有重叠，不相加；没有重跑解析和未改动场景，也没有执行全仓测试。已核对的旧证据保留。本步自建临时目录不纳入提交，重跑请使用尚不存在的 basetemp。

## 第二轮补修与验证

独立复核指出：`_file_env` 把 python-dotenv 对无赋值行返回的 None 转成了空串，导致默认环境凭据丢失或并发值报错。已核对本地依赖 `dotenv/main.py:97-108`：基线所用 `load_dotenv(override=True)` 只写入非 None 的值。

修复仅在文件读取层过滤 None，保留所有字符串（包括空串）及 `interpolate=False`。因此默认账号的无赋值键不遮住环境值，显式空值仍覆盖；副账号不因此获取环境配置，无赋值键使用设置默认值。合并仍只在字典中发生，未写进程环境。

正式测试新增 15 项：无参/显式默认路径 × API ID/API Hash/MEDIA_CONCURRENCY 的无赋值及显式空值对照，副账号无赋值凭据/设置隔离，以及 CLI 原下载入口的无赋值配置。默认凭据发现与 GUI 预填也在无赋值测试内检查。

修复前：

```powershell
& I:\code\telegram-downloader\.venv\Scripts\python.exe -B -m pytest -q -p no:cacheprovider tests/test_default_process_env.py -k 'valueless or explicit_empty_default' --basetemp=.review-pr4/step2-round2-red-20261201a --tb=short
```

结果：**8 failed, 7 passed, 19 deselected in 1.52s**，退出码 1。失败是无赋值凭据/并发的正确行为断言；显式空值和凭据隔离对照已通过。

修复后，只运行受影响的配置相关回归：

```powershell
& I:\code\telegram-downloader\.venv\Scripts\python.exe -B -m pytest -q -p no:cacheprovider tests/test_default_process_env.py tests/test_config_env.py tests/test_default_env_migration.py tests/test_multi_account.py --basetemp=.review-pr4/step2-round2-green-20261201a --tb=short
```

结果：**65 passed in 1.79s**，退出码 0；包括既有字面值、文件优先级、显式空值、MONITOR_AUTO_THROTTLE、迁移和进程不污染检查。`git diff --check` 通过。本轮不重复运行未改动的超时/解析有效证据，也不将本轮和首轮重叠测试相加。

## 首轮正式验证（c9ebae9，保留证据）

全部从本工作树运行，解释器 `I:\code\telegram-downloader\.venv\Scripts\python.exe`；无真实网络或用户凭据。

### 首轮三组回归：42 通过

```powershell
& I:\code\telegram-downloader\.venv\Scripts\python.exe -B -m pytest -q -p no:cacheprovider tests/test_timeout_recheck_flood.py tests/test_parse_single_flight.py tests/test_default_process_env.py --basetemp=.review-pr4/step2-final-regressions-20261201a --tb=short
```

结果：**42 passed in 18.02s，退出码 0**。包括主/副账号 × 两种限流 × 120 秒 / 100000 秒等待、正常复查四轮停止；A→B→A、防重和真实两种清单输出、完成/错误/取消重用、过期回调、提交失败恢复；默认/显式默认/CLI、文件覆盖、空值、字面值、副账号隔离、进程不污染和 GUI 登录保存。

`test_rendered_tk_parse_button_tracks_task_across_account_switches` 实际创建 Tk/ttk 按钮，调用 invoke 和 update，检查切换时禁用、拒绝重复、结束后启用并可再运行；此环境已执行通过，无跳过。

### 相关检查：132 项通过（分次运行）

```powershell
& I:\code\telegram-downloader\.venv\Scripts\python.exe -B -m pytest -q -p no:cacheprovider tests/test_timeout_recheck_flood.py tests/test_parse_single_flight.py tests/test_default_process_env.py tests/test_media_retry.py tests/test_download_lease_fence.py tests/test_throttle_workers.py tests/test_unreadable_monitor.py tests/test_monitor_worker.py tests/test_config_env.py tests/test_default_env_migration.py tests/test_multi_account.py tests/test_cli_login.py tests/test_main_account_switch.py tests/test_saved_session_restore.py tests/test_secondary_session_restore.py tests/test_unified_login_dialog.py tests/test_parser_catalog_only.py --basetemp=.review-pr4/step2-targeted-20261201a --tb=short
```

该次结果：**172 passed / 1 failed in 39.41s，退出码 1**。失败仅为新加 `test_timeout_server_wait_is_account_private_and_survives_alternate_and_restart` 错将 DownloadHistory 用作上下文管理器；产品代码未失败。改为既有 `closing` 用法后单独重跑：

```powershell
& I:\code\telegram-downloader\.venv\Scripts\python.exe -B -m pytest -q -p no:cacheprovider tests/test_media_retry.py::test_timeout_server_wait_is_account_private_and_survives_alternate_and_restart --basetemp=.review-pr4/step2-backoff-20261201a --tb=short
```

结果：**1 passed in 0.14s，退出码 0**。该项还检验等待跨数据库重开持久化、其他账号可备用、过期租约不可延长等待。其余 172 项证据继续有效；其中 41 项与最终正式三组回归重叠，相关检查净计 132 项，不把这些运行结果相加冒充单次全绿运行。

此外，默认 GUI 环境凭据的新增边界测试曾在未修 read_env_values 时以“process credentials must allow default login”失败（1 failed / 18 deselected），修复后 19 个环境回归全部通过，且已进入最终 42 项结果。

`git diff --check` 通过。没有运行全仓测试或重跑旧审计中未受影响的检查。重跑 basetemp 应使用尚不存在的目录；本步自行生成的临时数据库/模拟文件不纳入提交。

## 下一步与真实环境边界

独立复核步骤检查第三轮提交（`25e4e70..HEAD`）及前面候选的有效证据，决定是否通过并更新报告最终状态。报告 ID：`art_01M8NJN0EKBVC5XNWV0MYJSTKZ`，目前第 6 版保持“已修，待独立复核”，通过后再做最终更新。

未验证真实 Telegram 双账号同时运行、真实限流等待、代理故障、实际媒体传输及长跑；离线断言不代表上述验证通过。Tk 只检查解析按钮交互，不代表完整桌面视觉验收。

两项**用户决定不处理**继续关闭：图片排队后变成视频；错账号扫码后的重试恢复（登录以 Session 正确为准）。两项均不应恢复成合并阻塞。不扩展副账号高级优先级功能。

按本步指定分支要求提交源码、测试和这些记录后交接；不推送、创建 PR 或发布。原工作区的旧审计脚本与证据保留不动。
