# 三项审计修复交接

## 结果与差异入口

三项修复已落地，待独立复核。查看本步提交，或比较 `e655ad504c562f81fd1070b406f1be172cafe88a..HEAD`。本步开始时无未提交修改；没有重置工作树或改动其他人的工作。

当前交接是第二轮：从 `c9ebae959e0c72aed4ccb2d5e767637013332931` 补修独立复核发现的无赋值键兼容问题；第二轮开始时也无未提交修改。本轮仅改 `tgdl/config.py`、`tests/test_default_process_env.py` 和三份审计记录，未改超时、解析代码。

生产改动仅在 `tgdl/gui.py`、`tgdl/multi_runtime.py`、`tgdl/history.py`、`tgdl/config.py`。

### 超时轮次和限流等待一起保留

- 两个 worker 先置媒体超时标记，再 await 元数据复查。复查抛原始 FLOOD_WAIT / FLOOD_PREMIUM_WAIT 时，finally 仍计入超时；复查确认消息不可读取时仍走原 unreadable 路径。
- `finish_media_timeout(..., cooldown=0)` 新增可选参数，不改变既有调用。有效租约的释放、轮次和账号私有等待在一个 SQLite 事务中保存；过期租约不能写入。
- 不用较短的超时退避替换服务端等待。队列查询和领取同时检查两份等待，第四轮保持停止；账号私有等待不禁止其他账号原有的首轮备用尝试，备用超时仍属于同一轮。

### 解析只允许一个未完成的操作

- `_button_tasks` 以 Future 跟踪 `_run_task` 管理的操作；`on_parse` 和 `_run_task` 分别防重，未提交协程会关闭。
- 切换账号照常进行，按钮由所选账号和实际任务状态恢复。完成回调只释放自己拥有的记录，旧回调不会启用新任务的按钮。
- 完成、异常、取消和提交失败后均可再用。未改动 parser 的输出格式和覆盖语义；阻止同一 GUI 解析操作产生两个并行写入者。

### 恢复旧默认配置输入，保留隔离

- 已用 `git show 2ab8f90:tgdl/config.py` 核对基线：有赋值的文件键覆盖进程环境，合并后凭据不足才使用打包整对凭据。无赋值的 `KEY` 不做覆盖，显式 `KEY=` 则覆盖为空。
- `_account_env` 只在实际默认 ENV_PATH（含显式传入的相同路径）补入旧环境键；其他账号只读文件。所有合并均在私有字典进行，不修改 os.environ，也不做 dotenv 插值。
- 无参 `load_settings()`、默认凭据发现、显式默认路径的已保存 Session 恢复、原 CLI 入口全部保留。
- `read_env_values` 对默认账号也反映同一组有效输入，避免 GUI 登录仍拒绝环境凭据，或登录记住手机号时用空 GUI 默认值盖掉有效凭据和代理。副账号表单仍只读自己的文件。
- `MONITOR_AUTO_THROTTLE` 是后加的账号显式开关，不从进程环境继承。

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

独立复核步骤检查第二轮提交及前一候选的有效证据，决定是否通过并更新报告最终状态。报告 ID：`art_01M8NJN0EKBVC5XNWV0MYJSTKZ`，目前第 6 版保持“已修，待独立复核”，通过后再做最终更新。

未验证真实 Telegram 双账号同时运行、真实限流等待、代理故障、实际媒体传输及长跑；离线断言不代表上述验证通过。Tk 只检查解析按钮交互，不代表完整桌面视觉验收。

两项**用户决定不处理**继续关闭：图片排队后变成视频；错账号扫码后的重试恢复（登录以 Session 正确为准）。两项均不应恢复成合并阻塞。不扩展副账号高级优先级功能。

按本步指定分支要求提交源码、测试和这些记录后交接；不推送、创建 PR 或发布。原工作区的旧审计脚本与证据保留不动。
