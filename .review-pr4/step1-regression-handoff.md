# 三项审计修复：回归测试交接

状态：**测试已就绪，业务修复尚未开始**。本步骤只新增测试及此交接，没有修改 `tgdl/`。

## 当前版本与授权

- 工作树：`I:\code\telegram-downloader-worktrees\kettu-telegramdownloader-8224c0e4`，分支 `kettu/telegramdownloader-icodetelegramd`。
- 测试运行时的生产代码：`7a927284c97eb4f8b1f90c83e66c32cad417d46e`；基线：`2ab8f90d40601d9833df126413ee17ececd8d6df`。开始时没有未提交修改，也没有 `.codegraph/` 索引。
- 已读原工作区 `I:\code\telegram-downloader\.review-pr4\findings.md`、`review-state.md`、`test_timeout_recheck_flood.py`、`accounts\repro_boundaries.py`。原记录及复现保留不动。
- 用户的新修复授权已替代旧记录中的只读限制；本工作流本步骤仅负责正式回归测试。

## 正式测试与修复前结果

| 文件 | 修复前结果 | 要保护的行为 |
| --- | --- | --- |
| `tests/test_timeout_recheck_flood.py` | 8 失败、2 通过 | 主/副账号 × FLOOD_WAIT/FLOOD_PREMIUM_WAIT × 短/长服务端等待；两种账号的正常复查对照通过 |
| `tests/test_parse_single_flight.py` | 5 失败、6 通过 | 切回 A 后按钮仍禁用；直接/切换后重入只提交一次；任务包装层也防重；过期 UI 回调不能启用新任务的按钮；完成、异常、取消后可重用 |
| `tests/test_default_process_env.py` | 11 失败、7 通过 | 隐式默认调用、显式默认账号路径、CLI 下载入口；文件 > 进程环境 > 打包凭据/默认值；副账号文件隔离；不把文件值写入进程环境 |

总结果：**24 failed, 15 passed in 8.99s**，pytest 退出码 **1**。无收集错误，失败均来自行为断言或现有 `Missing TELEGRAM_API_ID / TELEGRAM_API_HASH` 校验，不是依赖缺失或临时目录权限错误。

### 关键失败证据

- 超时：第一次实际 `MediaIdleTimeout` 后复查抛限流，`media_timeout_retry` 返回 `[]`；正确断言要求有一条已计轮次的记录。正常复查对照已完整走完 1 小时 / 6 小时 / 24 小时退避、第四轮停止和重开数据库后保持停止。
- 解析：A → B → A 后按钮实际变成 `normal`，预期 `disabled`；两种重入路径实际都提交两个任务，预期一个；旧的结束回调也会启用尚在运行的新解析按钮。
- 配置：仅进程环境配置凭据时默认/显式默认/CLI 均抛缺少凭据；文件仅含凭据时环境中的手机号等配置丢失；文件只有 API ID 时错误地选用了打包凭据整对；只有环境代理及打包凭据时代理被忽略。

## 重跑方法

工作树没有自己的 `.venv`，本次使用原工作区的 `.venv\Scripts\python.exe`（pytest 9.2.0、Telethon 1.46.0），但当前目录和导入的项目代码都是本工作树。从本工作树运行：

```powershell
& I:\code\telegram-downloader\.venv\Scripts\python.exe -B -m pytest -q -p no:cacheprovider tests/test_timeout_recheck_flood.py tests/test_parse_single_flight.py tests/test_default_process_env.py --basetemp=.review-pr4/step1-red-20261201a --tb=short
```

上面的 basetemp 已用过；后续运行请换成**尚不存在**的目录名。原始输出在本工作树 `.review-pr4/step1-red.txt`（本地忽略，不纳入提交）；此文记录可随提交传递的结果。没有运行全仓测试，也没有重跑旧审计中未受影响的测试。

## 给“修复三个问题”步骤

1. **超时先记住，再复查。** 两个 worker 都必须保留已经发生的超时；复查限流不应丢轮次，也不能因为改走 `finish_media_timeout` 就丢掉服务端等待。新测试保留真实下载重试包装、复查、worker finalizer、SQLite，仅替换媒体传输和 Telegram 元数据响应；长等待用 100000 秒，超过所有既有超时退避。每轮检查 `pending_for_peer` 和 `try_claim` 在两个等待都到期前拒绝、到期后允许，第四轮永久停止。不要将旧审计复现中“零记录才通过”的断言复制回来。
2. **同一个解析只准一个所有者。** 按真实 Future 状态管理按钮，同时覆盖 `on_parse` 和 `_run_task` 两条调用路径，拒绝时关闭未提交的协程；取消/异常要释放运行状态。切换账号照常可用。新测试用真实协程、真实 `_run_task`/`on_parse`、真实 `write_catalog` 写两个输出格式；只替换线程/Tk 调度及联网解析。它不是实际 Telegram 扫描或桌面视觉验收。
3. **恢复旧默认入口，保留新账号隔离。** 已用 `git show` 核对基线：`.env` 的显式值覆盖进程环境，然后才考虑打包凭据；缺少某个文件键时允许默认账号从环境补齐。当前 GUI 恢复 Session 会显式传默认账号 `env_path/session_path`，CLI 使用无参数 `load_settings()`，两种都要恢复。副账号及 `resolve_api_credentials({})` 的显式字典仍不得借用进程配置。`MONITOR_AUTO_THROTTLE` 不属于基线环境输入，继续保持已有的账号文件显式启用规则。

完成修复后让这三个文件全部通过，再做受影响的既有测试；后续工作流另有独立复核步骤。本步骤没有尝试生产修复，尚无“修复后通过”的结果。

## 范围与后续记录

- **用户决定不处理**：图片排队后被换成视频的主账号行为；用错账号扫码后的重试恢复。两项都不是本次合并阻塞，登录以 Session 正确为准。
- 不扩展副账号高级优先级功能。
- 最终修复/复核步骤应更新审计处理状态及报告 `kettu://artifact/art_01M8NJN0EKBVC5XNWV0MYJSTKZ`，保留上述两项用户决定；旧记录中的历史只读阶段不要当成当前授权。
- 全部验证均为离线模拟；没有读取用户凭据、连接 Telegram 或进行真实双账号长跑。
