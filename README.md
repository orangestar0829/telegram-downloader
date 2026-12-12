# Telegram 媒体下载器（TGD）

用自己的 Telegram 账号保存频道和群组里的图片、视频与 GIF。可以按消息链接下载、浏览后挑选文件，或让多个账号分别监控频道。

[Windows 下载](#下载安装) · [首次使用](#快速开始) · [多频道监控](#多频道监控) · [备份与升级](#备份与升级) · [源码与命令行](#从源码运行)

## 下载安装

Windows x64 用户任选一个 [v2.1.0 正式版](https://github.com/orangestar0829/telegram-downloader/releases/tag/v2.1.0) 下载包，无需另装 Python。

| 下载 | 如何启动 | 程序数据目录 |
| --- | --- | --- |
| [安装版 EXE](https://github.com/orangestar0829/telegram-downloader/releases/download/v2.1.0/TelegramDownloader-Setup-2.1.0.exe) | 安装后从开始菜单打开 | `%LOCALAPPDATA%\TelegramDownloader` |
| [便携版 ZIP](https://github.com/orangestar0829/telegram-downloader/releases/download/v2.1.0/TelegramDownloader-2.1.0-portable-win64.zip) | 完整解压，运行 `TelegramDownloader.exe` | 程序旁的 `data/` |

[校验值 SHA256SUMS.txt](https://github.com/orangestar0829/telegram-downloader/releases/download/v2.1.0/SHA256SUMS.txt) · [所有版本](https://github.com/orangestar0829/telegram-downloader/releases)

> **从旧版升级？** 先退出旧版并[备份整个数据目录](#备份与升级)。便携版首次启动可能导入同一 Windows 用户下安装版的默认账号和历史，换个解压目录并不能隔离账号。

## 快速开始

1. 如果看到「首次设置」，到 [my.telegram.org](https://my.telegram.org/) 的 **API development tools** 申请 `api_id` 和 `api_hash`，填入后点击「保存」。
2. 在「账号设置」确认下载目录，需要代理时填写 SOCKS5 主机和端口。点击「Telegram 登录」，选择「扫码登录」或「手机号登录」。
3. 登录后，在左侧选一个频道，打开「浏览媒体」→「加载媒体」，勾选一个文件，点击「保存所选」。在「下载记录」确认保存结果。

要添加第二个账号，在账号下拉框选择「＋ 添加账号…」，再登录。各账号单独保存会话、代理和监控规则。切换账号不会改变已开始任务的归属。修改已登录账号的代理后，重启下载器生效。

### 选哪个入口？

| 想做什么 | 操作 |
| --- | --- |
| 下载一条消息或一组相册 | 「按链接下载」粘贴具体的 `t.me` 消息链接，选择「单条消息」（默认）或「整组相册」，点击「开始下载」。 |
| 下载原帖和评论中的媒体 | 「按链接下载」选择「原帖＋全部评论」，第一栏只填频道原帖链接。会处理同组相册及可读取的评论，不会扫描整个频道或自动加入讨论组。 |
| 一次下载一批媒体 | 左侧选频道 →「批量下载」→ 选媒体类型、填数量上限 →「下载所选」。留空不限数量。 |
| 持续收新消息或补历史 | 使用「多频道监控」，按频道选择定时扫描或实时监听。 |
| 提取消息正文中的链接 | 「高级解析」→ 勾选「只存清单」→「解析所选」。不勾选时可能访问外部站点并下载文件。 |

如果只想下载一条评论，选「单条消息」。遇到无法直接读取的讨论组 `t.me/c/…` 链接，可在第二栏「频道原帖（可选）」补充对应的原帖链接。

## 多频道监控

在左侧选中频道（列表收起时按 `Ctrl+B` 展开），点击「多频道监控」→「添加当前频道…」，选择监控方式和媒体类型，点击「保存」。**保存规则不会自动启动监控**，还要点击当前账号的「启动监控」。

- **定时扫描**适合补历史和定期检查更新。可按频道设置扫描方向、间隔、每轮数量和优先级。多个频道轮流扫描，优先级数字越大越优先。
- **实时监听**适用于已加入的频道和超级群，处理新消息和断线补漏。每个启用的实时频道会从该账号的文件并发数中保留 1 个基础下载位。
- **额外下载评论媒体**默认关闭，适用于已关联讨论组的广播频道。即使主帖用实时监听，评论仍按设定的间隔扫描，占用普通下载位。主帖和评论分别筛选：只勾选视频时，图片帖下的视频评论仍可下载。

**评论一直在排队？** 在「下载设置」检查普通下载位是否够用。例如「文件并发数」为 3、实时频道有 2 个，就还剩 1 个普通位供定时任务和评论使用。如果全部被预留，可暂停一个实时频道或适当调高文件并发数。「实时额外槽位」不能替代普通位。

### 暂停、停止和重试

- **只控制一个文件**：在「下载进度」选中当前账号的监控文件，点击「暂停文件」「继续下载」或「取消文件」。这些按钮不控制手动下载。
- **停止监控**：「停止监控（下载不中断）」不再调度新任务，但会让正在下载的文件继续完成。「移除监控」只移除该频道的监控规则，不删除已保存的文件。
- **处理限流**：同一监控文件连续 3 次因 Telegram 限流而推迟，且每次都没超过此前已下载的最大字节数，程序会停止自动重试。在「重试列表…」选中文件，点击「重新排队」。列表由所有账号共享，重新排队不会缩短 Telegram 要求的等待时间。

### 下载设置

- **按账号生效**：「文件并发数」控制同时下载的文件数，「单文件分块并发」控制一个大文件分几路下载。监控总限速和自动降速只针对监控下载。需要用 SSD 暂存时，在「账号设置」填写「分块临时目录」。
- **所有桌面账号共用**：「跳过链接预览媒体」只过滤网页预览，不会因为正文里有网址就跳过附件。此开关不影响命令行。

## 文件保存与去重

媒体保存在「账号设置」指定的下载目录中，和存放配置、登录会话及历史的程序数据目录用途不同。以一个频道为例：

```text
频道目录/
├── photos/                      图片
├── videos/                      视频和 GIF
└── 评论/
    └── <讨论组 ID>/
        ├── photos/
        └── videos/
```

从频道原帖找到的评论保存在上面的「评论」目录中。直接把讨论组当作下载目标时，文件保存在讨论组自己的目录。下载根目录的 `.tgdl-channel-folders.sqlite3` 记录频道和目录的对应关系，请保留。

频道和超级群的手动媒体下载与监控共享成功记录。**已记为下载成功的文件，即使归档后删除了本地副本，监控也不会因此重下。** 重启程序后，再次启动监控即可继续处理未完成的队列。普通群的消息编号可能因账号而异，只支持用原始账号定时监控。

## 备份与升级

1. 退出下载器，备份[上表](#下载安装)中的整个数据目录，包括登录会话、账号配置、监控规则和 SQLite 历史。下载目录中的媒体另行备份。
2. 安装到干净目录，或把便携包解压到新目录。升级便携版时，在首次运行前复制原来的 `data/`，不要复制旧版的 `_internal/`。
3. 核对账号、下载目录和监控规则，再启动监控。不要让两个版本同时使用同一份数据。需要回滚时先退出新版，再恢复旧备份，详见[多账号迁移说明](docs/sqlite-multi-account-migration.md)。

## 从源码运行

推荐使用 Python 3.12。Windows 用户可双击 [start-gui.cmd](start-gui.cmd)，自动创建虚拟环境、安装依赖并打开图形界面。也可以在仓库根目录用 PowerShell 手动启动：

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m tgdl gui
```

### 命令行

命令行使用源码目录的默认账号，不跟随图形界面切换账号。首次运行 [run.cmd](run.cmd) 会在根目录缺少 `.env` 时从 [.env.example](.env.example) 创建它。按提示填写 `TELEGRAM_API_ID` 和 `TELEGRAM_API_HASH`。迁移后，默认账号使用 `accounts/default/.env`，再改根目录的旧副本不会生效。

以下示例在 PowerShell 中运行。把 `@example` 换成自己有权访问的频道用户名，或使用 `list` 列出的频道 ID。

```powershell
.\run.cmd login
.\run.cmd list

# 先预览最多 10 条匹配的媒体，不下载文件
.\run.cmd download -c "@example" -t "photo,video" -n 10 --dry-run

# 确认后去掉 --dry-run 开始下载
.\run.cmd download -c "@example" -t "photo,video" -n 10

# 扫描最多 100 条消息，只生成清单（覆盖同名文件）
.\run.cmd parse -c "@example" -n 100 --catalog-only
```

清单保存在频道目录的 `parsed/links.jsonl` 和 `parsed/links.md`，可能包含原始链接及消息摘要，请勿直接公开。

已激活虚拟环境时，可将 `.\run.cmd` 换成 `python -m tgdl`。下载 GIF 用 `-t animation`，全部类型用 `-t all`。`--since` 和 `--until` 按 UTC 日期筛选（`YYYY-MM-DD`）。更多选项见 `python -m tgdl download --help` 和 `python -m tgdl parse --help`。

## 这个 Fork 改了什么？

本项目基于 [Gran129/telegram-downloader v1.3.4](https://github.com/Gran129/telegram-downloader#readme) 修改。保留媒体浏览、批量下载、链接解析和命令行，新增多账号监控、评论媒体下载、按消息链接下载、跨账号去重与文件级控制。原来的单频道定时入口已合并到「多频道监控」。

默认使用 Telethon。定时下载可按账号选用另行安装的 [tdln 后端](docs/tdln-backend.md)；手动下载、实时下载和评论媒体仍使用原生内核。启用 tdln 前请先了解它对账号限速、自动降速和 SSD 缓存的影响。自行构建发行包请参阅 [Windows 打包与验证](packaging/README.md)。

## 使用前请注意

- 只下载你有权访问和保存的内容，遵守版权和频道规定。本工具不能绕过 Telegram 的访问权限。
- 不要分享或提交 `.env`、`api_hash`、`*.session` 或整个数据目录。反馈问题时请先遮盖日志和截图中的账号、链接等敏感信息。
- 在下载目录打开 PowerShell，运行 `Get-FileHash .\TelegramDownloader-Setup-2.1.0.exe -Algorithm SHA256`，对照 `SHA256SUMS.txt` 中对应文件的值。便携版换成 ZIP 文件名。校验值不是数字签名，不要直接忽略安全软件的告警。

## 致谢

感谢 [Telegram Downloader](https://github.com/Gran129/telegram-downloader) 原作者及贡献者，以及 [Telethon](https://codeberg.org/Lonami/Telethon) 和 [tdl-next（tdln）](https://github.com/beautifulrem/tdl-next) 项目。
