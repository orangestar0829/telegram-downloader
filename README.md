# Telegram 媒体下载器

下载你有权访问的 Telegram 频道和群组中的图片、视频与 GIF。支持 Windows 图形界面和命令行，也可以为多个账号配置频道监控。

本项目基于 [Gran129/telegram-downloader（原项目 README）](https://github.com/Gran129/telegram-downloader#readme) 修改，感谢原作者。原项目的基本用法、命令和背景可参考原 README。

> 本工具使用 Telegram 官方 API，不提供破解私密频道或绕过账号访问权限的功能。

## 这个 Fork 改了什么？

以下以 Fork 合入的原项目 v1.3.4 为基准，介绍主要变化。

### 新增

- **多账号与独立代理：**在同一个窗口添加和切换 Telegram 账号。每个账号单独保存登录会话（Session）、SOCKS5 代理和监控设置，支持扫码或手机号登录。

- **多频道监控：**把多个频道加入监控列表，分别设置定时扫描或实时监听，以及媒体类型、扫描间隔和优先级。保存规则后，需要手动启动监控。每个频道可选「额外下载评论媒体」（默认关）：保留主帖下载，按同一媒体类型定时检查可访问原帖的评论，分批补历史、重访旧帖；评论使用普通名额与 TGD 原生内核，保存到频道目录的 `评论/<讨论组 ID>/`。

- **按链接下载：**使用所选账号粘贴帖子或评论链接，默认下载单条，也可选整组相册或「原帖＋全部评论」。只处理该帖可访问的媒体，不扫描整个频道，不会自动加入讨论组。

- **可选 tdln 后端：**定时队列可按账号选择 tdln；手动和实时下载仍使用原内核。tdln 需自行安装，启用时有功能和设置限制，详见 [tdln 使用说明](docs/tdln-backend.md)。

- **下载过程控制：**查看各文件的进度；监控文件支持暂停、继续和取消，停止自动重试的文件可重新排队。整次监控下载连续 3 次因 Telegram 限流延后、且未超过此前已下载的字节数时，会暂停自动重试；可在「重试列表…」查看并点击「重新排队」，服务器要求的等待时间仍有效。

- **SSD 暂存：**可以先将文件下载到 SSD 上的临时目录，再保存到目标磁盘；不配置时不启用。

### 调整与改进

- **下载性能：**增加多文件并发、失败重试、可选的大文件分块下载和 `cryptg` 加速；实际速度仍取决于网络、设备和 Telegram 限流。

- **下载历史与恢复：**程序用 SQLite 记录已下载文件和监控队列。重启并启动监控后，会继续处理未完成的监控任务；已记录为下载成功的文件，即使后来删除了本地副本，也不会因此自动重下。

- **监控调度：**扫描消息和下载文件分开进行，大文件不会挡住其他频道的扫描。支持频道优先级、实时下载名额、可选自动降速和失败重试；多个账号监控同一频道时会协调任务并去重。

- **界面和日志：**增加账号切换、频道筛选、下载进度和独立的运行日志、下载记录。

- **数据目录：**便携版把配置、各账号的 Session 和下载历史放在程序旁的 `data/` 文件夹中，升级前请备份整个文件夹。

### 移除与入口调整

- Fork 早期版本的**单频道自动定时入口**已移除；需要定时下载时，请使用「多频道监控」。单频道手动批量下载仍可使用。

- 主窗口的手机号输入框已移入统一的登录弹窗；手机号登录仍然保留。

原项目的媒体浏览、手动批量下载、链接解析和命令行仍可使用。

> **多账号使用范围：**「浏览媒体」「保存所选」「批量下载」「解析链接」与「按链接下载」使用发起操作时所选的账号；切换视图不改变已开始任务的归属。命令行不跟随 GUI 的账号选择。

## 下载安装

在本 Fork 的 [Releases](https://github.com/orangestar0829/telegram-downloader/releases) 页面选择 Windows 构建：

- **便携版：**下载 `TelegramDownloader-*-portable-win64.zip`，解压后运行 `TelegramDownloader.exe`。
- **安装版：**下载 `TelegramDownloader-Setup-*.exe`，安装后从开始菜单启动。

预发布包用于测试，请留意 Release 页面中的版本说明。更新便携版时，保留原来的 `data/` 文件夹。

## 快速开始

1. 启动程序，在登录窗口选择扫码或手机号登录。如果程序提示填写 API 凭据，请先填写。
2. 选择账号，等待已加入的频道和群组加载。
3. 选择频道后，可在「多频道监控」中添加规则；也可用所选账号浏览媒体或手动批量下载。
4. 如需自动监控，保存规则后，点击「启动监控」。

Telegram API 凭据可在 [my.telegram.org](https://my.telegram.org) 的 API development tools 申请。`api_hash` 和 `*.session` 是敏感信息，请勿分享或提交到 Git。

## 从源码运行

Windows 需要 Python 3.10 或更高版本。双击仓库根目录的 `start-gui.cmd` 可创建虚拟环境、安装依赖并启动图形界面。也可以手动运行：

```text
py -3 -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
.venv\Scripts\python -m tgdl gui
```

命令行示例和原有链接解析功能见 [原项目 README](https://github.com/Gran129/telegram-downloader#readme)；Windows 打包说明见 [packaging/README.md](packaging/README.md)。

## 使用前请注意

- 只下载账号有权访问的内容，并遵守版权和频道规定。
- 下载可能触发 Telegram 限流，请遵循程序提示等待；提高并发不保证速度更快。
- 升级前备份配置、Session 和 SQLite 历史。多账号数据迁移及回滚见 [迁移说明](docs/sqlite-multi-account-migration.md)。
- 频道和超级群的手动下载与监控共用领取和成功记录。同一普通群在不同账号下消息编号可能不同，额外账号的手动下载使用自己的目录和本地文件校验。
- 如果安全软件拦截下载包，不要直接忽略告警；先核对来源、版本及检测结果。

## 致谢

感谢以下开源项目及其贡献者：

- [Telegram Downloader](https://github.com/Gran129/telegram-downloader)：本 Fork 的原项目，提供了项目的基础。

- [tdl-next（tdln）](https://github.com/beautifulrem/tdl-next)：提供可选的定时下载后端。

- [Telethon](https://codeberg.org/Lonami/Telethon)：提供与 Telegram API 交互的 Python 库。
