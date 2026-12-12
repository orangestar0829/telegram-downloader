# Windows 打包与验证

Windows EXE 必须在 Windows 上构建，不能用 Linux/macOS 交叉打包。
运行源码可沿用仓库根目录的 requirements.txt；**它不能替代 Windows 发行锁**。

## GitHub Actions

`.github/workflows/release.yml` 先用只读权限在 Windows runner 上安装锁定依赖、
跑离线测试、生成并检查 EXE，再用固定 SHA-256 的 NSIS 3.13 生成安装包和便携 ZIP。
在临时 LOCALAPPDATA 中用合成配置验证安装、旧配置迁移、便携版导入、重启保留及窗口退出。
不写入真实账号、会话或监控任务；这不是 Telegram 在线验证。

独立发布任务在 Ubuntu 上重新计算指定三件产物的校验值，并检查发布标签：
- 推送到 `fix/windows-runtime-security` 发布 `preview-security-<完整 SHA>`，不设为 Latest。
- 正式版本沿用 `v*` 标签发布规则；仅经维护者批准后创建正式版本标签。
- 在普通分支手动触发 `workflow_dispatch` 仅构建，不发布。

同一提交的 Release 应有安装包、便携 ZIP、`runtime-dependencies.json`、
`SHA256SUMS.txt`。下载后用 `Get-FileHash -Algorithm SHA256` 分别对照三个文件。
校验文件不是数字签名，构建目前未签名。若预览标签创建被拒，先核对权限和提交，
不要移动、复用别的提交的标签。

可选的 `TGDL_DEFAULT_API_ID` 和 `TGDL_DEFAULT_API_HASH` 只在正式标签构建中使用，
预览包不烘焙凭据。打进应用的默认值可以被提取，不能当作保密存储。

## 本地构建

请在干净的工作目录和全新 **64 位 CPython 3.14.11** 虚拟环境中使用 NSIS 3.13；
不要把含有用户数据的目录用作构建输出。在仓库根目录运行：

```bat
packaging\build_windows.cmd 0.0.0-dev
```

脚本会先使用 `requirements-windows-bootstrap.lock` 安装构建 pyaes 所需的
setuptools，再按 `requirements-windows.lock` 校验哈希并安装依赖；只允许
pyaes 从已锁定源码构建，禁用隔离构建环境的二次依赖下载。本地脚本不发布，
也不运行托管机专用的安装测试。

- 更新锁时按文件头命令生成，保持两份锁中的 setuptools 版本和哈希一致。
- 修改 Python 版本时，同时调整工作流、构建脚本、锁、`tgdl/build_runtime.py`
  和对应测试。成品检查要求 Windows AMD64、CPython 3.14.11、OpenSSL 3.5 LTS
  至少 3.5.10、Expat 至少 2.11.0、Zstandard 至少 1.6.0。SQLite 仍是该官方
  发行版的 3.50.4 基线，并非升级到最新 SQLite。
- `tgdl.spec` 根据版本标签生成 PE 资源；预览包的产品版本包含短提交号。
  Windows 冻结包不包含 Pillow 未用的 FreeType 字体扩展（及其静态 Brotli），
  不改变源码环境的 Pillow。冻结 EXE 在临时构建目录执行离线二维码、PNG 和缩略图检查，
  报告中的 14 个 Python 分发版本须与锁一致；报告不是整个依赖树的完整 SBOM。

## 测试和升级

- 使用干净的 Windows 用户或虚拟机试包。便携版首次启动可能从**当前 Windows
  用户**的已有安装版导入默认账号配置、登录会话和历史，仅换目录不能隔离账号。
- 先退出程序并备份完整数据目录。安装版默认数据在
  `%LOCALAPPDATA%\TelegramDownloader`，便携版数据在程序旁的 `data`。
- 安装到干净目录，便携 ZIP 也解压到新目录，不和旧程序混合。原地覆盖不会清理
  旧版遗留的 `_internal\PIL\_imagingft*.pyd` 等文件，不能保证和干净构建一致。
  恢复便携数据时只迁移备份的 `data`，不要复制旧 `_internal`。
- NSIS 卸载只删除本版清单内的程序文件和空目录，不递归清理安装目录或用户数据。
  旧版卸载器仍按其原有规则工作。
