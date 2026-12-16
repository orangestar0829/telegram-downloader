"""Synthetic menus only; never use an actual handle, peer or chat in fixtures."""
import json
from io import BytesIO
from zipfile import ZipFile, ZIP_DEFLATED

from tgdl.bot_plugins import BotPlugin
from tgdl.miaomiao_preferences import BotPreferences


def info(**overrides):
    return {
        "kind": "bot", "plugin_id": "demo", "name": "示例", "plugin_version": "1.0.0",
        "rule_schema_version": 1, "default_bot_id": "777", "default_username": "@trial_fixture_bot",
        "expected_display_name": "示例测试bot",
    } | overrides


def rules():
    return {
        "menu": dict(welcome="示例资料库", stats="示例摘要", folders="资料目录", next_page="后页",
                     detail="资料统计", view="阅读资料", next_batch="读取下一组", next_cue="下一组",
                     progress="分组已送达", complete="资料投递完毕", next_hint="继续阅读下一组资料",
                     details_button="资料详情", favorite="标记"),
        "formats": {
            "page": ["累计 {total} 项 ( 页 {page} / {pages} )"],
            "row": [f"{{number}} {punct} {icon} {{name}} ( {{count}} 条 )"
                    for punct in ".、" for icon in "📁📂"],
            "detail": ["资料数 : {count} 条"],
            "progress": ["已投递 : {sent} / {total} 件"],
            "complete": ["共投递 {total} 件"],
            "jump": [f"{{first}} {dash} {{last}} / {{total}} 定位" for dash in "-–—~至"],
        },
        "limits": dict(pages=20, batches=50, folders=44, actions=3300, seconds=7200),
        "notices": ["资料目录", "加载中", "正在加载", "加载成功", "请稍候", "请稍等", "已加载",
                    "已切换", "已打开资料目录", "正在发送", "发送中", "正在发送内容", "正在发送文件",
                    "开始发送", "已发送", "发送完成"],
        "default_filters": ["赞助"], "ad_labels": ["赞助", "广告"],
        "ad_heading": "【示例】赞助通知", "ad_footers": ["【赞助领取示例】", "👉【赞助领取示例】👈"],
        "ad_link": "【了解更多】", "balance_label": "账户金币结余",
    }


def data(value):
    return json.dumps(value, ensure_ascii=False).encode()


def plugin(vocabulary=None, **kwargs):
    return BotPlugin.parse(data(info(**kwargs)), data(vocabulary or rules()))


def bundle(entries):
    stream = BytesIO()
    with ZipFile(stream, "w", ZIP_DEFLATED) as archive:
        for name, raw in entries:
            archive.writestr(name, raw)
    return stream.getvalue()


def enabled(root, account, package):
    prefs = BotPreferences(root, account)
    prefs.store.install(package)
    prefs.enable(package.pin)
    return prefs


DEMO = plugin()
SMALL = plugin(default_bot_id="70")
