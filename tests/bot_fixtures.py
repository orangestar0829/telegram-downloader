"""Synthetic menus only; never use an actual handle, peer or chat in fixtures."""
import json

from tgdl.bot_rules import parse_rules


def rules(**overrides):
    return {
        "format": 2, "name": "示例", "bot_id": "777", "username": "@trial_fixture_bot",
        "display_name": "示例测试bot", "flow": "folder_menu",
        "menu": {
            "welcome": "示例资料库", "folders_button": "资料目录", "next_page_button": "后页",
            "view_button": "阅读资料", "next_batch_button": "读取下一组",
            "batch_title": "分组已送达", "done_title": "资料投递完毕",
        },
        "patterns": {
            "page": "累计 {total} 项 ( 页 {page} / {pages} )",
            "row": [f"{{number}} {punct} {icon} {{name}} ( {{count}} 条 )" for punct in ".、" for icon in "📁📂"],
            "detail": "资料数 : {count} 条",
            "progress": "已投递 : {sent} / {total} 件",
            "done": "共投递 {total} 件",
            "jump": [f"{{first}} {dash} {{last}} / {{total}} 定位" for dash in "-–—~至"],
        },
        "ads": {"keywords": ["赞助", "广告"]},
    } | overrides


def data(value):
    return json.dumps(value, ensure_ascii=False).encode()


def make(value=None, **overrides):
    return parse_rules(data(value if value is not None else rules(**overrides)))


DEMO = make()
SMALL = make(bot_id="70")
