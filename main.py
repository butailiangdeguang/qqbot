# SPDX-License-Identifier: GPL-2.0-only
# Copyright (c) 2026 butailiangdeguang
import asyncio
import time

from core.config import config
from core.router import router
from core import adapter
from plugins.music import get_music_service

START_TIME = time.time()


@router.command("状态", "status")
async def cmd_status(event: dict, args: str) -> str:
    secs = int(time.time() - START_TIME)
    mins, secs = divmod(secs, 60)
    hours, mins = divmod(mins, 60)
    return f"☁️ 云朵 Bot (GPL-2.0 重构版)\n⏱️ 已运行：{hours}小时 {mins}分钟 {secs}秒"


@router.command("帮助", "help", "菜单")
async def cmd_help(event: dict, args: str) -> str:
    return (
        "☁️ 云朵 Bot (重构版)\n"
        "━━━━━━━━━━━━\n"
        "• !状态 - 查看运行状态\n"
        "• !点歌 <歌名> - 搜索歌曲\n"
        "• !帮助 - 查看本菜单"
    )


@router.command("点歌")
async def cmd_music(event: dict, args: str) -> str:
    if not args:
        return "❌ 请指定歌曲名，例如：!点歌 稻香"
    res = await get_music_service().search(args)
    if not res.get("success"):
        return f"❌ 点歌失败：{res.get('msg', '未知错误')}"
    return f"🎵 《{res['name']}》 - {res['artist']}\n🔗 {res['url']}"


if __name__ == "__main__":
    if not config.get("QQ_OFFICIAL_APP_ID"):
        print("[启动] ⚠️ 请先复制 config.example.json 为 config.json 并填写凭证")
    else:
        asyncio.run(adapter.run_ws(router.dispatch))
