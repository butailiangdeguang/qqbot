import re
from typing import Awaitable, Callable, Dict, List, Optional, Tuple

HandlerFunc = Callable[[dict, str], Awaitable[Optional[str]]]


class CommandRouter:
    def __init__(self):
        self._commands: List[Tuple[Tuple[str, ...], HandlerFunc]] = []
        self._fallback: Optional[HandlerFunc] = None

    def command(self, *prefixes: str):
        """注册指令前缀，自动兼容 / ! ！ 三种前缀"""
        normalized = []
        for p in prefixes:
            p = p.lstrip("/!！")
            normalized.extend([f"!{p}", f"！{p}", f"/{p}", p])
        prefix_tuple = tuple(dict.fromkeys(normalized))

        def decorator(func: HandlerFunc):
            self._commands.append((prefix_tuple, func))
            return func
        return decorator

    def fallback(self, func: HandlerFunc):
        """未命中任何指令时的默认处理器（如 AI 聊天）"""
        self._fallback = func
        return func

    async def dispatch(self, event: dict, raw_text: str) -> Optional[str]:
        text = re.sub(r"\[CQ:[^\]]*\]", "", raw_text or "").strip()
        if not text:
            return None

        text_lower = text.lower()
        for prefixes, func in self._commands:
            for p in prefixes:
                if text_lower.startswith(p.lower()):
                    args = text[len(p):].strip()
                    return await func(event, args)

        # 拦截未知的 ! / ！ 开头指令，防止掉进 AI 聊天
        if text[0] in ("!", "！", "/"):
            return "❌ 未知指令，发送 !帮助 查看可用命令"

        if self._fallback:
            return await self._fallback(event, text)
        return None


router = CommandRouter()