# -*- coding: utf-8 -*-
"""
mute_monitor.py — 禁言状态持久化监控与断点续传（独立模块，零侵入主程序核心）

功能：
  · 把每次成功禁言写入 data/active_mutes.json，重启不丢状态
  · 30 秒巡检：查群真实禁言列表，发现被提前解禁/缩短就按本地 mute_until 重新禁言
  · 60 秒持久化：重算剩余秒数，带锁异步写盘
  · 全异步、防频控（每群间隔>=1秒，单次巡检总量受控）、可信网络时间比对

接入（主程序只需 2 处）：
  1) official_bot_main() 启动：   mute_monitor.start(loop, restrict_fn, get_time_fn)
  2) 禁言成功后：               mute_monitor.record_mute(group_openid, member_openid, mute_until, reason, username)
"""
import os
import json
import asyncio
import threading
from datetime import datetime, timedelta, timezone

# ==================== 常量 ====================
DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")
MUTE_FILE = os.path.join(DATA_DIR, "active_mutes.json")
SCAN_INTERVAL = 30        # 30 秒巡检
PERSIST_INTERVAL = 60     # 60 秒持久化
HTTP_TIMEOUT = 5          # 请求超时 5 秒
PER_GROUP_GAP = 1.0       # 每群间隔 >= 1 秒
MAX_SCAN_PER_ROUND = 28   # 单次巡检最多 28 群（30 QPM 留余量）

# ==================== 全局状态 ====================
_LOCK = threading.RLock()          # 内存记录锁
_DATA = {}                          # {group_openid: {member_openid: {mute_until, reason, username, remaining_seconds}}}
_FILE_LOCK = asyncio.Lock()        # 写文件锁
_LOOP = None
_RESTRICT_FN = None                 # restrict_fn(group_openid, member_openid, duration) -> (ok, err)
_GET_TIME_FN = None                 # 返回可信 datetime（async）
_scan_lock = asyncio.Lock()         # 防并发扫描
_last_scan_ts = {}                  # 群 -> 上次扫描时间戳（频率控制）


# ==================== 时间工具 ====================
def _now_dt():
    """取可信当前时间；回调缺失时降级本地时间。统一返回 aware。"""
    try:
        if _GET_TIME_FN is not None:
            _d = _GET_TIME_FN()
        else:
            _d = datetime.now()
        if _d.tzinfo is None:
            _d = _d.astimezone()
        return _d
    except Exception:
        return datetime.now().astimezone()


def _dt_to_rfc3339(dt):
    """datetime -> RFC3339 带 +08:00。"""
    if dt is None:
        return ""
    try:
        if dt.tzinfo is None:
            dt = dt.astimezone()
        return dt.isoformat(timespec="seconds")
    except Exception:
        return str(dt)


def _parse_rfc3339(s):
    """解析 RFC3339（带时区）→ datetime(aware)。失败返回 None。"""
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.astimezone()
        return dt
    except Exception:
        return None


# ==================== 持久化 ====================
def _load():
    """启动时读 active_mutes.json，加载未到期记录。"""
    global _DATA
    try:
        if not os.path.exists(MUTE_FILE):
            _DATA = {}
            return
        with open(MUTE_FILE, "r", encoding="utf-8") as f:
            raw = json.load(f)
        if not isinstance(raw, dict):
            _DATA = {}
            return
        now = _now_dt()
        _DATA = {}
        for gid, members in raw.items():
            if not isinstance(members, dict):
                continue
            g = {}
            for mid, rec in members.items():
                if not isinstance(rec, dict):
                    continue
                until = _parse_rfc3339(rec.get("mute_until"))
                if not until:
                    continue
                if until > now:      # 未到期 → 保留监控
                    g[mid] = {
                        "mute_until": _dt_to_rfc3339(until),
                        "remaining_seconds": max(0, int((until - now).total_seconds())),
                        "reason": rec.get("reason", ""),
                        "username": rec.get("username", ""),
                    }
            if g:
                _DATA[gid] = g
        print(f"[禁言监控] 📂 已加载 {len(_DATA)} 个群的活跃禁言记录")
    except Exception as e:
        print(f"[禁言监控] ⚠️ 加载 active_mutes 失败（空启动）: {type(e).__name__}: {e}")
        _DATA = {}


async def _persist():
    """把内存记录写盘（带锁，防并发写坏文件）。"""
    try:
        async with _FILE_LOCK:
            os.makedirs(DATA_DIR, exist_ok=True)
            now = _now_dt()
            snapshot = {}
            with _LOCK:
                for gid, members in _DATA.items():
                    g = {}
                    for mid, rec in members.items():
                        until = _parse_rfc3339(rec.get("mute_until"))
                        if not until:
                            continue
                        if until > now:
                            g[mid] = {
                                "mute_until": _dt_to_rfc3339(until),
                                "remaining_seconds": max(0, int((until - now).total_seconds())),
                                "reason": rec.get("reason", ""),
                                "username": rec.get("username", ""),
                            }
                    if g:
                        snapshot[gid] = g
            tmp = MUTE_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(snapshot, f, ensure_ascii=False, indent=2)
            os.replace(tmp, MUTE_FILE)
    except Exception as e:
        print(f"[禁言监控] ⚠️ 持久化失败: {type(e).__name__}: {e}")


# ==================== 对外接口 ====================
def record_mute(group_openid: str, member_openid: str, mute_until,
                reason: str = "", username: str = ""):
    """禁言成功后记录。mute_until: datetime 或 RFC3339 字符串。全异步安全。"""
    try:
        if not group_openid or not member_openid:
            return
        if isinstance(mute_until, str):
            dt = _parse_rfc3339(mute_until)
        else:
            dt = mute_until
        if not dt:
            return
        # 统一为 aware 再比较（避免 naive/aware 混合报错）
        if dt.tzinfo is None:
            dt = dt.astimezone()
        now = _now_dt()
        if now.tzinfo is None:
            now = now.astimezone()
        if dt <= now:
            return  # 已过期不记
        with _LOCK:
            _DATA.setdefault(group_openid, {})[member_openid] = {
                "mute_until": _dt_to_rfc3339(dt),
                "remaining_seconds": int((dt - now).total_seconds()),
                "reason": reason or "",
                "username": username or "",
            }
    except Exception as e:
        print(f"[禁言监控] ⚠️ 记录禁言失败: {type(e).__name__}: {e}")


def clear_mute(group_openid: str, member_openid: str):
    """从记录中删除某条（到期/解除）。"""
    try:
        with _LOCK:
            g = _DATA.get(group_openid)
            if g and member_openid in g:
                del g[member_openid]
                if not g:
                    _DATA.pop(group_openid, None)
    except Exception:
        pass


def get_active_count() -> int:
    with _LOCK:
        return sum(len(m) for m in _DATA.values())


# ==================== GET 查询接口 ====================
async def _get_group_mutes(group_openid: str) -> tuple:
    """GET 查询某群真实禁言列表。返回 (global_mode, members_list)。
    global_mode: 全员禁言模式（'all'/'partial'/'none'）；members_list: [{member_openid, mute_expire_at}]
    失败返回 ('none', [])，绝不抛出。"""
    import aiohttp
    try:
        import official_bot_adapter as _oba
        token = _oba.ensure_token()
        if not token:
            print("[禁言监控] ⚠️ 无有效 Token，跳过查询")
            return "none", []
        gid = group_openid
        if hasattr(_oba, "清洗群openid"):
            gid = _oba.清洗群openid(gid)
        url = f"https://api.sgroup.qq.com/v2/groups/{gid}/restrict_chat_setting"
        headers = {"Authorization": f"QQBot {token}"}
        async with aiohttp.ClientSession() as s:
            async with s.get(url, headers=headers,
                             timeout=aiohttp.ClientTimeout(total=HTTP_TIMEOUT, connect=HTTP_TIMEOUT)) as r:
                if r.status != 200:
                    print(f"[禁言监控] ⚠️ GET 查询 HTTP {r.status}（跳过本群）")
                    return "none", []
                j = await r.json(content_type=None)
        code = (j or {}).get("code", 0)
        if code not in (0, "0"):
            print(f"[禁言监控] ⚠️ GET 查询 code={code}（跳过本群）")
            return "none", []
        data = (j or {}).get("data") or {}
        global_rule = data.get("global_rule") or {}
        mode = str(global_rule.get("mode") or "none").lower()
        members = data.get("members") or []
        out = []
        for m in members:
            if isinstance(m, dict) and m.get("member_openid"):
                out.append({"member_openid": str(m["member_openid"]),
                            "mute_expire_at": str(m.get("mute_expire_at") or "")})
        return mode, out
    except Exception as e:
        print(f"[禁言监控] ⚠️ GET 查询异常: {type(e).__name__}: {e}")
        return "none", []


# ==================== 巡检 ====================
async def _scan_once():
    """一次巡检。"""
    if _scan_lock.locked():
        return
    async with _scan_lock:
        with _LOCK:
            snapshot = [list(m.keys()) for m in _DATA.values()]
        groups = list(_DATA.keys())
        if not groups:
            return
        # 限流：最多查 28 群
        groups = groups[:MAX_SCAN_PER_ROUND]
        import time as _t
        now_ts = _t.time()
        for gid in groups:
            # 每群间隔 >= 1 秒
            last = _last_scan_ts.get(gid, 0)
            if now_ts - last < PER_GROUP_GAP:
                await asyncio.sleep(PER_GROUP_GAP - (now_ts - last))
            _last_scan_ts[gid] = _t.time()
            await _scan_group(gid)
            await asyncio.sleep(PER_GROUP_GAP)


async def _scan_group(group_openid: str):
    """巡检单个群。"""
    try:
        mode, members = await _get_group_mutes(group_openid)
        # 全员禁言则跳过（避免误判）
        if mode != "none":
            print(f"[禁言监控] ⏭️ 群{group_openid[:12]} 全员禁言 mode={mode}，跳过监控")
            return
        with _LOCK:
            local = dict(_DATA.get(group_openid, {}))
        now = _now_dt()
        remote = {}
        for m in members:
            mid = m["member_openid"]
            exp = _parse_rfc3339(m["mute_expire_at"])
            if exp is None:
                # 格式异常：跳过并打日志
                print(f"[禁言监控] ⚠️ 成员 {mid[:12]} mute_expire_at 格式异常: {m['mute_expire_at']!r}，跳过")
                continue
            remote[mid] = exp

        for mid, rec in local.items():
            local_until = _parse_rfc3339(rec.get("mute_until"))
            if not local_until:
                clear_mute(group_openid, mid)
                continue
            # ===== 【自然到期防呆】=====
            # 已到期，或距离到期不足 5 秒 → 视为自然到期，清理记录，绝不补刀
            if now >= local_until or (local_until - now).total_seconds() <= 5:
                clear_mute(group_openid, mid)
                print(f"[禁言监控] ⏰ {rec.get('username', mid)} 禁言自然到期（剩余≤5s/已到期），移除记录，不补刀")
                continue
            # ===== 【补刀条件收紧】=====
            # 仅当 now < mute_until - 5秒 且接口里确实没有该用户，才判定被管理员提前解禁 → 补刀
            if mid not in remote:
                print(f"♻️ 检测到 {rec.get('username', mid)} 被提前解禁，已重新禁言至 {_dt_to_rfc3339(local_until)}")
                await _reban(group_openid, mid, local_until, rec)
            else:
                # 接口到期时间比本地短（且也 > 5 秒剩余）→ 按本地覆盖
                remote_until = remote[mid]
                if remote_until < local_until and (local_until - now).total_seconds() > 5:
                    print(f"♻️ 检测到 {rec.get('username', mid)} 禁言被缩短（{_dt_to_rfc3339(remote_until)} < {_dt_to_rfc3339(local_until)}），已重新禁言")
                    await _reban(group_openid, mid, local_until, rec)
                elif remote_until < local_until:
                    # 剩余 ≤5 秒且接口更短 → 自然到期，清理不补刀
                    clear_mute(group_openid, mid)
                    print(f"[禁言监控] ⏰ {rec.get('username', mid)} 禁言临期（接口更短且剩余≤5s），移除记录，不补刀")
    except Exception as e:
        print(f"[禁言监控] ⚠️ 巡检群异常: {type(e).__name__}: {e}")


async def _reban(group_openid: str, member_openid: str, until: datetime, rec: dict):
    """按本地 mute_until 重新禁言。错误 40103004 等确定性错误 → 删记录不重试。"""
    if _RESTRICT_FN is None:
        return
    try:
        now = _now_dt()
        remaining = max(1, int((until - now).total_seconds()))
        ok, err = await _RESTRICT_FN(group_openid, member_openid, remaining)
        if ok:
            print(f"[禁言监控] ✅ 已重新禁言 {rec.get('username', member_openid)}")
        else:
            errs = str(err or "")
            if "40103004" in errs or "无操作权限" in errs or "无权" in errs:
                print(f"[禁言监控] 🚫 目标为管理员/群主/机器人（{errs[:60]}），删除记录不再重试")
                clear_mute(group_openid, member_openid)
            else:
                print(f"[禁言监控] ⚠️ 重新禁言失败: {errs[:80]}")
    except Exception as e:
        print(f"[禁言监控] ⚠️ 重新禁言异常: {type(e).__name__}: {e}")


# ==================== 后台循环 ====================
async def _scan_loop():
    while True:
        try:
            await _scan_once()
        except Exception as e:
            print(f"[禁言监控] ⚠️ 巡检循环异常: {type(e).__name__}: {e}")
        await asyncio.sleep(SCAN_INTERVAL)


async def _persist_loop():
    while True:
        await asyncio.sleep(PERSIST_INTERVAL)
        try:
            await _persist()
        except Exception as e:
            print(f"[禁言监控] ⚠️ 持久化循环异常: {type(e).__name__}: {e}")


# ==================== 启动 ====================
def start(loop=None, restrict_fn=None, get_time_fn=None):
    """启动监控（幂等）。主程序 official_bot_main() 里调用。
    loop: 主事件循环；restrict_fn: 重新禁言回调；get_time_fn: 可信时间回调。"""
    global _LOOP, _RESTRICT_FN, _GET_TIME_FN
    if _LOOP is not None:
        return
    _LOOP = loop or asyncio.get_event_loop()
    if restrict_fn is not None:
        _RESTRICT_FN = restrict_fn
    if get_time_fn is not None:
        _GET_TIME_FN = get_time_fn
    _load()
    try:
        _LOOP.create_task(_scan_loop())
        _LOOP.create_task(_persist_loop())
        print(f"[禁言监控] 🚀 已启动（巡检{SCAN_INTERVAL}s + 持久化{PERSIST_INTERVAL}s），当前活跃禁言 {get_active_count()} 条")
    except Exception as e:
        print(f"[禁言监控] ⚠️ 启动后台任务失败: {type(e).__name__}: {e}")


if __name__ == "__main__":
    print("[禁言监控] 独立调试模式（需主程序注册回调才可重新禁言）")
    async def _dbg():
        _load()
        print(f"活跃禁言: {get_active_count()} 条")
        await _persist()
        print("已持久化")
    asyncio.run(_dbg())
