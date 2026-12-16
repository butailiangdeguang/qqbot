# -*- coding: utf-8 -*-
"""
web_panel.py — 本地群消息网页中控台（独立模块，零侵入主程序核心）

特性：
  · 只监听 127.0.0.1:3001（本地回环），绝不对外网开放
  · HMAC-SHA256 动态时间窗口 Token 鉴权（前后各 1 窗口宽容）
  · 内存环形缓存最近 500 条群消息
  · 撤回 / 发送操作走主程序现有官方 API 封装（由主程序注册回调）
  · 崩溃不影响主程序（daemon 线程 + 全程 try/except）

主程序接入（共 2 处，均不破坏核心逻辑）：
  1) start_bot() 内注册：   web_panel.start(loop, recall_fn, send_fn, group_openid_resolver)
  2) 消息接收处钩子：       web_panel.push_message(onebot)
"""
import os
import json
import hmac
import hashlib
import time
import threading
import queue
import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

# ==================== 常量 ====================
HOST = "127.0.0.1"
PORT = 3001
MAX_MESSAGES = 500          # 缓存最近 500 条
WINDOW_SECONDS = 300        # 时间窗口 5 分钟
TOKEN_LEN = 32              # 截取前 32 位十六进制
CONFIG_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "config.json")

# ==================== 全局状态 ====================
_SECRET = None              # web_panel_secret（从 config.json 读取，不存在则生成）
_msgs = []                  # 环形消息缓存
_lock = threading.Lock()
_queue = queue.Queue()      # 消息推送队列
_srv = None                 # HTTP server
_loop = None                # 主事件循环
_recall_fn = None           # 撤回回调：recall_fn(group_openid, message_id) -> (bool, err)
_send_fn = None             # 发送回调：send_fn(text, group_openid=..., user_openid=...)
_group_openid_resolver = None  # 数字群号 -> group_openid


# ==================== 密钥 / Token ====================
def _load_or_create_secret():
    """从 config.json 读取 web_panel_secret，不存在则生成 32 位随机串并保存。绝不提交 Git。"""
    global _SECRET
    try:
        cfg = {}
        if os.path.exists(CONFIG_PATH):
            with open(CONFIG_PATH, "r", encoding="utf-8") as f:
                cfg = json.load(f)
        if not cfg.get("web_panel_secret"):
            cfg["web_panel_secret"] = os.urandom(32).hex()[:32]
            with open(CONFIG_PATH, "w", encoding="utf-8") as f:
                json.dump(cfg, f, ensure_ascii=False, indent=2)
        _SECRET = str(cfg.get("web_panel_secret", ""))
        print(f"[中控台] 🔑 web_panel_secret 就绪（已写入 config.json，未提交 Git）")
    except Exception as e:
        # 兜底：拿不到就生成临时密钥（仅本次进程有效）
        _SECRET = os.urandom(32).hex()[:32]
        print(f"[中控台] ⚠️ 读取 config.json 失败，使用临时密钥: {e}")


def _compute_token(window: int) -> str:
    """计算指定时间窗口的 Token。"""
    msg = str(window).encode("utf-8")
    digest = hmac.new(_SECRET.encode("utf-8"), msg, hashlib.sha256).hexdigest()
    return digest[:TOKEN_LEN]


def _verify_token(token: str) -> bool:
    """校验 Token：允许当前窗口及前后各 1 个窗口。"""
    if not token or not _SECRET:
        return False
    now_window = int(time.time() // WINDOW_SECONDS)
    for w in (now_window - 1, now_window, now_window + 1):
        if hmac.compare_digest(token, _compute_token(w)):
            return True
    return False


# ==================== 消息缓存 ====================
def push_message(onebot: dict):
    """主程序消息钩子：把一条 OneBot 格式的群消息推入缓存队列。
    失败静默，绝不影响主程序。"""
    try:
        _queue.put(onebot)
    except Exception:
        pass


def _consume_queue():
    """后台线程：从队列取消息写入环形缓存。"""
    while True:
        try:
            onebot = _queue.get(timeout=1)
            _store_message(onebot)
        except queue.Empty:
            continue
        except Exception:
            continue


def _store_message(onebot: dict):
    try:
        sender = onebot.get("sender") or {}
        msg = onebot.get("message")
        # 提取图片/视频链接 + 纯文本
        images, videos = [], []
        text_parts = []
        if isinstance(msg, list):
            for seg in msg:
                seg = seg or {}
                if not isinstance(seg, dict):
                    continue
                _type = seg.get("type")
                _data = seg.get("data") or {}
                if _type == "text":
                    if _data.get("text"):
                        text_parts.append(str(_data.get("text")))
                elif _type in ("image", "record", "video", "file"):
                    u = _data.get("url") or _data.get("file")
                    if u:
                        (images if _type == "image" else videos).append(u)
        elif isinstance(msg, str):
            text_parts.append(msg)
        text = str(onebot.get("raw_message") or " ".join(text_parts) or "")
        att = onebot.get("attachments") or onebot.get("_attachment_image_urls") or []
        if isinstance(att, list):
            for a in att:
                if isinstance(a, dict):
                    u = a.get("url")
                    if u:
                        images.append(u)
                elif isinstance(a, str):
                    images.append(a)

        entry = {
            "time": time.strftime("%H:%M:%S"),
            "group_id": str(onebot.get("group_id", "")),
            "group_openid": onebot.get("_official_group_openid", ""),
            "user_id": str(onebot.get("user_id", "")),
            "nickname": str(sender.get("nickname") or sender.get("card") or onebot.get("user_id", "")),
            "text": text[:2000],
            "images": images[:6],
            "videos": videos[:3],
            "msg_id": str(onebot.get("message_id") or onebot.get("_official_msg_id") or ""),
            "recalled": False,
        }
        with _lock:
            _msgs.append(entry)
            if len(_msgs) > MAX_MESSAGES:
                del _msgs[:len(_msgs) - MAX_MESSAGES]
    except Exception:
        pass


def get_messages(limit=200, group_filter="", search=""):
    with _lock:
        data = list(_msgs)
    if group_filter:
        data = [m for m in data if m["group_id"] == group_filter]
    if search:
        data = [m for m in data if search.lower() in m["text"].lower()]
    return data[-limit:]


# ==================== 操作回调 ====================
def register_handlers(loop, recall_fn, send_fn, group_openid_resolver=None):
    global _loop, _recall_fn, _send_fn, _group_openid_resolver
    _loop = loop
    _recall_fn = recall_fn
    _send_fn = send_fn
    _group_openid_resolver = group_openid_resolver


def _run_coro(coro, timeout=15):
    """把协程调度到主事件循环执行，返回结果或 (False, err)。"""
    if _loop is None or _loop.is_closed():
        return False, "主事件循环不可用"
    try:
        fut = asyncio.run_coroutine_threadsafe(coro, _loop)
        return fut.result(timeout=timeout)
    except Exception as e:
        return False, f"调度异常: {type(e).__name__}: {e}"


def _resolve_group_openid(group_id: str):
    if _group_openid_resolver:
        try:
            v = _group_openid_resolver(group_id)
            if v:
                return v
        except Exception:
            pass
    # 兜底：从缓存消息反查
    with _lock:
        for m in reversed(_msgs):
            if m["group_id"] == str(group_id) and m["group_openid"]:
                return m["group_openid"]
    return ""


def do_recall(group_id: str, msg_id: str):
    """按消息 ID 撤回（需主事件循环调度主程序撤回接口）。"""
    if not msg_id:
        return False, "缺少消息 ID"
    goid = _resolve_group_openid(group_id)
    if not goid:
        return False, "无法解析群 OpenID"
    if _recall_fn is None:
        return False, "撤回回调未注册"
    return _run_coro(_recall_fn(goid, msg_id))


def do_send(group_id: str, text: str):
    """以机器人身份发送文本到群。优先被动回复，无 msg_id 走主动消息。"""
    if not text or not text.strip():
        return False, "发送内容为空"
    goid = _resolve_group_openid(group_id)
    if not goid:
        return False, "无法解析群 OpenID"
    if _send_fn is None:
        return False, "发送回调未注册"
    return _run_coro(_send_fn(text, group_openid=goid))


# ==================== HTTP Handler ====================
def _check_auth(query) -> bool:
    token = ""
    if "token" in query:
        token = query["token"][0] if query["token"] else ""
    if not token:
        auth = getattr(query, "auth", None)
        if auth:
            token = auth[0] if auth else ""
    return _verify_token(token)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass  # 静默，不刷控制台

    def _send_json(self, obj, status=200):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_body(self, size=1 << 20):
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0 or length > size:
            return {}
        raw = self.rfile.read(length)
        try:
            return json.loads(raw.decode("utf-8")) or {}
        except Exception:
            return {}

    # ---------- GET ----------
    def do_GET(self):
        parsed = urlparse(self.path)
        query = parse_qs(parsed.query)
        path = parsed.path
        if path == "/" or path == "/index.html":
            if not _check_auth(query):
                self._send_json({"ok": False, "error": "未授权或 Token 失效，请带 ?token=xxx 访问"}, 401)
                return
            body = INDEX_HTML.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        elif path == "/api/messages":
            if not _check_auth(query):
                self._send_json({"ok": False, "error": "未授权"}, 401)
                return
            limit = int(query.get("limit", ["200"])[0]) if query.get("limit") else 200
            group_filter = query.get("group", [""])[0] if query.get("group") else ""
            search = query.get("q", [""])[0] if query.get("q") else ""
            self._send_json({"ok": True, "messages": get_messages(limit, group_filter, search)})
            return
        elif path == "/api/groups":
            if not _check_auth(query):
                self._send_json({"ok": False, "error": "未授权"}, 401)
                return
            with _lock:
                groups = sorted({m["group_id"] for m in _msgs if m["group_id"]})
            self._send_json({"ok": True, "groups": groups})
            return
        else:
            self._send_json({"ok": False, "error": "not found"}, 404)

    # ---------- POST ----------
    def do_POST(self):
        parsed = urlparse(self.path)
        query = parse_qs(parsed.query)
        path = parsed.path
        if not _check_auth(query):
            self._send_json({"ok": False, "error": "未授权"}, 401)
            return
        body = self._read_body()
        if path == "/api/recall":
            ok, err = do_recall(str(body.get("group_id", "")), str(body.get("msg_id", "")))
            self._send_json({"ok": ok, "error": err})
            return
        elif path == "/api/send":
            ok, err = do_send(str(body.get("group_id", "")), str(body.get("text", "")))
            self._send_json({"ok": ok, "error": err})
            return
        else:
            self._send_json({"ok": False, "error": "not found"}, 404)


# ==================== 启动 ====================
def start(loop=None, recall_fn=None, send_fn=None, group_openid_resolver=None):
    """启动中控台（幂等）。主程序在 start_bot() 里调用本函数。
    loop: 主事件循环；recall_fn/send_fn: 撤回/发送回调；group_openid_resolver: 数字群号->openid。"""
    global _srv
    if _srv is not None:
        print("[中控台] ✅ 已运行，跳过重复启动")
        return
    _load_or_create_secret()
    if loop:
        register_handlers(loop, recall_fn, send_fn, group_openid_resolver)

    def _run_server():
        try:
            global _srv
            _srv = ThreadingHTTPServer((HOST, PORT), Handler)
            print(f"[中控台] ✅ 本地网页监控服务已连接: http://{HOST}:{PORT}")
            _srv.serve_forever()
        except Exception as e:
            print(f"[中控台] ❌ 启动失败（不影响主程序）: {e}")

    # 消息消费线程
    _ct = threading.Thread(target=_consume_queue, daemon=True)
    _ct.start()
    # HTTP 服务器线程
    _st = threading.Thread(target=_run_server, daemon=True)
    _st.start()


# ==================== 前端 HTML（极简深色风）====================
INDEX_HTML = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>云朵 · 群消息中控台</title>
<style>
:root{--bg:#0d1117;--card:#161b22;--border:#30363d;--fg:#e6edf3;--muted:#8b949e;--accent:#58a6ff;--red:#f85149;--green:#3fb950}
*{margin:0;padding:0;box-sizing:border-box}
body{background:var(--bg);color:var(--fg);font:14px/1.6 -apple-system,Segoe UI,Microsoft YaHei,sans-serif;padding:16px;height:100vh;display:flex;flex-direction:column}
h1{font-size:18px;margin-bottom:12px;color:var(--accent)}
h1 small{font-size:12px;color:var(--muted);font-weight:normal}
.toolbar{display:flex;gap:10px;align-items:center;margin-bottom:12px;flex-wrap:wrap}
input,select{background:var(--card);border:1px solid var(--border);color:var(--fg);padding:6px 10px;border-radius:6px;font-size:13px}
input:focus,select:focus{outline:none;border-color:var(--accent)}
input[type=text]{width:200px}
button{background:var(--card);border:1px solid var(--border);color:var(--fg);padding:6px 12px;border-radius:6px;cursor:pointer;font-size:13px}
button:hover{border-color:var(--accent);color:var(--accent)}
.btn-red{color:var(--red);border-color:var(--red)}
.btn-red:hover{background:var(--red);color:#fff}
.btn-green{color:var(--green);border-color:var(--green)}
.btn-green:hover{background:var(--green);color:#fff}
.stats{font-size:12px;color:var(--muted);margin-bottom:8px}
#msgs{flex:1;overflow-y:auto;display:flex;flex-direction:column;gap:8px;padding-right:4px}
#msgs::-webkit-scrollbar{width:8px}
#msgs::-webkit-scrollbar-thumb{background:var(--border);border-radius:4px}
.msg{background:var(--card);border:1px solid var(--border);border-radius:8px;padding:10px 12px}
.msg .head{display:flex;justify-content:space-between;align-items:center;margin-bottom:4px;font-size:12px;color:var(--muted)}
.msg .nick{color:var(--accent);font-weight:600;margin-right:8px}
.msg .gid{color:var(--muted);margin-right:8px}
.msg .t{white-space:pre-wrap;word-break:break-word}
.msg .imgs{display:flex;gap:6px;margin-top:6px;flex-wrap:wrap}
.msg .imgs img{max-width:120px;max-height:120px;border-radius:6px;border:1px solid var(--border)}
.msg .meta{margin-top:6px;font-size:11px;color:var(--muted);display:flex;gap:10px;align-items:center}
.msg.recalled{opacity:.5}
.rec-tag{color:var(--red);font-weight:600}
.empty{color:var(--muted);text-align:center;padding:40px 0}
</style>
</head>
<body>
<h1>云朵 · 群消息中控台 <small>本地回环 · Token 鉴权</small></h1>
<div class="toolbar">
  <input type="text" id="q" placeholder="搜索关键词..." oninput="debouncedLoad()">
  <select id="gid" onchange="load()"><option value="">全部群</option></select>
  <button onclick="load()">刷新</button>
  <span style="flex:1"></span>
  <button class="btn-green" onclick="autoScroll=!autoScroll;this.textContent=autoScroll?'自动滚动：开':'自动滚动：关'">自动滚动：开</button>
</div>
<div class="stats" id="stats"></div>
<div id="msgs"><div class="empty">暂无消息</div></div>
<script>
let autoScroll=true, lastToken='', timer=null, editing=null;
function getToken(){ return new URLSearchParams(location.search).get('token') || lastToken || ''; }
function debouncedLoad(){ clearTimeout(timer); timer=setTimeout(load,300); }
async function fetchJSON(url,opt){
  try{
    const sep=url.includes('?')?'&':'?';
    const r=await fetch(url+sep+'token='+encodeURIComponent(getToken()),opt);
    return await r.json();
  }catch(e){ return {ok:false,error:'网络错误'}; }
}
async function load(){
  const q=document.getElementById('q').value.trim();
  const gid=document.getElementById('gid').value;
  const r=await fetchJSON('/api/messages?limit=200&group='+encodeURIComponent(gid)+'&q='+encodeURIComponent(q));
  if(!r.ok){ document.getElementById('msgs').innerHTML='<div class="empty">未授权或连接失败</div>'; return; }
  const msgs=r.messages||[];
  const box=document.getElementById('msgs');
  const atBottom=box.scrollHeight-box.scrollTop-box.clientHeight<60;
  if(msgs.length===0){ box.innerHTML='<div class="empty">暂无消息</div>'; }
  else box.innerHTML=msgs.map(renderMsg).join('');
  document.getElementById('stats').textContent='显示 '+msgs.length+' 条 · 最近 '+r.total+' 条缓存';
  if(autoScroll && atBottom){ box.scrollTop=box.scrollHeight; }
  // 载入群列表
  if(gid===''){ loadGroups(); }
}
function esc(s){ return String(s==null?'':s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;'); }
function renderMsg(m){
  const imgs=(m.images||[]).map(u=>'<img src="'+esc(u)+'" loading="lazy">').join('');
  const recTag=m.recalled?'<span class="rec-tag">[已撤回]</span>':'';
  return '<div class="msg'+(m.recalled?' recalled':'')+'">'+
    '<div class="head"><span><span class="nick">'+esc(m.nickname)+'</span>('+esc(m.user_id)+')</span>'+
    '<span class="gid">群 '+esc(m.group_id)+'</span><span>'+esc(m.time)+'</span></div>'+
    '<div class="t">'+esc(m.text)+'</div>'+
    (imgs?'<div class="imgs">'+imgs+'</div>':'')+
    '<div class="meta">'+recTag+'<span>ID: '+esc(m.msg_id)+'</span>'+
    '<button class="btn-red" onclick="recall(\''+esc(m.group_id)+'\',\''+esc(m.msg_id)+'\',this)">撤回</button>'+
    '</div></div>';
}
async function recall(gid,mid,btn){
  if(!mid){ alert('该消息无 ID，无法撤回'); return; }
  if(!confirm('确认撤回此消息？'))return;
  btn.disabled=true;btn.textContent='撤回中...';
  const r=await fetchJSON('/api/recall',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({group_id:gid,msg_id:mid})});
  btn.disabled=false;btn.textContent='撤回';
  if(r.ok){ btn.parentElement.innerHTML='<span class="rec-tag">已撤回</span>'; }
  else alert('撤回失败：'+(r.error||'未知'));
}
async function loadGroups(){
  const r=await fetchJSON('/api/groups');
  if(r.ok && r.groups){
    const sel=document.getElementById('gid');
    const cur=sel.value;
    sel.innerHTML='<option value="">全部群</option>'+r.groups.map(g=>'<option value="'+esc(g)+'">'+esc(g)+'</option>').join('');
    sel.value=cur;
  }
}
function initToken(){
  const p=new URLSearchParams(location.search);
  const t=p.get('token');
  if(t) lastToken=t;
}
initToken(); load();
setInterval(load,3000); // 3 秒轮询
</script>
</body>
</html>
"""


if __name__ == "__main__":
    # 独立运行调试模式：只起 HTTP，不连主程序（撤回/发送不可用）
    _load_or_create_secret()
    print(f"[中控台] 独立调试模式（未连接主程序，撤回/发送需主程序注册回调）")
    print(f"[中控台] 访问 http://{HOST}:{PORT}/?token=<Token>")
    now = int(time.time() // WINDOW_SECONDS)
    print(f"[中控台] 当前 Token: {_compute_token(now)}")
    start()
    threading.Event().wait()
