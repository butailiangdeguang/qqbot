# 云朵 Bot（yunduo-bot 重构版）

基于模块化架构重构的 QQ 官方机器人骨架，将路由分发、配置加载与网关适配拆离，保留点歌、视频解析与扩展插件能力。

## 目录结构

```text
yunduo-bot/
├── main.py                 # 入口与基础指令注册（!状态 / !帮助 / !点歌）
├── core/
│   ├── adapter.py          # QQ 官方 WebSocket 网关适配、Token 刷新与收发
│   ├── config.py           # 配置文件加载与校验
│   ├── permissions.py      # 权限与管理员校验
│   └── router.py           # 命令路由分发器
├── plugins/
│   ├── memory_manager.py   # 会话/上下文记忆管理
│   ├── moderation.py       # 审核与风控插件
│   ├── music.py            # 点歌服务插件
│   └── video.py            # 视频解析插件
├── utils/                  # 通用工具函数
├── config.example.json     # 配置文件模板（勿直接提交真实密钥）
└── requirements.txt        # Python 依赖列表
