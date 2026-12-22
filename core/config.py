import json
import os
from typing import Any, Dict

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONFIG_PATH = os.path.join(BASE_DIR, "config.json")


class ConfigManager:
    def __init__(self, path: str = CONFIG_PATH):
        self.path = path
        self.data: Dict[str, Any] = {}
        self.reload()

    def reload(self) -> Dict[str, Any]:
        if not os.path.exists(self.path):
            print(f"[配置] ⚠️ 未找到 {self.path}，请复制 config.example.json 为 config.json 并填写")
            self.data = {}
            return self.data
        try:
            with open(self.path, "r", encoding="utf-8") as f:
                self.data = json.load(f)
            print("[配置] ✅ config.json 加载成功")
        except Exception as e:
            print(f"[配置] ❌ config.json 解析失败: {e}")
            self.data = {}
        return self.data

    def get(self, key: str, default: Any = None) -> Any:
        return self.data.get(key, default)


config = ConfigManager()