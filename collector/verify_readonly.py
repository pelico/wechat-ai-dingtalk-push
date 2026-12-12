"""验证：只加载 wechatauto 的只读模块，确认写/界面模块未被导入。"""
from __future__ import annotations

import importlib.util
import sys
import types
from pathlib import Path

spec = importlib.util.find_spec("wechatauto")
pkg_dir = Path(next(iter(spec.submodule_search_locations)))
print(f"[info] 包路径: {pkg_dir}")

shell = types.ModuleType("wechatauto")
shell.__path__ = [str(pkg_dir)]
shell.__package__ = "wechatauto"
sys.modules["wechatauto"] = shell

def load_sub(name):
    p = pkg_dir / f"{name}.py"
    s = importlib.util.spec_from_file_location(f"wechatauto.{name}", p)
    m = importlib.util.module_from_spec(s)
    sys.modules[f"wechatauto.{name}"] = m
    s.loader.exec_module(m)
    return m

load_sub("logger")
db = load_sub("db")

loaded = sorted(k for k in sys.modules if k.startswith("wechatauto"))
print(f"[info] 已加载的 wechatauto 模块: {loaded}")

FORBIDDEN = ["wx", "guia", "moment", "media", "auto_download", "recall", "msgs"]
bad = [k for k in loaded if any(k == f"wechatauto.{f}" or k.startswith(f"wechatauto.{f}.") for f in FORBIDDEN)]
if bad:
    print(f"[FAIL] 检测到不应加载的模块: {bad}")
    raise SystemExit(1)

print("[PASS] 未加载任何写/界面/朋友圈/媒体模块")
print(f"[PASS] WeChatDB 可用: {hasattr(db, 'WeChatDB')}")
print(f"[PASS] get_new_messages 只读方法存在: {hasattr(db.WeChatDB, 'get_new_messages')}")

# 检查关键方法确实只是 sqlite 查询（源码关键字），不含写 SQL
import inspect
src = inspect.getsource(db.WeChatDB.get_new_messages)
assert "INSERT" not in src.upper() and "UPDATE" not in src.upper() and "DELETE" not in src.upper()
print("[PASS] get_new_messages 源码无 INSERT/UPDATE/DELETE")
