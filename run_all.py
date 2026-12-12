"""一体化模式：只读采集器 + 桥 Web 服务合并为单个进程。

适用场景：采集器和面板都在同一台 Windows 机器上（个人自用的典型形态）。
相比「采集器 HTTP 推送 → Docker 桥」的分离模式：
  - 不需要 Docker Desktop / WSL2，一条命令启动
  - 无 HTTP 中转，采集循环直接调桥的 ingest_messages() 进程内直存
  - 崩溃面更小：只管理一个进程；采集循环单轮异常不会带崩 Web 服务

红线不变（三层强制）：import 审计钩子 / 加载隔离 / 启动模块自检。

用法：
    python run_all.py                 # 前台运行（Ctrl+C 停止）
    pythonw run_all.py                # Windows 无窗口后台运行
    python run_all.py --once --dry-run

环境变量与分离模式共用（BRIDGE_TOKEN / POLL_INTERVAL / COLLECT_CHATS 等，
见 README）。桥监听地址固定 127.0.0.1:8765（BRIDGE_HOST / BRIDGE_PORT 可覆盖）。
"""
from __future__ import annotations

import argparse
import os
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "collector"))

import host_collector as hc  # noqa: E402

# 桥的数据目录默认放仓库内（分离模式的默认值是容器路径 /app/data）
os.environ.setdefault("BRIDGE_DATA_DIR", str(ROOT / "bridge" / "data"))
BRIDGE_HOST = os.getenv("BRIDGE_HOST", "127.0.0.1")
BRIDGE_PORT = int(os.getenv("BRIDGE_PORT", "8765"))


def main() -> None:
    ap = argparse.ArgumentParser(description="微信只读桥 · 一体化模式（采集 + Web 单进程）")
    ap.add_argument("--once", action="store_true", help="只拉取一次后退出（Web 服务随之结束）")
    ap.add_argument("--dry-run", action="store_true", help="只打印到 stdout，不入库、不推进水位")
    ap.add_argument("--force-full", action="store_true", help="本轮忽略增量预筛，全量扫描所有会话")
    args = ap.parse_args()

    # 红线 2 必须最先安装：后续任何 import（含 wechatauto.*）都受其约束
    hc.install_import_guard()

    # 桥服务（uvicorn 跑在后台线程；非主线程不会装信号处理器，安全）
    import uvicorn
    sys.path.insert(0, str(ROOT / "bridge"))
    import app as bridge_app  # noqa: E402  导入即完成 messages.json 加载

    config = uvicorn.Config(bridge_app.app, host=BRIDGE_HOST, port=BRIDGE_PORT,
                            log_level="warning", access_log=False)
    server = uvicorn.Server(config)
    web = threading.Thread(target=server.run, daemon=True, name="bridge-web")
    web.start()
    deadline = time.time() + 15
    while not server.started and time.time() < deadline:
        time.sleep(0.1)
    if not server.started:
        raise SystemExit("[error] 桥 Web 服务启动失败（端口被占用？）")
    print(f"[ok] 桥面板: http://{BRIDGE_HOST}:{BRIDGE_PORT}（一体化模式，进程内直存）"
          + ("" if os.getenv("BRIDGE_TOKEN", "").strip() else "（未设 BRIDGE_TOKEN，仅限本机回环访问）"))

    # 交付函数：进程内直存，无 HTTP；恒成功（入库失败会抛异常，被 run_loop 捕获）
    def deliver(msgs):
        r = bridge_app.ingest_messages(msgs, source="all-in-one")
        print(f"[ok] 直存 {r['added']} 条 -> 总计 {r['total']}")
        return True

    db = hc.build_db()
    hc.assert_readonly_modules()
    state = hc.load_state()
    print(f"[info] 状态文件: {hc.STATE_PATH}")
    if hc.ALLOW_CHATS:
        print(f"[info] 会话白名单: {len(hc.ALLOW_CHATS)} 个")
    print("[info] 只读模式：仅调用 wechatauto.db 读库 API")
    try:
        hc.run_loop(db, state, deliver=deliver,
                    dry_run=args.dry_run, once=args.once, force_full=args.force_full)
    finally:
        server.should_exit = True
        web.join(timeout=5)
        print("[info] 桥服务已关闭")


if __name__ == "__main__":
    main()
