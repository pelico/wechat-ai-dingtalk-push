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
    python run_all.py --web-only --demo   # 无微信环境只起面板（沙盒/演示数据预览）

单实例约束：同机（同用户）只允许一个实例，靠 state.json 同目录的文件锁实现。
已有实例在跑时，新的启动会直接退出（码 2）并说明占用者 PID；进程被杀后锁由
操作系统自动释放，不会留"僵尸锁"。`--allow-multi` 可跳过（仅演示/排障）。

账号固定：多账号机器在本文件同目录放 `account.txt`（一行账号目录名），
或设环境变量 WECHAT_ACCOUNT；都不设则按「最近修改的 .db」自动挑（会告警）。

环境变量与分离模式共用（BRIDGE_TOKEN / POLL_INTERVAL / COLLECT_CHATS 等，
见 README）。桥监听地址固定 127.0.0.1:8765（BRIDGE_HOST / BRIDGE_PORT 可覆盖）。
"""
from __future__ import annotations

import argparse
import atexit
import os
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
# ROOT 必须显式加入：便携包用的是 embeddable Python，带 ._pth 时
# 不会像常规解释器那样把「脚本所在目录」放进 sys.path，
# 于是同目录的 single_instance.py 会 ModuleNotFoundError。
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "collector"))

def _account_from_file(path: Path) -> str:
    """account.txt → 账号目录名；没有有效行返回空串。

    第一条非空、非 # 注释的行就是账号目录名。记事本可能存成「UTF-8（带 BOM）」或
    「Unicode」（UTF-16），按 BOM 识别；都不带就按 UTF-8 读。读不出来返回空串，
    交给自动选择（build_db 会对多账号机器告警）。
    """
    try:
        raw = path.read_bytes()
        txt = (raw.decode("utf-16") if raw[:2] in (b"\xff\xfe", b"\xfe\xff")
               else raw.decode("utf-8-sig", errors="replace"))
        for ln in txt.splitlines():
            ln = ln.strip()
            if ln and not ln.startswith("#"):
                return ln
    except (OSError, ValueError):
        pass
    return ""


# 账号固定：便携包/双击启动没有地方设环境变量，允许在脚本同目录放 account.txt。
# 一行账号目录名（xwechat_files\ 下的文件夹名），# 开头为注释；环境变量优先。
# 多账号机器不固定的后果：库按「最近修改的 .db」自动挑，两个号都有密钥缓存时
# 挑错了也读得通——表现为一直在跑、却永远收不到当前登录号的消息。
# 必须在 import host_collector 之前设置（它在导入时读取该环境变量）。
if not os.getenv("WECHAT_ACCOUNT", "").strip():
    _pinned = _account_from_file(ROOT / "account.txt")
    if _pinned:
        os.environ["WECHAT_ACCOUNT"] = _pinned

import host_collector as hc  # noqa: E402
import single_instance as si  # noqa: E402

# 桥的数据目录默认放仓库内（分离模式的默认值是容器路径 /app/data）
os.environ.setdefault("BRIDGE_DATA_DIR", str(ROOT / "bridge" / "data"))
BRIDGE_HOST = os.getenv("BRIDGE_HOST", "127.0.0.1")
BRIDGE_PORT = int(os.getenv("BRIDGE_PORT", "8765"))


def _refuse_already_running(holder: dict) -> None:
    """已有实例在跑：说清是谁、为什么不能起第二个，然后退出（退出码 2）。"""
    msg = ("已经有一个实例在运行，本次启动已取消。\n"
           f"  占用者：{si.describe(holder)}\n\n"
           "同一台机器只允许一个实例——它和本进程共用 state.json（采集水位）\n"
           "与微信库快照，两个一起跑会互相覆盖水位、重复采集投递。\n"
           "要重启，请先停止已有实例。\n"
           "（演示或排障可加 --allow-multi 跳过此检查）")
    print("[error] " + msg, file=sys.stderr)
    if sys.stdout is None:      # pythonw 启动：没有控制台，只能弹窗
        try:
            import ctypes
            ctypes.windll.user32.MessageBoxW(None, msg, "微信只读桥 · 已在运行", 0x40)
        except Exception:
            pass
    raise SystemExit(2)


def _demo_messages() -> list[dict]:
    """演示数据：字段结构与采集器推送的字典完全一致，人名/内容全部虚构。

    仅 --web-only --demo 时注入，用于无微信环境预览面板 UI
    （搜索 / 类型筛选 / 按天分组 / 会话侧栏 / 新消息高亮 / 导出）。
    会话名与消息内容都带「演示」字样，避免与真实数据混淆。
    """
    chats = [
        ("wxid_demo_alice", "演示·小爱", ["演示·小爱", "演示·阿伟"],
         ["今晚一起吃饭吗？", "收到，明天见", "这个功能确实好用", "面板比我想象的清晰"]),
        ("1234567890_demo@chatroom", "演示·家人群", ["演示·老爸", "演示·老妈", "演示·小爱"],
         ["周末回家吃饭", "降温了记得加衣服", "这周排班表在群里", "红包已发，手慢无"]),
        ("wxid_demo_bob", "演示·阿伟", ["演示·阿伟", "演示·我"],
         ["那个方案我看完了，第三节要改", "演示数据仅用于预览，非真实消息", "服务器日志我贴你邮箱了"]),
        ("gh_demo_official", "演示·公众号", ["演示·公众号"],
         ["【演示】微信 4.x 本地库只读方案发布", "【演示】每周精选：数据安全三则"]),
    ]
    now = int(time.time())
    out: list[dict] = []
    for ci, (user, uname, senders, texts) in enumerate(chats):
        shard = str(ci)
        for i in range(8):
            ct = now - (64 - i) * 1800 - ci * 600   # 近两天内，按时间升序铺开
            r = (ci * 8 + i) % 12
            if r == 3:
                mtype, content = "图片", "[图片] IMG_20261212_101533.jpg"
            elif r == 5:
                mtype, content = "语音", "[语音] 5″"
            elif r == 7:
                mtype, content = "视频", "[视频] 00:42"
            elif r == 9:
                mtype, content = "文件", "[文件] 演示报告-v2.pdf (2.4MB)"
            elif r == 11:
                mtype, content = "表情", "[表情] 加油鸭"
            else:
                mtype, content = "文本", texts[i % len(texts)]
            out.append({
                "local_id": i + 1,
                "type": mtype,
                "sender_username": senders[i % len(senders)],
                "sender_name": senders[i % len(senders)],
                "create_time": ct,
                "content": content,
                "sort_seq": ct * 1000 + i,   # 真实 sort_seq 是毫秒级时间戳量级
                "shard": shard,
                "user": user,
                "user_name": uname,
            })
    return out


def main() -> None:
    # 日志重定向到文件时（nohup / Start-Process -Redirect*）强制 UTF-8：
    # 否则 Windows 用 cp936 写、编辑器按 UTF-8 读，中文全是乱码。
    # 只在非终端时改，避免反过来把控制台（代码页 936）刷成乱码。
    for stream in (sys.stdout, sys.stderr):
        try:
            if not stream.isatty():
                stream.reconfigure(encoding="utf-8", errors="replace")
        except (AttributeError, ValueError, OSError):
            pass
    ap = argparse.ArgumentParser(description="微信只读桥 · 一体化模式（采集 + Web 单进程）")
    ap.add_argument("--once", action="store_true", help="只拉取一次后退出（Web 服务随之结束）")
    ap.add_argument("--dry-run", action="store_true", help="只打印到 stdout，不入库、不推进水位")
    ap.add_argument("--force-full", action="store_true", help="本轮忽略增量预筛，全量扫描所有会话")
    ap.add_argument("--web-only", action="store_true",
                    help="只起 Web 面板，不起采集器（无微信环境预览 / 排障）")
    ap.add_argument("--demo", action="store_true",
                    help="配合 --web-only：注入虚构演示数据（带「演示」标记）预览 UI")
    ap.add_argument("--allow-multi", action="store_true",
                    help="跳过单实例检查（仅排障/演示用；两个实例共用水位会互相踩）")
    args = ap.parse_args()

    # 单实例：同机只允许一个。采集器把「读到哪了」记在同一个 state.json 里，
    # 两个实例会各自推进、互相覆盖，表现为"消息时有时无"，还会重复投递。
    lock = None if args.allow_multi else si.SingleInstance()
    if lock is not None:
        try:
            lock.acquire({"port": BRIDGE_PORT,
                          "mode": "web-only" if args.web_only else "all-in-one"})
            atexit.register(lock.release)
        except si.AlreadyRunning as e:
            _refuse_already_running(e.holder)

    if args.web_only:
        # web-only 不加载 wechatauto（无需审计钩子），采集相关逻辑全部跳过
        import uvicorn
        sys.path.insert(0, str(ROOT / "bridge"))
        import app as bridge_app  # noqa: E402  导入即完成 messages.json 加载
        if args.demo:
            r = bridge_app.ingest_messages(_demo_messages(), source="demo-seed")
            print(f"[demo] 已注入 {r['added']} 条演示消息（全部为虚构数据）")
        print(f"[ok] 桥面板: http://{BRIDGE_HOST}:{BRIDGE_PORT}（web-only，未起采集器）")
        uvicorn.run(bridge_app.app, host=BRIDGE_HOST, port=BRIDGE_PORT,
                    log_level="warning", access_log=False)
        return

    # 红线 2 必须最先安装：后续任何 import（含 wechatauto.*）都受其约束
    hc.install_import_guard()

    # 桥服务（uvicorn 跑在后台线程；非主线程不会装信号处理器，安全）
    import uvicorn
    sys.path.insert(0, str(ROOT / "bridge"))
    import app as bridge_app  # noqa: E402  导入即完成 messages.json 加载

    # 优雅停止：/api/shutdown 先落盘，再通过 hook 置位 stop_event 让采集循环
    # 在下一轮 sleep 返回时退出（不硬杀，水位只会在交付成功后提交）。
    stop_event = threading.Event()
    bridge_app.set_shutdown_hook(stop_event.set)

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

    # 会话发现 + 真心跳：进程内直报（仅元数据，无消息内容）
    def deliver_sessions(sessions, status=None):
        bridge_app.ingest_sessions(sessions, status)
        return True

    db = hc.build_db()
    hc.assert_readonly_modules()
    state = hc.load_state()
    print(f"[info] 状态文件: {hc.STATE_PATH}")
    if hc.ALLOW_CHATS:
        print(f"[info] 会话白名单: {len(hc.ALLOW_CHATS)} 个")
    print("[info] 只读模式：仅调用 wechatauto.db 读库 API")
    try:
        hc.run_loop(db, state, deliver=deliver, config_fn=bridge_app.config_public,
                    sessions_fn=deliver_sessions if hc.SESSION_DISCOVERY else None,
                    dry_run=args.dry_run, once=args.once, force_full=args.force_full,
                    stop_event=stop_event)
    finally:
        # 正常退出：先停 pusher worker 并落盘消息/投递缓冲，再关 Web。
        # 顺序不能反——flush 里的 _persist 需要进程还活着。
        try:
            bridge_app.shutdown()
        except Exception:
            pass
        server.should_exit = True
        web.join(timeout=5)
        print("[info] 桥服务已关闭")


if __name__ == "__main__":
    main()
