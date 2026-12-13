"""wechatauto 快照层的两处只读修正（不写微信任何文件，只影响我们自己的解密副本）。

背景（2026-12-13 实测定位）：
  微信 4.x 的 message_0.db 头部「数据库页数」字段（offset 28, 4 字节大端）
  被 WCDB 故意留着不维护 —— 实测该库里写的是 24，而文件实际 7680 页。
  SQLite 遇到「头部页数与文件大小不符」时会按文件实际大小处理，所以能正常读。

  但包里 `_merge_wal()` 在合并 -wal 之后会「顺手纠正」这个字段（改成文件页数），
  于是页数变成 7680，SQLite 开始信任头部值并全库校验，把 25 页之后 WCDB 未使用
  的页判成 "never used" → PRAGMA quick_check 失败 → `_open()` 认为「WAL 合并失败」
  → 退回「仅主库快照」（缺最新消息）。实测：只差这 2 个字节，改则 quick_check 报错，
  不改则一切正常。

  叠加效应：失败时 `_open()` 仍把「当前 WAL 签名」写进 .stamp，导致后续轮次认为
  WAL 没变、不再重建 —— 一直复用缺尾巴的快照，直到微信自己 checkpoint 把新消息
  落进主库。表现就是「微信在后台时，几轮都收不到，之后突然一起冒出来」。

修正：
  1) `_merge_wal` 默认不改页数头（与微信自己的文件保持一致）；**仅当 WAL 帧号
     超出当前文件页数**（表在长大、需要扩文件）时才按原逻辑改写——那种情况
     不改头 SQLite 看不到新增页，属于原实现里必要的动作。
  2) `reset_failed_stamps()`：发现 .stamp 记录了合并失败(applied=-1)，清掉 WAL 签名，
     让下一轮重新尝试合并（否则会一直锁死在旧快照上）。

红线：本模块只操作我们自己 workdir 里的解密副本与 .stamp 文本，对微信目录
`xwechat_files/.../db_storage` 没有任何写操作，也不额外增加打开次数。
"""
from __future__ import annotations

import glob
import os
import struct
from typing import Any


def install(db_mod: Any) -> dict[str, Any]:
    """在 WeChatDB 上安装修正版 _merge_wal。返回安装结果（供启动日志打印）。"""
    cls = db_mod.WeChatDB
    if getattr(cls, "_wal_fix_installed", False):
        return {"patched": False, "reason": "already"}

    PAGE_SZ = db_mod.PAGE_SZ
    FRAME_SZ = cls.WAL_FRAME_SZ
    HDR_SZ = cls.WAL_HEADER_SZ
    decrypt_page = db_mod._decrypt_page

    def _merge_wal(self, dst: str, wal_path: str, key: bytes, from_frame: int) -> int:
        """把 -wal 中 salt 与当前 WAL 头一致的帧按页号覆盖进已解密的主库副本。

        与原实现唯一差异：**不修改 page 1 的页数字段**（WCDB 不维护它，改了会让
        SQLite 全库校验失败）。其余（salt 过滤、页类型校验、页1 magic 校验）保持一致。
        """
        if not os.path.exists(dst):
            return 0
        out = open(dst, "r+b")
        try:
            # 合并前文件物理页数（用于判断 WAL 帧是否真的写到文件尾之后）
            db_pages = (os.path.getsize(dst) + PAGE_SZ - 1) // PAGE_SZ
            max_pgno = 0
            last = from_frame
            with open(wal_path, "rb") as wal:
                wal_hdr = wal.read(HDR_SZ)
                wal_salt = wal_hdr[16:24]
                n = (os.path.getsize(wal_path) - HDR_SZ) // FRAME_SZ
                for i in range(from_frame, n):
                    wal.seek(HDR_SZ + i * FRAME_SZ)
                    hdr = wal.read(24)
                    page = wal.read(PAGE_SZ)
                    if len(page) < PAGE_SZ:
                        break
                    pgno = struct.unpack(">I", hdr[:4])[0]
                    last = i + 1
                    if hdr[8:16] != wal_salt:
                        continue      # 上一世代（已 checkpoint 过）的帧，跳过
                    pt = decrypt_page(key, page, pgno)
                    if pgno == 1:
                        if len(key) == 48:
                            if len(pt) < PAGE_SZ or pt[16:18] != b"\x01\x01":
                                continue
                        elif pt[:16] != b"SQLite format 3\x00":
                            continue
                    elif pt[0] not in (0, 2, 5, 10, 13):
                        continue
                    out.seek((pgno - 1) * PAGE_SZ)
                    out.write(pt)
                    if pgno > max_pgno:
                        max_pgno = pgno
            out.flush()
            # 保护分支：只有当 WAL 帧号**真的写到文件尾之后**（表在长大、需要扩文件）
            # 才更新 page1 的页数字段——这是原实现里必要的动作，否则 SQLite 看不到
            # 新增的页。其余情况一律保持 WCDB 原样（页数头不动），因为改头会让 SQLite
            # 全库校验把 WCDB 未使用的页判成 "never used"，反而毁掉快照。
            # 两个分支之后都还要过调用方的 quick_check：能修的就修，修不了的照旧退回
            # 「仅主库快照」。
            if max_pgno > db_pages:
                out.seek(0)
                page1 = out.read(PAGE_SZ)
                hdr_pages = struct.unpack(">I", page1[28:32])[0]
                if max_pgno != hdr_pages:
                    out.seek(0)
                    out.write(page1[:28] + struct.pack(">I", max_pgno) + page1[32:])
                    out.flush()
        finally:
            out.close()
        return last

    cls._merge_wal = _merge_wal
    cls._wal_fix_installed = True
    return {"patched": True, "reason": "ok"}


def reset_failed_stamps(workdir: str) -> int:
    """把「合并失败」的快照标记作废，让下一轮重新尝试合并。

    .stamp 格式：ver,mtime,size,wal_mtime,wal_size,applied
    applied = -1 表示上一轮 WAL 合并失败、当前副本缺最近消息。此时把 wal 签名清零，
    下一次 _open() 就会判定「WAL 变了」→ 重建并重试合并（代价 ≈ 一次 30MB 解密，
    仅出现在故障态；正常态 stamp 里 applied>=0，不会被这里动到）。
    """
    fixed = 0
    for stamp in glob.glob(os.path.join(workdir, "*.stamp")):
        try:
            with open(stamp, "r") as f:
                parts = f.read().strip().split(",")
            if len(parts) != 6 or parts[5] != "-1":
                continue
            with open(stamp, "w") as f:
                f.write("%s,%s,%s,0,0,0" % (parts[0], parts[1], parts[2]))
            fixed += 1
        except OSError:
            continue
    return fixed
