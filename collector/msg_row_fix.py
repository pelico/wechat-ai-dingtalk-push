"""给消息字典补回 server_id（微信服务端消息 ID）。

背景：库里 `_shard_rows()` 的 SELECT 是带 `server_id` 的，但组装返回字典的
`_msg_row_to_dict()` 只放了 local_id / type / sender / create_time / content /
sort_seq / shard，把 `server_id` 丢掉了。于是采集器只能拿 local_id 当唯一键，
而 local_id 在「跨账号」「跨分片」「重装重建库」三种情况下都不唯一——两个号
的库同叫 message_0.db、local_id 都从 1 开始，算出来的 source_id 会一模一样。

这里只在转换层补一个字段（纯读侧，不碰 SQL、不改查询），让 source_id 能优先
用服务端 ID。拿不到时仍退回 `{shard}-{local_id}`，行为与之前一致。

用法：在加载完 wechatauto.db 之后、构造 WeChatDB 之前调用 `install(db_module)`。
"""
from __future__ import annotations


def install(db_module) -> str:
    """给 WeChatDB._msg_row_to_dict 打补丁，返回值说明补丁状态。"""
    cls = db_module.WeChatDB
    if getattr(cls, "_server_id_patched", False):
        return "server_id 补丁已在位（跳过重复安装）"

    orig = cls._msg_row_to_dict

    def _msg_row_to_dict(self, r, maps=None):
        out = orig(self, r, maps)
        try:
            sid = r["server_id"]
        except (KeyError, IndexError, TypeError):
            sid = None
        # 0 / None 都表示「没有服务端 ID」（本地生成的消息、系统消息等）
        out["server_id"] = sid or None
        return out

    cls._msg_row_to_dict = _msg_row_to_dict
    cls._server_id_patched = True
    return "server_id 已并入消息字典（source_id 可用 srv- 前缀）"
