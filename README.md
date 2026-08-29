# Stream Monitor v0.2.1

修复与新增：
- “复制全部日志”现在导出 `{count, records}`，复制成功会明确提示实际条数。
- 修复网络事件字段冲突：事件仍叫 `CONNECTION_CHANGE`，连接类型单独写入 `connectionType`。
- 深度模式新增卡流检测：
  - 30 秒无新 chunk -> `STALL_30S`
  - 60 秒无新 chunk -> `STALL_60S`
  - 120 秒无新 chunk -> `STALL_120S`
- 每次 stall 同时记录 `online / hidden / connectionType / effectiveType / downlink / rtt` 快照。
- 仍然最多只保留最近 50 次生成记录，自动滚动删除最旧记录。

升级时请完整重启 SillyTavern，并关闭当前浏览器页面后重新打开。
