# Stream Monitor v0.2.2

用于排查 SillyTavern 流式生成中途 stall / abort / 固定超时。

## 前端扩展

默认可继续使用旁观模式；排查断流时使用深度模式。

v0.2.2 新增导出字段：
- `streamRuntimeSec`
- `responseAgeAtLastChunkSec`
- `requestAgeAtLastChunkSec`
- `stallFingerprint`
- `suspectedFixedTimeoutSec`

如果卡流时间接近常见固定阈值 600 / 900 / 1200 / 1800 秒，会标记为 `fixed-timeout-like`；否则在已出现 stall 的情况下标记为 `random-stall-like`。这只是故障指纹，不是根因判定。

## Server Companion（推荐用于定位根因）

`plugin/` 是可选的 SillyTavern Server Plugin。它不保存 prompt、回复正文、Authorization 或 API key，只记录时间、状态码、字节数和远端 endpoint（自动去掉 query）。

它同时记录：
- 浏览器请求进入 ST 的时间
- ST 对浏览器第一次/最后一次写数据的时间
- ST 向远端 API 发请求的时间
- 远端响应头时间
- ST 从远端收到第一/最后一个 body chunk 的时间
- 上游 `end / close / aborted / error / timeout`
- 上游 30 / 60 / 120 秒 stall

前端在“复制最近一次 / 复制全部日志”时会自动尝试读取 `/api/plugins/stream-monitor-server/recent`，如果 companion 已加载，就把服务端记录一起附在导出 JSON 里。

### Server Plugin 安装

SillyTavern 需要 `config.yaml` 中 `enableServerPlugins: true`。将本仓库的 `plugin` 目录放到：

`SillyTavern/plugins/stream-monitor-server/`

然后完整重启 SillyTavern。

### 如何读服务端日志

如果下一次前端 `lastChunkAt` 停止，同时服务端某个 upstream 的 `lastBodyChunkAt` 也同一时刻停止并出现 stall，说明 **ST 本身没有继续收到上游数据**，问题在 ST 之外（上游 / 中转 / 代理 / 网络链路）。

如果服务端 upstream 仍持续收到数据，但 `downstreamLastWriteAt` 或前端 `lastChunkAt` 已停止，则应优先检查 **SillyTavern 转发层**。

## 数据保留

前端与服务端都只保留最近 50 次生成记录，自动滚动删除最旧记录。
