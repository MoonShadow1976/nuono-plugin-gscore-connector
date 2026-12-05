# nuono-plugin-gscore-connector

当前版本：**1.0.5**

Nuono 与 [GsCore（早柚核心 / gsuid_core）](https://github.com/Genshin-bots/gsuid_core) 之间的 WebSocket 连接件。

它把 Nuono 收到的聊天消息用**统一消息体**上报给 GsCore，再把 GsCore 下发的回复、撤回/禁言控制包和回执按原始会话转发回对应平台。GsCore 内部的游戏查询等插件因此可以直接在 Nuono 接入的所有平台上工作。

## 特性

- **一份平台无关的消息转换**：Nuono 适配器已经把各平台事件投影成统一的 OneBot 形状（`message_type` / `message` 段 / `sender` / `raw_message` / `route`），插件只维护这一份转换即可覆盖所有平台，不读取平台私有原包。
- **统一下发**：文本、图片（`base64://` / `link://` / `file://`）、@、引用、语音、视频、文件、Markdown、模板 Markdown、按钮退化、合并转发都走同一套转换；目标通过 Nuono 运行时路由精确解析，不拼平台私有 JSON。
- **QQ 官方被动回复窗口**：只有本连接确实收到、且仍在窗口内的 `msg_id` 才作为被动回复；订阅推送保存的旧 `msg_id` 超出窗口后自动改发主动消息，避免整条推送被 QQ 拒绝。
- **自动重连**：连接、收发、心跳、重连在同一个监督循环里。正常关闭、异常断开、心跳超时、读写出错都会按指数退避（带抖动）自动重连；插件禁用/卸载时由宿主任务作用域终止。
- **心跳检测**：主动发送 WebSocket ping，超过阈值没有入站数据即判定连接失效；对端（uvicorn）默认约 20–40 秒的 ping 超时同样会被接管。
- **完整协议支持**：二进制帧、`log_*` 日志回显、`echo` 撤回回执、`excute_delete_message` / `excute_ban_user` 控制包、`[合并转发]` 标记。
- **安全的配置**：`WS_TOKEN` 使用密码字段保存，状态命令与日志不输出 token。

## 安装

1. 确认 GsCore 正在运行。默认 WebSocket 地址为 `ws://127.0.0.1:8765`，连接路由为 `/ws/{bot_id}`。
2. 如果 GsCore 与 Nuono 不在同一台机器，或被反代到外网：在 GsCore 的 `data/config.json` 里配置 `WS_TOKEN`，并在本插件配置里填入同样的值。
3. 把本目录放进 Nuono 仓库的 `plugins/` 下（本目录已经是独立 Cargo workspace），重新执行 `cargo run`：Nuono 会自动组装并链接本机插件。
4. 在 Dashboard 插件页启用「早柚核心连接」，把 `server_url` 指向 GsCore 后保存。

开头出现 `已连接 GsCore WebSocket` 即连接成功；GsCore 控制台会显示对应连接。

开发调试：

```bash
cargo plugin doctor plugins/nuono-plugin-gscore-connector
cargo plugin check plugins/nuono-plugin-gscore-connector
cargo plugin test plugins/nuono-plugin-gscore-connector
```

## 配置

所有字段都可在 Dashboard 插件配置页修改，保存后立即生效；修改连接参数（地址、路由 ID、token、心跳、重连间隔）会自动重建连接。

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `server_url` | `ws://127.0.0.1:8765` | GsCore WebSocket 地址。可写基础地址，也可写完整路径 `wss://host/ws/{bot_id}`；`{bot_id}` 会替换成连接路由 ID |
| `connection_bot_id` | `Nuono` | 连接路由 ID，对应 GsCore 的 `/ws/{bot_id}`。重连保持同一 ID 可复用 core 的发送队列 |
| `ws_token` | 空 | GsCore 的 `WS_TOKEN`；本机/内网可信来源可留空 |
| `connect_timeout_secs` | 20 | 建连超时 |
| `heartbeat_secs` | 25 | 主动心跳间隔，0 关闭 |
| `heartbeat_timeout_secs` | 10 | 心跳应答超时 |
| `reconnect_initial_ms` | 1000 | 断线后首次重连等待（毫秒） |
| `reconnect_max_ms` | 30000 | 指数退避上限（毫秒） |
| `max_queued_frames` | 512 | 未连接期间缓存的上报条数上限，超出丢弃并记日志 |
| `max_frame_mib` | 64 | 单帧大小上限（MiB），与 GsCore 默认的 64 MiB 对齐 |
| `forward_enabled` | true | 是否把 Nuono 消息上报给 GsCore |
| `forward_private` | true | 是否上报私聊 |
| `forward_group` | true | 是否上报群聊/频道 |
| `require_at_in_group` | false | 群聊中只上报「@ 了机器人」的消息；关闭时全部上报，由 GsCore 判断是否响应 |
| `forward_images` | true | 是否上报图片 |
| `forward_media` | true | 是否上报语音/视频/文件 |
| `max_media_kib` | 8192 | 需要适配器下载/编码的单个媒体上限（KiB） |
| `expand_forwards` | true | 是否展开并上报合并转发 |
| `max_forward_depth` | 3 | 合并转发展开深度 |
| `platform_map` | 空 | 平台映射，格式 `nuono平台=GsCore平台id`，逗号/分号/换行分隔；留空使用内置映射 |
| `command_prefix` | `早柚` | 本地控制命令前缀；留空关闭 |
| `receive_enabled` | true | 是否接收并投递 GsCore 下发消息 |
| `recall_receipts` | true | 是否回传 `echo` 撤回回执 |
| `control_packets` | true | 是否执行撤回/禁言控制包 |

### 平台映射

内置映射（上报方向）：

| Nuono 平台 | GsCore `bot_id` |
| --- | --- |
| `onebot` | `onebot` |
| `qq_official`（群/私聊） | `qqgroup` |
| `qq_official`（频道） | `qqguild` |
| `telegram` | `telegram` |
| `discord` | `discord` |
| `feishu` | `feishu` |

下发时使用同一张表的反向映射（`qqgroup`/`qqguild` 都回到 `qq_official`），并兼容 `onebot:red` 这类带实现后缀的 `bot_id`。需要自定义时配置 `platform_map`，例如：

```text
onebot=onebot, qq_official=qqgroup, telegram=telegram
```

GsCore 的 `bot_id` 还决定 Markdown/按钮/模板能力（`SendMDPlatform` 等配置），自定义映射时与 GsCore 端配置保持一致。

## 本地控制命令

控制命令在 Nuono 本地拦截，**不会**上报给 GsCore。

| 命令 | 说明 |
| --- | --- |
| `早柚状态` | 查看连接状态、服务端地址、连接 ID、在线时长、收发/重连/回执统计与最近错误 |
| `早柚重连` | 强制重建连接（需要站点管理员及以上权限），后台会自动恢复 |
| `早柚帮助` | 显示帮助 |

前缀由 `command_prefix` 控制，可改成 `gs`、`nuono` 等；留空则关闭本地控制命令。

## 消息转换

### 上报：Nuono → GsCore `MessageReceive`

| Nuono 统一消息段 | GsCore 段 | 说明 |
| --- | --- | --- |
| `text` | `text` | 保留原始正文与命令前缀，由 GsCore 自己削前缀 |
| `image` | `image` | 可公开访问的 URL 原样上报；其余交给 `Bot::read_inbound_image` 统一取字节并转 `base64://` |
| `at` | `at` | 机器人被 @ 时会补一段 `at == bot_self_id`，GsCore 据此设置 `is_tome` |
| `reply` | `reply` + `reply_id` + `image` | 只读统一消息体 `reply` 快照：宿主已为 OneBot v11 等原包只有消息 ID 的平台自动补齐正文、发送者与图片，QQ 官方由适配器直接提供；插件把正文 / 消息 ID / 引用图拆成 GsCore 的三段，供 `ev.reply` / `ev.reply_id` / `ev.image_list` 读取 |
| `record` / `video` | `record` / `video` | 通过 `Bot::read_inbound_file` 统一转 `base64://` |
| `file` | `file` | 转为 GsCore 的 `文件名|内容` 格式 |
| `node` / `forward` | `node` | 按深度上限展开为扁平段；失败保留 `[合并转发]` 标记 |

同时上报 `bot_id`、`bot_self_id`、`uid`/`group_id`、`msg_id`、`sender`（昵称/名片/角色，OneBot 头像）与 `user_pm`（群主 2、管理员 3、普通 6，绝不使用 GsCore 保留的 0/1）。

### 下发：GsCore `MessageSend` → Nuono

| GsCore 段 | Nuono 处理 |
| --- | --- |
| `text` | 文本消息段 |
| `image` | `base64://` / `link://` / `file://` / URL 原样交给 Nuono 适配器 |
| `at` | 提及用户（非数字 ID 也保留原值） |
| `reply` / `reply_id` | 引用段（OneBot 要求数字 ID，非数字时跳过并记日志） |
| `record` / `video` | 语音/视频段 |
| `file` | 文件段（平台不支持时由 Nuono 适配器决定降级或报错） |
| `markdown` | Markdown 段；不支持富文本的平台由 Nuono 统一降级为文本 |
| `template_markdown` | QQ 官方模板 Markdown 原样下发；其他平台退化为模板参数文字 |
| `buttons` / `template_buttons` | 退化为 `[按钮] 文本 / 文本` 文本提示，用户仍可手动输入命令 |
| `node` | 无原生合并转发的平台逐条发送；节点内文本、图片、@、语音、视频、文件都会保留 |
| `group` / `image_size` | 路由/渲染辅助字段，忽略 |
| `log_*` | 按等级写入 Nuono 日志，**不会**当消息发送 |
| `excute_delete_message` / `excute_ban_user` | 撤回/禁言控制包，执行平台动作而不是发消息 |
| `echo` 非空 | 发送完成后回传 `recall_message_id` 回执（即使没拿到平台消息 ID 也回 `null`） |

## 限制与说明

- **只上报消息类事件**：本插件只声明消息事件过滤器，GsCore 的进群/退群/戳一戳等通知暂不会从 Nuono 上报。
- **不转发被其他插件认领的消息**：本插件使用空前缀探测回调，未被其他 Nuono 插件前缀认领的消息才会进入转换。已被其他插件前缀认领的 Nuono 命令不会被重复送往 GsCore。
- **引用消息**：只读取 Nuono 统一消息体的 `reply` 快照：`text` → GsCore `reply`，`id` → `reply_id`，`images` → 顶层 `image` 段（GsCore 要求引用图随消息一并上报）。宿主会在分发前为 OneBot v11 等缺快照的平台自动补齐（内部映射 `get_msg`），QQ 官方由适配器原包提供，插件不做平台分支、不解析平台原生包，也不再自行反查。
- **合并转发展开**：依赖平台适配器实现 `get_forward_msg`（OneBot 支持）；其他平台展开失败时只保留 `[合并转发]` 标记。
- **撤回/禁言**：当前实现覆盖 OneBot v11 的 `delete_msg` / `set_group_ban`；QQ 官方等平台会记录警告并跳过，不会误发空消息。
- **消息帧上限**：GsCore 与插件默认都按 64 MiB 收发；超大 base64 图片仍可能被平台或 GsCore 拒收，可开启 GsCore 的「发送图片自动转链接」降低带宽。
- **`wss://` 证书**：插件使用系统可信的公共根证书校验。自签名证书的反代需要换成受信任证书，或让 Nuono 与 GsCore 走内网 `ws://`。
- **QQ 频道**：QQ 官方适配器对频道消息的下发能力有限；QQ 群/私聊（`qqgroup`）在被动回复窗口内按 `msg_id` 回复，窗口外按主动消息发送。
- **QQ 官方定时推送**：QQ 官方的群/私聊主动消息受平台配额限制；订阅推送（公告等）会复用订阅时的旧 `msg_id`，插件会自动改发主动消息，但若机器人没有主动消息配额，平台仍会拒绝。需要稳定推送建议通过 OneBot（如 NapCat）接入，或确认机器人已具备主动消息权限。
- **GsCore 不会收到平台投递结果**：GsCore 的 `target_send` 只负责把 `MessageSend` 写进 WebSocket，平台是否真正接收要看 Nuono/插件日志；因此「GsCore 无报错」不等于用户一定收到。

## 排查

| 现象 | 排查方向 |
| --- | --- |
| 一直显示「未连接」 | `server_url` 主机/端口是否正确；GsCore 是否监听 `0.0.0.0`；Dashboard 或日志中的最近错误 |
| 外网连接被立刻关闭（1008） | GsCore 未配置 `WS_TOKEN`，或 token 不一致；连续 5 次失败会封禁来源 IP |
| 日志出现 `心跳超时` 并重连 | 网络抖动或对端事件循环阻塞；连接会自动恢复 |
| GsCore 收不到命令 | 群里默认需要 @ 机器人（或把 `require_at_in_group` 设为 false）；确认平台 `bot_id` 映射与 GsCore 触发器一致 |
| 回复发不到平台 | 查看日志中的「找不到对应的 Nuono 机器人路由」；确认对应平台适配器在线、`bot_self_id` 与上报一致 |
| 图片/语音发不出 | 平台适配器可能不支持该媒体类型；查看 GsCore/插件告警日志 |
| 定时推送（公告/体力）收不到 | 先在 Nuono 日志搜索「投递 GsCore 下发消息失败」「QQ 官方下发消息引用的 msg_id 已超出被动回复窗口」「找不到对应的 Nuono 机器人路由」；QQ 官方群推送还受主动消息配额限制，GsCore 侧不会报错 |
| GsCore 日志出现「[订阅] 机器人xxx不存在, 该消息无法发送!」 | 订阅记录里的 `WS_BOT_ID` 还是旧连接 ID（换连接件/换平台后最常见），GsCore 在 `Subscribe.send()` 里就返回了，根本不会发到 Nuono。用当前连接重新订阅，或按当前 `connection_bot_id` 更新 `subscribe.WS_BOT_ID`；换平台时还要同步 `bot_id` / `bot_self_id` / `group_id` / `user_id` |
| 按钮/模板消息收不到 | QQ 官方支持 `template_markdown`；其他平台会退化为文字。`card` 段仍未支持，日志会给出告警 |
| 引用图没进 GsCore | 确认宿主已为引用消息补全统一消息体快照（宿主日志中的入站引用补齐）；OneBot 需要协议端支持 `get_msg`（NapCat / Lagrange / go-cqhttp 均支持），QQ 官方依赖原包自带的引用快照 |


## 许可

GPL-3.0-only，与 Nuono 框架一致。
