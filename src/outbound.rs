//! 下发消息处理：GsCore `MessageSend` → Nuono 平台动作。
//!
//! 所有平台共用同一套消息段转换。平台差异只保留在两处：
//! 1. 路由解析：把 GsCore 的 `bot_id` / `bot_self_id` 映射回 Nuono 运行时路由；
//! 2. 控制包：撤回/禁言通过各平台适配器支持的动作名执行。
//!
//! 协议要求（对应 GsCore `gscore-adapter-development` 文档）：
//! - `log_*` 日志包只打印，绝不当消息发送；
//! - `excute_delete_message` / `excute_ban_user` 在普通分发前短路；
//! - `echo` 非空时，无论成功与否都要回传 `recall_message_id` 回执。

use std::sync::Arc;
use std::sync::atomic::Ordering;

use nuono_plugin::serde_json::{Value, json};
use nuono_plugin::{MessageSegment, RuntimeActionReceipt, RuntimeBotRoute, RuntimeMessageTarget};

use crate::bridge::Bridge;
use crate::protocol::{GsLogLevel, Message, MessageSend, split_file_payload};

/// 单条下发最多拆出的消息帧数（主要限制合并转发展开）。
const MAX_OUTBOUND_FRAMES: usize = 50;

/// 处理一条 GsCore 下发消息。
pub(crate) async fn process(bridge: Arc<Bridge>, send: MessageSend) {
    let settings = bridge.settings().await;
    if !settings.config.receive_enabled {
        return;
    }

    if let Some(level) = send.log_level(&settings.config.connection_bot_id) {
        bridge.counters.log_packets.fetch_add(1, Ordering::Relaxed);
        let text = send
            .segments()
            .first()
            .and_then(Message::data_str)
            .unwrap_or("")
            .to_string();
        log_line(level, &text);
        return;
    }

    if settings.config.control_packets {
        if let Some(segment) = send.single_segment("excute_delete_message") {
            handle_delete(&bridge, &send, segment).await;
            return;
        }
        if let Some(segment) = send.single_segment("excute_ban_user") {
            handle_ban(&bridge, &send, segment).await;
            return;
        }
    }

    let Some(route) = bridge.resolve_route(&send.bot_id, &send.bot_self_id).await else {
        tracing::warn!(
            bot_id = %send.bot_id,
            bot_self_id = %send.bot_self_id,
            "找不到对应的 Nuono 机器人路由，丢弃 GsCore 下发消息"
        );
        bridge
            .counters
            .outbound_errors
            .fetch_add(1, Ordering::Relaxed);
        if let Some(echo) = send.echo.as_deref().filter(|echo| !echo.is_empty()) {
            send_receipt(&bridge, &send, echo, &[]);
        }
        return;
    };

    let Some(target) = build_target(&route, &send) else {
        tracing::warn!(
            bot_id = %send.bot_id,
            target_type = ?send.target_type,
            target_id = ?send.target_id,
            "GsCore 下发消息缺少有效目标，丢弃"
        );
        bridge
            .counters
            .outbound_errors
            .fetch_add(1, Ordering::Relaxed);
        if let Some(echo) = send.echo.as_deref().filter(|echo| !echo.is_empty()) {
            send_receipt(&bridge, &send, echo, &[]);
        }
        return;
    };

    let frames = encode_content(&send);
    let echo = send.echo.clone().filter(|echo| !echo.is_empty());
    if frames.is_empty() {
        tracing::warn!("GsCore 下发消息没有可投递的内容段");
        if let Some(echo) = echo {
            send_receipt(&bridge, &send, &echo, &[]);
        }
        return;
    }

    let Some(echo) = echo else {
        send_frames(&bridge, &target, &send, &frames, false).await;
        return;
    };

    if settings.config.recall_receipts {
        // 需要平台回执时用受管任务发送，避免回执等待（OneBot 最长 30 秒）阻塞接收循环。
        let task_bridge = bridge.clone();
        let task_target = target.clone();
        let task_frames = frames.clone();
        let task_send = send.clone();
        let task_echo = echo.clone();
        let spawned = bridge
            .tasks()
            .try_spawn("gscore-connector-recall-send", async move {
                let ids =
                    send_frames(&task_bridge, &task_target, &task_send, &task_frames, true).await;
                send_receipt(&task_bridge, &task_send, &task_echo, &ids);
            });
        if !spawned {
            let ids = send_frames(&bridge, &target, &send, &frames, true).await;
            send_receipt(&bridge, &send, &echo, &ids);
        }
    } else {
        send_frames(&bridge, &target, &send, &frames, false).await;
        send_receipt(&bridge, &send, &echo, &[]);
    }
}

fn log_line(level: GsLogLevel, text: &str) {
    match level {
        GsLogLevel::Trace => tracing::trace!(target: "gsuid_core", "{text}"),
        GsLogLevel::Debug => tracing::debug!(target: "gsuid_core", "{text}"),
        GsLogLevel::Info | GsLogLevel::Success => tracing::info!(target: "gsuid_core", "{text}"),
        GsLogLevel::Warning => tracing::warn!(target: "gsuid_core", "{text}"),
        GsLogLevel::Error => tracing::error!(target: "gsuid_core", "{text}"),
    }
}

fn build_target(route: &RuntimeBotRoute, send: &MessageSend) -> Option<RuntimeMessageTarget> {
    let target_id = send
        .target_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())?;
    let target_type = send
        .target_type
        .as_deref()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let target = match target_type.as_str() {
        "direct" | "private" => RuntimeMessageTarget::private(route.clone(), target_id),
        "channel" | "sub_channel" | "guild" => {
            RuntimeMessageTarget::channel(route.clone(), target_id, None::<String>)
        }
        _ => RuntimeMessageTarget::group(route.clone(), target_id),
    };
    match target.validate() {
        Ok(()) => Some(target),
        Err(error) => {
            tracing::warn!(error = %error, "GsCore 下发目标校验失败");
            None
        }
    }
}

/// 逐帧投递，返回平台消息 ID 列表（用于 `echo` 回执）。
///
/// 绝大多数平台走 Nuono 的标准 `send_routed` / `send_routed_notify`；QQ 官方是被动回复
/// 平台，发送时必须回填原消息 `msg_id`，而标准入口不携带额外参数，因此这里按同一套
/// 目标参数构造动作后再补上 `message_id`（富文本段由 QQ 适配器自行解析）。
async fn send_frames(
    bridge: &Bridge,
    target: &RuntimeMessageTarget,
    send: &MessageSend,
    frames: &[Vec<MessageSegment>],
    want_ids: bool,
) -> Vec<String> {
    let Some(bot) = bridge.bot() else {
        tracing::warn!("插件没有可用的 Bot 上下文，无法投递 GsCore 下发消息");
        bridge
            .counters
            .outbound_errors
            .fetch_add(1, Ordering::Relaxed);
        return Vec::new();
    };
    let passive_reply_platform = target.route.platform.eq_ignore_ascii_case("qq_official");
    let mut ids = Vec::new();
    for frame in frames.iter().take(MAX_OUTBOUND_FRAMES) {
        if frame.is_empty() {
            continue;
        }
        if passive_reply_platform {
            let action = match build_passive_reply_action(target, frame, &send.msg_id) {
                Ok(action) => action,
                Err(error) => {
                    bridge
                        .counters
                        .outbound_errors
                        .fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(error = %error, "构造 QQ 官方被动回复失败");
                    continue;
                }
            };
            if want_ids {
                match bot.call_routed(&target.route, action).await {
                    Ok(value) => {
                        bridge
                            .counters
                            .outbound_frames
                            .fetch_add(1, Ordering::Relaxed);
                        ids.extend(RuntimeActionReceipt::from_value(value).message_ids);
                    }
                    Err(error) => {
                        bridge
                            .counters
                            .outbound_errors
                            .fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(error = %error, "投递 GsCore 下发消息失败");
                    }
                }
            } else {
                match bot.notify_routed(&target.route, action).await {
                    Ok(()) => {
                        bridge
                            .counters
                            .outbound_frames
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    Err(error) => {
                        bridge
                            .counters
                            .outbound_errors
                            .fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(error = %error, "投递 GsCore 下发消息失败");
                    }
                }
            }
            continue;
        }
        if want_ids {
            match bot.send_routed(target, frame.clone()).await {
                Ok(receipt) => {
                    bridge
                        .counters
                        .outbound_frames
                        .fetch_add(1, Ordering::Relaxed);
                    ids.extend(receipt.message_ids);
                }
                Err(error) => {
                    bridge
                        .counters
                        .outbound_errors
                        .fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(error = %error, "投递 GsCore 下发消息失败");
                }
            }
        } else {
            match bot.send_routed_notify(target, frame.clone()).await {
                Ok(()) => {
                    bridge
                        .counters
                        .outbound_frames
                        .fetch_add(1, Ordering::Relaxed);
                }
                Err(error) => {
                    bridge
                        .counters
                        .outbound_errors
                        .fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(error = %error, "投递 GsCore 下发消息失败");
                }
            }
        }
    }
    ids
}

/// 构造带 `message_id` 的规范 `send_msg` 动作（QQ 官方被动回复必需）。
fn build_passive_reply_action(
    target: &RuntimeMessageTarget,
    frame: &[MessageSegment],
    msg_id: &str,
) -> Result<Value, String> {
    let message = nuono_plugin::SendableMessage::Segments(frame.to_vec());
    let mut action = nuono_plugin::api::routed::build_send_msg_action_owned(
        &target.route.platform,
        target,
        message,
    )
    .map_err(|error| error.to_string())?;
    if !msg_id.trim().is_empty()
        && let Some(params) = action.get_mut("params").and_then(Value::as_object_mut)
    {
        params.insert("message_id".into(), json!(msg_id.trim()));
    }
    Ok(action)
}

fn send_receipt(bridge: &Bridge, send: &MessageSend, echo: &str, ids: &[String]) {
    let receipt = Bridge::receipt(&send.bot_id, &send.bot_self_id, echo, ids);
    bridge.send_receipt(&receipt);
}

/// 把 GsCore 内容段编码成一批 Nuono 消息帧。
pub(crate) fn encode_content(send: &MessageSend) -> Vec<Vec<MessageSegment>> {
    let mut frames: Vec<Vec<MessageSegment>> = Vec::new();
    let mut current: Vec<MessageSegment> = Vec::new();
    for segment in send.segments() {
        let kind = segment.type_str();
        let data = segment.data.as_ref().unwrap_or(&Value::Null);
        match kind {
            "text" => {
                if let Some(text) = data.as_str()
                    && !text.is_empty()
                {
                    current.push(MessageSegment::text(text));
                }
            }
            "image" => match decode_image_source(data) {
                Some(source) => current.push(MessageSegment::image(source)),
                None => warn_unsupported(kind),
            },
            "at" | "mention" => {
                if let Some(id) = data_id(data) {
                    current.push(MessageSegment::at_user(id));
                }
            }
            "reply" | "reply_id" => match decode_reply_id(data) {
                Some(id) => current.push(MessageSegment::reply(id)),
                None => warn_unsupported(kind),
            },
            "record" | "voice" => match decode_media_source(data) {
                Some(file) => current.push(MessageSegment::record(file)),
                None => warn_unsupported(kind),
            },
            "video" => match decode_media_source(data) {
                Some(file) => current.push(MessageSegment::video(file)),
                None => warn_unsupported(kind),
            },
            "file" => match data.as_str().and_then(split_file_payload) {
                Some((name, content)) => {
                    let content = content.strip_prefix("link://").unwrap_or(content);
                    current.push(MessageSegment::file(content, name));
                }
                None => warn_unsupported(kind),
            },
            "markdown" => {
                if let Some(text) = data.as_str()
                    && !text.is_empty()
                {
                    current.push(MessageSegment::markdown(text));
                }
            }
            "buttons" | "template_buttons" => {
                if let Some(text) = buttons_fallback_text(data) {
                    current.push(MessageSegment::text(text));
                }
            }
            "node" => {
                if !current.is_empty() {
                    frames.push(std::mem::take(&mut current));
                }
                frames.extend(node_frames(data));
            }
            // `group` 是双 ID 平台的第二定位 ID，`image_size` 只配合 markdown 生效。
            "group" | "image_size" | "template_markdown" | "card" => {}
            other => {
                tracing::debug!(kind = other, "忽略不支持的 GsCore 下发消息段");
            }
        }
    }
    if !current.is_empty() {
        frames.push(current);
    }
    frames.truncate(MAX_OUTBOUND_FRAMES);
    frames
}

fn warn_unsupported(kind: &str) {
    tracing::warn!(kind, "GsCore 下发消息段内容无法解析，已跳过该段");
}

fn decode_image_source(data: &Value) -> Option<String> {
    let raw = data.as_str()?.trim();
    if raw.is_empty() {
        return None;
    }
    if let Some(url) = raw.strip_prefix("link://") {
        let url = url.trim();
        return (!url.is_empty()).then(|| url.to_string());
    }
    if raw.starts_with("base64://")
        || raw.starts_with("file://")
        || is_public_url(raw)
        || raw.starts_with("data:image/")
    {
        return Some(raw.to_string());
    }
    if looks_like_base64(raw) {
        return Some(format!("base64://{raw}"));
    }
    tracing::warn!(source = truncate(raw, 80), "不支持的图片地址形态");
    None
}

fn decode_media_source(data: &Value) -> Option<String> {
    let raw = data.as_str()?.trim();
    if raw.is_empty() {
        return None;
    }
    if let Some(url) = raw.strip_prefix("link://") {
        let url = url.trim();
        return (!url.is_empty()).then(|| url.to_string());
    }
    if raw.starts_with("base64://") || is_public_url(raw) || raw.starts_with("file://") {
        return Some(raw.to_string());
    }
    if looks_like_base64(raw) {
        return Some(format!("base64://{raw}"));
    }
    None
}

fn decode_reply_id(data: &Value) -> Option<i64> {
    let raw = data_id(data)?;
    match raw.parse::<i64>() {
        Ok(id) => Some(id),
        Err(_) => {
            tracing::debug!(id = %raw, "引用消息 ID 不是数字，当前平台无法表达该引用段");
            None
        }
    }
}

fn data_id(data: &Value) -> Option<String> {
    match data {
        Value::String(text) => {
            let text = text.trim();
            (!text.is_empty()).then(|| text.to_string())
        }
        Value::Number(number) => Some(number.to_string()),
        Value::Object(map) => {
            for key in ["user_id", "qq", "id", "target_id", "message_id"] {
                if let Some(id) = map.get(key).and_then(data_id) {
                    return Some(id);
                }
            }
            None
        }
        _ => None,
    }
}

/// 按钮无法在多数平台上原样重建时，退化成可见的文字提示（用户仍可手动输入命令）。
fn buttons_fallback_text(data: &Value) -> Option<String> {
    let mut labels = Vec::new();
    collect_button_labels(data, &mut labels);
    if labels.is_empty() {
        return None;
    }
    labels.truncate(8);
    Some(format!("[按钮] {}", labels.join(" / ")))
}

fn collect_button_labels(data: &Value, labels: &mut Vec<String>) {
    match data {
        Value::Array(items) => {
            for item in items {
                collect_button_labels(item, labels);
            }
        }
        Value::Object(map) => {
            if let Some(text) = map
                .get("text")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|text| !text.is_empty())
            {
                labels.push(text.to_string());
            } else if let Some(text) = map
                .get("data")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|text| !text.is_empty())
            {
                labels.push(text.to_string());
            } else {
                for value in map.values() {
                    collect_button_labels(value, labels);
                }
            }
        }
        _ => {}
    }
}

/// 合并转发拆成逐条消息发送（与 GsCore 官方适配器一致；多数平台没有原生合并转发）。
fn node_frames(data: &Value) -> Vec<Vec<MessageSegment>> {
    let mut frames = Vec::new();
    let Some(items) = data.as_array() else {
        return frames;
    };
    for item in items.iter().take(MAX_OUTBOUND_FRAMES) {
        let kind = item.get("type").and_then(Value::as_str).unwrap_or("");
        let data = item.get("data").unwrap_or(&Value::Null);
        match kind {
            "text" => {
                if let Some(text) = data.as_str()
                    && !text.is_empty()
                {
                    frames.push(vec![MessageSegment::text(text)]);
                }
            }
            "image" => {
                if let Some(source) = decode_image_source(data) {
                    frames.push(vec![MessageSegment::image(source)]);
                }
            }
            "at" => {
                if let Some(id) = data_id(data) {
                    frames.push(vec![MessageSegment::at_user(id)]);
                }
            }
            _ => {}
        }
    }
    frames
}

async fn handle_delete(bridge: &Arc<Bridge>, send: &MessageSend, segment: &Message) {
    let Some(route) = bridge.resolve_route(&send.bot_id, &send.bot_self_id).await else {
        tracing::warn!("撤回控制包找不到对应的 Nuono 机器人路由");
        return;
    };
    let Some(bot) = bridge.bot() else {
        return;
    };
    let Some(message_id) = segment
        .data
        .as_ref()
        .and_then(|data| data.get("message_id"))
        .and_then(data_id)
    else {
        tracing::warn!("撤回控制包缺少 message_id");
        return;
    };
    if !route.platform.eq_ignore_ascii_case("onebot") {
        tracing::warn!(
            platform = %route.platform,
            "当前平台的撤回动作尚未适配，忽略撤回控制包"
        );
        return;
    }
    let params = match message_id.parse::<i64>() {
        Ok(id) => json!({"message_id": id}),
        Err(_) => json!({"message_id": message_id}),
    };
    let action = json!({"action": "delete_msg", "params": params});
    match bot.notify_routed(&route, action).await {
        Ok(()) => tracing::debug!(message_id, "已执行 GsCore 撤回请求"),
        Err(error) => {
            bridge
                .counters
                .outbound_errors
                .fetch_add(1, Ordering::Relaxed);
            tracing::warn!(error = %error, "执行 GsCore 撤回请求失败");
        }
    }
}

async fn handle_ban(bridge: &Arc<Bridge>, send: &MessageSend, segment: &Message) {
    let Some(route) = bridge.resolve_route(&send.bot_id, &send.bot_self_id).await else {
        tracing::warn!("禁言控制包找不到对应的 Nuono 机器人路由");
        return;
    };
    let Some(bot) = bridge.bot() else {
        return;
    };
    if !route.platform.eq_ignore_ascii_case("onebot") {
        tracing::warn!(
            platform = %route.platform,
            "当前平台的禁言动作尚未适配，忽略禁言控制包"
        );
        return;
    }
    let Some(data) = segment.data.as_ref().and_then(Value::as_object) else {
        tracing::warn!("禁言控制包内容格式无效");
        return;
    };
    let user_id = data.get("user_id").and_then(data_id);
    let group_id = data.get("group_id").and_then(data_id).or_else(|| {
        (send.target_type.as_deref() == Some("group"))
            .then(|| send.target_id.clone())
            .flatten()
    });
    let duration = data.get("duration").and_then(|value| {
        value
            .as_i64()
            .or_else(|| value.as_str().and_then(|text| text.parse::<i64>().ok()))
    });
    let (Some(user_id), Some(group_id), Some(duration)) = (user_id, group_id, duration) else {
        tracing::warn!("禁言控制包缺少 user_id/group_id/duration");
        return;
    };
    let (Ok(user_id), Ok(group_id)) = (user_id.parse::<i64>(), group_id.parse::<i64>()) else {
        tracing::warn!("禁言控制包的 OneBot 目标 ID 不是数字，忽略");
        return;
    };
    let action = json!({
        "action": "set_group_ban",
        "params": {
            "group_id": group_id,
            "user_id": user_id,
            "duration": duration.clamp(0, 30 * 24 * 60 * 60),
        }
    });
    match bot.notify_routed(&route, action).await {
        Ok(()) => tracing::debug!(user_id, group_id, duration, "已执行 GsCore 禁言请求"),
        Err(error) => {
            bridge
                .counters
                .outbound_errors
                .fetch_add(1, Ordering::Relaxed);
            tracing::warn!(error = %error, "执行 GsCore 禁言请求失败");
        }
    }
}

fn is_public_url(source: &str) -> bool {
    let lower = source.to_ascii_lowercase();
    lower.starts_with("http://") || lower.starts_with("https://")
}

fn looks_like_base64(value: &str) -> bool {
    value.len() >= 64
        && !value.chars().any(char::is_whitespace)
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '/' | '='))
}

fn truncate(value: &str, limit: usize) -> String {
    value.chars().take(limit).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::Message;
    use nuono_plugin::RuntimeTargetKind;

    fn send(content: Vec<Message>) -> MessageSend {
        MessageSend {
            bot_id: "onebot".into(),
            bot_self_id: "10000".into(),
            target_type: Some("group".into()),
            target_id: Some("8888".into()),
            content: Some(content),
            ..MessageSend::default()
        }
    }

    fn text_of(segment: &MessageSegment) -> String {
        segment.to_json()["data"]["text"]
            .as_str()
            .unwrap_or_default()
            .to_string()
    }

    #[test]
    fn text_and_image_share_one_frame() {
        let send = send(vec![
            Message::text("查询"),
            Message::image("link://https://example.com/a.png"),
        ]);
        let frames = encode_content(&send);
        assert_eq!(frames.len(), 1);
        assert_eq!(text_of(&frames[0][0]), "查询");
        let image = frames[0][1].to_json();
        assert_eq!(image["data"]["file"], "https://example.com/a.png");
    }

    #[test]
    fn unsupported_media_is_skipped_without_failing_other_segments() {
        let send = send(vec![
            Message::new("image", json!("not-a-valid-source")),
            Message::text("还在"),
        ]);
        let frames = encode_content(&send);
        assert_eq!(frames.len(), 1);
        assert_eq!(text_of(&frames[0][0]), "还在");
    }

    #[test]
    fn node_is_flattened_into_separate_frames() {
        let node = Message::node(vec![
            Message::text("第一条"),
            Message::image("https://example.com/a.png"),
        ]);
        let frames = encode_content(&send(vec![Message::text("开头"), node]));
        assert_eq!(frames.len(), 3);
        assert_eq!(text_of(&frames[0][0]), "开头");
        assert_eq!(text_of(&frames[1][0]), "第一条");
    }

    #[test]
    fn buttons_degrade_to_text() {
        let buttons = json!([
            {"text": "查询体力", "data": "查询体力"},
            {"text": "状态", "data": "状态"}
        ]);
        let text = buttons_fallback_text(&buttons).unwrap();
        assert!(text.contains("查询体力"));
        assert!(text.contains("状态"));
    }

    #[test]
    fn target_kinds_follow_target_type() {
        let route = RuntimeBotRoute::new("onebot", "10000", "10000");
        let group = build_target(&route, &send(vec![Message::text("x")])).unwrap();
        assert!(matches!(group.kind, RuntimeTargetKind::Group { .. }));
        let mut private = send(vec![Message::text("x")]);
        private.target_type = Some("direct".into());
        private.target_id = Some("999".into());
        let private = build_target(&route, &private).unwrap();
        assert!(matches!(private.kind, RuntimeTargetKind::Private { .. }));
    }

    #[test]
    fn qq_official_passive_reply_carries_original_message_id() {
        let route = RuntimeBotRoute::new("qq_official", "app-instance", "app-id");
        let target = RuntimeMessageTarget::group(route, "group-openid");
        let action =
            build_passive_reply_action(&target, &[MessageSegment::text("hi")], "msg-1").unwrap();
        assert_eq!(action["action"], "send_msg");
        assert_eq!(action["params"]["message_type"], "group");
        assert_eq!(action["params"]["group_openid"], "group-openid");
        assert_eq!(action["params"]["message_id"], "msg-1");
        assert_eq!(action["params"]["message"][0]["data"]["text"], "hi");
    }
}
