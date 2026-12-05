//! 入站消息统一转换：Nuono 运行时事件 → GsCore `MessageReceive`。
//!
//! 关键点是**只写一份平台无关的转换**：Nuono 各适配器已经把平台事件投影成统一的
//! OneBot 形状（`post_type` / `message_type` / `message` 段 / `sender` / `raw_message`），
//! 这里在此基础上产出 GsCore 的消息体，而不是为每个平台各写一套解析。
//!
//! 文本、@、引用、图片、语音/视频、文件、合并转发都按 GsCore 协议做归一：
//! - 图片：可公开访问的 URL 原样上报，其余交给 `Bot::read_inbound_image` 统一取字节后转 base64；
//! - 语音/视频/文件：交给 `Bot::read_inbound_file` 统一取字节；
//! - 引用：优先用统一消息体自带的快照；平台不提供快照（OneBot v11 的 `reply`
//!   段只有消息 ID）时调用 `Bot::get_message` 反查 `get_msg` 补齐正文与引用图；
//! - 合并转发：按深度上限展开成扁平的 `node` 段，失败只保留 `[合并转发]` 标记。

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use nuono_plugin::domain::MessageSegment as DomainMessageSegment;
use nuono_plugin::serde_json::{Map, Value, json};
use nuono_plugin::{Event, FetchedMessage, MessageLookup, RuntimeBotRoute};

use crate::bridge::Bridge;
use crate::config::Settings;
use crate::protocol::{Message, MessageReceive, NODE_MARK};

/// 单条合并转发最多展开的消息段数量，避免超长转发占用内存和带宽。
const MAX_FORWARD_ITEMS: usize = 200;

/// 引用消息反查上限。OneBot v11 的 `reply` 段只有消息 ID，必须反查
/// `get_msg` 才能拿到被引用正文与图片；超时后按「只有 ID」上报，不阻塞整条消息。
const REPLY_LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);

/// 转换并入队一条入站消息。调用方负责把它放进插件的受管后台任务。
pub(crate) async fn forward(
    bridge: Arc<Bridge>,
    settings: Arc<Settings>,
    raw: Value,
    route: RuntimeBotRoute,
) {
    let event = Event::new(&raw);
    if let Some(outcome) = convert(&bridge, &settings, &event, route).await {
        bridge.remember_route(&outcome.receive.bot_id, &outcome.route);
        bridge.enqueue_receive(&outcome.receive);
    }
}

struct InboundOutcome {
    receive: MessageReceive,
    route: RuntimeBotRoute,
}

async fn convert(
    bridge: &Bridge,
    settings: &Settings,
    event: &Event<'_>,
    route: RuntimeBotRoute,
) -> Option<InboundOutcome> {
    let config = &settings.config;
    if !config.forward_enabled {
        return None;
    }
    if event.post_type() != "message" {
        return None;
    }
    let platform = {
        let platform = event.platform();
        if platform.is_empty() {
            route.platform.as_str()
        } else {
            platform
        }
    };
    let message_type = event.message_type();
    let is_private = message_type == "private";
    if is_private {
        if !config.forward_private {
            return None;
        }
    } else if !config.forward_group {
        return None;
    }

    let bot_self_id = route.bot_self_id.trim().to_string();
    if bot_self_id.is_empty() {
        tracing::debug!("事件缺少 bot_self_id，跳过上报");
        return None;
    }
    let Some(user_id) = event.user_id_str().map(|value| value.trim().to_string()) else {
        tracing::debug!("事件缺少 user_id，跳过上报");
        return None;
    };
    if user_id.is_empty() {
        return None;
    }
    // 机器人自己发出的消息不再回传给 GsCore，避免命令闭环。
    if same_identity(&user_id, &bot_self_id) {
        return None;
    }

    let at_me = event.is_at_me() || raw_sub_type_is_at(event.raw());
    if !is_private && config.require_at_in_group && !at_me {
        return None;
    }

    let group_id = if is_private {
        None
    } else {
        resolve_group_id(event)
    };
    if !is_private && group_id.is_none() {
        tracing::debug!(platform, "群聊事件缺少可用会话 ID，跳过上报");
        return None;
    }

    let message_id = event.message_id_str();
    let builder = ContentBuilder {
        bridge,
        config,
        route: &route,
        platform,
        message_id: message_id.as_deref(),
    };
    let mut content = builder.build(event).await;
    if content.is_empty() {
        return None;
    }
    if !is_private && at_me {
        ensure_at_bot(&mut content, &bot_self_id);
    }

    let gs_bot_id = settings.platforms.gs_bot_id(platform, message_type);
    let receive = MessageReceive {
        bot_id: gs_bot_id,
        bot_self_id,
        msg_id: message_id.unwrap_or_default(),
        user_type: if is_private { "direct" } else { "group" }.to_string(),
        group_id,
        user_id: user_id.clone(),
        sender: build_sender(event, platform, &user_id),
        user_pm: map_user_pm(event),
        content,
    };
    Some(InboundOutcome { receive, route })
}

fn raw_sub_type_is_at(raw: &Value) -> bool {
    raw.get("sub_type")
        .and_then(Value::as_str)
        .is_some_and(|value| value.eq_ignore_ascii_case("group_at_message_create"))
}

fn same_identity(left: &str, right: &str) -> bool {
    if left == right {
        return true;
    }
    // 数字身份去掉前导零后比较（部分平台会返回 "0123"）。
    let trim_zeros = |value: &str| {
        let trimmed = value.trim_start_matches('0');
        if trimmed.is_empty() {
            "0".to_string()
        } else {
            trimmed.to_string()
        }
    };
    left.chars().all(|c| c.is_ascii_digit())
        && right.chars().all(|c| c.is_ascii_digit())
        && trim_zeros(left) == trim_zeros(right)
}

fn resolve_group_id(event: &Event<'_>) -> Option<String> {
    event
        .group_id_str()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| raw_string(event.raw(), "group_id"))
        .or_else(|| raw_string(event.raw(), "group_openid"))
        .or_else(|| raw_string(event.raw(), "channel_id"))
        .or_else(|| raw_string(event.raw(), "chat_id"))
        .or_else(|| raw_string(event.raw(), "guild_id"))
}

fn raw_string(raw: &Value, key: &str) -> Option<String> {
    value_to_id(raw.get(key)?)
}

fn build_sender(event: &Event<'_>, platform: &str, user_id: &str) -> Map<String, Value> {
    let mut sender = Map::new();
    if let Some(source) = event.sender().and_then(Value::as_object) {
        if let Some(nickname) = source
            .get("nickname")
            .and_then(Value::as_str)
            .filter(|value| !value.trim().is_empty())
            .or_else(|| {
                source
                    .get("card")
                    .and_then(Value::as_str)
                    .filter(|value| !value.trim().is_empty())
            })
        {
            sender.insert("nickname".into(), Value::String(nickname.to_string()));
        }
        if let Some(card) = source
            .get("card")
            .and_then(Value::as_str)
            .filter(|value| !value.trim().is_empty())
        {
            sender.insert("card".into(), Value::String(card.to_string()));
        }
        if let Some(role) = source
            .get("role")
            .and_then(Value::as_str)
            .filter(|value| !value.trim().is_empty())
        {
            sender.insert("role".into(), Value::String(role.to_string()));
        }
    }
    sender.insert("user_id".into(), Value::String(user_id.to_string()));
    // OneBot 平台的头像地址是稳定的公开格式，GsCore 的插件/AI 会用到。
    if platform.eq_ignore_ascii_case("onebot") && user_id.chars().all(|c| c.is_ascii_digit()) {
        sender.insert(
            "avatar".into(),
            Value::String(format!("http://q1.qlogo.cn/g?b=qq&nk={user_id}&s=640")),
        );
    }
    sender
}

/// 平台角色 → GsCore `user_pm`（越小权限越高，0/1 由 GsCore 配置决定，适配器最高给到 1）。
fn map_user_pm(event: &Event<'_>) -> i64 {
    let role = event
        .sender()
        .and_then(Value::as_object)
        .and_then(|sender| sender.get("role"))
        .map(|value| match value {
            Value::String(text) => text.clone(),
            other => other.to_string(),
        })
        .unwrap_or_default();
    match role.to_ascii_lowercase().as_str() {
        // OneBot v11
        "owner" | "creator" => 2,
        "admin" | "administrator" => 3,
        // QQ 频道角色 ID：4=频道主，2=管理员，5=子频道管理员
        "4" => 2,
        "2" => 3,
        "5" => 5,
        // 群主/管理员判定不了时按普通成员上报，禁止给出 0/1。
        _ => 6,
    }
}

fn ensure_at_bot(content: &mut Vec<Message>, bot_self_id: &str) {
    let has_at_bot = content.iter().any(|segment| {
        segment.type_str() == "at"
            && segment
                .data_str()
                .is_some_and(|value| same_identity(value, bot_self_id))
    });
    if !has_at_bot {
        content.push(Message::at(bot_self_id));
    }
}

struct ContentBuilder<'a> {
    bridge: &'a Bridge,
    config: &'a crate::config::Config,
    route: &'a RuntimeBotRoute,
    platform: &'a str,
    message_id: Option<&'a str>,
}

impl<'a> ContentBuilder<'a> {
    async fn build(&self, event: &Event<'_>) -> Vec<Message> {
        let mut content = Vec::new();
        if let Some(segments) = event.message().and_then(Value::as_array) {
            for segment in segments {
                let kind = segment.get("type").and_then(Value::as_str).unwrap_or("");
                let data = segment.get("data").unwrap_or(&Value::Null);
                match kind {
                    "text" => {
                        if let Some(text) = text_of(data) {
                            push_text(&mut content, &text);
                        }
                    }
                    "image" => {
                        if self.config.forward_images
                            && let Some(source) = media_source(data, true)
                            && let Some(message) = self.resolve_image(source).await
                        {
                            content.push(message);
                        }
                    }
                    "at" => {
                        if let Some(id) = value_to_id(data)
                            && !id.eq_ignore_ascii_case("all")
                        {
                            content.push(Message::at(id));
                        }
                    }
                    "reply" | "reply_id" => {
                        self.push_reply(data, &mut content).await;
                    }
                    "record" | "voice" => {
                        if self.config.forward_media
                            && let Some(source) = media_source(data, false)
                            && let Some(message) = self.resolve_media(source, "record").await
                        {
                            content.push(message);
                        }
                    }
                    "video" => {
                        if self.config.forward_media
                            && let Some(source) = media_source(data, false)
                            && let Some(message) = self.resolve_media(source, "video").await
                        {
                            content.push(message);
                        }
                    }
                    "file" => {
                        if self.config.forward_media
                            && let Some(message) = self.resolve_file(data).await
                        {
                            content.push(message);
                        }
                    }
                    "node" | "forward" | "forward_msg" => {
                        if self.config.expand_forwards {
                            let items = self.expand_forward(data).await;
                            if !items.is_empty() {
                                content.push(Message::node(items));
                            }
                        }
                    }
                    other => {
                        tracing::trace!(platform = self.platform, kind = other, "忽略入站消息段");
                    }
                }
            }
        }
        // 某些驱动只给 CQ 字符串/纯文本（没有可解析的消息段数组）时，用 raw_message 兜底；
        // 已有消息段时不再拼接 raw_message，避免把 `[CQ:...]` 之类的占位文本当成命令正文。
        if content.is_empty() {
            let text = event.text().trim();
            if !text.is_empty() {
                content.push(Message::text(text));
            }
        }
        content
    }

    /// 引用段转换：GsCore 用 `reply`（被引用正文）、`reply_id`（平台消息 ID）
    /// 与顶层 `image`（被引用图片）三段表达引用，插件从 `ev.reply` /
    /// `ev.reply_id` / `ev.image_list` 读取。
    ///
    /// Nuono 统一消息体只在平台原包自带快照时才有 `text`/`images`（QQ 官方等）。
    /// OneBot v11 的 `reply` 段只有消息 ID，必须按 ID 反查 `get_msg` 补齐，
    /// 否则 GsCore 的 `ev.reply` 为空、`ev.image_list` 里也不会出现引用图。
    async fn push_reply(&self, data: &Value, content: &mut Vec<Message>) {
        let reply_id = value_to_id(data);
        let mut text = reply_text_of(data);
        let mut images = reply_images_of(data);
        // 只有「既没正文也没图片」的快照缺失场景才反查：平台已提供快照时不额外发请求。
        if text.is_none()
            && images.is_empty()
            && let Some(id) = reply_id.as_deref()
            && let Some(fetched) = self.fetch_reply_snapshot(id).await
        {
            text = Some(fetched.text).filter(|text| !text.trim().is_empty());
            images = reply_image_sources(&fetched.segments);
        }
        if let Some(text) = text {
            content.push(Message::new("reply", Value::String(text)));
        }
        if let Some(id) = reply_id {
            content.push(Message::reply_id(id));
        }
        if self.config.forward_images {
            for source in images {
                self.push_reply_image(&source, content).await;
            }
        }
    }

    /// 通过适配器按原生消息 ID 反查被引用消息；不支持反查、失败或超时都返回 `None`。
    ///
    /// OneBot 适配器会把该动作映射到标准 `get_msg`，QQ 官方等不支持反查的平台
    /// 直接返回 `Unsupported`，此时保持「只上报引用 ID」的降级行为。
    async fn fetch_reply_snapshot(&self, message_id: &str) -> Option<FetchedMessage> {
        let bot = self.bridge.bot()?;
        let lookup = tokio::time::timeout(
            REPLY_LOOKUP_TIMEOUT,
            bot.get_message(self.route, message_id),
        )
        .await;
        match lookup {
            Ok(Ok(MessageLookup::Available(message))) => Some(message),
            Ok(Ok(MessageLookup::Unsupported)) => {
                tracing::debug!(
                    platform = self.platform,
                    message_id,
                    "平台不支持反查引用消息，仅上报引用 ID"
                );
                None
            }
            Ok(Err(error)) => {
                tracing::debug!(
                    platform = self.platform,
                    message_id,
                    error = %error,
                    "反查引用消息失败，仅上报引用 ID"
                );
                None
            }
            Err(_) => {
                tracing::debug!(
                    platform = self.platform,
                    message_id,
                    "反查引用消息超时，仅上报引用 ID"
                );
                None
            }
            _ => None,
        }
    }

    /// 引用图按 GsCore 协议拆成顶层 `image` 段，并与当前消息图片去重。
    async fn push_reply_image(&self, source: &str, content: &mut Vec<Message>) {
        let source = source.trim();
        if source.is_empty() {
            return;
        }
        let already_reported = content
            .iter()
            .any(|segment| segment.type_str() == "image" && segment.data_str() == Some(source));
        if already_reported {
            return;
        }
        if let Some(message) = self.resolve_image(source).await {
            content.push(message);
        }
    }

    /// 图片：可直接访问的 URL/base64 原样上报，其余交给适配器统一读取后转 base64。
    async fn resolve_image(&self, source: &str) -> Option<Message> {
        let source = source.trim();
        if source.is_empty() {
            return None;
        }
        if is_public_url(source) || source.starts_with("base64://") {
            return Some(Message::image(source));
        }
        let Some(bot) = self.bridge.bot() else {
            self.skip_media(source, "缺少 bot 上下文");
            return None;
        };
        match bot
            .read_inbound_image(
                self.route,
                source,
                self.message_id,
                self.bridge.http(),
                self.config.max_media_bytes(),
            )
            .await
        {
            Ok(upload) => Some(Message::image(format!(
                "base64://{}",
                STANDARD.encode(upload.bytes)
            ))),
            Err(error) => {
                self.skip_media(source, &error.to_string());
                None
            }
        }
    }

    /// 语音/视频：GsCore 侧要求 base64，统一走适配器读取。
    async fn resolve_media(&self, source: &str, kind: &str) -> Option<Message> {
        let source = source.trim();
        if source.is_empty() {
            return None;
        }
        if source.starts_with("base64://") {
            return Some(Message::new(kind, Value::String(source.to_string())));
        }
        let Some(bot) = self.bridge.bot() else {
            self.skip_media(source, "缺少 bot 上下文");
            return None;
        };
        match bot
            .read_inbound_file(
                self.route,
                source,
                self.message_id,
                self.bridge.http(),
                self.config.max_media_bytes(),
            )
            .await
        {
            Ok(nuono_plugin::media::InboundFile::Available { bytes, .. }) => Some(Message::new(
                kind,
                Value::String(format!("base64://{}", STANDARD.encode(bytes))),
            )),
            Ok(nuono_plugin::media::InboundFile::Unsupported) => {
                self.skip_media(source, "平台不支持读取该媒体");
                None
            }
            Ok(_) => {
                self.skip_media(source, "平台返回了未知的媒体结果");
                None
            }
            Err(error) => {
                self.skip_media(source, &error.to_string());
                None
            }
        }
    }

    /// 文件：GsCore 格式为 `文件名|内容`，内容以 http(s) 开头视为 URL，否则视为 base64。
    async fn resolve_file(&self, data: &Value) -> Option<Message> {
        let name = data
            .get("name")
            .or_else(|| data.get("file_name"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or("file");
        let source = media_source(data, false)?;
        let content = if is_public_url(source) {
            source.to_string()
        } else if let Some(rest) = source.strip_prefix("base64://") {
            rest.to_string()
        } else {
            let Some(bot) = self.bridge.bot() else {
                self.skip_media(source, "缺少 bot 上下文");
                return None;
            };
            match bot
                .read_inbound_file(
                    self.route,
                    source,
                    self.message_id,
                    self.bridge.http(),
                    self.config.max_media_bytes(),
                )
                .await
            {
                Ok(nuono_plugin::media::InboundFile::Available { bytes, .. }) => {
                    STANDARD.encode(bytes)
                }
                Ok(nuono_plugin::media::InboundFile::Unsupported) => {
                    self.skip_media(source, "平台不支持读取该文件");
                    return None;
                }
                Ok(_) => {
                    self.skip_media(source, "平台返回了未知的文件结果");
                    return None;
                }
                Err(error) => {
                    self.skip_media(source, &error.to_string());
                    return None;
                }
            }
        };
        Some(Message::new(
            "file",
            Value::String(format!("{name}|{content}")),
        ))
    }

    fn skip_media(&self, source: &str, reason: &str) {
        self.bridge
            .counters
            .media_skipped
            .fetch_add(1, Ordering::Relaxed);
        tracing::debug!(
            platform = self.platform,
            source = truncate(source, 80),
            reason,
            "跳过无法解析的入站媒体"
        );
    }

    /// 展开合并转发为扁平的 GsCore 消息段。
    async fn expand_forward(&self, data: &Value) -> Vec<Message> {
        let mut out = Vec::new();
        let mut seen = HashSet::new();
        self.expand_node(data, 0, &mut seen, &mut out).await;
        out.truncate(MAX_FORWARD_ITEMS);
        if !out.is_empty() && !out.iter().any(|item| item.type_str() == "text") {
            out.insert(0, Message::text(NODE_MARK));
        }
        out
    }

    async fn expand_node(
        &self,
        value: &Value,
        depth: usize,
        seen: &mut HashSet<String>,
        out: &mut Vec<Message>,
    ) {
        let max_depth = self.config.max_forward_depth.clamp(1, 5) as usize;
        if depth >= max_depth || out.len() >= MAX_FORWARD_ITEMS {
            out.push(Message::text(NODE_MARK));
            return;
        }
        if value.is_array() {
            for item in value.as_array().into_iter().flatten() {
                Box::pin(self.push_forward_item(item, depth, seen, out)).await;
                if out.len() >= MAX_FORWARD_ITEMS {
                    return;
                }
            }
            return;
        }
        if value.get("type").and_then(Value::as_str) == Some("node")
            && let Some(data) = value.get("data")
        {
            Box::pin(self.expand_node(data, depth, seen, out)).await;
            return;
        }
        // 节点条目：`{"name": "...", "content": [...]}` 或 `{"sender": {...}, "message": [...]}`
        if let Some(content) = value
            .get("content")
            .or_else(|| value.get("message"))
            .or_else(|| value.get("messages"))
        {
            if let Some(nickname) = forward_nickname(value) {
                out.push(Message::text(format!("{nickname}:")));
            }
            if content.is_array() {
                Box::pin(self.expand_node(content, depth, seen, out)).await;
            } else if let Some(text) = content.as_str()
                && !text.trim().is_empty()
            {
                out.push(Message::text(text));
            }
            return;
        }
        // 只有转发 ID 时通过适配器展开。
        if let Some(id) = forward_id(value) {
            if !seen.insert(id.clone()) {
                out.push(Message::text(NODE_MARK));
                return;
            }
            match self.fetch_forward(&id).await {
                Some(payload) => {
                    out.push(Message::text(NODE_MARK));
                    Box::pin(self.expand_node(&payload, depth + 1, seen, out)).await;
                }
                None => out.push(Message::text(NODE_MARK)),
            }
            return;
        }
        out.push(Message::text(NODE_MARK));
    }

    async fn push_forward_item(
        &self,
        item: &Value,
        depth: usize,
        seen: &mut HashSet<String>,
        out: &mut Vec<Message>,
    ) {
        if item.get("content").is_some() || item.get("message").is_some() {
            Box::pin(self.expand_node(item, depth + 1, seen, out)).await;
            return;
        }
        let kind = item.get("type").and_then(Value::as_str).unwrap_or("");
        let data = item.get("data").unwrap_or(&Value::Null);
        match kind {
            "text" => {
                if let Some(text) = text_of(data) {
                    out.push(Message::text(text));
                }
            }
            "image" => {
                if let Some(source) = media_source(data, true) {
                    let source = source.trim();
                    if is_public_url(source) || source.starts_with("base64://") {
                        out.push(Message::image(source));
                    } else if let Some(message) = self.resolve_image(source).await {
                        out.push(message);
                    }
                }
            }
            "at" => {
                if let Some(id) = value_to_id(data)
                    && !id.eq_ignore_ascii_case("all")
                {
                    out.push(Message::at(id));
                }
            }
            "node" | "forward" | "forward_msg" => {
                out.push(Message::text(NODE_MARK));
                Box::pin(self.expand_node(data, depth + 1, seen, out)).await;
            }
            _ => {}
        }
    }

    async fn fetch_forward(&self, forward_id: &str) -> Option<Value> {
        let bot = self.bridge.bot()?;
        let action = json!({"action": "get_forward_msg", "params": {"id": forward_id}});
        let result =
            tokio::time::timeout(Duration::from_secs(10), bot.call_routed(self.route, action))
                .await
                .ok()?
                .ok()?;
        let payload = result.get("data").unwrap_or(&result);
        if payload.is_array() {
            return Some(payload.clone());
        }
        payload
            .get("messages")
            .or_else(|| payload.get("message"))
            .cloned()
    }
}

fn push_text(content: &mut Vec<Message>, text: &str) {
    if text.is_empty() {
        return;
    }
    if let Some(last) = content.last_mut()
        && last.kind.as_deref() == Some("text")
        && let Some(Value::String(existing)) = last.data.as_mut()
    {
        existing.push_str(text);
        return;
    }
    content.push(Message::text(text));
}

fn text_of(data: &Value) -> Option<String> {
    if let Some(text) = data.as_str() {
        return Some(text.to_string());
    }
    data.get("text").and_then(Value::as_str).map(str::to_string)
}

/// 引用段快照正文。只认对象里的 `text`：旧事件把消息 ID 直接放在 data 上，
/// 不能把数字 ID 误当成引用正文。
fn reply_text_of(data: &Value) -> Option<String> {
    let text = data.get("text")?.as_str()?;
    (!text.trim().is_empty()).then(|| text.to_string())
}

/// 引用段里的图片快照（统一消息体 `reply.data.images`）。
///
/// 兼容字符串数组与对象形式（`url`/`file`），并按顺序去重。
fn reply_images_of(data: &Value) -> Vec<String> {
    let Some(images) = data.get("images").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut sources = Vec::new();
    for image in images {
        let source = image.as_str().map(str::to_string).or_else(|| {
            image
                .get("url")
                .or_else(|| image.get("file"))
                .and_then(Value::as_str)
                .map(str::to_string)
        });
        let Some(source) = source else {
            continue;
        };
        let source = source.trim();
        if !source.is_empty()
            && !sources
                .iter()
                .any(|existing: &String| existing.as_str() == source)
        {
            sources.push(source.to_string());
        }
    }
    sources
}

/// 从反查到的规范化消息段里提取被引用图片的来源（按顺序去重）。
///
/// 只取 `Image` 段，正文由 `FetchedMessage::text` 提供；语音/视频/文件不随
/// 引用图一起上报，避免把引用消息里的媒体误当成当前消息附件。
fn reply_image_sources(segments: &[DomainMessageSegment]) -> Vec<String> {
    let mut sources: Vec<String> = Vec::new();
    for segment in segments {
        let DomainMessageSegment::Image { source, .. } = segment else {
            continue;
        };
        let source = source.as_str().trim();
        if !source.is_empty() && !sources.iter().any(|existing| existing == source) {
            sources.push(source.to_string());
        }
    }
    sources
}

/// 提取消息段里的媒体来源。图片优先取可下载的 `url`，其余按 `file`/`source`/`path` 兜底。
fn media_source<'a>(data: &'a Value, prefer_url: bool) -> Option<&'a str> {
    let direct = |value: &'a Value| value.as_str().filter(|text| !text.trim().is_empty());
    if let Some(source) = direct(data) {
        return Some(source);
    }
    let keys: &[&str] = if prefer_url {
        &["url", "file", "source", "path", "file_id", "id"]
    } else {
        &["file", "url", "source", "path", "file_id", "id"]
    };
    for key in keys {
        if let Some(source) = data.get(*key).and_then(direct) {
            return Some(source);
        }
    }
    None
}

/// 把消息段里的 ID（字符串、数字或 `{"qq": ...}` 形状）统一成字符串。
fn value_to_id(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => {
            let text = text.trim();
            (!text.is_empty()).then(|| text.to_string())
        }
        Value::Number(number) => Some(number.to_string()),
        Value::Object(map) => {
            for key in ["qq", "user_id", "id", "target_id", "message_id", "group_id"] {
                if let Some(id) = map.get(key).and_then(value_to_id) {
                    return Some(id);
                }
            }
            None
        }
        _ => None,
    }
}

fn forward_nickname(value: &Value) -> Option<String> {
    value
        .get("name")
        .and_then(Value::as_str)
        .or_else(|| {
            value
                .get("sender")
                .and_then(|sender| sender.get("nickname"))
                .and_then(Value::as_str)
        })
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn forward_id(value: &Value) -> Option<String> {
    if let Some(id) = value.as_str() {
        return Some(id.to_string());
    }
    if value.get("type").and_then(Value::as_str) == Some("node") {
        return None;
    }
    for key in ["id", "forward_id", "message_id", "res_id"] {
        if let Some(id) = value.get(key).and_then(value_to_id) {
            return Some(id);
        }
    }
    None
}

fn is_public_url(source: &str) -> bool {
    let lower = source.to_ascii_lowercase();
    lower.starts_with("http://") || lower.starts_with("https://")
}

fn truncate(value: &str, limit: usize) -> String {
    value.chars().take(limit).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_ids_from_common_shapes() {
        assert_eq!(value_to_id(&json!("123")), Some("123".into()));
        assert_eq!(value_to_id(&json!(123)), Some("123".into()));
        assert_eq!(value_to_id(&json!({"qq": "456"})), Some("456".into()));
        assert_eq!(value_to_id(&json!({"id": 789})), Some("789".into()));
        assert_eq!(value_to_id(&Value::Null), None);
    }

    #[test]
    fn reply_snapshot_text_is_separate_from_message_id() {
        assert_eq!(
            reply_text_of(&json!({"id": "41", "text": "引用正文"})),
            Some("引用正文".into())
        );
        assert_eq!(reply_text_of(&json!({"id": "41", "text": "  "})), None);
        assert_eq!(reply_text_of(&json!("41")), None);
    }

    #[test]
    fn reply_images_are_extracted_from_unified_snapshot() {
        let data = json!({
            "id": "REFIDX_quoted==",
            "text": "被引用的声骸截图",
            "images": [
                "https://example.com/quoted.png",
                "https://example.com/quoted.png",
                {"url": "https://example.com/nested.jpg"},
                {"file": "https://example.com/object.png"},
                "",
                42
            ]
        });
        assert_eq!(
            reply_images_of(&data),
            vec![
                "https://example.com/quoted.png".to_string(),
                "https://example.com/nested.jpg".to_string(),
                "https://example.com/object.png".to_string()
            ]
        );
        assert!(reply_images_of(&json!({"id": "41"})).is_empty());
        assert!(reply_images_of(&json!({"images": []})).is_empty());
    }

    #[test]
    fn reply_lookup_sources_keep_images_only_and_dedupe() {
        use nuono_plugin::domain::FileSource;

        let segments = vec![
            DomainMessageSegment::Image {
                source: FileSource::from_wire("https://example.com/quoted.png"),
                id: None,
            },
            DomainMessageSegment::Text {
                text: "被引用的正文".into(),
            },
            DomainMessageSegment::Image {
                source: FileSource::from_wire("https://example.com/quoted.png"),
                id: None,
            },
            DomainMessageSegment::Image {
                source: FileSource::from_wire("abc.image"),
                id: Some("file-id".into()),
            },
            DomainMessageSegment::At {
                user_id: "123".into(),
            },
        ];
        assert_eq!(
            reply_image_sources(&segments),
            vec![
                "https://example.com/quoted.png".to_string(),
                "abc.image".to_string()
            ]
        );
        assert!(reply_image_sources(&[]).is_empty());
    }

    #[test]
    fn media_source_prefers_url_for_images() {
        let segment = json!({"file": "abc.image", "url": "https://example.com/a.png"});
        assert_eq!(
            media_source(&segment, true),
            Some("https://example.com/a.png")
        );
        assert_eq!(media_source(&segment, false), Some("abc.image"));
        assert_eq!(
            media_source(&json!("https://x/y.png"), true),
            Some("https://x/y.png")
        );
    }

    #[test]
    fn user_pm_maps_roles_without_privileged_levels() {
        let cases = [
            ("owner", 2),
            ("admin", 3),
            ("4", 2),
            ("2", 3),
            ("5", 5),
            ("member", 6),
            ("", 6),
        ];
        for (role, expected) in cases {
            let raw = json!({"sender": {"role": role}});
            let event = Event::new(&raw);
            assert_eq!(map_user_pm(&event), expected, "role={role}");
        }
    }

    #[test]
    fn text_fragments_collapse_and_identity_comparison_normalizes_zeros() {
        let mut content = Vec::new();
        push_text(&mut content, "查询");
        push_text(&mut content, " 12345");
        assert_eq!(content.len(), 1);
        assert_eq!(content[0].data_str(), Some("查询 12345"));
        assert!(same_identity("0123", "123"));
        assert!(!same_identity("123", "124"));
    }
}
