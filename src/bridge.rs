//! 连接件的共享运行态：配置快照、上报队列、连接状态、统计与路由缓存。
//!
//! 入站回调、WebSocket 收发任务、控制命令与状态卡都只通过这里交互，
//! 避免各模块各自持有配置副本或重复解析平台映射。

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nuono_plugin::serde_json::json;
use nuono_plugin::{
    Bot, PermissionLevel, PluginContext, PluginHttpClient, PluginResponse, PluginStatusMetric,
    PluginTaskScope, RuntimeBotRoute,
};
use tokio::sync::{Notify, RwLock, mpsc};

use crate::config::Settings;
use crate::protocol::{Message, MessageReceive, MessageSend};

/// 入站待上报帧队列发送端容量下限与上限。
const MIN_QUEUE_CAPACITY: usize = 16;
const MAX_QUEUE_CAPACITY: usize = 8192;

/// QQ 官方被动回复窗口：`msg_id` 只在收到后的 5 分钟内可回复（且最多 5 次），
/// 这里留 1 分钟余量，避免拿订阅、推送时保存的旧 `msg_id` 去构造被动回复。
const PASSIVE_REPLY_TTL: Duration = Duration::from_secs(4 * 60);
const PASSIVE_REPLY_CAPACITY: usize = 512;

/// 计数器快照。
#[derive(Debug, Clone, Copy, Default)]
pub struct CountersSnapshot {
    pub inbound: u64,
    pub inbound_dropped: u64,
    pub outbound_frames: u64,
    pub outbound_errors: u64,
    pub receipts: u64,
    pub reconnects: u64,
    pub connect_attempts: u64,
    pub connect_failures: u64,
    pub media_skipped: u64,
    pub log_packets: u64,
}

#[derive(Debug, Default)]
pub struct Counters {
    pub inbound: AtomicU64,
    pub inbound_dropped: AtomicU64,
    pub outbound_frames: AtomicU64,
    pub outbound_errors: AtomicU64,
    pub receipts: AtomicU64,
    pub reconnects: AtomicU64,
    pub connect_attempts: AtomicU64,
    pub connect_failures: AtomicU64,
    pub media_skipped: AtomicU64,
    pub log_packets: AtomicU64,
}

impl Counters {
    fn snapshot(&self) -> CountersSnapshot {
        CountersSnapshot {
            inbound: self.inbound.load(Ordering::Relaxed),
            inbound_dropped: self.inbound_dropped.load(Ordering::Relaxed),
            outbound_frames: self.outbound_frames.load(Ordering::Relaxed),
            outbound_errors: self.outbound_errors.load(Ordering::Relaxed),
            receipts: self.receipts.load(Ordering::Relaxed),
            reconnects: self.reconnects.load(Ordering::Relaxed),
            connect_attempts: self.connect_attempts.load(Ordering::Relaxed),
            connect_failures: self.connect_failures.load(Ordering::Relaxed),
            media_skipped: self.media_skipped.load(Ordering::Relaxed),
            log_packets: self.log_packets.load(Ordering::Relaxed),
        }
    }
}

/// 连接状态展示信息（不含 token）。
#[derive(Debug, Default)]
struct ConnectionStatus {
    endpoint: Option<String>,
    connected_since: Option<Instant>,
    last_error: Option<String>,
    last_error_at: Option<Instant>,
}

/// 已见过的 `(GsCore bot_id, bot_self_id)` → Nuono 运行时路由缓存。
#[derive(Debug, Default)]
struct RouteCache {
    exact: HashMap<String, RuntimeBotRoute>,
    recent: Vec<RuntimeBotRoute>,
}

impl RouteCache {
    fn key(gs_bot_id: &str, bot_self_id: &str) -> String {
        format!("{gs_bot_id}\u{1f}{bot_self_id}")
    }

    fn remember(&mut self, gs_bot_id: &str, route: &RuntimeBotRoute) {
        self.exact
            .insert(Self::key(gs_bot_id, &route.bot_self_id), route.clone());
        self.recent
            .retain(|candidate| !same_route(candidate, route));
        self.recent.insert(0, route.clone());
        self.recent.truncate(16);
    }

    fn candidate(&self, platform: &str, bot_self_id: &str) -> Option<RuntimeBotRoute> {
        let matches = |route: &&RuntimeBotRoute| {
            route.platform.eq_ignore_ascii_case(platform)
                && (bot_self_id.is_empty() || route.bot_self_id == bot_self_id)
        };
        if let Some(route) = self.recent.iter().find(matches) {
            return Some(route.clone());
        }
        // 找不到平台精确匹配时，退化为按 bot_self_id 唯一匹配（用于平台名配置不完整的场景）。
        if !bot_self_id.is_empty() {
            let mut matched = self
                .recent
                .iter()
                .filter(|route| route.bot_self_id == bot_self_id);
            if let Some(route) = matched.next()
                && matched.next().is_none()
            {
                return Some(route.clone());
            }
        }
        None
    }
}

fn same_route(a: &RuntimeBotRoute, b: &RuntimeBotRoute) -> bool {
    a.platform == b.platform && a.instance_id == b.instance_id && a.bot_self_id == b.bot_self_id
}

/// 近期入站消息的被动回复窗口。
///
/// GsCore 的 `MessageSend.msg_id` 对「当前消息的回复」和「定时推送」都可能是非空值：
/// 定时推送会复用订阅时保存的旧 `msg_id`。QQ 官方只接受 5 分钟内的 `msg_id`，
/// 因此必须先按连接实际收到的消息核对，绝不能把旧 ID 原样塞进被动回复。
#[derive(Debug, Default)]
struct ReplyWindow {
    entries: HashMap<(String, String), Instant>,
    order: VecDeque<((String, String), Instant)>,
}

impl ReplyWindow {
    fn remember(&mut self, bot_id: &str, msg_id: &str, now: Instant) {
        let key = (bot_id.to_string(), msg_id.to_string());
        self.entries.insert(key.clone(), now);
        self.order.push_back((key, now));
        self.prune(now);
        while self.entries.len() > PASSIVE_REPLY_CAPACITY {
            let Some((key, at)) = self.order.pop_front() else {
                break;
            };
            if self.entries.get(&key).is_some_and(|current| *current == at) {
                self.entries.remove(&key);
            }
        }
    }

    fn is_open(&mut self, bot_id: &str, msg_id: &str, now: Instant) -> bool {
        self.prune(now);
        self.entries
            .get(&(bot_id.to_string(), msg_id.to_string()))
            .is_some_and(|at| now.saturating_duration_since(*at) < PASSIVE_REPLY_TTL)
    }

    fn prune(&mut self, now: Instant) {
        while let Some((key, at)) = self.order.front().cloned() {
            if now.saturating_duration_since(at) < PASSIVE_REPLY_TTL {
                break;
            }
            self.order.pop_front();
            if self.entries.get(&key).is_some_and(|current| *current == at) {
                self.entries.remove(&key);
            }
        }
    }
}

/// 连接件共享状态。
#[derive(Debug)]
pub struct Bridge {
    ctx: PluginContext,
    bot: Option<Arc<Bot>>,
    http: PluginHttpClient,
    tasks: Arc<PluginTaskScope>,
    settings: RwLock<Arc<Settings>>,
    inbound_tx: mpsc::Sender<Vec<u8>>,
    inbound_rx: Mutex<Option<mpsc::Receiver<Vec<u8>>>>,
    send_tx: mpsc::Sender<MessageSend>,
    send_rx: Mutex<Option<mpsc::Receiver<MessageSend>>>,
    restart: Notify,
    connected: AtomicBool,
    started: AtomicBool,
    pub counters: Counters,
    status: Mutex<ConnectionStatus>,
    routes: Mutex<RouteCache>,
    reply_window: Mutex<ReplyWindow>,
}

impl Bridge {
    /// 依据插件上下文与当前配置构建共享状态。
    pub fn new(
        ctx: PluginContext,
        settings: Settings,
        bot: Option<Arc<Bot>>,
        queue_capacity: usize,
    ) -> Arc<Self> {
        let capacity = queue_capacity.clamp(MIN_QUEUE_CAPACITY, MAX_QUEUE_CAPACITY);
        let (inbound_tx, inbound) = mpsc::channel(capacity);
        let (send_tx, send) = mpsc::channel(256);
        let http = ctx.http().clone();
        let tasks = ctx.tasks().clone();
        Arc::new(Self {
            ctx,
            bot,
            http,
            tasks,
            settings: RwLock::new(Arc::new(settings)),
            inbound_tx,
            inbound_rx: Mutex::new(Some(inbound)),
            send_tx,
            send_rx: Mutex::new(Some(send)),
            restart: Notify::new(),
            connected: AtomicBool::new(false),
            started: AtomicBool::new(false),
            counters: Counters::default(),
            status: Mutex::new(ConnectionStatus::default()),
            routes: Mutex::new(RouteCache::default()),
            reply_window: Mutex::new(ReplyWindow::default()),
        })
    }

    /// 启动连接监管与下发 worker（幂等；重复启用不会创建第二套任务）。
    pub(crate) fn start(self: &Arc<Self>) {
        if !self.mark_started() {
            return;
        }
        let Some(inbound) = self
            .inbound_rx
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take()
        else {
            tracing::warn!("上报队列已被消费，跳过重复启动");
            return;
        };
        let Some(send) = self
            .send_rx
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take()
        else {
            tracing::warn!("下发队列已被消费，跳过重复启动");
            return;
        };
        let bridge = self.clone();
        self.tasks.spawn("gscore-connector-websocket", async move {
            crate::client::supervise(bridge, inbound).await;
        });
        let bridge = self.clone();
        self.tasks.spawn("gscore-connector-send", async move {
            crate::client::process_send_queue(bridge, send).await;
        });
    }

    /// 插件事件回调：先识别本地控制命令，其余消息交给后台任务统一转换上报。
    pub(crate) async fn on_event(
        self: &Arc<Self>,
        event: &nuono_plugin::Event<'_>,
    ) -> PluginResponse {
        let settings = self.settings().await;
        if let Some(response) = self.handle_control(event, &settings).await {
            return response;
        }
        if event.post_type() != "message" || !settings.config.forward_enabled {
            return PluginResponse::Continue;
        }
        let Some(route) = event.route() else {
            tracing::debug!("事件缺少机器人路由，跳过上报");
            return PluginResponse::Continue;
        };
        // 转换可能触发适配器媒体读取（下载图片等），放到受管后台任务里，避免拖慢消息分发。
        let raw = event.raw().clone();
        let bridge = self.clone();
        if !self
            .tasks
            .try_spawn("gscore-connector-inbound", async move {
                crate::inbound::forward(bridge, settings, raw, route).await;
            })
        {
            tracing::warn!("入站转换任务未被接纳（插件停用或任务额度已满），本条消息未上报");
        }
        PluginResponse::Continue
    }

    pub(crate) fn tasks(&self) -> &Arc<PluginTaskScope> {
        &self.tasks
    }

    pub(crate) fn bot(&self) -> Option<Arc<Bot>> {
        self.bot.clone()
    }

    pub(crate) fn http(&self) -> &PluginHttpClient {
        &self.http
    }

    /// 当前设置快照。一次业务处理开始时取一次，保证同一版本。
    pub(crate) async fn settings(&self) -> Arc<Settings> {
        self.settings.read().await.clone()
    }

    /// 应用热更新后的配置；返回连接参数是否变化（需要重建 WebSocket 连接）。
    pub(crate) async fn update_settings(&self, settings: Settings) -> bool {
        let mut current = self.settings.write().await;
        let fingerprint_changed =
            current.connection_fingerprint() != settings.connection_fingerprint();
        *current = Arc::new(settings);
        fingerprint_changed
    }

    /// 请求当前连接重新建立（配置变更或手动重连）。
    pub(crate) fn request_restart(&self, reason: &str) {
        tracing::info!(reason, "请求重建 GsCore 连接");
        self.restart.notify_one();
    }

    /// 等待重连信号；用于退避期间提前响应手动重连。
    pub(crate) async fn wait_restart(&self) {
        self.restart.notified().await;
    }

    pub(crate) fn mark_connected(&self, endpoint: String) {
        self.connected.store(true, Ordering::SeqCst);
        let mut status = self
            .status
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        status.endpoint = Some(endpoint);
        status.connected_since = Some(Instant::now());
        status.last_error = None;
    }

    pub(crate) fn mark_disconnected(&self, reason: impl Into<String>) {
        let reason = reason.into();
        if self.connected.swap(false, Ordering::SeqCst) {
            tracing::warn!(reason = %reason, "与 GsCore 的连接已断开，将自动重连");
        }
        let mut status = self
            .status
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        status.connected_since = None;
        status.last_error = Some(reason);
        status.last_error_at = Some(Instant::now());
    }

    pub(crate) fn is_connected(&self) -> bool {
        self.connected.load(Ordering::SeqCst)
    }

    pub(crate) fn mark_started(&self) -> bool {
        !self.started.swap(true, Ordering::SeqCst)
    }

    /// 投递一条待上报的 `MessageReceive`。未连接或队列已满时丢弃并计数。
    pub(crate) fn enqueue_receive(&self, receive: &MessageReceive) -> bool {
        let bytes = match receive.to_bytes() {
            Ok(bytes) => bytes,
            Err(error) => {
                tracing::warn!(error = %error, "序列化上报消息失败");
                self.counters
                    .inbound_dropped
                    .fetch_add(1, Ordering::Relaxed);
                return false;
            }
        };
        match self.inbound_tx.try_send(bytes) {
            Ok(()) => {
                self.counters.inbound.fetch_add(1, Ordering::Relaxed);
                true
            }
            Err(error) => {
                self.counters
                    .inbound_dropped
                    .fetch_add(1, Ordering::Relaxed);
                tracing::warn!(error = %error, "上报队列已满或连接已关闭，本条消息被丢弃");
                false
            }
        }
    }

    /// 把下发的 `MessageSend` 交给串行发送 worker。
    pub(crate) fn enqueue_send(&self, send: MessageSend) {
        if let Err(error) = self.send_tx.try_send(send) {
            tracing::warn!(error = %error, "下发发送队列已满，丢弃一条 GsCore 下发消息");
            self.counters
                .outbound_errors
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// 发送一封回执（例如撤回回执）。
    pub(crate) fn send_receipt(&self, receipt: &MessageReceive) {
        self.counters.receipts.fetch_add(1, Ordering::Relaxed);
        self.enqueue_receive(receipt);
    }

    pub(crate) fn remember_route(&self, gs_bot_id: &str, route: &RuntimeBotRoute) {
        self.routes
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .remember(gs_bot_id, route);
    }

    /// 记录一条已上报给 GsCore 的消息 ID，供 QQ 官方被动回复窗口核对。
    pub(crate) fn remember_inbound_message(&self, gs_bot_id: &str, msg_id: &str) {
        let gs_bot_id = gs_bot_id.trim();
        let msg_id = msg_id.trim();
        if gs_bot_id.is_empty() || msg_id.is_empty() {
            return;
        }
        self.reply_window
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .remember(gs_bot_id, msg_id, Instant::now());
    }

    /// 该 `msg_id` 是否仍处于本连接收到的消息的被动回复窗口内。
    pub(crate) fn passive_reply_window_open(&self, gs_bot_id: &str, msg_id: &str) -> bool {
        let gs_bot_id = gs_bot_id.trim();
        let msg_id = msg_id.trim();
        if gs_bot_id.is_empty() || msg_id.is_empty() {
            return false;
        }
        self.reply_window
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .is_open(gs_bot_id, msg_id, Instant::now())
    }

    /// 解析 GsCore 下发消息对应的 Nuono 路由。
    pub(crate) async fn resolve_route(
        &self,
        gs_bot_id: &str,
        bot_self_id: &str,
    ) -> Option<RuntimeBotRoute> {
        let settings = self.settings().await;
        let platform = settings.platforms.nuono_platform(gs_bot_id);
        if let Some(route) = self
            .routes
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .candidate(&platform, bot_self_id)
            && self.route_is_live(&route)
        {
            return Some(route);
        }
        // 缓存路由可能来自已经断开的旧连接实例，重新回到实时路由表核对。
        let candidates: Vec<RuntimeBotRoute> = self
            .bot
            .as_ref()?
            .connected_routes()
            .ok()?
            .into_iter()
            .filter(|route| {
                route.platform.eq_ignore_ascii_case(&platform)
                    && (bot_self_id.is_empty() || route.bot_self_id == bot_self_id)
            })
            .collect();
        if candidates.len() > 1 {
            tracing::warn!(
                gs_bot_id,
                bot_self_id,
                candidates = candidates.len(),
                "GsCore 下发消息匹配到多个机器人路由，使用第一个；请用 bot_self_id 精确指定"
            );
        }
        candidates.into_iter().next()
    }

    /// 缓存路由是否仍对应当前已注册的实时连接。
    fn route_is_live(&self, route: &RuntimeBotRoute) -> bool {
        let Some(bot) = self.bot.as_ref() else {
            return true;
        };
        bot.connected_routes()
            .map(|routes| routes.iter().any(|candidate| same_route(candidate, route)))
            .unwrap_or(true)
    }

    /// 处理 Nuono 侧控制命令（`早柚状态` / `早柚重连` / `早柚帮助`）。
    pub(crate) async fn handle_control(
        &self,
        event: &nuono_plugin::Event<'_>,
        settings: &Settings,
    ) -> Option<PluginResponse> {
        let action = crate::control::parse(event.text(), &settings.command_prefix)?;
        match action {
            crate::control::ControlAction::Status => {
                Some(event.reply_text(self.status_text(settings).await))
            }
            crate::control::ControlAction::Reconnect => {
                let actor = self.ctx.permission_manager().evaluate(event.raw()).await;
                if !actor.has_permission(PermissionLevel::BotAdmin) {
                    return Some(
                        event.reply_text("权限不足：需要站点管理员及以上权限才能重连 GsCore。"),
                    );
                }
                self.request_restart("手动重连");
                Some(event.reply_text("已请求重连 GsCore；连接会在后台自动恢复。"))
            }
            crate::control::ControlAction::Help => {
                Some(event.reply_text(crate::control::HELP_TEXT))
            }
        }
    }

    /// 状态命令文本（不含 token）。
    pub(crate) async fn status_text(&self, settings: &Settings) -> String {
        let counters = self.counters.snapshot();
        let status = self
            .status
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let state = if self.is_connected() {
            "已连接".to_string()
        } else {
            "未连接（后台自动重连中）".to_string()
        };
        let endpoint = status.endpoint.as_deref().unwrap_or("未建立连接");
        let uptime = status
            .connected_since
            .map(|since| format!("{} 秒", since.elapsed().as_secs()))
            .unwrap_or_else(|| "-".to_string());
        let last_error = status
            .last_error
            .as_deref()
            .map(|error| truncate_chars(error, 160))
            .unwrap_or_else(|| "无".to_string());
        let mut text = String::new();
        text.push_str("GsCore 连接状态\n");
        text.push_str(&format!("状态：{state}\n"));
        text.push_str(&format!("服务端：{endpoint}\n"));
        text.push_str(&format!(
            "连接 ID：{}\n",
            settings.config.connection_bot_id.trim()
        ));
        text.push_str(&format!("在线时长：{uptime}\n"));
        text.push_str(&format!(
            "上报：{} 条（丢弃 {}）\n",
            counters.inbound, counters.inbound_dropped
        ));
        text.push_str(&format!(
            "下发：{} 帧（失败 {}）\n",
            counters.outbound_frames, counters.outbound_errors
        ));
        text.push_str(&format!(
            "重连：{} 次（尝试 {}，失败 {}）\n",
            counters.reconnects, counters.connect_attempts, counters.connect_failures
        ));
        text.push_str(&format!(
            "回执：{} 条；日志包：{}；跳过媒体：{} 条\n",
            counters.receipts, counters.log_packets, counters.media_skipped
        ));
        text.push_str(&format!("最近错误：{last_error}"));
        text
    }

    /// 状态卡公开指标（不含账号、密钥或具体会话信息）。
    pub(crate) async fn status_metrics(&self) -> Vec<PluginStatusMetric> {
        let counters = self.counters.snapshot();
        vec![
            PluginStatusMetric::new(
                "GsCore 连接",
                if self.is_connected() {
                    "已连接"
                } else {
                    "未连接"
                },
            ),
            PluginStatusMetric::new("上报消息", compact_number(counters.inbound)),
            PluginStatusMetric::new("下发消息", compact_number(counters.outbound_frames)),
        ]
    }

    /// 供测试与内部任务构造回执/控制包。
    pub(crate) fn receipt(
        bot_id: &str,
        bot_self_id: &str,
        echo: &str,
        ids: &[String],
    ) -> MessageReceive {
        let id = match ids.len() {
            0 => serde_json::Value::Null,
            1 => json!(ids[0]),
            _ => json!(ids),
        };
        MessageReceive {
            bot_id: bot_id.to_string(),
            bot_self_id: bot_self_id.to_string(),
            msg_id: String::new(),
            user_type: "group".to_string(),
            group_id: None,
            user_id: String::new(),
            sender: Default::default(),
            user_pm: 6,
            content: vec![Message::new(
                "recall_message_id",
                json!({"echo": echo, "id": id}),
            )],
        }
    }
}

/// 数字压缩展示：数值过长时用万/亿单位，避免超出状态卡字段长度。
fn compact_number(value: u64) -> String {
    if value < 10_000 {
        value.to_string()
    } else if value < 100_000_000 {
        format!("{:.1}万", value as f64 / 10_000.0)
    } else {
        format!("{:.1}亿", value as f64 / 100_000_000.0)
    }
}

fn truncate_chars(value: &str, limit: usize) -> String {
    let mut result: String = value.chars().take(limit).collect();
    if value.chars().count() > limit {
        result.push('…');
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_numbers_stay_within_status_card_limits() {
        assert_eq!(compact_number(0), "0");
        assert_eq!(compact_number(9999), "9999");
        assert_eq!(compact_number(12_345), "1.2万");
        assert_eq!(compact_number(123_456_789), "1.2亿");
    }

    #[test]
    fn route_cache_prefers_exact_then_platform() {
        let mut cache = RouteCache::default();
        let onebot_a = RuntimeBotRoute::new("onebot", "10000", "10000");
        let onebot_b = RuntimeBotRoute::new("onebot", "20000", "20000");
        cache.remember("onebot", &onebot_a);
        cache.remember("onebot", &onebot_b);
        assert_eq!(cache.candidate("onebot", "10000"), Some(onebot_a.clone()));
        assert_eq!(cache.candidate("onebot", ""), Some(onebot_b.clone()));
        assert_eq!(cache.candidate("telegram", ""), None);
    }

    #[test]
    fn passive_reply_window_only_accepts_recent_inbound_messages() {
        let mut window = ReplyWindow::default();
        let now = Instant::now();
        window.remember("qqgroup", "fresh", now);
        assert!(window.is_open("qqgroup", "fresh", now));
        assert!(window.is_open("qqgroup", "fresh", now + Duration::from_secs(60)));
        assert!(!window.is_open("qqgroup", "fresh", now + PASSIVE_REPLY_TTL));
        assert!(!window.is_open("qqgroup", "stale", now));
        assert!(!window.is_open("onebot", "fresh", now));
    }

    #[test]
    fn reply_window_capacity_evicts_oldest_entries() {
        let mut window = ReplyWindow::default();
        let now = Instant::now();
        for index in 0..(PASSIVE_REPLY_CAPACITY + 8) {
            window.remember("qqgroup", &format!("m{index}"), now);
        }
        assert_eq!(window.entries.len(), PASSIVE_REPLY_CAPACITY);
        assert!(!window.is_open("qqgroup", "m0", now));
        assert!(window.is_open("qqgroup", &format!("m{}", PASSIVE_REPLY_CAPACITY + 7), now));
    }

    #[test]
    fn receipt_shape_matches_gscore_contract() {
        let receipt = Bridge::receipt("onebot", "10000", "7", &["42".to_string()]);
        let value = serde_json::to_value(&receipt).unwrap();
        assert_eq!(value["content"][0]["type"], "recall_message_id");
        assert_eq!(value["content"][0]["data"]["echo"], "7");
        assert_eq!(value["content"][0]["data"]["id"], "42");

        let receipt = Bridge::receipt("onebot", "10000", "8", &[]);
        let value = serde_json::to_value(&receipt).unwrap();
        assert!(value["content"][0]["data"]["id"].is_null());
    }
}
