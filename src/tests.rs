//! 插件集成测试：真实挂载插件 + 本地模拟 GsCore WebSocket 服务。
//!
//! 覆盖：统一消息体上报、@ 提及与权限映射、出站消息段转换、日志包/控制包/回执、
//! 心跳超时与断线自动重连、本地控制命令。
//!
//! 另有一个默认忽略的「真实 GsCore 冒烟测试」：设置 `GSCORE_SMOKE_URL` 指向本地
//! 运行中的 GsCore 后执行 `cargo test -- --ignored --nocapture`，会真实上报一条
//! `ww分析` 并等待 GsCore 回复经插件投递到捕获型 Bot。

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::response::IntoResponse;
use axum::routing::get;
use nuono_plugin::RuntimeBotRoute;
use nuono_plugin::prelude::*;
use nuono_plugin::serde_json::{Map, Value, json};
use nuono_plugin_test::{MountedTestPlugin, TestBot, TestHost};
use tokio::sync::{broadcast, mpsc};

use super::GscorePlugin;
use crate::bridge::Bridge;
use crate::config::{Config, Settings};
use crate::protocol::{Message, MessageReceive, MessageSend};

const PLUGIN_ID: &str = "nuono-plugin-gscore-connector";

fn config_json(core: &MockCore) -> Value {
    json!({
        "server_url": core.server_url(),
        "connection_bot_id": "Nuono",
        "reconnect_initial_ms": 100,
        "heartbeat_secs": 0,
        "platform_map": "",
    })
}

async fn mount_plugin(core: &MockCore) -> (TestHost, MountedTestPlugin) {
    let host = TestHost::new().expect("创建测试宿主");
    let mounted = host
        .mount(&GscorePlugin, config_json(core))
        .await
        .expect("挂载插件");
    core.wait_for_connection().await;
    (host, mounted)
}

async fn dispatch(mounted: &MountedTestPlugin, event: &Value) -> PluginResponse {
    mounted
        .mounted()
        .lifecycle
        .as_ref()
        .expect("插件应挂载生命周期")
        .on_event(&Event::new(event))
        .await
        .expect("on_event 不应返回错误")
}

async fn next_receive(core: &MockCore, timeout: Duration) -> Option<MessageReceive> {
    let bytes = tokio::time::timeout(timeout, core.next_inbound())
        .await
        .ok()??;
    serde_json::from_slice(&bytes).ok()
}

fn onebot_route() -> RuntimeBotRoute {
    RuntimeBotRoute::new("onebot", "10000", "10000")
}

fn route_value() -> Value {
    json!({"platform": "onebot", "instance_id": "10000", "bot_self_id": "10000"})
}

fn group_event(text: &str) -> Value {
    json!({
        "post_type": "message",
        "message_type": "group",
        "platform": "onebot",
        "self_id": 10000,
        "user_id": 999,
        "group_id": 8888,
        "message_id": "42",
        "raw_message": text,
        "route": route_value(),
        "message": [{"type": "text", "data": {"text": text}}],
        "sender": {"user_id": 999, "nickname": "季落", "role": "member"},
    })
}

fn private_event(text: &str) -> Value {
    json!({
        "post_type": "message",
        "message_type": "private",
        "platform": "onebot",
        "self_id": 10000,
        "user_id": 999,
        "message_id": "43",
        "raw_message": text,
        "route": route_value(),
        "message": [{"type": "text", "data": {"text": text}}],
        "sender": {"user_id": 999, "nickname": "季落", "role": "member"},
    })
}

async fn wait_until(what: &str, timeout: Duration, mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(timeout, async {
        while !predicate() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("等待超时: {what}"));
}

// ───────────────────────────── 模拟 GsCore ─────────────────────────────

#[derive(Clone)]
struct MockState {
    connections: Arc<AtomicUsize>,
    inbound: mpsc::UnboundedSender<Vec<u8>>,
    outbound: broadcast::Sender<Vec<u8>>,
    kill: broadcast::Sender<()>,
    respond_ping: Arc<AtomicBool>,
}

struct MockCore {
    port: u16,
    connections: Arc<AtomicUsize>,
    inbound: tokio::sync::Mutex<Option<mpsc::UnboundedReceiver<Vec<u8>>>>,
    outbound: broadcast::Sender<Vec<u8>>,
    kill: broadcast::Sender<()>,
    respond_ping: Arc<AtomicBool>,
}

impl MockCore {
    async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("绑定测试端口");
        let port = listener.local_addr().expect("读取端口").port();
        let connections = Arc::new(AtomicUsize::new(0));
        let respond_ping = Arc::new(AtomicBool::new(true));
        let (inbound, inbound_rx) = mpsc::unbounded_channel();
        let (outbound, _) = broadcast::channel(64);
        let (kill, _) = broadcast::channel(8);
        let state = MockState {
            connections: connections.clone(),
            inbound,
            outbound: outbound.clone(),
            kill: kill.clone(),
            respond_ping: respond_ping.clone(),
        };
        let app = Router::new()
            .route("/ws/{bot_id}", get(ws_handler))
            .with_state(state);
        tokio::spawn(async move {
            axum::serve(listener, app).await.expect("模拟 GsCore 退出");
        });
        Self {
            port,
            connections,
            inbound: tokio::sync::Mutex::new(Some(inbound_rx)),
            outbound,
            kill,
            respond_ping,
        }
    }

    fn server_url(&self) -> String {
        format!("ws://127.0.0.1:{}", self.port)
    }

    async fn next_inbound(&self) -> Option<Vec<u8>> {
        let mut guard = self.inbound.lock().await;
        guard.as_mut()?.recv().await
    }

    fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }

    async fn wait_for_connection(&self) {
        wait_until(
            "模拟 GsCore 收到连接",
            Duration::from_secs(10),
            || self.connections() > 0,
        )
        .await;
    }

    fn push_send(&self, send: &MessageSend) {
        let bytes = serde_json::to_vec(send).expect("序列化 MessageSend");
        let _ = self.outbound.send(bytes);
    }

    fn kill_connections(&self) {
        let _ = self.kill.send(());
    }

    fn ignore_pings(&self) {
        self.respond_ping.store(false, Ordering::SeqCst);
    }
}

async fn ws_handler(ws: WebSocketUpgrade, State(state): State<MockState>) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_socket(socket, state))
}

async fn handle_socket(mut socket: WebSocket, state: MockState) {
    state.connections.fetch_add(1, Ordering::SeqCst);
    // 不读取 socket 时库不会自动回 pong，用来模拟「Bot 进程被阻塞、错过心跳」的 GsCore。
    if !state.respond_ping.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_secs(30)).await;
        return;
    }
    let mut outbound = state.outbound.subscribe();
    let mut kill = state.kill.subscribe();
    loop {
        tokio::select! {
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(WsMessage::Binary(bytes))) => {
                        let _ = state.inbound.send(bytes.to_vec());
                    }
                    Some(Ok(WsMessage::Text(text))) => {
                        let _ = state.inbound.send(text.as_bytes().to_vec());
                    }
                    Some(Ok(WsMessage::Ping(payload))) => {
                        if state.respond_ping.load(Ordering::SeqCst) {
                            let _ = socket.send(WsMessage::Pong(payload)).await;
                        }
                    }
                    Some(Ok(WsMessage::Close(_))) | None => break,
                    Some(Err(_)) => break,
                    _ => {}
                }
            }
            frame = outbound.recv() => {
                match frame {
                    Ok(bytes) => {
                        if socket.send(WsMessage::Binary(bytes.into())).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(_) => break,
                }
            }
            _ = kill.recv() => {
                let _ = socket.send(WsMessage::Close(None)).await;
                break;
            }
        }
    }
}

// ───────────────────────────── 测试 ─────────────────────────────

#[test]
fn descriptor_declares_config_without_stealing_command_prefixes() {
    let plugin = GscorePlugin;
    let descriptor = plugin.describe();
    assert_eq!(descriptor.id, PLUGIN_ID);
    assert!(!descriptor.version.is_empty());
    assert!(descriptor.message_listener.is_none());
    assert_eq!(
        descriptor.effective_service_policy().prefix,
        Vec::<String>::new()
    );
    assert!(descriptor.event_filter.accepts("message"));
    assert!(!descriptor.event_filter.accepts("notice"));
    let fields = Config::get_schema();
    assert!(fields.iter().any(|field| field.key == "server_url"));
    assert!(fields.iter().any(|field| field.key == "ws_token"));
    Config::from_value(&json!({})).expect("默认配置必须可解析");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forwards_group_message_as_unified_gscore_receive() {
    let core = MockCore::start().await;
    let (host, mounted) = mount_plugin(&core).await;

    let event = json!({
        "post_type": "message",
        "message_type": "group",
        "platform": "onebot",
        "self_id": 10000,
        "user_id": 999,
        "group_id": 8888,
        "message_id": "42",
        "raw_message": "gs帮助",
        "route": route_value(),
        "message": [
            {"type": "reply", "data": {"id": "41", "text": "上一条命令", "sender_id": "777"}},
            {"type": "at", "data": {"qq": "10000"}},
            {"type": "text", "data": {"text": "gs帮助"}},
            {"type": "image", "data": {"url": "https://example.com/a.png"}}
        ],
        "sender": {"user_id": 999, "nickname": "季落", "role": "admin"},
    });
    assert!(matches!(
        dispatch(&mounted, &event).await,
        PluginResponse::Continue
    ));

    let receive = next_receive(&core, Duration::from_secs(5))
        .await
        .expect("应上报一条 MessageReceive");
    assert_eq!(receive.bot_id, "onebot");
    assert_eq!(receive.bot_self_id, "10000");
    assert_eq!(receive.user_type, "group");
    assert_eq!(receive.group_id.as_deref(), Some("8888"));
    assert_eq!(receive.user_id, "999");
    assert_eq!(receive.msg_id, "42");
    assert_eq!(receive.user_pm, 3);
    assert_eq!(receive.sender["nickname"], "季落");
    assert_eq!(
        receive.sender["avatar"],
        "http://q1.qlogo.cn/g?b=qq&nk=999&s=640"
    );
    assert!(
        receive
            .content
            .iter()
            .any(|message| message.type_str() == "text")
    );
    assert!(receive.content.iter().any(|message| {
        message.type_str() == "image" && message.data_str() == Some("https://example.com/a.png")
    }));
    // 新统一消息体把引用拆成 reply（正文）+ reply_id（平台消息 ID）。
    assert!(receive.content.iter().any(|message| {
        message.type_str() == "reply" && message.data_str() == Some("上一条命令")
    }));
    assert!(
        receive.content.iter().any(|message| {
            message.type_str() == "reply_id" && message.data_str() == Some("41")
        })
    );
    // 平台已经 @ 了机器人时，上报的 at 段与 bot_self_id 对齐即可，不重复追加。
    let at_count = receive
        .content
        .iter()
        .filter(|message| message.type_str() == "at")
        .count();
    assert_eq!(at_count, 1);

    mounted.shutdown().await.expect("关闭插件");
    host.shutdown().await.expect("关闭宿主");
}

fn assert_reply_content(receive: &MessageReceive, text: &str, reply_id: &str, image: &str) {
    assert!(
        receive
            .content
            .iter()
            .any(|message| message.type_str() == "text")
    );
    // GsCore 新协议：reply = 引用正文，reply_id = 被引消息 ID。
    assert!(
        receive
            .content
            .iter()
            .any(|message| { message.type_str() == "reply" && message.data_str() == Some(text) })
    );
    assert!(receive.content.iter().any(|message| {
        message.type_str() == "reply_id" && message.data_str() == Some(reply_id)
    }));
    // 引用图必须从统一消息体拆成顶层 image 段，插件才能从 ev.image_list 读到。
    let images = receive
        .content
        .iter()
        .filter(|message| message.type_str() == "image" && message.data_str() == Some(image))
        .count();
    assert_eq!(images, 1, "引用图应恰好上报一次");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn qq_official_reply_snapshot_reports_text_id_and_images() {
    let core = MockCore::start().await;
    let (host, mounted) = mount_plugin(&core).await;

    // 统一消息体已经带 reply 快照；原生 raw 不再提供 msg_elements。
    let event = json!({
        "post_type": "message",
        "message_type": "private",
        "platform": "qq_official",
        "self_id": 102679542,
        "user_id": "789BBEAE7C5853743BEDC07EEFF3B37E",
        "message_id": "ROBOT1.0_quote",
        "raw_message": "爱米斯1c",
        "route": {"platform": "qq_official", "instance_id": "qqgroup", "bot_self_id": "102679542"},
        "message": [
            {
                "type": "reply",
                "data": {
                    "id": "REFIDX_quoted",
                    "text": "被引用的声骸截图",
                    "sender_id": "member-quoted",
                    "images": ["https://example.com/quoted.png"]
                }
            },
            {"type": "text", "data": {"text": "爱米斯1c"}}
        ],
        "sender": {
            "user_id": "789BBEAE7C5853743BEDC07EEFF3B37E",
            "nickname": "磨山者",
            "role": "member"
        },
        "raw": {
            "id": "ROBOT1.0_quote",
            "content": "爱米斯1c",
            "message_type": 103,
            "author": {"user_openid": "789BBEAE7C5853743BEDC07EEFF3B37E"},
            "timestamp": "2026-12-03T20:31:34+08:00"
        }
    });
    assert!(matches!(
        dispatch(&mounted, &event).await,
        PluginResponse::Continue
    ));

    let receive = next_receive(&core, Duration::from_secs(5))
        .await
        .expect("引用消息应上报一条 MessageReceive");
    assert_eq!(receive.bot_id, "qqgroup");
    assert_eq!(receive.bot_self_id, "102679542");
    assert_eq!(receive.user_type, "direct");
    assert_eq!(receive.user_id, "789BBEAE7C5853743BEDC07EEFF3B37E");
    assert_reply_content(
        &receive,
        "被引用的声骸截图",
        "REFIDX_quoted",
        "https://example.com/quoted.png",
    );

    mounted.shutdown().await.expect("关闭插件");
    host.shutdown().await.expect("关闭宿主");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn onebot_reply_snapshot_reports_text_id_and_images() {
    let core = MockCore::start().await;
    let (host, mounted) = mount_plugin(&core).await;

    let event = json!({
        "post_type": "message",
        "message_type": "group",
        "platform": "onebot",
        "self_id": 10000,
        "user_id": 999,
        "group_id": 8888,
        "message_id": "42",
        "raw_message": "表情 要图",
        "route": route_value(),
        "message": [
            {
                "type": "reply",
                "data": {
                    "id": "41",
                    "text": "被引用的图片",
                    "sender_id": "777",
                    "images": ["https://example.com/onebot-quoted.png"]
                }
            },
            {"type": "at", "data": {"qq": "10000"}},
            {"type": "text", "data": {"text": "表情 要图"}}
        ],
        "sender": {"user_id": 999, "nickname": "季落", "role": "member"}
    });
    assert!(matches!(
        dispatch(&mounted, &event).await,
        PluginResponse::Continue
    ));

    let receive = next_receive(&core, Duration::from_secs(5))
        .await
        .expect("引用消息应上报一条 MessageReceive");
    assert_eq!(receive.bot_id, "onebot");
    assert_eq!(receive.bot_self_id, "10000");
    assert_eq!(receive.group_id.as_deref(), Some("8888"));
    assert_eq!(receive.user_id, "999");
    assert_reply_content(
        &receive,
        "被引用的图片",
        "41",
        "https://example.com/onebot-quoted.png",
    );

    mounted.shutdown().await.expect("关闭插件");
    host.shutdown().await.expect("关闭宿主");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn onebot_reply_without_snapshot_looks_up_quoted_message_for_text_and_image() {
    let core = MockCore::start().await;
    let host = TestHost::new().expect("创建测试宿主");
    let config = config_json(&core);
    let ctx = host.context(PLUGIN_ID, config.clone()).expect("构建上下文");
    let settings = Settings::new(Config::from_value(&config).expect("解析配置")).expect("构建设置");
    let mut test_bot = TestBot::new();
    test_bot.connect_route(onebot_route());
    // OneBot v11 的 get_msg 原生回包：引用段只有 ID，正文与图片要靠反查补齐。
    test_bot.push_reply(json!({
        "message_id": 41,
        "raw_message": "[CQ:image,file=quoted.png] 被引用的图片",
        "message": [
            {"type": "image", "data": {"url": "https://example.com/onebot-quoted.png"}},
            {"type": "text", "data": {"text": "被引用的图片"}}
        ],
        "sender": {"user_id": 777, "nickname": "引用者"}
    }));
    let bridge = Bridge::new(ctx, settings, Some(Arc::new(test_bot.bot().clone())), 64);
    bridge.start();
    core.wait_for_connection().await;

    let event = json!({
        "post_type": "message",
        "message_type": "group",
        "platform": "onebot",
        "self_id": 10000,
        "user_id": 999,
        "group_id": 8888,
        "message_id": "42",
        "raw_message": "表情 要图",
        "route": route_value(),
        "message": [
            {"type": "reply", "data": {"id": "41"}},
            {"type": "at", "data": {"qq": "10000"}},
            {"type": "text", "data": {"text": "表情 要图"}}
        ],
        "sender": {"user_id": 999, "nickname": "季落", "role": "member"}
    });
    assert!(matches!(
        bridge.on_event(&Event::new(&event)).await,
        PluginResponse::Continue
    ));

    let receive = next_receive(&core, Duration::from_secs(5))
        .await
        .expect("引用消息应上报一条 MessageReceive");
    assert_eq!(receive.bot_id, "onebot");
    assert_eq!(receive.group_id.as_deref(), Some("8888"));
    assert_eq!(receive.user_id, "999");
    // 反查到的正文与引用图都要按 GsCore 协议补齐。
    assert_reply_content(
        &receive,
        "被引用的图片",
        "41",
        "https://example.com/onebot-quoted.png",
    );
    let lookups: Vec<Value> = test_bot
        .actions()
        .into_iter()
        .filter(|action| action["action"] == "get_message")
        .collect();
    assert_eq!(lookups.len(), 1, "每条引用消息只应反查一次");
    assert_eq!(lookups[0]["params"]["message_id"], "41");

    bridge.tasks().shutdown().await;
    host.shutdown().await.expect("关闭宿主");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn onebot_reply_lookup_failure_still_reports_reply_id() {
    let core = MockCore::start().await;
    let host = TestHost::new().expect("创建测试宿主");
    let config = config_json(&core);
    let ctx = host.context(PLUGIN_ID, config.clone()).expect("构建上下文");
    let settings = Settings::new(Config::from_value(&config).expect("解析配置")).expect("构建设置");
    let mut test_bot = TestBot::new();
    test_bot.connect_route(onebot_route());
    test_bot.push_reply(json!({"status": "unsupported"}));
    let bridge = Bridge::new(ctx, settings, Some(Arc::new(test_bot.bot().clone())), 64);
    bridge.start();
    core.wait_for_connection().await;

    let event = json!({
        "post_type": "message",
        "message_type": "group",
        "platform": "onebot",
        "self_id": 10000,
        "user_id": 999,
        "group_id": 8888,
        "message_id": "42",
        "raw_message": "表情 要图",
        "route": route_value(),
        "message": [
            {"type": "reply", "data": {"id": "41"}},
            {"type": "text", "data": {"text": "表情 要图"}}
        ],
        "sender": {"user_id": 999, "nickname": "季落", "role": "member"}
    });
    assert!(matches!(
        bridge.on_event(&Event::new(&event)).await,
        PluginResponse::Continue
    ));

    let receive = next_receive(&core, Duration::from_secs(5))
        .await
        .expect("反查失败也应照常上报");
    assert!(
        receive.content.iter().any(|message| {
            message.type_str() == "reply_id" && message.data_str() == Some("41")
        })
    );
    assert!(
        !receive
            .content
            .iter()
            .any(|message| message.type_str() == "reply"),
        "反查失败时不应伪造引用正文"
    );

    bridge.tasks().shutdown().await;
    host.shutdown().await.expect("关闭宿主");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_filter_and_private_messages_respect_configuration() {
    let core = MockCore::start().await;
    let host = TestHost::new().expect("创建测试宿主");
    let mut config = config_json(&core);
    config["require_at_in_group"] = json!(true);
    let mounted = host.mount(&GscorePlugin, config).await.expect("挂载插件");
    core.wait_for_connection().await;

    // 未 @ 机器人的群消息不上报。
    dispatch(&mounted, &group_event("gs帮助")).await;
    assert!(
        next_receive(&core, Duration::from_millis(400))
            .await
            .is_none(),
        "未 @ 机器人的群消息不应上报"
    );

    // 私聊消息不受群聊 @ 限制。
    dispatch(&mounted, &private_event("gs帮助")).await;
    let receive = next_receive(&core, Duration::from_secs(5))
        .await
        .expect("私聊消息应上报");
    assert_eq!(receive.user_type, "direct");
    assert_eq!(receive.group_id, None);

    mounted.shutdown().await.expect("关闭插件");
    host.shutdown().await.expect("关闭宿主");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outbound_messages_are_routed_and_encoded_for_the_platform() {
    let core = MockCore::start().await;
    let host = TestHost::new().expect("创建测试宿主");
    let config = config_json(&core);
    let ctx = host.context(PLUGIN_ID, config.clone()).expect("构建上下文");
    let settings = Settings::new(Config::from_value(&config).expect("解析配置")).expect("构建设置");
    let test_bot = TestBot::new();
    test_bot.connect_route(onebot_route());
    let bridge = Bridge::new(ctx, settings, Some(Arc::new(test_bot.bot().clone())), 64);
    bridge.start();
    core.wait_for_connection().await;

    core.push_send(&MessageSend {
        bot_id: "onebot".into(),
        bot_self_id: "10000".into(),
        target_type: Some("group".into()),
        target_id: Some("8888".into()),
        content: Some(vec![
            Message::text("查询体力"),
            Message::image("link://https://example.com/a.png"),
            Message::at("999"),
        ]),
        msg_id: "42".into(),
        ..MessageSend::default()
    });

    wait_until("插件投递出站消息", Duration::from_secs(5), || {
        !test_bot.actions().is_empty()
    })
    .await;
    let actions = test_bot.actions();
    let action = actions.last().expect("应记录一次出站动作");
    assert_eq!(action["action"], "send_msg");
    assert_eq!(action["params"]["message_type"], "group");
    assert_eq!(action["params"]["group_id"], "8888");
    let message = &action["params"]["message"];
    assert_eq!(message[0]["type"], "text");
    assert_eq!(message[0]["data"]["text"], "查询体力");
    assert_eq!(message[1]["data"]["file"], "https://example.com/a.png");
    assert_eq!(message[2]["type"], "at");
    assert_eq!(message[2]["data"]["qq"], "999");

    bridge.tasks().shutdown().await;
    host.shutdown().await.expect("关闭宿主");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn log_packets_are_logged_not_sent_and_control_packets_are_executed() {
    let core = MockCore::start().await;
    let host = TestHost::new().expect("创建测试宿主");
    let config = config_json(&core);
    let ctx = host.context(PLUGIN_ID, config.clone()).expect("构建上下文");
    let settings = Settings::new(Config::from_value(&config).expect("解析配置")).expect("构建设置");
    let test_bot = TestBot::new();
    test_bot.connect_route(onebot_route());
    let bridge = Bridge::new(ctx, settings, Some(Arc::new(test_bot.bot().clone())), 64);
    bridge.start();
    core.wait_for_connection().await;

    core.push_send(&MessageSend {
        bot_id: "Nuono".into(),
        content: Some(vec![Message::new("log_INFO", json!("GsCore 内部日志"))]),
        ..MessageSend::default()
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(test_bot.actions().is_empty(), "日志包不能被当成消息发送");

    core.push_send(&MessageSend {
        bot_id: "onebot".into(),
        bot_self_id: "10000".into(),
        target_type: Some("group".into()),
        target_id: Some("8888".into()),
        content: Some(vec![Message::new(
            "excute_delete_message",
            json!({"message_id": "42"}),
        )]),
        ..MessageSend::default()
    });
    wait_until("执行撤回控制包", Duration::from_secs(5), || {
        !test_bot.actions().is_empty()
    })
    .await;
    let actions = test_bot.actions();
    let action = actions.last().expect("应记录撤回动作");
    assert_eq!(action["action"], "delete_msg");
    assert_eq!(action["params"]["message_id"], 42);

    bridge.tasks().shutdown().await;
    host.shutdown().await.expect("关闭宿主");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn echo_frames_send_recall_receipt_back_to_gscore() {
    let core = MockCore::start().await;
    let host = TestHost::new().expect("创建测试宿主");
    let config = config_json(&core);
    let ctx = host.context(PLUGIN_ID, config.clone()).expect("构建上下文");
    let settings = Settings::new(Config::from_value(&config).expect("解析配置")).expect("构建设置");
    let test_bot = TestBot::new();
    test_bot.connect_route(onebot_route());
    let bridge = Bridge::new(ctx, settings, Some(Arc::new(test_bot.bot().clone())), 64);
    bridge.start();
    core.wait_for_connection().await;

    core.push_send(&MessageSend {
        bot_id: "onebot".into(),
        bot_self_id: "10000".into(),
        target_type: Some("group".into()),
        target_id: Some("8888".into()),
        content: Some(vec![Message::text("带撤回回执的回复")]),
        echo: Some("7".into()),
        ..MessageSend::default()
    });

    let receipt = next_receive(&core, Duration::from_secs(5))
        .await
        .expect("应回传 recall_message_id 回执");
    assert_eq!(receipt.content.len(), 1);
    assert_eq!(receipt.content[0].type_str(), "recall_message_id");
    let data = receipt.content[0].data.as_ref().expect("回执数据");
    assert_eq!(data["echo"], "7");
    assert!(
        data["id"].is_null(),
        "测试 sink 没有返回消息 ID 时应回传 null"
    );
    assert_eq!(receipt.bot_id, "onebot");

    bridge.tasks().shutdown().await;
    host.shutdown().await.expect("关闭宿主");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn heartbeat_timeout_triggers_automatic_reconnect() {
    let core = MockCore::start().await;
    let host = TestHost::new().expect("创建测试宿主");
    let mut config = config_json(&core);
    config["heartbeat_secs"] = json!(1);
    config["heartbeat_timeout_secs"] = json!(1);
    config["reconnect_initial_ms"] = json!(100);
    // 在建立连接前模拟一个完全不响应 ping 的 GsCore。
    core.ignore_pings();
    let mounted = host.mount(&GscorePlugin, config).await.expect("挂载插件");
    core.wait_for_connection().await;

    // 客户端收不到 pong 后会主动判定连接失效并重连。
    wait_until(
        "心跳超时后自动重连",
        Duration::from_secs(10),
        || core.connections() >= 2,
    )
    .await;

    mounted.shutdown().await.expect("关闭插件");
    host.shutdown().await.expect("关闭宿主");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_connection_is_reestablished_without_manual_restart() {
    let core = MockCore::start().await;
    let (host, mounted) = mount_plugin(&core).await;
    assert!(core.connections() >= 1);
    core.kill_connections();
    wait_until("断开后自动重连", Duration::from_secs(10), || {
        core.connections() >= 2
    })
    .await;
    mounted.shutdown().await.expect("关闭插件");
    host.shutdown().await.expect("关闭宿主");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_control_commands_reply_and_are_not_forwarded() {
    let core = MockCore::start().await;
    let (host, mounted) = mount_plugin(&core).await;

    let response = dispatch(&mounted, &group_event("早柚状态")).await;
    let PluginResponse::Reply(action) = response else {
        panic!("状态命令应返回回复");
    };
    let text = action["params"]["message"][0]["data"]["text"]
        .as_str()
        .expect("回复文本");
    assert!(text.contains("GsCore 连接状态"), "unexpected: {text}");
    assert!(text.contains("连接 ID：Nuono"));
    assert!(
        next_receive(&core, Duration::from_millis(400))
            .await
            .is_none(),
        "控制命令不应上报给 GsCore"
    );

    // 测试宿主的权限存储不可用，按 fail-closed 视为封禁，重连命令应被拒绝。
    let response = dispatch(&mounted, &group_event("早柚重连")).await;
    let PluginResponse::Reply(action) = response else {
        panic!("重连命令应返回提示");
    };
    let text = action["params"]["message"][0]["data"]["text"]
        .as_str()
        .expect("回复文本");
    assert!(text.contains("权限不足"), "unexpected: {text}");

    mounted.shutdown().await.expect("关闭插件");
    host.shutdown().await.expect("关闭宿主");
}

#[test]
fn inbound_receive_serializes_binary_protocol_shape() {
    // 单独验证上报包的最小线上形状，避免集成测试掩盖字段问题。
    let receive = MessageReceive {
        bot_id: "onebot".into(),
        bot_self_id: "10000".into(),
        msg_id: "1".into(),
        user_type: "group".into(),
        group_id: Some("8888".into()),
        user_id: "999".into(),
        sender: Default::default(),
        user_pm: 6,
        content: vec![Message::text("hi")],
    };
    let value: Value = serde_json::to_value(&receive).unwrap();
    assert_eq!(value["content"][0]["type"], "text");
    assert_eq!(value["content"][0]["data"], "hi");
}

// ─────────────────── 真实 GsCore 端到端冒烟测试（默认忽略） ───────────────────

/// 对本地运行中的 GsCore 做一次真实往返：
///
/// ```text
/// set GSCORE_SMOKE_URL=ws://127.0.0.1:8765
/// cargo test -- --ignored --nocapture real_gscore_roundtrip_smoke
/// ```
///
/// 可选环境变量：`GSCORE_SMOKE_TOKEN`、`GSCORE_SMOKE_BOT_ID`（默认 `onebot`）、
/// `GSCORE_SMOKE_TEXT`（默认 `ww分析`）。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "需要本地运行 GsCore；设置 GSCORE_SMOKE_URL 后执行 cargo test -- --ignored --nocapture"]
async fn real_gscore_roundtrip_smoke() {
    let Ok(url) = std::env::var("GSCORE_SMOKE_URL") else {
        panic!("请先设置 GSCORE_SMOKE_URL，例如 ws://127.0.0.1:8765");
    };
    let token = std::env::var("GSCORE_SMOKE_TOKEN").unwrap_or_default();
    let text = std::env::var("GSCORE_SMOKE_TEXT").unwrap_or_else(|_| "ww分析".to_string());
    let gs_bot_id = std::env::var("GSCORE_SMOKE_BOT_ID").unwrap_or_else(|_| "onebot".to_string());

    let host = TestHost::new().expect("创建测试宿主");
    let config = json!({
        "server_url": url,
        "connection_bot_id": "NuonoSmoke",
        "ws_token": token,
        "reconnect_initial_ms": 500,
        "reconnect_max_ms": 5000,
        "heartbeat_secs": 10,
        "command_prefix": "",
    });
    let ctx = host.context(PLUGIN_ID, config.clone()).expect("构建上下文");
    let settings = Settings::new(Config::from_value(&config).expect("解析配置")).expect("构建设置");
    let test_bot = TestBot::new();
    test_bot.connect_route(RuntimeBotRoute::new("onebot", "10000", "10000"));
    let bridge = Bridge::new(ctx, settings, Some(Arc::new(test_bot.bot().clone())), 256);
    bridge.start();
    wait_until("连接真实 GsCore", Duration::from_secs(15), || {
        bridge.is_connected()
    })
    .await;
    println!("已连接真实 GsCore，上报测试命令 {text:?}");

    let mut sender = Map::new();
    sender.insert("nickname".into(), json!("连接件冒烟测试"));
    sender.insert("role".into(), json!("member"));
    // 每次使用不同的会话 ID，避免命中上一次冒烟测试留下的多轮等待会话。
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.subsec_nanos() % 1_000_000)
        .unwrap_or(0);
    let group_id = format!("88{:06}", nonce);
    let user_id = format!("99{:06}", nonce);
    bridge.enqueue_receive(&MessageReceive {
        bot_id: gs_bot_id,
        bot_self_id: "10000".into(),
        msg_id: format!("smoke-{nonce}"),
        user_type: "group".into(),
        group_id: Some(group_id),
        user_id,
        sender,
        // 超级用户级别，避免业务插件因权限/主人判定直接拒绝。
        user_pm: 1,
        content: vec![Message::at("10000"), Message::text(text.clone())],
    });

    wait_until("收到 GsCore 回复", Duration::from_secs(60), || {
        !test_bot.actions().is_empty()
    })
    .await;
    // 给同一轮回复的后续帧一点时间落地。
    tokio::time::sleep(Duration::from_secs(1)).await;
    let actions = test_bot.actions();
    assert!(
        actions.iter().any(|action| {
            action["action"]
                .as_str()
                .is_some_and(|name| name.starts_with("send"))
        }),
        "GsCore 应有回复投递动作"
    );
    println!("GsCore 回复动作数: {}", actions.len());
    for action in actions.iter().take(3) {
        println!("  {}", summarize_action(action));
    }

    bridge.tasks().shutdown().await;
    host.shutdown().await.expect("关闭宿主");
}

fn summarize_action(action: &Value) -> String {
    let name = action["action"].as_str().unwrap_or("?");
    let params = &action["params"];
    let target = ["group_id", "user_id", "channel_id", "chat_id"]
        .iter()
        .find_map(|key| params.get(*key).and_then(Value::as_str))
        .unwrap_or("-");
    let segments: Vec<&str> = params["message"]
        .as_array()
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item["type"].as_str())
                .collect()
        })
        .unwrap_or_default();
    let text_preview = params["message"]
        .as_array()
        .map(|items| {
            items
                .iter()
                .filter(|item| item["type"] == "text")
                .filter_map(|item| item["data"]["text"].as_str())
                .collect::<String>()
        })
        .unwrap_or_default();
    let preview: String = text_preview.chars().take(80).collect();
    format!("{name} target={target} segments={segments:?} text={preview:?}")
}
