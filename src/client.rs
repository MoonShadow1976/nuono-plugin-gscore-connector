//! GsCore WebSocket 连接监管：连接、二进制收发、心跳与**永不放弃的自动重连**。
//!
//! 把「连接建立 / 收发 / 心跳 / 重连」放进同一个长驻任务：
//! - 任何关闭原因（正常关闭、异常断开、心跳超时、读写错误）都会回到重连循环；
//! - 退避从 `reconnect_initial_ms` 指数增长到 `reconnect_max_ms`，成功后复位，并带抖动；
//! - 退避期间收到手动重连信号会立刻重连；插件停用时由宿主任务作用域终止任务。
//!
//! 帧格式：GsCore 用 `receive_bytes()` / `send_bytes()`，因此上报必须发送**二进制帧**；
//! 接收方向同时容忍二进制与文本帧（部分反代会把二进制转成文本）。

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime};

use futures_util::{SinkExt, StreamExt};
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async_with_config;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use url::Url;

use crate::bridge::Bridge;
use crate::config::Settings;
use crate::outbound;
use crate::protocol::MessageSend;

/// 单次连接运行结束的原因。
enum Outcome {
    /// 配置变更或手动重连。
    Restart,
    /// 连接断开，需要按退避重连。
    Closed(String),
}

/// 连接监管循环。插件启用期间一直运行，宿主停用插件时任务被取消。
pub(crate) async fn supervise(bridge: Arc<Bridge>, mut inbound: mpsc::Receiver<Vec<u8>>) {
    let mut delay = bridge.settings().await.config.reconnect_initial();
    let mut immediate = true;
    loop {
        if bridge.tasks().is_closed() {
            return;
        }
        if !immediate {
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = bridge.wait_restart() => {
                    // 手动重连/配置变更：跳过剩余退避，立即重建连接。
                    delay = bridge.settings().await.config.reconnect_initial();
                    immediate = true;
                    continue;
                }
            }
        }
        immediate = false;
        let settings = bridge.settings().await;
        bridge
            .counters
            .connect_attempts
            .fetch_add(1, Ordering::Relaxed);
        match connect_once(&bridge, &settings, &mut inbound).await {
            Ok(Outcome::Restart) => {
                bridge.mark_disconnected("连接参数已变更，正在重建连接");
                delay = settings.config.reconnect_initial();
                immediate = true;
            }
            Ok(Outcome::Closed(reason)) => {
                bridge.mark_disconnected(reason);
                bridge.counters.reconnects.fetch_add(1, Ordering::Relaxed);
                delay = settings.config.reconnect_initial();
            }
            Err(error) => {
                bridge
                    .counters
                    .connect_failures
                    .fetch_add(1, Ordering::Relaxed);
                bridge.mark_disconnected(error.clone());
                tracing::warn!(error = %error, "连接 GsCore 失败，稍后自动重试");
                delay = next_backoff(delay, settings.config.reconnect_max());
            }
        }
    }
}

/// 串行处理 GsCore 下发消息，保证同一连接内的下发顺序与插件生命周期绑定。
pub(crate) async fn process_send_queue(
    bridge: Arc<Bridge>,
    mut queue: mpsc::Receiver<MessageSend>,
) {
    while let Some(send) = queue.recv().await {
        outbound::process(bridge.clone(), send).await;
    }
}

async fn connect_once(
    bridge: &Arc<Bridge>,
    settings: &Settings,
    inbound: &mut mpsc::Receiver<Vec<u8>>,
) -> Result<Outcome, String> {
    let config = &settings.config;
    let url = config
        .websocket_url()
        .map_err(|error| format!("连接地址无效: {error}"))?;
    let endpoint = sanitized_endpoint(&url);
    let max_frame = config.max_frame_bytes();
    let ws_config = WebSocketConfig::default()
        .max_message_size(Some(max_frame))
        .max_frame_size(Some(max_frame))
        // 立即写出每个上报帧，避免消息在本地缓冲区里等待。
        .write_buffer_size(0);
    let (mut ws, response) = match tokio::time::timeout(
        config.connect_timeout(),
        connect_async_with_config(url.as_str(), Some(ws_config), true),
    )
    .await
    {
        Err(_) => {
            return Err(format!(
                "连接 GsCore 超时（{} 秒）: {endpoint}",
                config.connect_timeout_secs
            ));
        }
        Ok(Err(error)) => return Err(format!("连接 GsCore 失败: {error}")),
        Ok(Ok(pair)) => pair,
    };
    if response.status().as_u16() != 101 {
        return Err(format!(
            "GsCore 拒绝 WebSocket 升级（HTTP {}），请检查地址或 token",
            response.status().as_u16()
        ));
    }
    bridge.mark_connected(endpoint.clone());
    tracing::info!(endpoint = %endpoint, "已连接 GsCore WebSocket");

    let mut ping_interval = config.heartbeat_interval().map(|duration| {
        let mut interval =
            tokio::time::interval_at(tokio::time::Instant::now() + duration, duration);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        interval
    });
    let heartbeat_timeout = config.heartbeat_timeout();
    let mut pong_deadline: Option<tokio::time::Instant> = None;

    loop {
        let ping_enabled = ping_interval.is_some();
        let waiting_pong = pong_deadline.is_some();
        tokio::select! {
            biased;
            _ = bridge.wait_restart() => {
                let _ = ws.close(None).await;
                return Ok(Outcome::Restart);
            }
            incoming = ws.next() => {
                match incoming {
                    None => return Ok(Outcome::Closed("GsCore 连接已被对端关闭".into())),
                    Some(Ok(WsMessage::Binary(bytes))) => {
                        pong_deadline = None;
                        handle_frame(bridge, bytes.to_vec()).await;
                    }
                    Some(Ok(WsMessage::Text(text))) => {
                        pong_deadline = None;
                        handle_frame(bridge, text.as_str().as_bytes().to_vec()).await;
                    }
                    Some(Ok(WsMessage::Ping(payload))) => {
                        let _ = ws.send(WsMessage::Pong(payload)).await;
                    }
                    Some(Ok(WsMessage::Pong(_))) => {
                        pong_deadline = None;
                    }
                    Some(Ok(WsMessage::Close(frame))) => {
                        let reason = frame
                            .map(|frame| format!("{} {}", frame.code, frame.reason))
                            .unwrap_or_else(|| "对端关闭连接".to_string());
                        return Ok(Outcome::Closed(format!("GsCore 关闭连接: {reason}")));
                    }
                    Some(Ok(WsMessage::Frame(_))) => {}
                    Some(Err(error)) => {
                        return Ok(Outcome::Closed(format!("WebSocket 读取失败: {error}")));
                    }
                }
            }
            frame = inbound.recv() => {
                match frame {
                    Some(bytes) => {
                        if bytes.len() > max_frame {
                            bridge.counters.inbound_dropped.fetch_add(1, Ordering::Relaxed);
                            tracing::warn!(size = bytes.len(), limit = max_frame, "上报帧超过大小上限，已丢弃");
                            continue;
                        }
                        if let Err(error) = ws.send(WsMessage::Binary(bytes.into())).await {
                            return Ok(Outcome::Closed(format!("上报发送失败: {error}")));
                        }
                    }
                    None => return Ok(Outcome::Closed("上报队列已关闭".into())),
                }
            }
            _ = async {
                match ping_interval.as_mut() {
                    Some(interval) => {
                        interval.tick().await;
                    }
                    None => std::future::pending::<()>().await,
                }
            }, if ping_enabled => {
                if let Some(deadline) = pong_deadline
                    && tokio::time::Instant::now() >= deadline
                {
                    return Ok(Outcome::Closed("心跳超时：对端未响应 ping".into()));
                }
                if let Err(error) = ws.send(WsMessage::Ping(Vec::new().into())).await {
                    return Ok(Outcome::Closed(format!("心跳发送失败: {error}")));
                }
                pong_deadline = Some(tokio::time::Instant::now() + heartbeat_timeout);
            }
            _ = async {
                match pong_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending::<()>().await,
                }
            }, if waiting_pong => {
                return Ok(Outcome::Closed("心跳超时：对端未响应 ping".into()));
            }
        }
    }
}

async fn handle_frame(bridge: &Arc<Bridge>, bytes: Vec<u8>) {
    if bytes.is_empty() {
        return;
    }
    match serde_json::from_slice::<MessageSend>(&bytes) {
        Ok(send) => bridge.enqueue_send(send),
        Err(error) => {
            tracing::warn!(
                error = %error,
                size = bytes.len(),
                "无法解析 GsCore 下发帧，已跳过"
            );
        }
    }
}

fn sanitized_endpoint(url: &Url) -> String {
    let mut url = url.clone();
    url.set_query(None);
    url.set_fragment(None);
    url.to_string()
}

/// 指数退避 + 抖动，且不超过配置上限。
fn next_backoff(current: Duration, max: Duration) -> Duration {
    let doubled = current.saturating_mul(2).min(max);
    let jitter = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|elapsed| elapsed.subsec_millis() as u64 % 500)
        .unwrap_or(0);
    (doubled + Duration::from_millis(jitter)).min(max)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_and_stays_capped() {
        let max = Duration::from_secs(30);
        assert!(next_backoff(Duration::from_secs(1), max) <= Duration::from_millis(2_500));
        assert_eq!(next_backoff(Duration::from_secs(30), max), max);
        assert!(next_backoff(Duration::from_secs(20), max) <= max);
    }

    #[test]
    fn sanitized_endpoint_drops_token() {
        let url = Url::parse("ws://127.0.0.1:8765/ws/Nuono?token=secret").unwrap();
        assert_eq!(sanitized_endpoint(&url), "ws://127.0.0.1:8765/ws/Nuono");
    }
}
