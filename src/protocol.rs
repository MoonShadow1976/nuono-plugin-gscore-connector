//! GsCore WebSocket 协议数据结构。
//!
//! 对应 GsCore `gsuid_core/models.py` 的 `Message` / `MessageReceive` / `MessageSend`，
//! 字段名与默认值保持一致；序列化结果是 UTF-8 JSON，最终以**二进制帧**发送
//! （GsCore 用 `receive_bytes()` 读取）。
//!
//! 三条独立链路共用这一组结构：
//! - 上报：平台消息 → [`MessageReceive`]；
//! - 下发：GsCore → [`MessageSend`]；
//! - 控制：`log_*` 日志包、`excute_delete_message` / `excute_ban_user` 控制包，
//!   以及 `recall_message_id` 撤回回执。

use nuono_plugin::serde::{Deserialize, Serialize};
use nuono_plugin::serde_json::{self, Map, Value};

/// 消息段：`{"type": "...", "data": ...}`。
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Message {
    #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

impl Message {
    pub fn new(kind: impl Into<String>, data: Value) -> Self {
        Self {
            kind: Some(kind.into()),
            data: Some(data),
        }
    }

    pub fn text(text: impl Into<String>) -> Self {
        Self::new("text", Value::String(text.into()))
    }

    pub fn image(source: impl Into<String>) -> Self {
        Self::new("image", Value::String(source.into()))
    }

    pub fn at(user_id: impl Into<String>) -> Self {
        Self::new("at", Value::String(user_id.into()))
    }

    pub fn reply_id(message_id: impl Into<String>) -> Self {
        Self::new("reply_id", Value::String(message_id.into()))
    }

    pub fn node(items: Vec<Message>) -> Self {
        Self::new(
            "node",
            Value::Array(items.into_iter().map(|item| item.to_value()).collect()),
        )
    }

    pub fn type_str(&self) -> &str {
        self.kind.as_deref().unwrap_or("")
    }

    pub fn data_str(&self) -> Option<&str> {
        self.data.as_ref().and_then(Value::as_str)
    }

    pub fn to_value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }
}

/// 上报包：平台 → GsCore。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MessageReceive {
    pub bot_id: String,
    pub bot_self_id: String,
    #[serde(default)]
    pub msg_id: String,
    #[serde(default = "default_user_type")]
    pub user_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    #[serde(default)]
    pub user_id: String,
    #[serde(default)]
    pub sender: Map<String, Value>,
    #[serde(default = "default_user_pm")]
    pub user_pm: i64,
    #[serde(default)]
    pub content: Vec<Message>,
}

fn default_user_type() -> String {
    "group".to_string()
}

fn default_user_pm() -> i64 {
    6
}

impl MessageReceive {
    pub fn to_bytes(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(self)
    }
}

/// 下发包：GsCore → 平台。
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct MessageSend {
    #[serde(default)]
    pub bot_id: String,
    #[serde(default)]
    pub bot_self_id: String,
    #[serde(default)]
    pub msg_id: String,
    #[serde(default)]
    pub target_type: Option<String>,
    #[serde(default)]
    pub target_id: Option<String>,
    #[serde(default)]
    pub content: Option<Vec<Message>>,
    /// 回执关联令牌：非空时消息发送完成后必须回传 `recall_message_id`。
    #[serde(default)]
    pub echo: Option<String>,
}

impl MessageSend {
    /// 内容段列表（缺失或为 null 时视为空）。
    pub fn segments(&self) -> &[Message] {
        self.content.as_deref().unwrap_or(&[])
    }

    /// 单段控制包判断：仅当恰好一段且类型匹配时返回该段。
    pub fn single_segment(&self, kind: &str) -> Option<&Message> {
        let segments = self.segments();
        if segments.len() == 1 && segments[0].type_str() == kind {
            Some(&segments[0])
        } else {
            None
        }
    }

    /// 是否为 GsCore 的日志回显包。
    ///
    /// 日志包使用连接路由 ID 作为 `bot_id`，并且首段类型形如 `log_INFO`。
    pub fn log_level(&self, connection_bot_id: &str) -> Option<GsLogLevel> {
        let first = self.segments().first()?;
        let kind = first.type_str();
        if !self.bot_id.is_empty() && self.bot_id != connection_bot_id && !kind.starts_with("log_")
        {
            return None;
        }
        let level = kind.strip_prefix("log_")?;
        Some(GsLogLevel::parse(level))
    }
}

/// GsCore 日志回显等级。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GsLogLevel {
    Trace,
    Debug,
    Info,
    Success,
    Warning,
    Error,
}

impl GsLogLevel {
    pub fn parse(level: &str) -> Self {
        match level.to_ascii_uppercase().as_str() {
            "TRACE" => Self::Trace,
            "DEBUG" => Self::Debug,
            "WARNING" | "WARN" => Self::Warning,
            "ERROR" => Self::Error,
            "SUCCESS" => Self::Success,
            _ => Self::Info,
        }
    }
}

/// 从 `"name|content"` 形式的文件段解析文件名与内容。
pub fn split_file_payload(data: &str) -> Option<(&str, &str)> {
    let (name, content) = data.split_once('|')?;
    let name = name.trim();
    let content = content.trim();
    if name.is_empty() || content.is_empty() {
        return None;
    }
    Some((name, content))
}

/// 合并转发摘要前缀，与 GsCore 的 `NODE_MARK` 对齐。
pub const NODE_MARK: &str = "[合并转发]";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn receive_serializes_with_gscore_field_names() {
        let mut sender = Map::new();
        sender.insert("nickname".into(), Value::String("季落".into()));
        let receive = MessageReceive {
            bot_id: "onebot".into(),
            bot_self_id: "10000".into(),
            msg_id: "42".into(),
            user_type: "group".into(),
            group_id: Some("8888".into()),
            user_id: "999".into(),
            sender,
            user_pm: 6,
            content: vec![
                Message::at("10000"),
                Message::text("gs帮助"),
                Message::image("https://example.com/a.png"),
            ],
        };
        let value: Value = serde_json::to_value(&receive).unwrap();
        assert_eq!(value["bot_id"], "onebot");
        assert_eq!(value["bot_self_id"], "10000");
        assert_eq!(value["user_type"], "group");
        assert_eq!(value["group_id"], "8888");
        assert_eq!(value["content"][0]["type"], "at");
        assert_eq!(value["content"][0]["data"], "10000");
        assert_eq!(value["content"][2]["data"], "https://example.com/a.png");
    }

    #[test]
    fn send_decodes_echo_and_control_packets() {
        let send: MessageSend = serde_json::from_value(serde_json::json!({
            "bot_id": "Nuono",
            "content": [{"type": "log_INFO", "data": "hello"}],
        }))
        .unwrap();
        assert_eq!(send.log_level("Nuono"), Some(GsLogLevel::Info));
        assert_eq!(send.log_level("Other"), Some(GsLogLevel::Info));

        let send: MessageSend = serde_json::from_value(serde_json::json!({
            "bot_id": "onebot",
            "echo": "7",
            "content": [{"type": "excute_delete_message", "data": {"message_id": 42}}],
        }))
        .unwrap();
        assert_eq!(send.echo.as_deref(), Some("7"));
        let segment = send.single_segment("excute_delete_message").unwrap();
        assert_eq!(segment.data.as_ref().unwrap()["message_id"], 42);
        assert!(send.single_segment("excute_ban_user").is_none());
    }

    #[test]
    fn file_payload_split_requires_name_and_content() {
        assert_eq!(
            split_file_payload("a.txt|base64://abc"),
            Some(("a.txt", "base64://abc"))
        );
        assert_eq!(split_file_payload("|abc"), None);
        assert_eq!(split_file_payload("a.txt|"), None);
    }
}
