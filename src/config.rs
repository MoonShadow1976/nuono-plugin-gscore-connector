//! 插件配置声明与平台映射。
//!
//! 配置默认值、表单与校验由 [`ConfigSchema`] 派生；宿主负责保存、按群/个人覆盖与
//! 热更新。`platform_map` 决定「Nuono 平台名 → GsCore 平台 bot_id」的双向映射，
//! 上报与下发共用同一张表，避免两边各写一套平台分支。

use std::collections::BTreeMap;

use nuono_plugin::serde::Deserialize;
use nuono_plugin::{ConfigSchema, NuonoError, NuonoResult};
use url::Url;

/// GsCore 连接件配置。
#[derive(Debug, Clone, Deserialize, ConfigSchema)]
#[serde(crate = "nuono_plugin::serde")]
pub struct Config {
    /// GsCore WebSocket 服务地址（ws:// 或 wss://）。可写基础地址 `ws://127.0.0.1:8765`，
    /// 也可写完整路径 `wss://example.com/ws/{bot_id}`（`{bot_id}` 会被替换成连接 ID）。
    #[config(default = "ws://127.0.0.1:8765", section = "连接")]
    pub server_url: String,

    /// 连接路由 ID，对应 GsCore 的 `/ws/{bot_id}`。同一个 ID 重连会复用 GsCore 保留的发送队列。
    #[config(default = "Nuono", section = "连接")]
    pub connection_bot_id: String,

    /// GsCore 配置的 WS_TOKEN。本机/内网可信来源可以留空；外网连接必须与 core 配置一致。
    #[config(default = "", section = "连接", password)]
    pub ws_token: String,

    /// 建连超时（秒）。
    #[config(default = 20, min = 1, max = 120, section = "连接")]
    pub connect_timeout_secs: i64,

    /// WebSocket 心跳间隔（秒），0 表示关闭主动心跳。GsCore（uvicorn）默认约 20 秒发一次 ping。
    #[config(default = 25, min = 0, max = 300, section = "连接")]
    pub heartbeat_secs: i64,

    /// 心跳应答超时（秒）：发出 ping 后超过该时间没有任何入站数据即判定连接不可用并重连。
    #[config(default = 10, min = 1, max = 120, section = "连接")]
    pub heartbeat_timeout_secs: i64,

    /// 断线后首次重连等待（毫秒）。之后按指数退避，直到 `reconnect_max_ms`。
    #[config(default = 1000, min = 100, max = 60000, section = "连接")]
    pub reconnect_initial_ms: i64,

    /// 重连退避上限（毫秒）。连接恢复后重新从初始间隔开始。
    #[config(default = 30000, min = 1000, max = 600000, section = "连接")]
    pub reconnect_max_ms: i64,

    /// 未连接期间最多缓存多少条待上报消息（超出后丢弃并记日志，避免无限占用内存）。
    #[config(default = 512, min = 16, max = 8192, section = "连接")]
    pub max_queued_frames: i64,

    /// 单帧大小上限（MiB）。GsCore 默认收发 64 MiB，图片 base64 可能很大。
    #[config(default = 64, min = 1, max = 256, section = "连接")]
    pub max_frame_mib: i64,

    /// 是否把 Nuono 收到的消息上报给 GsCore。
    #[config(default = true, section = "转发")]
    pub forward_enabled: bool,

    /// 是否上报私聊消息。
    #[config(default = true, section = "转发")]
    pub forward_private: bool,

    /// 是否上报群聊/频道消息。
    #[config(default = true, section = "转发")]
    pub forward_group: bool,

    /// 群聊中只上报「@ 了当前机器人」的消息。关闭时全部上报，由 GsCore 自行判断是否响应。
    #[config(default = false, section = "转发")]
    pub require_at_in_group: bool,

    /// 是否上报消息中的图片（统一转换为 URL 或 base64）。
    #[config(default = true, section = "转发")]
    pub forward_images: bool,

    /// 是否上报语音、视频和文件（无法解析的平台私有文件标识会被跳过）。
    #[config(default = true, section = "转发")]
    pub forward_media: bool,

    /// 单个媒体读取/编码上限（KiB）。仅对需要适配器下载或 base64 编码的媒体生效。
    #[config(default = 8192, min = 64, max = 32768, section = "转发")]
    pub max_media_kib: i64,

    /// 是否展开并上报合并转发（node）。关闭后合并转发会被忽略。
    #[config(default = true, section = "转发")]
    pub expand_forwards: bool,

    /// 合并转发展开深度上限。
    #[config(default = 3, min = 1, max = 5, section = "转发")]
    pub max_forward_depth: i64,

    /// 平台映射，格式 `nuono平台=GsCore平台id`，多项用逗号/分号/换行分隔。
    /// 留空使用内置映射：onebot→onebot、qq_official→qqgroup（频道为 qqguild）、
    /// telegram→telegram、discord→discord、feishu→feishu。
    #[config(default = "", section = "转发")]
    pub platform_map: String,

    /// Nuono 侧控制命令前缀，例如 `早柚状态`、`早柚重连`、`早柚帮助`。留空关闭本地控制命令。
    #[config(default = "早柚", section = "控制")]
    pub command_prefix: String,

    /// 是否接收并投递 GsCore 下发的消息。
    #[config(default = true, section = "下发")]
    pub receive_enabled: bool,

    /// 是否回传 `echo` 撤回回执。GsCore 的 `wait_recall` 依赖它拿到平台消息 ID。
    #[config(default = true, section = "下发")]
    pub recall_receipts: bool,

    /// 是否执行 GsCore 的主动撤回/禁言控制包。
    #[config(default = true, section = "下发")]
    pub control_packets: bool,
}

impl Config {
    /// 读取并校验当前快照。
    pub fn validate(&self) -> NuonoResult<()> {
        let url = Url::parse(self.server_url.trim()).map_err(|error| {
            NuonoError::ConfigValidation(format!("GsCore 服务地址无效: {error}"))
        })?;
        if !matches!(url.scheme(), "ws" | "wss") {
            return Err(NuonoError::ConfigValidation(
                "GsCore 服务地址必须以 ws:// 或 wss:// 开头".into(),
            ));
        }
        if url.host_str().is_none() {
            return Err(NuonoError::ConfigValidation(
                "GsCore 服务地址缺少主机名".into(),
            ));
        }
        self.validate_connection_bot_id()
    }

    fn validate_connection_bot_id(&self) -> NuonoResult<()> {
        let value = self.connection_bot_id.trim();
        if value.is_empty() {
            return Err(NuonoError::ConfigValidation(
                "连接路由 ID 不能为空（对应 GsCore 的 /ws/{bot_id}）".into(),
            ));
        }
        if !value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | ':'))
        {
            return Err(NuonoError::ConfigValidation(
                "连接路由 ID 只能包含 ASCII 字母数字与 - _ . :".into(),
            ));
        }
        Ok(())
    }

    /// 构造完整的 WebSocket 连接地址（含 token 查询参数）。
    pub fn websocket_url(&self) -> NuonoResult<Url> {
        self.validate()?;
        let bot_id = self.connection_bot_id.trim();
        let raw = self.server_url.trim();
        let mut url = if raw.contains("{bot_id}") {
            Url::parse(&raw.replace("{bot_id}", bot_id)).map_err(|error| {
                NuonoError::ConfigValidation(format!("GsCore 服务地址无效: {error}"))
            })?
        } else {
            let mut url = Url::parse(raw).map_err(|error| {
                NuonoError::ConfigValidation(format!("GsCore 服务地址无效: {error}"))
            })?;
            if !url.path().contains("/ws/") {
                url.path_segments_mut()
                    .map_err(|_| {
                        NuonoError::ConfigValidation(
                            "GsCore 服务地址不能作为 WebSocket 基础地址".into(),
                        )
                    })?
                    .pop_if_empty()
                    .extend(["ws", bot_id]);
            }
            url
        };
        if !self.ws_token.trim().is_empty() {
            url.query_pairs_mut()
                .append_pair("token", self.ws_token.trim());
        }
        Ok(url)
    }

    /// 判断「改了连接参数后是否需要重连」的指纹。
    pub fn connection_fingerprint(&self) -> String {
        format!(
            "{}\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{}",
            self.server_url.trim(),
            self.connection_bot_id.trim(),
            self.ws_token,
            self.connect_timeout_secs,
            self.heartbeat_secs,
            self.heartbeat_timeout_secs,
            self.reconnect_initial_ms,
            self.max_frame_mib,
        )
    }

    pub fn connect_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.connect_timeout_secs.clamp(1, 120) as u64)
    }

    pub fn reconnect_initial(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.reconnect_initial_ms.clamp(100, 60_000) as u64)
    }

    pub fn reconnect_max(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.reconnect_max_ms.clamp(1_000, 600_000) as u64)
    }

    pub fn max_frame_bytes(&self) -> usize {
        (self.max_frame_mib.clamp(1, 256) as usize) * 1024 * 1024
    }

    pub fn max_media_bytes(&self) -> usize {
        (self.max_media_kib.clamp(64, 32_768) as usize) * 1024
    }

    pub fn heartbeat_interval(&self) -> Option<std::time::Duration> {
        (self.heartbeat_secs > 0)
            .then(|| std::time::Duration::from_secs(self.heartbeat_secs.clamp(1, 300) as u64))
    }

    pub fn heartbeat_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.heartbeat_timeout_secs.clamp(1, 120) as u64)
    }
}

/// 双向平台映射表。
///
/// 上报方向用它挑选 `MessageReceive.bot_id`；下发方向用它把 GsCore 的 `bot_id`
/// 还原成 Nuono 运行时平台名，再在已连接路由中查找对应机器人。
#[derive(Debug, Clone, Default)]
pub struct PlatformMap {
    forward: BTreeMap<String, String>,
    reverse: BTreeMap<String, String>,
}

impl PlatformMap {
    /// 内置默认映射。`qq_official/channel` 表示 QQ 官方频道的独立 bot_id。
    pub fn defaults() -> Self {
        let mut map = Self::default();
        for (nuono, gs) in [
            ("onebot", "onebot"),
            ("qq_official", "qqgroup"),
            ("qq_official/channel", "qqguild"),
            ("telegram", "telegram"),
            ("discord", "discord"),
            ("feishu", "feishu"),
        ] {
            map.insert(nuono, gs);
        }
        // 频道映射带 `/` 前缀键，不参与通用反向推导；这里显式补上下发方向。
        map.reverse
            .insert("qqguild".to_string(), "qq_official".to_string());
        map
    }

    /// 内置默认映射叠加用户配置（用户配置优先）。
    pub fn with_overrides(extra: &str) -> Self {
        let mut map = Self::defaults();
        for entry in extra.split([',', ';', '\n']) {
            let entry = entry.trim();
            if entry.is_empty() {
                continue;
            }
            let Some((key, value)) = entry.split_once('=') else {
                tracing::warn!(entry, "忽略无效的平台映射项，应为 nuono平台=GsCore平台id");
                continue;
            };
            let key = key.trim();
            let value = value.trim();
            if key.is_empty() || value.is_empty() {
                tracing::warn!(entry, "忽略无效的平台映射项，键值不能为空");
                continue;
            }
            map.insert(key, value);
        }
        map
    }

    fn insert(&mut self, key: &str, value: &str) {
        self.forward.insert(key.to_string(), value.to_string());
        if !key.contains('/') {
            self.reverse.insert(value.to_string(), key.to_string());
        }
    }

    /// 上报方向：Nuono 平台名 → GsCore 平台 bot_id。
    pub fn gs_bot_id(&self, platform: &str, message_type: &str) -> String {
        if platform.eq_ignore_ascii_case("qq_official")
            && message_type == "channel"
            && let Some(value) = self.forward.get("qq_official/channel")
        {
            return value.clone();
        }
        self.forward
            .get(platform)
            .cloned()
            .unwrap_or_else(|| platform.to_string())
    }

    /// 下发方向：GsCore 平台 bot_id → Nuono 平台名。
    ///
    /// 兼容 `onebot:red` 这类带实现后缀的 bot_id：先按原值查表，再按冒号前缀查找。
    pub fn nuono_platform(&self, gs_bot_id: &str) -> String {
        if let Some(platform) = self.reverse.get(gs_bot_id) {
            return platform.clone();
        }
        if let Some((prefix, _)) = gs_bot_id.split_once(':')
            && let Some(platform) = self.reverse.get(prefix)
        {
            return platform.clone();
        }
        gs_bot_id.to_string()
    }
}

/// 运行期设置快照：配置 + 预解析的平台映射 + 控制命令前缀。
#[derive(Debug, Clone)]
pub struct Settings {
    pub config: Config,
    pub platforms: PlatformMap,
    pub command_prefix: String,
    fingerprint: String,
}

impl Settings {
    pub fn new(config: Config) -> NuonoResult<Self> {
        config.validate()?;
        let platforms = PlatformMap::with_overrides(&config.platform_map);
        let command_prefix = config.command_prefix.trim().to_string();
        let fingerprint = config.connection_fingerprint();
        Ok(Self {
            config,
            platforms,
            command_prefix,
            fingerprint,
        })
    }

    pub fn connection_fingerprint(&self) -> &str {
        &self.fingerprint
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_config() -> Config {
        Config::from_value(&nuono_plugin::serde_json::json!({})).expect("默认配置必须可通过校验")
    }

    #[test]
    fn defaults_build_expected_endpoint() {
        let config = base_config();
        assert_eq!(
            config.websocket_url().unwrap().as_str(),
            "ws://127.0.0.1:8765/ws/Nuono"
        );
    }

    #[test]
    fn endpoint_supports_token_and_full_path() {
        let mut config = base_config();
        config.ws_token = "abc123".into();
        config.server_url = "wss://example.com/base".into();
        let url = config.websocket_url().unwrap();
        assert_eq!(url.path(), "/base/ws/Nuono");
        assert_eq!(url.query(), Some("token=abc123"));

        config.server_url = "ws://127.0.0.1:8765/ws/{bot_id}".into();
        assert_eq!(
            config.websocket_url().unwrap().as_str(),
            "ws://127.0.0.1:8765/ws/Nuono?token=abc123"
        );
    }

    #[test]
    fn platform_mapping_roundtrips_between_directions() {
        let map = PlatformMap::with_overrides("");
        assert_eq!(map.gs_bot_id("onebot", "group"), "onebot");
        assert_eq!(map.gs_bot_id("qq_official", "group"), "qqgroup");
        assert_eq!(map.gs_bot_id("qq_official", "channel"), "qqguild");
        assert_eq!(map.nuono_platform("qqguild"), "qq_official");
        assert_eq!(map.nuono_platform("onebot:red"), "onebot");
        assert_eq!(map.nuono_platform("unknown_platform"), "unknown_platform");

        let custom = PlatformMap::with_overrides("onebot=onebot_red, 沫沫=momo");
        assert_eq!(custom.gs_bot_id("onebot", "group"), "onebot_red");
        assert_eq!(custom.nuono_platform("onebot_red"), "onebot");
        assert_eq!(custom.gs_bot_id("沫沫", "group"), "momo");
        assert_eq!(custom.nuono_platform("momo"), "沫沫");
    }

    #[test]
    fn invalid_endpoint_is_rejected() {
        let mut config = base_config();
        config.server_url = "http://example.com".into();
        assert!(config.validate().is_err());
        config.server_url = "ws://".into();
        assert!(config.validate().is_err());
        let mut config = base_config();
        config.connection_bot_id = "bad id".into();
        assert!(config.validate().is_err());
    }
}
