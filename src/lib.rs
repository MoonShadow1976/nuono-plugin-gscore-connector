//! Nuono ↔ GsCore（早柚核心）连接件。
//!
//! 把 Nuono 收到的消息用**统一消息体**上报给 GsCore，并把 GsCore 下发的消息、
//! 撤回/禁言控制包与回执按原始会话转发回对应平台。连接层实现完整的监督循环：
//! 断线（含正常关闭、心跳超时、读写出错）后按指数退避自动重连。
//!
//! # 工作方式
//!
//! - 本插件不声明命令前缀、不注册指令；它以「空前缀探测回调」接收未被其他插件
//!   前缀认领的消息，因此不会和 Nuono 业务插件抢消息，也不消耗插件触发额度。
//! - 入站转换只写一份平台无关的实现：Nuono 适配器已经把各平台事件投影成统一的
//!   OneBot 形状，插件在此基础上生成 GsCore 的 `MessageReceive`。
//! - 出站通过 `Bot::send_routed(_notify)` 回到消息来源的精确运行时路由，
//!   不依赖数字 ID 或平台私有动作。
//! - `早柚状态` / `早柚重连` / `早柚帮助` 是本地控制命令，不会被转发给 GsCore。

mod bridge;
mod client;
mod config;
mod control;
mod inbound;
mod outbound;
mod protocol;

#[cfg(test)]
mod tests;

use std::sync::Arc;

use nuono_plugin::prelude::*;
use nuono_plugin::serde_json::Value;
use nuono_plugin::{PluginStatusMetric, PluginStatusRequest};

use bridge::Bridge;
use config::{Config, Settings};

const PLUGIN_ID: &str = "nuono-plugin-gscore-connector";
const PLUGIN_VERSION: &str = env!("CARGO_PKG_VERSION");
const PLUGIN_DESCRIPTION: &str =
    "Nuono 与 GsCore（早柚核心）连接件：统一消息体上报、平台回复透传、断线自动重连";

/// 插件入口。
#[derive(Default)]
struct GscorePlugin;

impl std::fmt::Debug for GscorePlugin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GscorePlugin").finish_non_exhaustive()
    }
}

/// 运行期生命周期：连接任务在插件启用后启动，插件停用/卸载时随任务作用域结束。
struct GscoreLifecycle {
    bridge: Arc<Bridge>,
}

impl std::fmt::Debug for GscoreLifecycle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GscoreLifecycle").finish_non_exhaustive()
    }
}

#[async_trait]
impl MountedLifecycle for GscoreLifecycle {
    async fn on_enable(&mut self) -> NuonoResult<()> {
        self.bridge.start();
        Ok(())
    }

    async fn on_disable(&mut self) -> NuonoResult<()> {
        self.bridge.request_restart("插件已停用");
        Ok(())
    }

    async fn on_unload(&mut self) -> NuonoResult<()> {
        self.bridge.request_restart("插件已卸载");
        Ok(())
    }

    async fn on_config_changed(&mut self, config: &Value) -> NuonoResult<()> {
        let parsed = match Config::from_value(config) {
            Ok(parsed) => parsed,
            Err(error) => {
                tracing::warn!(error = %error, "新的 GsCore 连接配置无法解析，继续使用旧配置");
                return Ok(());
            }
        };
        let settings = match Settings::new(parsed) {
            Ok(settings) => settings,
            Err(error) => {
                tracing::warn!(error = %error, "新的 GsCore 连接配置无效，继续使用旧配置");
                return Ok(());
            }
        };
        if self.bridge.update_settings(settings).await {
            self.bridge.request_restart("连接配置已变更");
        }
        Ok(())
    }

    async fn on_event(&self, event: &Event) -> NuonoResult<PluginResponse> {
        Ok(self.bridge.on_event(event).await)
    }

    async fn status_metrics(
        &self,
        _request: &PluginStatusRequest,
    ) -> NuonoResult<Vec<PluginStatusMetric>> {
        Ok(self.bridge.status_metrics().await)
    }
}

#[async_trait]
impl Plugin for GscorePlugin {
    fn describe(&self) -> PluginDescriptor {
        PluginDescriptor::new(PLUGIN_ID, PLUGIN_VERSION, PLUGIN_DESCRIPTION)
            .display_name("早柚核心连接")
            // 不声明前缀与指令：以空前缀探测回调观察消息，避免与业务插件争抢入口。
            .config::<Config>()
            .event_filter(PluginEventFilter::MESSAGES)
    }

    async fn mount(&self, ctx: PluginContext) -> NuonoResult<MountedPlugin> {
        let config = ctx.typed_config::<Config>()?;
        let settings = Settings::new(config)?;
        let queue_capacity = settings.config.max_queued_frames.clamp(16, 8192) as usize;
        let bot = ctx.bot().cloned();
        let bridge = Bridge::new(ctx, settings, bot, queue_capacity);
        Ok(MountedPlugin::new().with_lifecycle(GscoreLifecycle { bridge }))
    }
}

register_plugin!(GscorePlugin);
