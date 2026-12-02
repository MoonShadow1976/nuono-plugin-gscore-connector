//! Nuono 侧控制命令：`早柚状态`、`早柚重连`、`早柚帮助`。
//!
//! 与 GsCore 的业务命令无关，只用于观察和强制重建连接。控制命令在本地拦截，
//! 不会上报给 GsCore；其前缀由配置 `command_prefix` 控制，留空即关闭。

/// 控制命令动作。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlAction {
    Status,
    Reconnect,
    Help,
}

/// 帮助文本。
pub const HELP_TEXT: &str = "GsCore 连接件
早柚状态：查看 GsCore 连接状态与收发统计
早柚重连：强制重建 WebSocket 连接（需要站点管理员权限）
早柚帮助：显示本帮助

Nuono 收到的消息会自动上报给 GsCore，GsCore 的回复会按原始会话转发回对应平台。
连接断开后会在后台自动重连。";

/// 解析控制命令；不是控制命令时返回 `None`，消息会继续走转发流程。
pub fn parse(text: &str, prefix: &str) -> Option<ControlAction> {
    let prefix = prefix.trim();
    if prefix.is_empty() {
        return None;
    }
    let text = text.trim();
    let head = text.get(..prefix.len())?;
    if !head.eq_ignore_ascii_case(prefix) {
        return None;
    }
    let rest = text[prefix.len()..].trim();
    match rest.to_ascii_lowercase().as_str() {
        "" | "帮助" | "help" | "h" | "?" => Some(ControlAction::Help),
        "状态" | "status" | "s" => Some(ControlAction::Status),
        "重连" | "reconnect" | "r" | "连接" => Some(ControlAction::Reconnect),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_chinese_and_ascii_aliases() {
        assert_eq!(parse("早柚状态", "早柚"), Some(ControlAction::Status));
        assert_eq!(parse("  早柚重连 ", "早柚"), Some(ControlAction::Reconnect));
        assert_eq!(parse("早柚帮助", "早柚"), Some(ControlAction::Help));
        assert_eq!(parse("早柚", "早柚"), Some(ControlAction::Help));
        assert_eq!(parse("早柚STATUS", "早柚"), Some(ControlAction::Status));
        assert_eq!(parse("gs status", "GS"), Some(ControlAction::Status));
    }

    #[test]
    fn rejects_other_messages() {
        assert_eq!(parse("早柚状态查询", "早柚"), None);
        assert_eq!(parse("查询早柚状态", "早柚"), None);
        assert_eq!(parse("早柚状态", ""), None);
        assert_eq!(parse("", "早柚"), None);
    }
}
