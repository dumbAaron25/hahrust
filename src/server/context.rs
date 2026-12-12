use crate::settings::{self, InputQueryHandlerCli};

/// 通信模块需要的全局状态，对应 Java 版中 `Settings`、`Stats` 和
/// `HentaiAtHomeClient` 里被 `ServerHandler` 用到的部分。
///
/// 移植后的 `Settings` 只需实现此 trait 即可接入。
pub trait ServerContext: Send + Sync {
    fn client_id(&self) -> i32;
    fn client_key(&self) -> String;
    /// 经过与服务器校正的当前 Unix 时间（秒），对应 `Settings.getServerTime()`。
    fn server_time(&self) -> i64;
    /// 当前 RPC 服务器，形如 `host` 或 `host:port`，对应 `Settings.getRPCServerHost()`。
    fn rpc_server_host(&self) -> String;
    fn rpc_path(&self) -> String;
    fn mark_rpc_server_failure(&self, fail_host: &str);
    /// 应用服务器下发的 `key=value` 设置行，对应 `Settings.parseAndUpdateSettings`。
    fn parse_and_update_settings(&self, lines: &[String]) -> bool;
    fn client_host(&self) -> String;
    fn client_port(&self) -> u16;
    /// 认证失败后让用户重新输入 Client ID 与 Key，对应 `Settings.promptForIDAndKey`。
    /// 返回 `Err` 表示无法继续（例如非交互模式），会终止登录流程。
    fn prompt_for_id_and_key(&self) -> Result<(), String>;
    /// 对应 `Stats.serverContact()`。
    fn server_contact(&self) {}
    /// 对应 `Stats.setProgramStatus()`。
    fn set_program_status(&self, _status: &str) {}
}

/// 用全局 `settings` 模块实现 [`ServerContext`]，命令行模式下用它即可。
#[derive(Debug, Default, Clone, Copy)]
pub struct GlobalSettings;

impl ServerContext for GlobalSettings {
    fn client_id(&self) -> i32 {
        settings::client_id()
    }
    fn client_key(&self) -> String {
        settings::client_key()
    }
    fn server_time(&self) -> i64 {
        settings::server_time()
    }
    fn rpc_server_host(&self) -> String {
        settings::rpc_server_host()
    }
    fn rpc_path(&self) -> String {
        settings::rpc_path()
    }
    fn mark_rpc_server_failure(&self, fail_host: &str) {
        settings::mark_rpc_server_failure(fail_host)
    }
    fn parse_and_update_settings(&self, lines: &[String]) -> bool {
        settings::parse_and_update_settings(lines)
    }
    fn client_host(&self) -> String {
        settings::client_host()
    }
    fn client_port(&self) -> u16 {
        settings::client_port()
    }
    fn prompt_for_id_and_key(&self) -> Result<(), String> {
        settings::prompt_for_id_and_key(&InputQueryHandlerCli).map_err(|e| e.to_string())
    }
}
