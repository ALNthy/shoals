//! `btd serve` 的可选 TOML 配置文件（M27，见 `docs/plan.md` §6 M27）。
//!
//! `--config <PATH>` 指定的 TOML 顶层键与 `btd serve` 参数同名（snake_case），全部可选；
//! 未知键被拒绝（`deny_unknown_fields`），类型/枚举非法值由 serde/toml 报错并带字段与位置；
//! 相对路径（`out`/`state_dir`）相对于配置文件所在目录解析（CLI 的相对路径仍相对当前工作目录）。
//! 优先级（CLI 显式参数 > 配置文件 > 默认）由调用方（`serve::cmd_serve`）合并。

use std::fs;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};

use anyhow::Context;
use serde::Deserialize;

/// `btd serve` 配置文件内容（全部字段可选；缺省字段使用 CLI 或默认值）。
#[derive(Debug, Default, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ServeConfig {
    /// HTTP 监听端口。
    pub(crate) port: Option<u16>,
    /// BT 入站监听端口。
    pub(crate) listen_port: Option<u16>,
    /// 默认下载目录（相对路径相对于配置文件所在目录）。
    pub(crate) out: Option<PathBuf>,
    /// 状态目录（相对路径相对于配置文件所在目录）。
    pub(crate) state_dir: Option<PathBuf>,
    /// 下载完成后不做种。
    pub(crate) no_seed: Option<bool>,
    /// 全局下载限速（字节/秒）。
    pub(crate) max_down: Option<u64>,
    /// 全局上传限速（字节/秒）。
    pub(crate) max_up: Option<u64>,
    /// 最大同时下载任务数。
    pub(crate) max_active_downloads: Option<u64>,
    /// 最大同时做种任务数。
    pub(crate) max_active_seeds: Option<u64>,
    /// 仅使用 IPv4。
    pub(crate) ipv4_only: Option<bool>,
    /// 向 tracker/DHT 通告的本端 IP。
    pub(crate) announce_ip: Option<IpAddr>,
    /// 向 tracker/DHT 通告的本端端口。
    pub(crate) announce_port: Option<u16>,
    /// 出站 SOCKS5 代理地址。
    pub(crate) socks5: Option<SocketAddr>,
    /// SOCKS5 用户名。
    pub(crate) socks5_user: Option<String>,
    /// SOCKS5 密码。
    pub(crate) socks5_password: Option<String>,
    /// 出站 MSE/PE 加密策略（`disabled`/`enabled`/`forced`，大小写敏感）。
    pub(crate) encrypt: Option<crate::EncryptArg>,
    /// HTTP 监听地址（M29；默认 127.0.0.1；非回环地址必须同时设置 `token`）。
    pub(crate) bind: Option<IpAddr>,
    /// 访问令牌（M29；注意本文件以明文保存，需限制文件权限）。
    pub(crate) token: Option<String>,
    /// 是否启用 DHT（M28 适配；默认启用；`false` 关闭；命令行 `--no-dht` 优先级更高）。
    pub(crate) dht: Option<bool>,
    /// DHT bootstrap 节点列表（M28 适配；`HOST:PORT` 或 `IP:PORT`，启动时解析域名；
    /// 给出后替代默认公网路由器列表）。
    pub(crate) dht_bootstrap: Option<Vec<String>>,
}

impl ServeConfig {
    /// 读取并解析配置文件；成功时已把 `out`/`state_dir` 的相对路径按配置文件所在目录解析。
    ///
    /// # 错误
    /// - 文件不可读：`读取配置文件 <path> 失败：...`（退出码 1）；
    /// - TOML 语法错误、未知键、类型或枚举值非法：`配置文件 <path> 无效：<toml 错误>`
    ///   （含字段与位置，退出码 1）。
    pub(crate) fn load(path: &Path) -> anyhow::Result<Self> {
        let text = fs::read_to_string(path)
            .with_context(|| format!("读取配置文件 {} 失败", path.display()))?;
        let mut config: Self =
            toml::from_str(&text).with_context(|| format!("配置文件 {} 无效", path.display()))?;
        let base = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        if let Some(out) = &config.out {
            if out.is_relative() {
                config.out = Some(base.join(out));
            }
        }
        if let Some(state_dir) = &config.state_dir {
            if state_dir.is_relative() {
                config.state_dir = Some(base.join(state_dir));
            }
        }
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_config(dir: &tempfile::TempDir, text: &str) -> PathBuf {
        let path = dir.path().join("serve.toml");
        std::fs::write(&path, text).expect("写配置文件失败");
        path
    }

    #[test]
    fn load_parses_all_fields_and_resolves_relative_paths() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let path = write_config(
            &dir,
            r#"
port = 4000
listen_port = 7000
out = "downloads"
state_dir = "state"
no_seed = true
max_down = 1000
max_up = 2000
max_active_downloads = 3
max_active_seeds = 4
ipv4_only = true
announce_ip = "127.0.0.1"
announce_port = 6999
socks5 = "127.0.0.1:9050"
socks5_user = "user"
socks5_password = "pass"
encrypt = "forced"
bind = "0.0.0.0"
token = "s3cret-token"
dht = false
dht_bootstrap = ["127.0.0.1:6881", "dht.example:6881"]
"#,
        );
        let config = ServeConfig::load(&path).expect("配置文件应合法");
        assert_eq!(config.port, Some(4000));
        assert_eq!(config.listen_port, Some(7000));
        assert_eq!(config.out, Some(dir.path().join("downloads")));
        assert_eq!(config.state_dir, Some(dir.path().join("state")));
        assert_eq!(config.no_seed, Some(true));
        assert_eq!(config.max_down, Some(1000));
        assert_eq!(config.max_up, Some(2000));
        assert_eq!(config.max_active_downloads, Some(3));
        assert_eq!(config.max_active_seeds, Some(4));
        assert_eq!(config.ipv4_only, Some(true));
        assert_eq!(config.announce_ip, Some("127.0.0.1".parse().expect("IP")));
        assert_eq!(config.announce_port, Some(6999));
        assert_eq!(config.socks5, Some("127.0.0.1:9050".parse().expect("地址")));
        assert_eq!(config.socks5_user.as_deref(), Some("user"));
        assert_eq!(config.socks5_password.as_deref(), Some("pass"));
        assert_eq!(config.encrypt, Some(crate::EncryptArg::Forced));
        assert_eq!(config.bind, Some("0.0.0.0".parse().expect("IP")));
        assert_eq!(config.token.as_deref(), Some("s3cret-token"));
        assert_eq!(config.dht, Some(false));
        assert_eq!(
            config.dht_bootstrap,
            Some(vec![
                "127.0.0.1:6881".to_string(),
                "dht.example:6881".to_string()
            ])
        );
    }

    #[test]
    fn absolute_paths_are_kept_and_empty_config_is_default() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let empty = write_config(&dir, "");
        assert_eq!(
            ServeConfig::load(&empty).expect("空配置应合法"),
            ServeConfig::default()
        );

        let abs_out = std::env::temp_dir().join("shoals-abs-out");
        let path = write_config(
            &dir,
            &format!(
                "out = {:?}\nstate_dir = {:?}\n",
                abs_out.display().to_string(),
                abs_out.display().to_string()
            ),
        );
        let config = ServeConfig::load(&path).expect("绝对路径应合法");
        assert_eq!(config.out, Some(abs_out.clone()));
        assert_eq!(config.state_dir, Some(abs_out));
    }

    #[test]
    fn load_rejects_unknown_field_and_bad_values() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let path = write_config(&dir, "port = 4000\nunknown_key = 1\n");
        let err = ServeConfig::load(&path).expect_err("未知键应报错");
        let text = format!("{err:#}");
        assert!(
            text.contains("配置文件") && text.contains("unknown_key"),
            "错误应含文件名与未知键：{text}"
        );

        let path = write_config(&dir, "encrypt = \"aes\"\n");
        let err = ServeConfig::load(&path).expect_err("非法加密策略应报错");
        let text = format!("{err:#}");
        assert!(text.contains("encrypt"), "错误应指出字段名：{text}");

        let path = write_config(&dir, "port = \"abc\"\n");
        let err = ServeConfig::load(&path).expect_err("类型错误应报错");
        let text = format!("{err:#}");
        assert!(text.contains("port"), "错误应指出字段名：{text}");

        let path = write_config(&dir, "port = 70000\n");
        assert!(ServeConfig::load(&path).is_err(), "端口越界应报错");
    }

    #[test]
    fn load_missing_file_reports_clear_error() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let path = dir.path().join("missing.toml");
        let err = ServeConfig::load(&path).expect_err("缺失文件应报错");
        let text = format!("{err:#}");
        assert!(
            text.contains("读取配置文件") && text.contains("missing.toml"),
            "错误应清晰：{text}"
        );
    }
}
