//! `btd`：BitTorrent 下载器的命令行入口。
//!
//! 子命令：`info`（M1，解析 `.torrent` 并展示元数据）、`peers`（M2，通过 HTTP(S) tracker 查询 peer）、
//! `probe`（M3，对单个 peer 做握手 + 消息探测）、`download`（M4/M5，多 peer 下载与续传；M31 新增
//! `--skip`/`--high` 文件选择与 `--json`）、`doctor`（M31，环境/端口/网络诊断）、
//! `serve`（M6，本地守护进程 + HTTP API + 静态资源，见 [`serve`]；M27 支持可选状态目录与
//! TOML 配置文件，见 [`state`] 与 [`config`]）。

#![forbid(unsafe_code)]

mod config;
mod serve;
mod state;

use std::collections::{BTreeSet, HashSet};
use std::fmt::Write as _;
use std::fs;
use std::io::IsTerminal;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use btd_core::engine::{DownloadStats, EngineConfig, TorrentEngine};
use btd_core::magnet::{self, MagnetOptions};
use btd_core::metainfo::{self, FilePriority, Metainfo};
use btd_core::peer::bitfield::format_ranges;
use btd_core::peer::conn::{self, ProbeOptions, ProbeResult};
use btd_core::rate::{RateLimitHandles, RateLimiter};
use btd_core::tracker::{self, AnnounceParams, AnnounceResponse};
use clap::{ArgAction, Args, CommandFactory, FromArgMatches, Parser, Subcommand};
use serde::Serialize;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

/// MSE/PE 出站加密策略 CLI 值（M24）；同样用于 TOML 配置文件的 `encrypt` 键（M27，小写）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum EncryptArg {
    /// 禁用（默认）：出站只用明文握手
    Disabled,
    /// 尽力：先尝试 MSE，失败回退明文
    Enabled,
    /// 强制：只用 MSE/RC4，失败即断开
    Forced,
}

/// 用法错误（退出码 2，与 clap 的解析错误一致）：用于合并 CLI 与配置文件后才能发现的
/// 用法问题（例如缺少 `--out` 且配置文件也未提供）。
#[derive(Debug)]
pub(crate) struct UsageError(pub(crate) String);

impl std::fmt::Display for UsageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for UsageError {}

impl From<EncryptArg> for btd_core::mse::EncryptionPolicy {
    fn from(value: EncryptArg) -> Self {
        match value {
            EncryptArg::Disabled => Self::Disabled,
            EncryptArg::Enabled => Self::Enabled,
            EncryptArg::Forced => Self::Forced,
        }
    }
}

/// BitTorrent 下载器（CLI + 本地守护进程）。
#[derive(Debug, Parser)]
#[command(name = "btd", version, about)]
struct Cli {
    /// 提高日志详细程度（可重复：-v 为 debug，-vv 为 trace）
    #[arg(short, long, action = ArgAction::Count)]
    verbose: u8,

    #[command(subcommand)]
    command: Command,
}

/// 顶层子命令；括号内为计划实现该子命令的里程碑。
#[derive(Debug, Subcommand)]
enum Command {
    /// 解析 .torrent 文件并展示元数据（M1 已实现）
    Info {
        /// .torrent 文件路径
        path: PathBuf,
        /// 以 JSON 输出（此时 stdout 只输出 JSON）
        #[arg(long)]
        json: bool,
    },
    /// 通过 tracker 查询 peer 列表（M2 已实现）
    Peers(PeersArgs),
    /// 探测单个 peer 连接（M3 已实现）
    Probe(ProbeArgs),
    /// 下载 .torrent（M4 已实现：单 peer）
    Download(DownloadArgs),
    /// 环境 / 端口 / 网络诊断（M31）
    Doctor(DoctorArgs),
    /// 启动本地守护进程与 HTTP API（M6 已实现）
    Serve(serve::ServeArgs),
}

/// `btd peers` 的参数。
#[derive(Debug, Args)]
struct PeersArgs {
    /// .torrent 文件路径
    path: PathBuf,
    /// 以 JSON 输出（此时 stdout 只输出 JSON）
    #[arg(long)]
    json: bool,
    /// 向 tracker 声称的监听端口
    #[arg(long, default_value_t = tracker::DEFAULT_PORT)]
    port: u16,
    /// 向 tracker 请求的 peer 数量
    #[arg(long, default_value_t = tracker::DEFAULT_NUMWANT)]
    numwant: u32,
    /// 单次 announce 的总超时（秒，默认 20）
    #[arg(long, default_value_t = 20)]
    timeout: u64,
}

/// `btd probe` 的参数。
#[derive(Debug, Args)]
struct ProbeArgs {
    /// 对端地址（如 `127.0.0.1:6881` 或 `[::1]:6881`）
    addr: SocketAddr,
    /// .torrent 文件路径（必需）
    #[arg(long)]
    torrent: PathBuf,
    /// 连接、握手与等待单条消息的空闲超时（秒，默认 10）
    #[arg(long, default_value_t = 10)]
    timeout: u64,
    /// 握手成功后收集消息的总时长（秒，默认 3）
    #[arg(long, default_value_t = 3)]
    wait: u64,
    /// 以 JSON 输出（M31：stdout 只输出 JSON）
    #[arg(long)]
    json: bool,
}

/// `btd download` 的参数。
#[derive(Debug, Args)]
struct DownloadArgs {
    /// .torrent 文件路径
    path: PathBuf,
    /// 输出目录（不存在时自动创建）
    #[arg(long, help_heading = "输出")]
    out: PathBuf,
    /// 对端地址（可重复指定；与 tracker 返回的候选合并使用）
    #[arg(long = "peer", value_name = "ADDR", help_heading = "网络")]
    peers: Vec<SocketAddr>,
    /// 入站监听端口（绑定 0.0.0.0；默认 6881；0 表示由系统分配随机端口）
    #[arg(long, default_value_t = 6881, help_heading = "网络")]
    port: u16,
    /// 下载完成后继续做种（端口保持监听，Ctrl-C 退出）
    #[arg(long, help_heading = "输出")]
    seed: bool,
    /// 顺序下载：按 piece index 从小到大请求（忽略优先级与 rarest-first）
    #[arg(long, help_heading = "文件与顺序")]
    sequential: bool,
    /// 每 torrent 下载限速（字节/秒；0 = 不限）
    #[arg(long, default_value_t = 0, help_heading = "限速")]
    max_down: u64,
    /// 每 torrent 上传限速（字节/秒；0 = 不限）
    #[arg(long, default_value_t = 0, help_heading = "限速")]
    max_up: u64,
    /// 追加 tracker URL（可重复；重复 URL 忽略；每项作为新的一层追加在 torrent 自带 tracker 之后）
    #[arg(long = "tracker", value_name = "URL", help_heading = "网络")]
    trackers: Vec<String>,
    /// 仅使用 IPv4（M18）：监听只绑 0.0.0.0，不拨号 IPv6 候选
    #[arg(long, help_heading = "网络")]
    ipv4_only: bool,
    /// 向 tracker/DHT 通告的本端 IP（M18）
    #[arg(long, value_name = "IP", help_heading = "网络")]
    announce_ip: Option<IpAddr>,
    /// 向 tracker/DHT 通告的本端端口（M18；默认使用实际监听端口）
    #[arg(long, value_name = "PORT", help_heading = "网络")]
    announce_port: Option<u16>,
    /// 启用本地服务发现 LSD（M20，BEP 14）
    #[arg(long, help_heading = "网络")]
    lsd: bool,
    /// 启用 NAT-PMP/UPnP 端口映射（M20）
    #[arg(long, help_heading = "网络")]
    portmap: bool,
    /// NAT-PMP 网关地址（默认 192.168.1.1:5351）
    #[arg(long, value_name = "ADDR", help_heading = "网络")]
    portmap_gateway: Option<SocketAddr>,
    /// 出站 SOCKS5 代理地址（peer 连接与 HTTP(S) tracker/web seed 经代理；UDP tracker 跳过）
    #[arg(long, value_name = "ADDR", help_heading = "网络")]
    socks5: Option<SocketAddr>,
    /// SOCKS5 用户名（需与 --socks5-password 同时给出）
    #[arg(long, requires_all = ["socks5", "socks5_password"], help_heading = "网络")]
    socks5_user: Option<String>,
    /// SOCKS5 密码（需与 --socks5-user 同时给出）
    #[arg(long, requires_all = ["socks5", "socks5_user"], help_heading = "网络")]
    socks5_password: Option<String>,
    /// 出站 MSE/PE 加密策略（M24）：disabled（默认）/enabled（尽力，失败回退明文）/forced（强制）
    #[arg(
        long,
        value_name = "POLICY",
        value_enum,
        default_value = "disabled",
        help_heading = "网络"
    )]
    encrypt: EncryptArg,
    /// 启用 uTP（M25，BEP 29）：出站优先 uTP（失败回退 TCP），监听时同时绑定 UDP uTP 端口
    #[arg(long, help_heading = "网络")]
    utp: bool,
    /// uTP UDP 监听端口（默认与 --port 同号；0 由系统分配随机端口；需与 --utp 同时使用）
    #[arg(long, value_name = "PORT", requires = "utp", help_heading = "网络")]
    utp_port: Option<u16>,
    /// 启用 DHT（BEP 5）的 UDP 监听端口（0 表示由系统分配随机端口）
    #[arg(long, help_heading = "网络")]
    dht_port: Option<u16>,
    /// DHT bootstrap 节点地址（可重复指定；给出即启用 DHT，未给 --dht-port 时用随机端口）
    #[arg(long = "dht-bootstrap", value_name = "ADDR", help_heading = "网络")]
    dht_bootstrap: Vec<SocketAddr>,
    /// 跳过指定文件（M31；可重复；路径为 torrent 内相对路径：多文件用 `/` 连接、单文件为文件名）：
    /// 不创建、不下载、不写盘
    #[arg(long = "skip", value_name = "PATH", help_heading = "文件与顺序")]
    skip: Vec<String>,
    /// 优先下载指定文件（M31；可重复；路径规则同 --skip；不能与 --skip 指向同一文件）
    #[arg(long = "high", value_name = "PATH", help_heading = "文件与顺序")]
    high: Vec<String>,
    /// 以 JSON 输出最终结果（M31：stdout 只输出一行 JSON；进度与日志仍写 stderr）
    #[arg(long, help_heading = "输出")]
    json: bool,
}

fn main() -> ExitCode {
    // 先取得原始 matches：`btd serve` 需要按 `ValueSource::CommandLine` 判断哪些参数由命令行
    // 显式给出，以便与配置文件合并（M27：CLI 显式 > 配置文件 > 默认）。
    let matches = Cli::command().get_matches();
    let cli = match Cli::from_arg_matches(&matches) {
        Ok(cli) => cli,
        Err(err) => err.exit(),
    };
    init_logging(cli.verbose);

    match run(cli, &matches) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            // 可处理的失败：stderr 以 `error: ` 开头，退出码 1（docs/plan.md §4 第 9 条）。
            // 用法错误（UsageError）与 clap 解析错误一致退出 2。
            // `{err:#}` 输出 anyhow 的完整错误链（外层上下文 + 根因）。
            eprintln!("error: {err:#}");
            if err.downcast_ref::<UsageError>().is_some() {
                ExitCode::from(2)
            } else {
                ExitCode::FAILURE
            }
        }
    }
}

/// 分发子命令。
fn run(cli: Cli, matches: &clap::ArgMatches) -> Result<()> {
    match cli.command {
        Command::Info { path, json } => cmd_info(&path, json),
        Command::Peers(args) => cmd_peers(&args),
        Command::Probe(args) => cmd_probe(&args),
        Command::Download(args) => cmd_download(&args),
        Command::Doctor(args) => cmd_doctor(&args),
        Command::Serve(args) => {
            let serve_matches = matches
                .subcommand_matches("serve")
                .context("缺少 serve 子命令的解析结果")?;
            serve::cmd_serve(&args, serve_matches)
        }
    }
}

/// `btd doctor` 的参数（M31）。
#[derive(Debug, Args)]
struct DoctorArgs {
    /// 以 JSON 输出（stdout 只输出 JSON）
    #[arg(long)]
    json: bool,
    /// 检查的 HTTP 端口（默认 3030，与 btd serve 默认一致）
    #[arg(long, default_value_t = 3030)]
    port: u16,
    /// 检查的 BT 入站端口（默认 6881）
    #[arg(long, default_value_t = 6881)]
    listen_port: u16,
    /// DHT bootstrap 节点（可重复；HOST:PORT 或 IP:PORT；默认与 btd serve 相同的公网路由器）
    #[arg(long = "dht-bootstrap", value_name = "HOST:PORT")]
    dht_bootstrap: Vec<String>,
    /// 额外检查输出目录可写性（不存在时检查最近已存在祖先目录）
    #[arg(long, value_name = "DIR")]
    out: Option<PathBuf>,
}

/// doctor 的单项检查结果（M31）。
#[derive(Debug, Serialize)]
struct DoctorCheck {
    /// 检查项名称（稳定标识）。
    name: &'static str,
    /// 状态：`ok` / `warn` / `fail`。
    status: &'static str,
    /// 人类可读说明。
    detail: String,
}

/// doctor 的完整诊断报告（M31；`--json` 输出）。
#[derive(Debug, Serialize)]
struct DoctorReport {
    /// 是否没有任何 `fail` 项。
    ok: bool,
    /// 诊断版本（`shoals <version>`）。
    version: &'static str,
    /// 各项检查结果（固定顺序）。
    checks: Vec<DoctorCheck>,
}

/// `btd doctor`：环境 / 端口 / 网络诊断（M31）。
///
/// 检查项按固定顺序：`env`、`web_dist`、`cwd_writable`、`out_dir`（仅 `--out` 给出时）、
/// `http_port`、`bt_port`、`dht_udp`、`dht_bootstrap`（向解析出的 IPv4 bootstrap 发 DHT `ping`，
/// 最多等 1.5 s）。报告写 stdout（人类可读每行 `[ok|warn|fail] name: detail`，或 `--json`）；
/// 存在 `fail` 项时仍输出报告，然后返回错误（stderr `error:`，退出 1）；warn 不影响退出码。
fn cmd_doctor(args: &DoctorArgs) -> Result<()> {
    let version = concat!("shoals ", env!("CARGO_PKG_VERSION"));
    let make = |name: &'static str, status: &'static str, detail: String| DoctorCheck {
        name,
        status,
        detail,
    };
    let mut checks: Vec<DoctorCheck> = Vec::new();
    checks.push(make(
        "env",
        "ok",
        format!(
            "{version} ({} {})",
            std::env::consts::OS,
            std::env::consts::ARCH
        ),
    ));
    if Path::new("web/dist/index.html").is_file() {
        checks.push(make(
            "web_dist",
            "ok",
            "web/dist/index.html 存在（btd serve 可托管 Web UI）".to_string(),
        ));
    } else {
        checks.push(make(
            "web_dist",
            "warn",
            "未找到 web/dist/index.html（仅影响 btd serve 的 Web UI；在 web/ 运行 npm run build）"
                .to_string(),
        ));
    }
    match std::env::current_dir() {
        Ok(cwd) => match probe_writable(&cwd) {
            Ok(()) => checks.push(make(
                "cwd_writable",
                "ok",
                format!("当前目录 {} 可写", cwd.display()),
            )),
            Err(err) => checks.push(make(
                "cwd_writable",
                "fail",
                format!("当前目录 {} 不可写：{err}", cwd.display()),
            )),
        },
        Err(err) => checks.push(make(
            "cwd_writable",
            "fail",
            format!("无法获取当前目录：{err}"),
        )),
    }
    if let Some(out) = &args.out {
        checks.push(check_out_dir(out));
    }
    match std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, args.port)) {
        Ok(listener) => {
            drop(listener);
            checks.push(make(
                "http_port",
                "ok",
                format!("127.0.0.1:{} 可绑定", args.port),
            ));
        }
        Err(err) => checks.push(make(
            "http_port",
            "fail",
            format!("无法绑定 127.0.0.1:{}：{err}", args.port),
        )),
    }
    match std::net::TcpListener::bind((Ipv4Addr::UNSPECIFIED, args.listen_port)) {
        Ok(listener) => {
            drop(listener);
            checks.push(make(
                "bt_port",
                "ok",
                format!("0.0.0.0:{} 可绑定", args.listen_port),
            ));
        }
        Err(err) => checks.push(make(
            "bt_port",
            "fail",
            format!("无法绑定 0.0.0.0:{}：{err}", args.listen_port),
        )),
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("创建异步运行时失败")?;
    let (udp_check, bootstrap_check) = runtime.block_on(async {
        let udp = match tokio::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).await {
            Ok(socket) => {
                let port = socket.local_addr().map(|addr| addr.port()).unwrap_or(0);
                make(
                    "dht_udp",
                    "ok",
                    format!("UDP 套接字可绑定（随机端口 {port}）"),
                )
            }
            Err(err) => make("dht_udp", "fail", format!("无法绑定 UDP 端口：{err}")),
        };
        let entries: Vec<String> = if args.dht_bootstrap.is_empty() {
            serve::DEFAULT_DHT_BOOTSTRAP
                .iter()
                .map(|item| (*item).to_string())
                .collect()
        } else {
            args.dht_bootstrap.clone()
        };
        let (resolved, responded) = probe_dht_bootstrap(&entries).await;
        let bootstrap = if resolved == 0 {
            make(
                "dht_bootstrap",
                "warn",
                "无法解析任何 IPv4 bootstrap 地址（离线环境可忽略）".to_string(),
            )
        } else if responded > 0 {
            make(
                "dht_bootstrap",
                "ok",
                format!("{responded}/{resolved} 个 DHT bootstrap 节点响应（IPv4）"),
            )
        } else {
            make(
                "dht_bootstrap",
                "warn",
                format!("0/{resolved} 个 DHT bootstrap 节点响应（离线或 UDP 被阻断）"),
            )
        };
        (udp, bootstrap)
    });
    checks.push(udp_check);
    checks.push(bootstrap_check);

    let fail_count = checks.iter().filter(|check| check.status == "fail").count();
    let report = DoctorReport {
        ok: fail_count == 0,
        version,
        checks,
    };
    if args.json {
        let json = serde_json::to_string_pretty(&report)?;
        println!("{json}");
    } else {
        for check in &report.checks {
            println!("[{}] {}: {}", check.status, check.name, check.detail);
        }
    }
    if fail_count > 0 {
        bail!("诊断发现 {fail_count} 项失败");
    }
    Ok(())
}

/// 写探测：在 `dir` 创建并删除一个唯一命名的临时文件（M31 doctor）。
fn probe_writable(dir: &Path) -> std::result::Result<(), String> {
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let probe = dir.join(format!(
        ".shoals-doctor-probe-{}-{stamp}",
        std::process::id()
    ));
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&probe)
        .map_err(|err| err.to_string())?;
    let _ = fs::remove_file(&probe);
    Ok(())
}

/// `--out` 目录的可写性检查（M31 doctor）：目录存在则写探测；不存在则检查最近已存在祖先目录。
fn check_out_dir(out: &Path) -> DoctorCheck {
    let make = |status: &'static str, detail: String| DoctorCheck {
        name: "out_dir",
        status,
        detail,
    };
    let absolute = if out.is_absolute() {
        out.to_path_buf()
    } else {
        match std::env::current_dir() {
            Ok(cwd) => cwd.join(out),
            Err(err) => {
                return make("fail", format!("无法解析输出目录 {}：{err}", out.display()));
            }
        }
    };
    if absolute.exists() {
        if !absolute.is_dir() {
            return make("fail", format!("{} 已存在但不是目录", absolute.display()));
        }
        return match probe_writable(&absolute) {
            Ok(()) => make("ok", format!("{} 可写", absolute.display())),
            Err(err) => make("fail", format!("{} 不可写：{err}", absolute.display())),
        };
    }
    let mut ancestor = absolute.parent();
    while let Some(candidate) = ancestor {
        if candidate.exists() {
            if !candidate.is_dir() {
                return make(
                    "fail",
                    format!(
                        "{} 的祖先 {} 不是目录",
                        absolute.display(),
                        candidate.display()
                    ),
                );
            }
            return match probe_writable(candidate) {
                Ok(()) => make(
                    "ok",
                    format!(
                        "{} 尚未存在（将自动创建）；最近的已存在目录 {} 可写",
                        absolute.display(),
                        candidate.display()
                    ),
                ),
                Err(err) => make(
                    "fail",
                    format!(
                        "{} 尚未存在，且祖先目录 {} 不可写：{err}",
                        absolute.display(),
                        candidate.display()
                    ),
                ),
            };
        }
        ancestor = candidate.parent();
    }
    make(
        "fail",
        format!("{} 没有可用的已存在祖先目录", absolute.display()),
    )
}

/// 解析 bootstrap 并发送 DHT `ping` 探测可达性（M31 doctor）：返回（解析到的 IPv4 地址数，响应节点数）。
///
/// 只保留 IPv4（DHT 简化实现仅 IPv4）；向全部地址并发发送 `ping`，最多等 1.5 秒收集合法 KRPC 响应。
async fn probe_dht_bootstrap(entries: &[String]) -> (usize, usize) {
    let mut addrs: Vec<SocketAddr> = Vec::new();
    for entry in entries {
        if let Ok(found) = tokio::net::lookup_host(entry).await {
            for addr in found {
                if addr.is_ipv4() && !addrs.contains(&addr) {
                    addrs.push(addr);
                }
            }
        }
    }
    let total = addrs.len();
    if total == 0 {
        return (0, 0);
    }
    let Ok(socket) = tokio::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).await else {
        return (total, 0);
    };
    let packet = btd_core::dht::build_query(
        b"dc",
        "ping",
        vec![("id", btd_core::bencode::Node::bytes(vec![0x42u8; 20]))],
    );
    for addr in &addrs {
        let _ = socket.send_to(&packet, addr).await;
    }
    let mut responded: HashSet<SocketAddr> = HashSet::new();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(1500);
    let mut buf = [0u8; 2048];
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        match tokio::time::timeout(remaining, socket.recv_from(&mut buf)).await {
            Ok(Ok((n, src))) => {
                if matches!(
                    btd_core::dht::parse_message(&buf[..n]),
                    Ok(btd_core::dht::KrpcMessage::Response { .. })
                ) {
                    responded.insert(src);
                    if responded.len() >= total {
                        break;
                    }
                }
            }
            _ => break,
        }
    }
    (total, responded.len())
}

/// `btd info`：读取 `.torrent`，输出人类可读格式或 JSON。
///
/// 成功退出 0；IO、解析或校验失败返回错误（由 `main` 以 `error: ...` 输出并退出 1）。
fn cmd_info(path: &Path, as_json: bool) -> Result<()> {
    let bytes = read_torrent_file(path)?;
    let metainfo = metainfo::from_bytes(&bytes)?;
    if as_json {
        // stdout 只输出 JSON（日志走 stderr）。
        let json = serde_json::to_string_pretty(&InfoJson::new(&metainfo))?;
        println!("{json}");
    } else {
        print!("{}", render_human(&metainfo));
    }
    Ok(())
}

/// 读取 `.torrent` 文件；读取前先检查文件大小不超过 [`btd_core::MAX_TORRENT_SIZE`]，
/// 避免把过大的文件整个读入内存（`metainfo::from_bytes` 内部还会再检查一次）。
fn read_torrent_file(path: &Path) -> Result<Vec<u8>> {
    let metadata = fs::metadata(path).with_context(|| format!("无法读取 {}", path.display()))?;
    let size = metadata.len();
    let max = btd_core::MAX_TORRENT_SIZE as u64;
    if size > max {
        bail!("{} 过大：{size} 字节（上限 {max} 字节）", path.display());
    }
    fs::read(path).with_context(|| format!("无法读取 {}", path.display()))
}

/// 人类可读输出（稳定格式，见 `docs/plan.md` §6 M1）。
///
/// 没有 tracker 时 `Trackers:` 下一行输出 `  <none>`；多文件路径用 `/` 连接各组件。
fn render_human(m: &Metainfo) -> String {
    let mut out = String::new();
    let name = &m.name;
    let info_hash = hex_lower(&m.info_hash);
    let kind = if m.is_single_file {
        "single-file"
    } else {
        "multi-file"
    };
    let total_length = m.total_length;
    let piece_length = m.piece_length;
    let piece_count = m.piece_count;
    let private = if m.private { "yes" } else { "no" };

    let _ = writeln!(out, "Name: {name}");
    let _ = writeln!(out, "Info hash: {info_hash}");
    let _ = writeln!(out, "Type: {kind}");
    let _ = writeln!(out, "Total size: {total_length}");
    let _ = writeln!(out, "Piece length: {piece_length}");
    let _ = writeln!(out, "Piece count: {piece_count}");
    let _ = writeln!(out, "Private: {private}");
    let _ = writeln!(out, "Trackers:");
    if m.trackers.is_empty() {
        let _ = writeln!(out, "  <none>");
    } else {
        for tracker in &m.trackers {
            let _ = writeln!(out, "  - {tracker}");
        }
    }
    let _ = writeln!(out, "Files:");
    for file in &m.files {
        let display_path = file.path.join("/");
        let length = file.length;
        let _ = writeln!(out, "  - {display_path} ({length})");
    }
    out
}

/// `btd probe`：读取 `.torrent`，对单个 peer 做连接探测并输出结果。
///
/// 退出码：只要握手成功且之后没有协议错误即为 0（即使未收到 bitfield）；
/// 连接、握手或协议错误返回错误（stderr `error: ...`，退出 1）。
fn cmd_probe(args: &ProbeArgs) -> Result<()> {
    let bytes = read_torrent_file(&args.torrent)?;
    let metainfo = metainfo::from_bytes(&bytes)?;
    let options = ProbeOptions {
        addr: args.addr,
        info_hash: metainfo.info_hash,
        // probe 每次使用一次性随机 peer_id，不持久化。
        peer_id: tracker::generate_peer_id(),
        piece_count: metainfo.piece_count,
        timeout: Duration::from_secs(args.timeout),
        wait: Duration::from_secs(args.wait),
    };
    // core 的 probe 是异步的；CLI 用单线程 runtime 驱动。
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("创建异步运行时失败")?;
    let result = runtime.block_on(conn::probe(&options))?;
    if args.json {
        // M31：--json 时 stdout 只输出 JSON（去掉人类可读文本）。
        let json = serde_json::to_string(&ProbeJson::new(&result))?;
        println!("{json}");
    } else {
        print!("{}", render_probe_human(&result));
    }
    Ok(())
}

/// `btd probe --json` 的输出（M31；单行 JSON，字段与人类可读输出同口径）。
#[derive(Debug, Serialize)]
struct ProbeJson {
    /// 连接的对端地址字符串。
    addr: String,
    /// 对端 peer_id（40 位小写 hex）。
    peer_id: String,
    /// 对端握手 reserved 字节（16 位小写 hex）。
    reserved: String,
    /// 扩展支持位（BEP 10 / DHT / Fast）。
    extensions: ProbeExtensionsJson,
    /// 对端位图摘要；未收到 bitfield 时为 `null`。
    pieces: Option<ProbePiecesJson>,
    /// 收集到的 have 索引（升序去重）。
    have: Vec<u32>,
}

/// probe JSON 的扩展支持位。
#[derive(Debug, Serialize)]
struct ProbeExtensionsJson {
    /// 是否支持 BEP 10 扩展协议。
    extended: bool,
    /// 是否支持 DHT。
    dht: bool,
    /// 是否支持 Fast 扩展（BEP 6）。
    fast: bool,
}

/// probe JSON 的位图摘要。
#[derive(Debug, Serialize)]
struct ProbePiecesJson {
    /// 对端拥有的 piece 数。
    have: u32,
    /// piece 总数。
    total: u32,
}

impl ProbeJson {
    /// 由探测结果构造 JSON DTO。
    fn new(result: &ProbeResult) -> Self {
        Self {
            addr: result.addr.to_string(),
            peer_id: hex_lower(&result.handshake.peer_id),
            reserved: hex_lower(&result.handshake.reserved),
            extensions: ProbeExtensionsJson {
                extended: result.handshake.supports_extended(),
                dht: result.handshake.supports_dht(),
                fast: result.handshake.supports_fast(),
            },
            pieces: result.bitfield.as_ref().map(|bitfield| ProbePiecesJson {
                have: bitfield.count(),
                total: bitfield.piece_count(),
            }),
            have: result.have.clone(),
        }
    }
}

/// 把 `bool` 渲染为 `yes` / `no`。
fn yes_no(value: bool) -> &'static str {
    if value { "yes" } else { "no" }
}

/// 把升序去重的索引列表合并为闭区间（如 `[0, 1, 3, 4, 5]` → `[(0, 1), (3, 5)]`）。
fn indices_to_ranges(indices: &[u32]) -> Vec<(u32, u32)> {
    let mut ranges: Vec<(u32, u32)> = Vec::new();
    for &index in indices {
        match ranges.last_mut() {
            Some((_, end)) if end.checked_add(1) == Some(index) => *end = index,
            _ => ranges.push((index, index)),
        }
    }
    ranges
}

/// `btd probe` 的人类可读输出（稳定格式，见 `docs/plan.md` §6 M3）。
///
/// 未收到 bitfield 时输出 `Pieces: unknown (no bitfield received)`；
/// 没有 have 时输出 `Have: <none>`；have 以闭区间文本显示（如 `0-1`）。
fn render_probe_human(result: &ProbeResult) -> String {
    let mut out = String::new();
    let connected = result.addr;
    let peer_id = hex_lower(&result.handshake.peer_id);
    let reserved = hex_lower(&result.handshake.reserved);
    let ext = yes_no(result.handshake.supports_extended());
    let dht = yes_no(result.handshake.supports_dht());
    let fast = yes_no(result.handshake.supports_fast());

    let _ = writeln!(out, "Connected: {connected}");
    let _ = writeln!(out, "Peer ID: {peer_id}");
    let _ = writeln!(out, "Reserved: {reserved}");
    let _ = writeln!(out, "Extensions: ext={ext} dht={dht} fast={fast}");
    match &result.bitfield {
        Some(bitfield) => {
            let have_count = bitfield.count();
            let total = bitfield.piece_count();
            let _ = writeln!(out, "Pieces: {have_count}/{total}");
        }
        None => {
            let _ = writeln!(out, "Pieces: unknown (no bitfield received)");
        }
    }
    let have_text = if result.have.is_empty() {
        "<none>".to_string()
    } else {
        format_ranges(&indices_to_ranges(&result.have))
    };
    let _ = writeln!(out, "Have: {have_text}");
    out
}

/// `btd download`：下载 `.torrent` 或 `magnet:` 链接到输出目录（M5：多 peer/多文件/续传；M8：入站+做种；M9：magnet；M10：DHT/UDP tracker/PEX）。
///
/// `<torrent>` 位置参数既可以是 `.torrent` 文件路径，也可以是以 `magnet:` 开头的磁力链接：
/// 磁力链接先用 BEP 9/10（ut_metadata）从 `--peer` / tracker 的 peer 拉取并校验 info 字节，
/// 重建的 `.torrent` 保存到 `<out>/<name>.torrent`，随后走相同的下载流程。
/// 候选 peer 来自 `--peer`、tracker announce（HTTP(S) 与 UDP）以及启用时的 DHT
/// （启用 DHT 时 magnet 元数据获取阶段也会经 DHT 找候选）；
/// 由 [`TorrentEngine`] 完成下载，出站连接默认启用 PEX（BEP 11）收发。
/// `--dht-port` 或 `--dht-bootstrap` 任一给出即启用 DHT（未给端口时随机端口，监听端口记录在
/// 日志字段 `dht_port` 中）；tracker 支持 `udp://` 地址（BEP 15）。
/// 始终在 `--port`（默认 6881，0 为随机）监听入站连接；`--seed` 时下载完成后保持做种直到
/// Ctrl-C（Ctrl-C 退出时 announce stopped，退出码 0）。
/// 已有输出文件时先重校验（续传）；非做种模式下 Ctrl-C 取消下载（已落盘的 piece 保留）。
/// 进度行与日志写 stderr，成功时在 stdout 输出一行结果并以退出码 0 结束。
fn cmd_download(args: &DownloadArgs) -> Result<()> {
    // core 的引擎是异步的；CLI 用单线程 runtime 驱动（magnet 元数据获取与下载共用）。
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("创建异步运行时失败")?;
    let input = args.path.to_string_lossy();
    let input = input.trim();
    let mut metainfo: Metainfo = if input.to_ascii_lowercase().starts_with("magnet:") {
        // M9：magnet 链接 —— 先获取并校验 metadata，再重建 .torrent 并保存。
        let link = magnet::parse_magnet(input)?;
        let mut options = MagnetOptions::new(tracker::generate_peer_id());
        options.port = args.port;
        options.extra_peers = args.peers.clone();
        options.encryption = args.encrypt.into();
        // M28 适配：显式启用 DHT（--dht-port/--dht-bootstrap）时，magnet 元数据获取在
        // 额外 peer 与 tracker 都不可用时也经 DHT 找候选 peer。
        if args.dht_port.is_some() || !args.dht_bootstrap.is_empty() {
            let mut dht = btd_core::dht::DhtConfig::new(args.dht_port.unwrap_or(0));
            dht.bootstrap = args.dht_bootstrap.clone();
            options.dht = Some(dht);
        }
        let resolved = runtime
            .block_on(magnet::resolve_metadata(&link, &options))
            .context("从 magnet 链接获取 metadata 失败")?;
        fs::create_dir_all(&args.out)
            .with_context(|| format!("创建输出目录 {} 失败", args.out.display()))?;
        let torrent_path = args.out.join(format!("{}.torrent", resolved.metainfo.name));
        fs::write(&torrent_path, &resolved.torrent_bytes)
            .with_context(|| format!("写入 {} 失败", torrent_path.display()))?;
        tracing::info!(
            path = %torrent_path.display(),
            name = %resolved.metainfo.name,
            "已从 magnet 解析元数据并保存 .torrent"
        );
        resolved.metainfo
    } else {
        let bytes = read_torrent_file(&args.path)?;
        metainfo::from_bytes(&bytes)?
    };
    // M16：`--tracker` 追加的 tracker 各自作为新层追加在末尾（重复 URL 忽略）。
    for url in &args.trackers {
        if !metainfo.trackers.iter().any(|existing| existing == url) {
            metainfo.trackers.push(url.clone());
            metainfo.tracker_tiers.push(vec![url.clone()]);
        }
    }
    let seeding = args.seed;
    // 给出 --dht-port 或 --dht-bootstrap 任一即启用 DHT（BEP 5，M10）。
    let dht = if args.dht_port.is_some() || !args.dht_bootstrap.is_empty() {
        let mut dht = btd_core::dht::DhtConfig::new(args.dht_port.unwrap_or(0));
        dht.bootstrap = args.dht_bootstrap.clone();
        Some(dht)
    } else {
        None
    };
    // M31：--skip / --high 文件选择（在 metainfo 上按相对路径匹配；未知路径或冲突报错）。
    let file_priorities = resolve_download_priorities(&metainfo, &args.skip, &args.high)?;
    let config = EngineConfig {
        peer_id: tracker::generate_peer_id(),
        extra_peers: args.peers.clone(),
        listen_port: Some(args.port),
        file_priorities,
        seed_after_complete: args.seed,
        sequential: args.sequential,
        ipv4_only: args.ipv4_only,
        announce_ip: args.announce_ip,
        announce_port: args.announce_port,
        lsd: args.lsd.then(btd_core::lsd::LsdConfig::default),
        port_mapping: args.portmap.then(|| {
            let gateway = args.portmap_gateway.unwrap_or_else(|| {
                SocketAddr::from(([192, 168, 1, 1], btd_core::portmap::NATPMP_PORT))
            });
            btd_core::portmap::PortMapConfig::new(0, gateway)
        }),
        socks5: args.socks5.map(|addr| {
            let mut proxy = btd_core::socks5::Socks5Proxy::new(addr);
            if let (Some(user), Some(pass)) = (&args.socks5_user, &args.socks5_password) {
                proxy = proxy.with_credentials(user.clone(), pass.clone());
            }
            proxy
        }),
        encryption: args.encrypt.into(),
        utp_enabled: args.utp,
        utp_port: args.utp_port,
        rate_limits: RateLimitHandles {
            download: (args.max_down > 0).then(|| Arc::new(RateLimiter::new(args.max_down))),
            upload: (args.max_up > 0).then(|| Arc::new(RateLimiter::new(args.max_up))),
            ..RateLimitHandles::default()
        },
        dht,
        ..EngineConfig::default()
    };
    // M31：完成结果文本（人类可读一行或 --json 单行 JSON）；做种模式在完成时由打印机输出。
    let completion_stats = DownloadStats {
        total_bytes: metainfo.total_length,
        pieces: metainfo.piece_count,
        resumed_pieces: 0,
        downloaded_pieces: metainfo.piece_count,
        peers_used: 0,
    };
    let completion_line =
        format_download_result(&metainfo, &args.out, &completion_stats, seeding, args.json)?;
    let stats: DownloadStats = runtime.block_on(async {
        let engine = TorrentEngine::new(metainfo.clone(), &args.out, config).await?;
        let progress = engine.progress();
        let total_bytes = metainfo.total_length;
        // 每秒向 stderr 打印一行进度（短下载可能一次都不打印）。
        let progress_task = if seeding {
            None
        } else {
            Some(tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(1));
                ticker.tick().await; // 第一次立即触发，跳过
                loop {
                    ticker.tick().await;
                    eprintln!(
                        "progress: {}/{} pieces, {}/{} bytes, peers={}",
                        progress.pieces_done(),
                        progress.pieces_total(),
                        progress.downloaded_bytes(),
                        total_bytes,
                        progress.peers_connected()
                    );
                }
            }))
        };
        // 做种模式：下载完成（进度达到总数）时打印结果行（completion_line），然后继续做种直到 Ctrl-C。
        let mut printer: Option<tokio::task::JoinHandle<()>> = if seeding {
            let progress = engine.progress();
            let line = completion_line.clone();
            Some(tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_millis(50));
                loop {
                    ticker.tick().await;
                    if progress.pieces_done() >= progress.pieces_total() {
                        print!("{line}");
                        break;
                    }
                }
            }))
        } else {
            None
        };
        let cancel = CancellationToken::new();
        let mut run = Box::pin(engine.run(cancel.clone()));
        let result = loop {
            tokio::select! {
                result = &mut run => break result,
                // Ctrl-C：触发取消并继续等待引擎完成收尾（保留已下载的数据）。
                _ = tokio::signal::ctrl_c() => cancel.cancel(),
            }
        };
        if let Some(task) = progress_task {
            task.abort();
        }
        if let Some(handle) = printer.take() {
            if result.is_ok() {
                // 做种正常结束：确保结果行已打印（极端时序下打印任务尚未轮到）。
                let mut handle = handle;
                if tokio::time::timeout(Duration::from_millis(200), &mut handle)
                    .await
                    .is_err()
                {
                    handle.abort();
                    print!("{completion_line}");
                }
            } else {
                handle.abort();
            }
        }
        result
    })?;
    if !seeding {
        print!(
            "{}",
            format_download_result(&metainfo, &args.out, &stats, seeding, args.json)?
        );
    }
    Ok(())
}

/// `btd download` 完成后的输出（稳定格式；M4/M5 的 plan 未规定具体文本，保持简单一行）。
fn render_download(metainfo: &Metainfo, out_dir: &Path, stats: &DownloadStats) -> String {
    let name = &metainfo.name;
    let total_bytes = stats.total_bytes;
    let pieces = stats.pieces;
    let out = out_dir.display();
    format!("Downloaded {name} ({total_bytes} bytes, {pieces} pieces) to {out}\n")
}

/// `btd download --json` 的最终结果（M31；单行 JSON；`seeding` 表示是否以做种模式运行）。
#[derive(Debug, Serialize)]
struct DownloadJson {
    /// torrent 名称。
    name: String,
    /// 40 位小写 hex 的 info_hash。
    info_hash: String,
    /// 输出目录。
    out_dir: String,
    /// 总字节数。
    total_bytes: u64,
    /// piece 总数。
    piece_count: u32,
    /// 启动时重校验已拥有的 piece 数（续传）。
    resumed_pieces: u32,
    /// 本次运行下载完成的 piece 数。
    downloaded_pieces: u32,
    /// 本次运行建立过成功连接的 peer 数。
    peers_used: usize,
    /// 是否以做种模式运行（`--seed`）。
    seeding: bool,
}

impl DownloadJson {
    /// 由下载结果构造 JSON DTO。
    fn new(metainfo: &Metainfo, out_dir: &Path, stats: &DownloadStats, seeding: bool) -> Self {
        Self {
            name: metainfo.name.clone(),
            info_hash: hex_lower(&metainfo.info_hash),
            out_dir: out_dir.display().to_string(),
            total_bytes: stats.total_bytes,
            piece_count: stats.pieces,
            resumed_pieces: stats.resumed_pieces,
            downloaded_pieces: stats.downloaded_pieces,
            peers_used: stats.peers_used,
            seeding,
        }
    }
}

/// 格式化 `btd download` 的完成结果（M31）：人类可读一行或 `--json` 单行 JSON（含换行）。
fn format_download_result(
    metainfo: &Metainfo,
    out_dir: &Path,
    stats: &DownloadStats,
    seeding: bool,
    as_json: bool,
) -> Result<String> {
    if as_json {
        Ok(format!(
            "{}\n",
            serde_json::to_string(&DownloadJson::new(metainfo, out_dir, stats, seeding))?
        ))
    } else {
        Ok(render_download(metainfo, out_dir, stats))
    }
}

/// 由 `--skip` / `--high` 计算每个文件的优先级（M31）。
///
/// 路径按 torrent 内相对路径匹配（`FileEntry.path` 用 `/` 连接；单文件为文件名）。
/// 未知路径或同一路径同时出现在 `--skip` 与 `--high` 中时报错；未指定文件为 `Normal`。
fn resolve_download_priorities(
    metainfo: &Metainfo,
    skip: &[String],
    high: &[String],
) -> Result<Vec<FilePriority>> {
    let available: Vec<String> = metainfo
        .files
        .iter()
        .map(|file| file.path.join("/"))
        .collect();
    let skip_set: HashSet<&str> = skip.iter().map(String::as_str).collect();
    let high_set: HashSet<&str> = high.iter().map(String::as_str).collect();
    for (flag, set) in [("--skip", &skip_set), ("--high", &high_set)] {
        for path in set {
            if !available.iter().any(|candidate| candidate == path) {
                bail!(
                    "{flag} 指定的文件不存在：{path}（可用文件：{}）",
                    available.join(", ")
                );
            }
        }
    }
    for path in &skip_set {
        if high_set.contains(path) {
            bail!("文件 {path} 不能同时在 --skip 与 --high 中");
        }
    }
    Ok(available
        .iter()
        .map(|path| {
            if skip_set.contains(path.as_str()) {
                FilePriority::Skip
            } else if high_set.contains(path.as_str()) {
                FilePriority::High
            } else {
                FilePriority::Normal
            }
        })
        .collect())
}

/// 单个 tracker 的查询结果（输出与退出码都基于它）。
enum TrackerOutcome {
    /// announce 成功。
    Ok(AnnounceResponse),
    /// scheme 不受支持，已跳过。
    Skipped,
    /// announce 失败，附带错误信息。
    Failed(String),
}

/// `btd peers`：读取 `.torrent`，并发向全部 tracker 查询 peer 列表并输出。
///
/// 退出码：至少一个 tracker 成功 → 0；没有任何 tracker 或全部 tracker 失败 → 1（stderr `error: ...`）。
/// 有 tracker 但全部失败时仍会先把每个 tracker 的结果输出到 stdout。
fn cmd_peers(args: &PeersArgs) -> Result<()> {
    let bytes = read_torrent_file(&args.path)?;
    let metainfo = metainfo::from_bytes(&bytes)?;
    if metainfo.trackers.is_empty() {
        bail!("torrent 中没有任何 tracker");
    }
    // core 的 tracker API 是异步的；CLI 用单线程 runtime 驱动（默认不启用多线程）。
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("创建异步运行时失败")?;
    let outcomes = runtime.block_on(announce_all(&metainfo, args))?;

    let peers = collect_peers(&outcomes);
    if args.json {
        let json = serde_json::to_string(&PeersJson::new(&metainfo.trackers, &outcomes, &peers))?;
        println!("{json}");
    } else {
        print!(
            "{}",
            render_peers_human(&metainfo.trackers, &outcomes, &peers)
        );
    }

    if !outcomes
        .iter()
        .any(|outcome| matches!(outcome, TrackerOutcome::Ok(_)))
    {
        bail!("所有 tracker 均失败");
    }
    Ok(())
}

/// 并发向所有受支持的 tracker 发起 announce；非 http(s) 的 tracker 标记为跳过。
///
/// 返回与 `metainfo.trackers` 一一对应的结果（保持原顺序）。
async fn announce_all(metainfo: &Metainfo, args: &PeersArgs) -> Result<Vec<TrackerOutcome>> {
    let params = AnnounceParams {
        info_hash: metainfo.info_hash,
        // peer_id 每次运行随机生成、不持久化；M2 不发 event。
        peer_id: tracker::generate_peer_id(),
        port: args.port,
        uploaded: 0,
        downloaded: 0,
        left: metainfo.total_length,
        numwant: args.numwant,
        // peers 子命令不发送 event（M2 行为）。
        event: None,
        ip: None,
    };
    let timeout = Duration::from_secs(args.timeout);
    let client =
        tracker::build_http_client(tracker::CONNECT_TIMEOUT).context("创建 HTTP 客户端失败")?;

    let mut outcomes: Vec<TrackerOutcome> = (0..metainfo.trackers.len())
        .map(|_| TrackerOutcome::Skipped)
        .collect();
    let mut set = tokio::task::JoinSet::new();
    for (index, url) in metainfo.trackers.iter().enumerate() {
        if !tracker::is_supported_scheme(url) {
            continue;
        }
        let client = client.clone();
        let url = url.clone();
        let params = params.clone();
        set.spawn(async move {
            let result = tracker::announce(&client, &url, &params, timeout).await;
            (index, result)
        });
    }
    while let Some(joined) = set.join_next().await {
        let (index, result) = joined.context("announce 任务异常终止")?;
        outcomes[index] = match result {
            Ok(response) => TrackerOutcome::Ok(response),
            Err(err) => TrackerOutcome::Failed(err.to_string()),
        };
    }
    Ok(outcomes)
}

/// 汇总所有成功响应的 peer，按 `SocketAddr` 排序并去重。
fn collect_peers(outcomes: &[TrackerOutcome]) -> Vec<SocketAddr> {
    let mut peers = BTreeSet::new();
    for outcome in outcomes {
        if let TrackerOutcome::Ok(response) = outcome {
            peers.extend(response.peers.iter().copied());
        }
    }
    peers.into_iter().collect()
}

/// `btd peers` 的人类可读输出（稳定格式，见 `docs/plan.md` §6 M2）。
fn render_peers_human(
    trackers: &[String],
    outcomes: &[TrackerOutcome],
    peers: &[SocketAddr],
) -> String {
    let mut out = String::new();
    for (url, outcome) in trackers.iter().zip(outcomes) {
        match outcome {
            TrackerOutcome::Ok(response) => {
                let interval = response.interval;
                let count = response.peers.len();
                let _ = writeln!(
                    out,
                    "Tracker {url}: ok (interval {interval}s, {count} peers)"
                );
            }
            TrackerOutcome::Skipped => {
                let _ = writeln!(out, "Tracker {url}: skipped (unsupported scheme)");
            }
            TrackerOutcome::Failed(reason) => {
                let _ = writeln!(out, "Tracker {url}: failed ({reason})");
            }
        }
    }
    let _ = writeln!(out, "Peers ({}):", peers.len());
    for peer in peers {
        let _ = writeln!(out, "  {peer}");
    }
    out
}

/// `btd peers --json` 的输出：`{"peers":[...],"trackers":[...]}`。
#[derive(Debug, Serialize)]
struct PeersJson {
    /// 汇总后的 peer 地址字符串（`SocketAddr` 的 Display 形式，排序去重）。
    peers: Vec<String>,
    /// 各 tracker 的查询结果（与 metainfo 中的 tracker 顺序一致）。
    trackers: Vec<TrackerJson>,
}

/// `--json` 输出中的单个 tracker 条目。
#[derive(Debug, Serialize)]
struct TrackerJson {
    /// tracker URL。
    url: String,
    /// 是否成功。
    ok: bool,
    /// tracker 返回的 interval（秒）；跳过或失败时为 `null`。
    interval: Option<u64>,
    /// 该 tracker 返回的 peer 数量；跳过或失败时为 0。
    peers: usize,
    /// 跳过或失败原因；成功时为 `null`。
    error: Option<String>,
}

impl PeersJson {
    /// 由各 tracker 的查询结果与汇总后的 peer 列表构造 JSON DTO。
    fn new(trackers: &[String], outcomes: &[TrackerOutcome], peers: &[SocketAddr]) -> Self {
        let tracker_entries = trackers
            .iter()
            .zip(outcomes)
            .map(|(url, outcome)| match outcome {
                TrackerOutcome::Ok(response) => TrackerJson {
                    url: url.clone(),
                    ok: true,
                    interval: Some(response.interval),
                    peers: response.peers.len(),
                    error: None,
                },
                TrackerOutcome::Skipped => TrackerJson {
                    url: url.clone(),
                    ok: false,
                    interval: None,
                    peers: 0,
                    error: Some("unsupported scheme".to_string()),
                },
                TrackerOutcome::Failed(reason) => TrackerJson {
                    url: url.clone(),
                    ok: false,
                    interval: None,
                    peers: 0,
                    error: Some(reason.clone()),
                },
            })
            .collect();
        Self {
            peers: peers.iter().map(ToString::to_string).collect(),
            trackers: tracker_entries,
        }
    }
}

/// `--json` 输出所用的 DTO；字段与 `docs/plan.md` §6 M1 的字段清单一致。
#[derive(Debug, Serialize)]
struct InfoJson<'a> {
    /// torrent 名称。
    name: &'a str,
    /// 40 位小写 hex 的 info_hash。
    info_hash: String,
    /// 是否单文件。
    single_file: bool,
    /// 总字节数。
    total_length: u64,
    /// piece 长度（字节）。
    piece_length: u32,
    /// piece 数量。
    piece_count: u32,
    /// 是否私有。
    private: bool,
    /// tracker 列表（已展平、去重、保序）。
    trackers: &'a [String],
    /// 文件列表；单文件时只有一项且 `path == name`。
    files: Vec<FileJson>,
}

/// `--json` 输出中的文件条目。
#[derive(Debug, Serialize)]
struct FileJson {
    /// 用 `/` 连接的相对路径。
    path: String,
    /// 文件字节数。
    length: u64,
}

impl<'a> InfoJson<'a> {
    /// 从解析结果构造 JSON DTO。
    fn new(m: &'a Metainfo) -> Self {
        Self {
            name: &m.name,
            info_hash: hex_lower(&m.info_hash),
            single_file: m.is_single_file,
            total_length: m.total_length,
            piece_length: m.piece_length,
            piece_count: m.piece_count,
            private: m.private,
            trackers: &m.trackers,
            files: m
                .files
                .iter()
                .map(|file| FileJson {
                    path: file.path.join("/"),
                    length: file.length,
                })
                .collect(),
        }
    }
}

/// 把字节编码为小写十六进制字符串（用于输出 info_hash）。
fn hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// 初始化 `tracing` 日志，统一写 stderr。
///
/// 设置了 `RUST_LOG` 时以它为准（语法见 `EnvFilter`）；否则按 `-v` 次数选择级别：
/// 0 次为 info，1 次为 debug，2 次及以上为 trace。
fn init_logging(verbose: u8) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        let level = match verbose {
            0 => "info",
            1 => "debug",
            _ => "trace",
        };
        EnvFilter::new(level)
    });

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        // 非终端（管道/重定向）时关闭 ANSI 颜色，便于日志与测试解析。
        .with_ansi(std::io::stderr().is_terminal())
        .init();
}
