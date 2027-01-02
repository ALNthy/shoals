//! `btd serve`：本地守护进程与 HTTP API（M6，见 `docs/plan.md` §3.5）。
//!
//! - 只监听 `127.0.0.1`；`--out` 为默认下载目录；同时托管 `web/dist` 静态资源
//!   （未知路径回退 `index.html`，SPA 路由可用）。
//! - 共享 BT 监听（M12，`--listen-port`，绑定 `0.0.0.0`，默认 6881）：accept 后窥视对端
//!   68 字节握手取出 `info_hash`，路由到对应 torrent 的入站队列；无效握手或未知/已释放的
//!   `info_hash` 立即关闭。serve 中所有 torrent 以 `seed_after_complete` 运行：下载完成后
//!   状态变为 `seeding` 并保持做种，直到暂停/删除/关闭。
//! - API（前缀 `/api/v1`）：
//!   - `GET  /session`：版本与默认下载目录；
//!   - `GET  /torrents`：摘要列表；`POST /torrents`：multipart 上传 `.torrent`（≤ 10 MiB）；
//!   - `GET  /torrents/{id}`：详情（摘要 + 文件列表）；`DELETE /torrents/{id}?delete_files=false`：移除；
//!   - `POST /torrents/{id}/pause|resume`：暂停/恢复（M11）——暂停取消任务（断开 peer、尽力
//!     announce `stopped`）并保留已落盘数据；恢复重新启动引擎并重校验；成功后返回详情 DTO；
//!   - `PATCH /torrents/{id}/files`：更新文件选择/优先级（M13）——`paused` 只保存待恢复生效，
//!     其他活动状态取消当前任务后以新选择重启并重校验 needed piece；
//!   - `GET  /events`：SSE（1 Hz `snapshot` + 即时 `added`/`completed`/`error`/`removed`/`paused`/`resumed`）。
//! - 并发模型：`Session` 是一个 actor 任务，独占 `BTreeMap<u64, Entry>`（每个 entry 持有
//!   `Arc<TorrentHandle>`、元数据、当前取消令牌与运行 `TorrentEngine` 的后台任务）；API 处理器
//!   经 mpsc 向它发命令；状态变化与 1 Hz 快照经 `broadcast` 广播给 SSE 订阅者；速度由 Session
//!   按已校验字节增量计算。暂停后旧任务只可能退出、不再改写状态（`paused` 为受保护状态）；
//!   恢复用保存的元数据新建取消令牌与任务。
//! - 安全：只绑 loopback；校验 `Host`/`Origin` 白名单（防 DNS rebinding）；上传大小上限；
//!   错误统一 `{code, message}` JSON（见 [`ApiError`]）。
//! - M27 配置与会话持久化（`docs/plan.md` §6 M27）：
//!   - `--state-dir <DIR>`（可选）：启用后把会话状态（全局/每 torrent 限速、队列上限、torrent
//!     列表与文件选择、`paused`/`completed` 标记）原子写入 `<DIR>/session.json`，原始 `.torrent`
//!     字节保存到 `<DIR>/torrents/`，fastresume 缓存统一到 `<DIR>/fastresume/`；启动时恢复列表与
//!     状态（`paused` 保持暂停，其余条目按队列上限重新启动）。不提供时不读写任何状态文件，
//!     行为与旧版一致。
//!   - `--config <PATH>`（可选）：TOML 配置文件提供缺省的启动参数；优先级 CLI 显式 > 配置文件 >
//!     默认；会话设置的启动初值为 CLI 显式 > 配置文件 > 状态文件保存值 > 默认 0。

/// 构建时嵌入的 `web/dist` 资源（M33，由 `crates/btd/build.rs` 生成）：`(相对路径, 字节)`。
/// 运行时若工作目录下不存在 `web/dist/index.html` 且该表非空，则用嵌入资源托管 Web UI
/// （发布单二进制自带前端）；工作目录存在 `web/dist/index.html` 时优先文件系统（开发时改前端
/// 无需重新编译）。
mod embedded {
    include!(concat!(env!("OUT_DIR"), "/embedded_assets.rs"));
}

use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use axum::extract::rejection::{JsonRejection, PathRejection, QueryRejection};
use axum::extract::{
    DefaultBodyLimit, FromRequest, Multipart, Path as AxumPath, Query, Request, State,
};
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE};
use axum::http::{HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post};
use axum::{Json, Router};
use clap::parser::ValueSource;
use clap::{ArgMatches, Args};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::BroadcastStream;
use tokio_util::sync::CancellationToken;
use tower_http::services::{ServeDir, ServeFile};

use btd_core::engine::{
    EngineConfig, EngineError, InboundConnection, InboundListener, InboundMse, Progress,
    TorrentEngine,
};
use btd_core::metainfo::{self, FileEntry, FilePriority, Metainfo};
use btd_core::mse;
use btd_core::peer::handshake;
use btd_core::rate::{RateLimitHandles, RateLimiter};
use btd_core::{HANDSHAKE_TIMEOUT, MAX_TORRENT_SIZE};

use crate::state::{
    PersistedState, PersistedTorrent, STATE_VERSION, StateStore, is_valid_info_hash_hex,
};

/// 优雅关闭的等待上限：超过则强制关闭所有连接（含不会自行结束的 SSE 长连接）。
const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);
/// SSE `snapshot` 事件间隔（1 Hz，`docs/plan.md` §3.5）。
const SNAPSHOT_INTERVAL: Duration = Duration::from_secs(1);
/// 删除/关闭时等待单个 torrent 任务结束的上限。
const TASK_STOP_TIMEOUT: Duration = Duration::from_secs(5);
/// 上传 multipart 允许的总 body 上限（torrent 上限 + multipart 边界开销余量）。
const UPLOAD_BODY_LIMIT: usize = MAX_TORRENT_SIZE + 64 * 1024;
/// 静态资源目录（相对当前工作目录；M7 的构建产物）。
const WEB_DIST_DIR: &str = "web/dist";
/// 默认 DHT bootstrap 节点（M28 适配：serve 默认启用 DHT，以支持无 tracker 的磁力链接与
/// torrent 发现 peer；可用 `--dht-bootstrap` 覆盖，`--no-dht` 关闭）。
pub(crate) const DEFAULT_DHT_BOOTSTRAP: &[&str] = &[
    "router.bittorrent.com:6881",
    "router.utorrent.com:6881",
    "dht.transmissionbt.com:6881",
];
/// 通过链接添加 torrent 时，magnet 元数据获取的整体超时（M28 适配网页添加 BT 链接；
/// 容纳 tracker announce、DHT 查找与多个候选 peer 的拉取尝试）。
const METADATA_RESOLVE_TIMEOUT: Duration = Duration::from_secs(60);
/// 通过链接添加 torrent 时，magnet 对单个候选 peer 的连接/握手/请求超时（M28 适配：
/// 公网大量候选 peer 不可达或超时，缩短单 peer 超时以便在整体预算内尝试更多 peer）。
const MAGNET_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const MAGNET_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const MAGNET_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// 通过链接添加 torrent 时，下载 `.torrent` URL 的整体超时（M28 适配）。
const TORRENT_URL_FETCH_TIMEOUT: Duration = Duration::from_secs(20);
/// 通过链接添加 torrent 时，链接输入的最大长度（字节）。
const MAX_LINK_LENGTH: usize = 8192;

/// `btd serve` 的参数。
#[derive(Debug, Args)]
pub(crate) struct ServeArgs {
    /// HTTP 监听端口（只绑 127.0.0.1；默认 3030；0 表示由系统分配随机端口）
    #[arg(long, default_value_t = 3030)]
    pub(crate) port: u16,
    /// BT 入站监听端口（做种；绑定 0.0.0.0；默认 6881；0 表示由系统分配随机端口）
    #[arg(long, default_value_t = 6881)]
    pub(crate) listen_port: u16,
    /// 下载完成后不继续做种（默认做种直到暂停/删除/退出；给出后完成态为 `done`）
    #[arg(long)]
    pub(crate) no_seed: bool,
    /// 全局下载限速（字节/秒；0 = 不限）
    #[arg(long, default_value_t = 0)]
    pub(crate) max_down: u64,
    /// 全局上传限速（字节/秒；0 = 不限）
    #[arg(long, default_value_t = 0)]
    pub(crate) max_up: u64,
    /// 最大同时下载任务数（校验中/下载中；0 = 不限；M15）
    #[arg(long, default_value_t = 0)]
    pub(crate) max_active_downloads: u64,
    /// 最大同时做种任务数（含已完成任务重校验中；0 = 不限；M15）
    #[arg(long, default_value_t = 0)]
    pub(crate) max_active_seeds: u64,
    /// 仅使用 IPv4（M18）：BT 监听只绑 0.0.0.0，不拨号 IPv6 候选，DHT 忽略 IPv6 通告地址
    #[arg(long)]
    pub(crate) ipv4_only: bool,
    /// 向 tracker/DHT 通告的本端 IP（M18）
    #[arg(long, value_name = "IP")]
    pub(crate) announce_ip: Option<IpAddr>,
    /// 向 tracker/DHT 通告的本端端口（M18；默认使用实际监听端口）
    #[arg(long, value_name = "PORT")]
    pub(crate) announce_port: Option<u16>,
    /// 出站 SOCKS5 代理地址（peer 连接与 HTTP(S) tracker/web seed 经代理；UDP tracker 跳过）
    #[arg(long, value_name = "ADDR")]
    pub(crate) socks5: Option<SocketAddr>,
    /// SOCKS5 用户名（需与 --socks5-password 同时给出）
    #[arg(long, requires_all = ["socks5", "socks5_password"])]
    pub(crate) socks5_user: Option<String>,
    /// SOCKS5 密码（需与 --socks5-user 同时给出）
    #[arg(long, requires_all = ["socks5", "socks5_user"])]
    pub(crate) socks5_password: Option<String>,
    /// 出站 MSE/PE 加密策略（M24）：disabled（默认）/enabled（尽力，失败回退明文）/forced（强制）
    #[arg(long, value_name = "POLICY", value_enum, default_value = "disabled")]
    pub(crate) encrypt: crate::EncryptArg,
    /// 默认下载目录（必填；也可在配置文件中用 `out` 提供；相对路径的文件下载到此目录，不存在时在添加 torrent 时创建）
    #[arg(long)]
    pub(crate) out: Option<PathBuf>,
    /// 状态目录（M27，可选）：提供后持久化 torrent 列表/文件选择/限速/暂停与完成标记，
    /// 并把 fastresume 缓存统一到 `<state-dir>/fastresume/`；重启后恢复（缺省不持久化，行为与旧版一致）
    #[arg(long, value_name = "DIR")]
    pub(crate) state_dir: Option<PathBuf>,
    /// TOML 配置文件路径（M27，可选）：命令行未显式给出的参数取配置文件值，
    /// 配置文件中的相对路径（out/state_dir）相对于配置文件所在目录解析
    #[arg(long, value_name = "PATH")]
    pub(crate) config: Option<PathBuf>,
    /// HTTP 监听地址（M29；默认 127.0.0.1 只绑回环）：显式给出非回环地址才允许远程访问，
    /// 且必须同时设置 --token（否则启动报错）
    #[arg(long, value_name = "IP")]
    pub(crate) bind: Option<IpAddr>,
    /// 访问令牌（M29，可选）：启用后全部 HTTP 请求（API、SSE、静态资源）都需携带令牌；
    /// 浏览器首次用 `/?token=<令牌>` 打开（下发 Cookie），脚本用 `Authorization: Bearer`
    #[arg(long, value_name = "TOKEN")]
    pub(crate) token: Option<String>,
    /// 关闭 DHT（M28 适配）：`btd serve` 默认启用 DHT（每任务独立随机 UDP 端口），用于无
    /// tracker 的磁力链接元数据获取与 torrent 发现 peer；给出后不启动 DHT
    #[arg(long)]
    pub(crate) no_dht: bool,
    /// DHT bootstrap 节点（M28 适配，可重复；`HOST:PORT` 或 `IP:PORT`，启动时解析域名）：
    /// 给出后替代默认公网路由器列表；DHT 默认启用
    #[arg(
        long = "dht-bootstrap",
        value_name = "HOST:PORT",
        conflicts_with = "no_dht"
    )]
    pub(crate) dht_bootstrap: Vec<String>,
}

/// 合并 CLI（显式参数）与配置文件后的 `btd serve` 启动参数（M27）。
///
/// 优先级：CLI 显式 > 配置文件 > 默认；会话设置（全局限速/队列并发上限）为
/// CLI 显式 > 配置文件 > 状态文件保存值 > 默认 0（后者在 [`Session::start`] 中合并）。
struct ResolvedServeArgs {
    /// HTTP 监听端口。
    port: u16,
    /// BT 入站监听端口。
    listen_port: u16,
    /// 下载完成后是否做种。
    seeding: bool,
    /// 默认下载目录。
    out: PathBuf,
    /// 可选状态目录。
    state_dir: Option<PathBuf>,
    /// 全局限速初值（`None` = 命令行与配置都未显式指定，可由状态文件覆盖）。
    max_down: Option<u64>,
    /// 全局限速初值（`None` = 未显式指定）。
    max_up: Option<u64>,
    /// 队列并发上限初值（`None` = 未显式指定）。
    max_active_downloads: Option<u64>,
    /// 队列并发上限初值（`None` = 未显式指定）。
    max_active_seeds: Option<u64>,
    /// 是否仅使用 IPv4。
    ipv4_only: bool,
    /// 通告 IP。
    announce_ip: Option<IpAddr>,
    /// 通告端口。
    announce_port: Option<u16>,
    /// 出站 SOCKS5 代理（已含凭据）。
    socks5: Option<btd_core::socks5::Socks5Proxy>,
    /// 出站 MSE/PE 加密策略。
    encryption: btd_core::mse::EncryptionPolicy,
    /// HTTP 监听绑定地址（M29：默认 127.0.0.1；非回环必须已设置 token）。
    bind: IpAddr,
    /// 访问令牌（M29；`None` = 不鉴权，默认行为不变）。
    token: Option<String>,
    /// DHT 配置（M28 适配）：`None` = 关闭；`Some(bootstrap 列表)` = 启用（`HOST:PORT` 字符串，
    /// 在 [`Session::start`] 中解析域名）。
    dht: Option<Vec<String>>,
}

/// 读取 `--config`（若有）并与 CLI 显式参数合并（M27）。
///
/// `cli_explicit` 为 `true` 表示该参数由命令行显式给出（覆盖配置文件）；其余取配置文件值，
/// 再退回 `clap` 默认值。合并后校验 SOCKS5 凭据成对与依赖关系（配置/混合缺失为可处理错误，
/// 退出码 1）；缺少 `--out` 且配置文件也未提供时为用法错误（[`crate::UsageError`]，退出码 2）。
fn resolve_serve_args(args: &ServeArgs, matches: &ArgMatches) -> anyhow::Result<ResolvedServeArgs> {
    let config = match &args.config {
        Some(path) => crate::config::ServeConfig::load(path)?,
        None => crate::config::ServeConfig::default(),
    };
    let cli_explicit = |id: &str| matches.value_source(id) == Some(ValueSource::CommandLine);

    let port = if cli_explicit("port") {
        args.port
    } else {
        config.port.unwrap_or(args.port)
    };
    let listen_port = if cli_explicit("listen_port") {
        args.listen_port
    } else {
        config.listen_port.unwrap_or(args.listen_port)
    };
    let out = args
        .out
        .clone()
        .or_else(|| config.out.clone())
        .ok_or_else(|| {
            crate::UsageError("缺少必需参数 --out（或在配置文件中设置 out）".to_string())
        })?;
    let state_dir = args.state_dir.clone().or_else(|| config.state_dir.clone());
    let seeding = !(args.no_seed || config.no_seed.unwrap_or(false));
    let ipv4_only = args.ipv4_only || config.ipv4_only.unwrap_or(false);
    let max_down = if cli_explicit("max_down") {
        Some(args.max_down)
    } else {
        config.max_down
    };
    let max_up = if cli_explicit("max_up") {
        Some(args.max_up)
    } else {
        config.max_up
    };
    let max_active_downloads = if cli_explicit("max_active_downloads") {
        Some(args.max_active_downloads)
    } else {
        config.max_active_downloads
    };
    let max_active_seeds = if cli_explicit("max_active_seeds") {
        Some(args.max_active_seeds)
    } else {
        config.max_active_seeds
    };
    let announce_ip = args.announce_ip.or(config.announce_ip);
    let announce_port = args.announce_port.or(config.announce_port);
    let socks5_addr = args.socks5.or(config.socks5);
    let socks5_user = args
        .socks5_user
        .clone()
        .or_else(|| config.socks5_user.clone());
    let socks5_password = args
        .socks5_password
        .clone()
        .or_else(|| config.socks5_password.clone());
    let encrypt = if cli_explicit("encrypt") {
        args.encrypt
    } else {
        config.encrypt.unwrap_or(args.encrypt)
    };
    // 合并后校验 SOCKS5 凭据成对，且凭据依赖 socks5 地址（命令行纯参数错误已由 clap 拦截，
    // 这里覆盖配置文件或 CLI+配置文件混合的情况）。
    if socks5_user.is_some() != socks5_password.is_some() {
        bail!("socks5_user 与 socks5_password 必须成对给出（检查配置文件与命令行参数）");
    }
    if (socks5_user.is_some() || socks5_password.is_some()) && socks5_addr.is_none() {
        bail!("给出 socks5 凭据时必须同时提供 socks5 代理地址");
    }
    let socks5 = socks5_addr.map(|addr| {
        let mut proxy = btd_core::socks5::Socks5Proxy::new(addr);
        if let (Some(user), Some(pass)) = (&socks5_user, &socks5_password) {
            proxy = proxy.with_credentials(user.clone(), pass.clone());
        }
        proxy
    });
    // M29：监听地址（默认回环）与访问令牌合并校验。
    let bind = args
        .bind
        .or(config.bind)
        .unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST));
    let token = args.token.clone().or_else(|| config.token.clone());
    if let Some(token) = &token {
        if token.is_empty() {
            bail!("访问令牌不能为空（--token 或配置文件中的 token）");
        }
        if !token
            .bytes()
            .all(|byte| (0x21..=0x7e).contains(&byte) && byte != b';' && byte != b',')
        {
            bail!("访问令牌只能包含可见 ASCII 字符，且不能包含空白、分号或逗号");
        }
    }
    if !bind.is_loopback() && token.is_none() {
        bail!("监听非回环地址 {bind} 必须同时设置 --token（或配置文件中的 token）");
    }
    // M28 适配：DHT 默认启用（无 tracker 磁力与 torrent 发现 peer）；`--no-dht` 或配置
    // `dht = false` 关闭，显式 `--dht-bootstrap` 覆盖配置的关闭；bootstrap 列表优先级
    // CLI 显式 > 配置文件 > 默认公网路由器。
    let cli_bootstrap = cli_explicit("dht_bootstrap");
    let dht_disabled = args.no_dht || (!cli_bootstrap && config.dht == Some(false));
    let bootstrap: Vec<String> = if cli_bootstrap {
        args.dht_bootstrap.clone()
    } else if let Some(list) = &config.dht_bootstrap {
        list.clone()
    } else {
        DEFAULT_DHT_BOOTSTRAP
            .iter()
            .map(|item| (*item).to_string())
            .collect()
    };
    let dht = if dht_disabled { None } else { Some(bootstrap) };
    Ok(ResolvedServeArgs {
        port,
        listen_port,
        seeding,
        out,
        state_dir,
        max_down,
        max_up,
        max_active_downloads,
        max_active_seeds,
        ipv4_only,
        announce_ip,
        announce_port,
        socks5,
        encryption: encrypt.into(),
        bind,
        token,
        dht,
    })
}

/// `btd serve` 入口：合并配置、绑定 HTTP 与共享 BT 监听、启动 Session、托管 `web/dist`，
/// 等待 Ctrl-C 优雅退出。
pub(crate) fn cmd_serve(args: &ServeArgs, matches: &ArgMatches) -> anyhow::Result<()> {
    let resolved = resolve_serve_args(args, matches)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("创建异步运行时失败")?;
    runtime.block_on(async {
        let listener = TcpListener::bind((resolved.bind, resolved.port))
            .await
            .with_context(|| format!("监听 {}:{} 失败", resolved.bind, resolved.port))?;
        let addr = listener.local_addr().context("获取监听地址失败")?;
        let bt_listener =
            btd_core::engine::bind_inbound_listener(resolved.listen_port, resolved.ipv4_only)
                .await
                .with_context(|| format!("监听 BT 端口 {} 失败", resolved.listen_port))?;
        let bt_addr = bt_listener.local_addr().context("获取 BT 监听地址失败")?;
        // 打印实际监听地址（--port / --listen-port 为 0 时由系统分配；测试与用户据此发现端口）。
        eprintln!("listening on http://{addr}");
        eprintln!("bt listening on {bt_addr}");
        // 日志不打印令牌明文，只记录是否启用鉴权。
        tracing::info!(
            %addr,
            %bt_addr,
            out = %resolved.out.display(),
            state_dir = ?resolved.state_dir,
            auth = resolved.token.is_some(),
            "btd serve 启动"
        );
        let session = Session::start(
            resolved.out.clone(),
            bt_listener,
            resolved.seeding,
            resolved.max_down,
            resolved.max_up,
            resolved.max_active_downloads,
            resolved.max_active_seeds,
            resolved.ipv4_only,
            resolved.announce_ip,
            resolved.announce_port,
            resolved.socks5,
            resolved.encryption,
            resolved.state_dir,
            resolved.dht,
        )
        .await?;
        let security = SecurityConfig {
            bind: resolved.bind,
            token: resolved.token.clone(),
        };
        run_server(
            listener,
            session,
            PathBuf::from(WEB_DIST_DIR),
            security,
            async {
                let _ = tokio::signal::ctrl_c().await;
            },
        )
        .await
    })
}

/// 运行 HTTP 服务直到 `shutdown` 完成；随后在优雅期内停止接受新连接，
/// 超时则强制关闭剩余连接（例如 SSE 长连接），取消并等待所有 torrent 任务，释放端口。
///
/// `security` 为 M29 的绑定/鉴权配置（默认回环 + 无令牌 = 旧行为）。
async fn run_server(
    listener: tokio::net::TcpListener,
    session: Session,
    web_dir: PathBuf,
    security: SecurityConfig,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    let app = build_router(session.clone(), web_dir, security);
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let mut serve_task = tokio::spawn(async move {
        // M29：需要 ConnectInfo<SocketAddr> 以按客户端 IP 限流。
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(async move {
            let _ = stop_rx.await;
        })
        .await
    });
    shutdown.await;
    let _ = stop_tx.send(());
    match tokio::time::timeout(SHUTDOWN_GRACE, &mut serve_task).await {
        Ok(Ok(Ok(()))) => {}
        Ok(Ok(Err(err))) => {
            session.shutdown().await;
            return Err(anyhow::Error::new(err).context("HTTP 服务异常退出"));
        }
        Ok(Err(join_err)) => {
            session.shutdown().await;
            return Err(anyhow::Error::new(join_err).context("HTTP 服务任务异常终止"));
        }
        Err(_) => {
            tracing::info!("优雅关闭超时，强制关闭剩余连接");
            // 中止服务任务：监听套接字与所有连接随之关闭，端口释放。
            serve_task.abort();
            let _ = serve_task.await;
        }
    }
    session.shutdown().await;
    Ok(())
}

// ---------------------------------------------------------------------------
// 状态与 DTO
// ---------------------------------------------------------------------------

/// torrent 的运行状态（对应 DTO 的 `state` 字符串）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TorrentState {
    Queued = 0,
    Verifying = 1,
    Downloading = 2,
    Done = 3,
    Error = 4,
    Paused = 5,
    Seeding = 6,
}

impl TorrentState {
    /// DTO 中的字符串形式（`docs/plan.md` §3.5）。
    fn as_str(self) -> &'static str {
        match self {
            TorrentState::Queued => "queued",
            TorrentState::Verifying => "verifying",
            TorrentState::Downloading => "downloading",
            TorrentState::Done => "done",
            TorrentState::Error => "error",
            TorrentState::Paused => "paused",
            TorrentState::Seeding => "seeding",
        }
    }

    /// 由原子存储的数值还原。
    fn from_u8(value: u8) -> Self {
        match value {
            1 => TorrentState::Verifying,
            2 => TorrentState::Downloading,
            3 => TorrentState::Done,
            4 => TorrentState::Error,
            5 => TorrentState::Paused,
            6 => TorrentState::Seeding,
            _ => TorrentState::Queued,
        }
    }
}

/// torrent 摘要 DTO（列表/快照/事件共用；字段见 `docs/plan.md` §3.5）。
#[derive(Debug, Clone, PartialEq, Serialize)]
struct TorrentSummary {
    id: u64,
    name: String,
    info_hash: String,
    state: &'static str,
    total_bytes: u64,
    downloaded_bytes: u64,
    progress: f64,
    down_bps: u64,
    up_bps: u64,
    peers: usize,
    error: Option<String>,
}

/// torrent 详情 DTO：摘要素 + 文件列表 + 每 torrent 限速（M14）+ 保存路径/trackers/peers（M28）。
#[derive(Debug, Clone, PartialEq, Serialize)]
struct TorrentDetail {
    #[serde(flatten)]
    summary: TorrentSummary,
    files: Vec<FileDto>,
    /// 每 torrent 下载限速（字节/秒；0 = 不单独限制，仅受全局限制）。
    max_down_bps: u64,
    /// 每 torrent 上传限速（字节/秒；0 = 不单独限制，仅受全局限制）。
    max_up_bps: u64,
    /// 保存路径（M28：默认下载目录，Web 详情概览显示）。
    out_dir: String,
    /// 配置的 tracker 列表（M28：来自 metainfo 的层级结构；`tier` 从 1 开始；不含实时 announce 状态）。
    trackers: Vec<TrackerDto>,
    /// 当前活跃 peer 连接（M28：每秒采样一次并计算每 peer 速率）。
    ///
    /// 字段名用 `peer_list` 而非 `peers`：摘要中已有 `peers`（连接数），flatten 后不能重名。
    peer_list: Vec<PeerDto>,
}

/// 详情 DTO 中的文件条目。
#[derive(Debug, Clone, PartialEq, Serialize)]
struct FileDto {
    path: String,
    length: u64,
    /// 文件优先级（M13）：`skip` / `normal` / `high`。
    priority: &'static str,
}

/// 详情 DTO 中的 tracker 条目（M28）。
#[derive(Debug, Clone, PartialEq, Serialize)]
struct TrackerDto {
    url: String,
    /// 层级（从 1 开始；`announce-list` 的外层顺序；无层级时全部为 1）。
    tier: u32,
}

/// 详情 DTO 中的 peer 条目（M28）。
#[derive(Debug, Clone, PartialEq, Serialize)]
struct PeerDto {
    /// 对端地址（`ip:port`）。
    addr: String,
    /// 连接方向：`outbound` / `inbound`。
    direction: &'static str,
    /// 传输类型：`tcp` / `utp`。
    transport: &'static str,
    /// 消息流是否经 MSE/RC4 加密。
    encrypted: bool,
    /// 本连接已下载块字节。
    down_bytes: u64,
    /// 本连接已上传块字节。
    up_bytes: u64,
    /// 下载速率（字节/秒；按 1 Hz 采样差分计算；新出现的 peer 首秒为 0）。
    down_bps: u64,
    /// 上传速率（字节/秒）。
    up_bps: u64,
}

/// peer 速率采样状态（M28）：上次采样时刻与各 peer 的累计字节/速率。
#[derive(Debug, Default)]
struct PeerRateState {
    /// 上次采样的时刻（`None` 表示尚未采样）。
    last_instant: Option<Instant>,
    /// 上次采样得到的 peer 列表（含速率）。
    peers: Vec<PeerDto>,
}

/// 从 metainfo 构建配置的 tracker 列表（M28；`tier` 从 1 开始）。
fn trackers_from_metainfo(metainfo: &Metainfo) -> Vec<TrackerDto> {
    let mut tiers: Vec<&Vec<String>> = Vec::new();
    if !metainfo.tracker_tiers.is_empty() {
        tiers.extend(metainfo.tracker_tiers.iter());
    } else if !metainfo.trackers.is_empty() {
        tiers.push(&metainfo.trackers);
    }
    let mut out = Vec::new();
    for (tier_index, tier) in tiers.iter().enumerate() {
        for url in tier.iter() {
            out.push(TrackerDto {
                url: url.clone(),
                tier: (tier_index + 1) as u32,
            });
        }
    }
    out
}

/// 文件优先级与 API 字符串的互转（M13）。
fn priority_to_str(priority: FilePriority) -> &'static str {
    match priority {
        FilePriority::Skip => "skip",
        FilePriority::Normal => "normal",
        FilePriority::High => "high",
    }
}

/// 解析 API 中的文件优先级字符串（M13）。
fn parse_priority(text: &str) -> Option<FilePriority> {
    match text {
        "skip" => Some(FilePriority::Skip),
        "normal" => Some(FilePriority::Normal),
        "high" => Some(FilePriority::High),
        _ => None,
    }
}

/// `GET /api/v1/session` 的响应。
#[derive(Debug, Clone, Serialize)]
struct SessionInfo {
    version: &'static str,
    default_out_dir: String,
    /// 全局下载限速（字节/秒；0 = 不限）。
    max_down_bps: u64,
    /// 全局上传限速（字节/秒；0 = 不限）。
    max_up_bps: u64,
    /// 最大同时下载任务数（校验中/下载中；0 = 不限；M15）。
    max_active_downloads: u64,
    /// 最大同时做种任务数（含已完成任务重校验中；0 = 不限；M15）。
    max_active_seeds: u64,
}

/// 各状态的 torrent 数量（全局传输统计；M28 适配 `/api/v1/transfer` 与 SSE `transfer` 事件）。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
struct TorrentCounts {
    /// 全部 torrent 数。
    all: u64,
    /// 排队中。
    queued: u64,
    /// 校验中。
    verifying: u64,
    /// 下载中。
    downloading: u64,
    /// 已暂停。
    paused: u64,
    /// 已完成（`done`）。
    done: u64,
    /// 做种中。
    seeding: u64,
    /// 出错。
    error: u64,
}

/// 全局传输统计（M28 适配新版 Web UI 的传输总览）：
/// `GET /api/v1/transfer` 与 SSE `transfer` 事件共用。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
struct TransferInfo {
    /// 全局下载速率（所有 torrent 当前 `down_bps` 之和，字节/秒）。
    down_bps: u64,
    /// 全局上传速率（所有 torrent 当前 `up_bps` 之和，字节/秒）。
    up_bps: u64,
    /// 已连接 peer 数（所有 torrent 当前连接数之和；暂停任务计 0）。
    connections: u64,
    /// 累计已下载字节（所有 torrent 当前 `downloaded_bytes` 之和）。
    downloaded_bytes: u64,
    /// 累计已上传字节（所有 torrent 当前 `uploaded_bytes` 之和）。
    uploaded_bytes: u64,
    /// 各状态 torrent 数量。
    counts: TorrentCounts,
    /// 全局下载限速（字节/秒；0 = 不限）。
    max_down_bps: u64,
    /// 全局上传限速（字节/秒；0 = 不限）。
    max_up_bps: u64,
    /// 最大同时下载任务数（0 = 不限）。
    max_active_downloads: u64,
    /// 最大同时做种任务数（0 = 不限）。
    max_active_seeds: u64,
}

/// 单个 torrent 的共享句柄（Session 与后台下载任务共同持有）。
struct TorrentHandle {
    id: u64,
    name: String,
    /// 是否单文件 torrent（决定输出文件位于 `out_dir` 下还是 `out_dir/<name>/` 下）。
    is_single_file: bool,
    info_hash: String,
    total_bytes: u64,
    files: Vec<FileEntry>,
    /// 当前文件优先级（M13；默认全部 `Normal`）。
    file_priorities: Mutex<Vec<FilePriority>>,
    out_dir: PathBuf,
    state: AtomicU8,
    error: Mutex<Option<String>>,
    /// 当前运行引擎的进度计数；暂停时保留上一次的值，恢复重建引擎后替换。
    progress: Mutex<Option<Arc<Progress>>>,
    down_bps: AtomicU64,
    up_bps: AtomicU64,
    /// 每 torrent 下载/上传限速（M14；字节/秒，0 = 不单独限制）。
    max_down_bps: AtomicU64,
    max_up_bps: AtomicU64,
    /// 配置的 tracker 列表（M28；构造时从 metainfo 计算）。
    trackers: Vec<TrackerDto>,
    /// 最近一次 ticker 采样的活跃 peer 列表与速率（M28）。
    peers: Mutex<PeerRateState>,
}

impl TorrentHandle {
    fn new(id: u64, metainfo: &Metainfo, info_hash: String, out_dir: PathBuf) -> Self {
        Self {
            id,
            name: metainfo.name.clone(),
            is_single_file: metainfo.is_single_file,
            info_hash,
            total_bytes: metainfo.total_length,
            files: metainfo.files.clone(),
            file_priorities: Mutex::new(vec![FilePriority::Normal; metainfo.files.len()]),
            out_dir,
            state: AtomicU8::new(TorrentState::Queued as u8),
            error: Mutex::new(None),
            progress: Mutex::new(None),
            down_bps: AtomicU64::new(0),
            up_bps: AtomicU64::new(0),
            max_down_bps: AtomicU64::new(0),
            max_up_bps: AtomicU64::new(0),
            trackers: trackers_from_metainfo(metainfo),
            peers: Mutex::new(PeerRateState::default()),
        }
    }

    /// 用最新 `progress.peer_snapshots()` 刷新每 peer 列表与速率（M28；Session 1 Hz ticker 调用）。
    ///
    /// 速率 = 与上次采样累计字节的差分 / 经过秒数；新出现的 peer 首秒速率为 0；对端消失
    /// （连接断开）后从列表移除；无引擎进度或引擎已断开时列表清空。
    fn update_peer_stats(&self, now: Instant) {
        let snapshots = self
            .current_progress()
            .map(|progress| progress.peer_snapshots())
            .unwrap_or_default();
        let mut state = self
            .peers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let elapsed = state
            .last_instant
            .map(|last| now.duration_since(last).as_secs_f64())
            .unwrap_or(0.0);
        let rate = |current: u64, previous: Option<u64>| -> u64 {
            match previous {
                Some(previous) if elapsed > 0.0 && current >= previous => {
                    ((current - previous) as f64 / elapsed).round() as u64
                }
                _ => 0,
            }
        };
        let mut peers = Vec::with_capacity(snapshots.len());
        for snapshot in snapshots {
            let addr = snapshot.addr.to_string();
            let direction = snapshot.direction.as_str();
            let previous = state
                .peers
                .iter()
                .find(|peer| peer.addr == addr && peer.direction == direction);
            peers.push(PeerDto {
                addr,
                direction,
                transport: snapshot.transport.as_str(),
                encrypted: snapshot.encrypted,
                down_bytes: snapshot.down_bytes,
                up_bytes: snapshot.up_bytes,
                down_bps: rate(snapshot.down_bytes, previous.map(|peer| peer.down_bytes)),
                up_bps: rate(snapshot.up_bytes, previous.map(|peer| peer.up_bytes)),
            });
        }
        state.peers = peers;
        state.last_instant = Some(now);
    }

    fn set_state(&self, state: TorrentState) {
        self.state.store(state as u8, Ordering::Relaxed);
    }

    /// 仅当当前状态不是受保护的 `paused`/`queued` 时切换到 `state`；返回是否切换成功。
    ///
    /// 暂停/排队由 Session actor 写入 `paused`/`queued` 并取消任务；旧任务退出时仍可能走到
    /// 完成/失败分支。这两个状态受保护：旧任务不得覆盖它们，恢复/提升时会用新任务重新得出结果。
    fn set_state_unless_paused_or_queued(&self, state: TorrentState) -> bool {
        let mut current = self.state.load(Ordering::Relaxed);
        loop {
            if current == TorrentState::Paused as u8 || current == TorrentState::Queued as u8 {
                return false;
            }
            match self.state.compare_exchange_weak(
                current,
                state as u8,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(actual) => current = actual,
            }
        }
    }

    /// 下载流程自然结束时切换到 `done`；暂停、排队等待或已进入 `seeding` 时不覆盖并返回 false。
    ///
    /// serve（M12 起）始终以 `seed_after_complete` 运行：下载完成由 ticker 检测并进入
    /// `seeding`，引擎正常不会以 `Ok` 返回；这里只兜底非做种完成路径。
    fn finish_download(&self) -> bool {
        let mut current = self.state.load(Ordering::Relaxed);
        loop {
            if matches!(
                TorrentState::from_u8(current),
                TorrentState::Queued
                    | TorrentState::Paused
                    | TorrentState::Seeding
                    | TorrentState::Done
                    | TorrentState::Error
            ) {
                return false;
            }
            match self.state.compare_exchange_weak(
                current,
                TorrentState::Done as u8,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(actual) => current = actual,
            }
        }
    }

    fn state(&self) -> TorrentState {
        TorrentState::from_u8(self.state.load(Ordering::Relaxed))
    }

    /// 记录当前运行引擎的进度计数。
    fn set_progress(&self, progress: Arc<Progress>) {
        *self
            .progress
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(progress);
    }

    /// 读取当前（或暂停前最后一次）引擎的进度计数。
    fn current_progress(&self) -> Option<Arc<Progress>> {
        self.progress
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// 记录失败原因并切换到 `error` 状态；暂停中不覆盖状态并返回 false。
    fn fail(&self, message: String) -> bool {
        {
            let mut guard = self
                .error
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *guard = Some(message);
        }
        if self.set_state_unless_paused_or_queued(TorrentState::Error) {
            true
        } else {
            // 暂停与失败竞态：丢弃失败信息，恢复后重试。
            *self
                .error
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
            false
        }
    }

    fn error_text(&self) -> Option<String> {
        self.error
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn downloaded_bytes(&self) -> u64 {
        self.current_progress()
            .map_or(0, |progress| progress.downloaded_bytes())
    }

    fn uploaded_bytes(&self) -> u64 {
        self.current_progress()
            .map_or(0, |progress| progress.uploaded_bytes())
    }

    fn summary(&self) -> TorrentSummary {
        let downloaded_bytes = self.downloaded_bytes();
        let total_bytes = self.total_bytes;
        let engine_progress = self.current_progress();
        let state = self.state();
        // M13：有引擎进度时以选定（needed）piece 覆盖字节数为分母（全部 Normal 时等于总长度）；
        // 引擎尚未创建时退回 torrent 总长度。
        let progress = match engine_progress.as_ref().map(|p| p.target_bytes()) {
            Some(target) if target > 0 => (downloaded_bytes as f64 / target as f64).clamp(0.0, 1.0),
            _ if total_bytes == 0 => 0.0,
            _ => (downloaded_bytes as f64 / total_bytes as f64).clamp(0.0, 1.0),
        };
        // 暂停时旧引擎任务已被取消，peer 计数不会再递减；对外统一显示 0。
        let peers = if state == TorrentState::Paused {
            0
        } else {
            engine_progress.as_ref().map_or(0, |p| p.peers_connected())
        };
        TorrentSummary {
            id: self.id,
            name: self.name.clone(),
            info_hash: self.info_hash.clone(),
            state: state.as_str(),
            total_bytes,
            downloaded_bytes,
            progress,
            down_bps: self.down_bps.load(Ordering::Relaxed),
            up_bps: self.up_bps.load(Ordering::Relaxed),
            peers,
            error: self.error_text(),
        }
    }

    /// 当前文件优先级快照（M13）。
    fn file_priorities(&self) -> Vec<FilePriority> {
        self.file_priorities
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// 替换文件优先级（M13；由 Session actor 在校验后调用）。
    fn set_file_priorities(&self, priorities: Vec<FilePriority>) {
        *self
            .file_priorities
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = priorities;
    }

    /// 记录每 torrent 限速（M14；字节/秒，0 = 不单独限制）。
    fn set_limits(&self, max_down_bps: u64, max_up_bps: u64) {
        self.max_down_bps.store(max_down_bps, Ordering::Relaxed);
        self.max_up_bps.store(max_up_bps, Ordering::Relaxed);
    }

    fn detail(&self) -> TorrentDetail {
        let priorities = self.file_priorities();
        TorrentDetail {
            summary: self.summary(),
            files: self
                .files
                .iter()
                .enumerate()
                .map(|(index, file)| FileDto {
                    path: file.path.join("/"),
                    length: file.length,
                    priority: priority_to_str(
                        priorities
                            .get(index)
                            .copied()
                            .unwrap_or(FilePriority::Normal),
                    ),
                })
                .collect(),
            max_down_bps: self.max_down_bps.load(Ordering::Relaxed),
            max_up_bps: self.max_up_bps.load(Ordering::Relaxed),
            out_dir: self.out_dir.display().to_string(),
            trackers: self.trackers.clone(),
            peer_list: self
                .peers
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .peers
                .clone(),
        }
    }
}

/// 会话广播的事件（SSE 的 `event` / `data` 两行）。
#[derive(Debug, Clone)]
struct SessionEvent {
    event: &'static str,
    data: String,
}

impl SessionEvent {
    /// 用可序列化的值构造事件；序列化失败时退化为 `null`（不会发生）。
    fn json<T: Serialize>(event: &'static str, value: &T) -> Self {
        let data = serde_json::to_string(value).unwrap_or_else(|_| "null".to_string());
        Self { event, data }
    }
}

/// 添加 torrent 的错误。
#[derive(Debug, Clone, PartialEq, Eq)]
enum AddError {
    /// 已存在相同 info_hash 的 torrent。
    Duplicate,
    /// Session 已关闭。
    Closed,
}

/// 删除 torrent 的错误。
#[derive(Debug, Clone, PartialEq, Eq)]
enum RemoveError {
    /// 指定 id 不存在。
    NotFound,
    /// Session 已关闭。
    Closed,
}

/// 暂停/恢复命令的错误。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ControlError {
    /// 指定 id 不存在。
    NotFound,
    /// 当前状态不允许该操作。
    InvalidState(TorrentState),
    /// Session 已关闭。
    Closed,
}

/// 更新文件选择/优先级的错误（M13）。
#[derive(Debug, Clone, PartialEq, Eq)]
enum SelectionError {
    /// 指定 id 不存在。
    NotFound,
    /// 当前状态不允许更新选择（`error`）。
    InvalidState(TorrentState),
    /// 请求内容不合法（长度不符或全部 `Skip`）。
    Invalid(String),
    /// Session 已关闭。
    Closed,
}

/// 更新限速的错误（M14）。
#[derive(Debug, Clone, PartialEq, Eq)]
enum LimitsError {
    /// 指定 id 不存在。
    NotFound,
    /// Session 已关闭。
    Closed,
}

/// Session actor 的命令（API 处理器经 mpsc 发送）。
enum SessionCommand {
    Add {
        metainfo: Box<Metainfo>,
        /// 原始 `.torrent` 字节（M27：启用状态目录时保存到 `<state-dir>/torrents/` 以供重启恢复；
        /// `None` 时该条目无法持久化恢复）。
        torrent_bytes: Option<Vec<u8>>,
        reply: oneshot::Sender<Result<TorrentSummary, AddError>>,
    },
    Remove {
        id: u64,
        delete_files: bool,
        reply: oneshot::Sender<Result<(), RemoveError>>,
    },
    Pause {
        id: u64,
        reply: oneshot::Sender<Result<TorrentDetail, ControlError>>,
    },
    Resume {
        id: u64,
        reply: oneshot::Sender<Result<TorrentDetail, ControlError>>,
    },
    SetFilePriorities {
        id: u64,
        priorities: Vec<FilePriority>,
        reply: oneshot::Sender<Result<TorrentDetail, SelectionError>>,
    },
    SetTorrentLimits {
        id: u64,
        max_down_bps: u64,
        max_up_bps: u64,
        reply: oneshot::Sender<Result<TorrentDetail, LimitsError>>,
    },
    /// 重新计算并提升可运行的 queued 条目（M15；并发上限更新后调用）。
    Reschedule {
        reply: oneshot::Sender<()>,
    },
    /// 把当前会话状态写入状态目录（M27；未启用状态目录时为无操作）。
    Persist {
        reply: oneshot::Sender<()>,
    },
    List {
        reply: oneshot::Sender<Vec<TorrentSummary>>,
    },
    Detail {
        id: u64,
        reply: oneshot::Sender<Option<TorrentDetail>>,
    },
    /// 查询全局传输统计（M28 适配：`GET /api/v1/transfer`）。
    Transfer {
        reply: oneshot::Sender<TransferInfo>,
    },
    Shutdown {
        reply: oneshot::Sender<()>,
    },
}

// ---------------------------------------------------------------------------
// 共享 BT 监听与入站路由（M12）
// ---------------------------------------------------------------------------

/// 某条入站连接（明文或已由调度器完成 MSE 路由阶段），经路由表投递给对应 torrent 的引擎。
type InboundSender = mpsc::Sender<InboundConnection>;

/// 共享 BT 监听的全局并发入站连接上限（M30 连接泛洪防护：超过后新连接直接关闭）。
const MAX_INBOUND_CONNECTIONS: usize = 256;

/// 入站连接并发计数（M30）：`try_acquire` 达到上限返回 `None`；guard drop 时归还计数。
#[derive(Clone)]
struct InboundLimiter {
    active: Arc<AtomicUsize>,
    limit: usize,
}

impl InboundLimiter {
    fn new(limit: usize) -> Self {
        Self {
            active: Arc::new(AtomicUsize::new(0)),
            limit,
        }
    }

    /// 尝试占用一个并发槽位；已达上限返回 `None`。
    fn try_acquire(&self) -> Option<InboundGuard> {
        let mut current = self.active.load(Ordering::Relaxed);
        loop {
            if current >= self.limit {
                return None;
            }
            match self.active.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    return Some(InboundGuard {
                        active: Arc::clone(&self.active),
                    });
                }
                Err(actual) => current = actual,
            }
        }
    }
}

/// 入站并发槽位守卫：drop 时归还计数。
struct InboundGuard {
    active: Arc<AtomicUsize>,
}

impl Drop for InboundGuard {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
    }
}

/// 共享 BT 监听的路由表：`info_hash → 对应 torrent 引擎的入站连接队列`。
#[derive(Clone)]
struct InboundRouter {
    routes: Arc<RwLock<HashMap<[u8; 20], InboundSender>>>,
}

impl InboundRouter {
    fn new() -> Self {
        Self {
            routes: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// 注册某个 info_hash 的入站队列（添加/恢复 torrent 时调用，覆盖旧路由）。
    fn register(&self, info_hash: [u8; 20], tx: InboundSender) {
        self.routes
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(info_hash, tx);
    }

    /// 注销某个 info_hash 的入站队列（暂停/删除/关闭时调用）：新连接将被立即关闭。
    fn unregister(&self, info_hash: &[u8; 20]) {
        self.routes
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(info_hash);
    }

    /// 查找 info_hash 对应的入站队列。
    fn route(&self, info_hash: &[u8; 20]) -> Option<InboundSender> {
        self.routes
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(info_hash)
            .cloned()
    }

    /// 按 MSE 解出的 `HASH('req2', info_hash)` 查找匹配的 torrent（M24 加密入站路由）。
    fn route_by_req2(&self, req2: &[u8; 20]) -> Option<([u8; 20], InboundSender)> {
        let routes = self
            .routes
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        routes
            .iter()
            .find(|(info_hash, _)| mse::req2_hash(info_hash) == *req2)
            .map(|(info_hash, tx)| (*info_hash, tx.clone()))
    }
}

/// 共享 BT 监听循环：accept 后把连接交给 [`dispatch_inbound`] 按 info_hash 路由。
async fn run_bt_listener(
    listener: InboundListener,
    router: InboundRouter,
    cancel: CancellationToken,
) {
    // M30：限制同时处理中的入站连接数（连接泛洪防护；超限连接直接关闭并释放）。
    let limiter = InboundLimiter::new(MAX_INBOUND_CONNECTIONS);
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            accepted = listener.accept() => match accepted {
                Ok((stream, addr)) => {
                    let Some(guard) = limiter.try_acquire() else {
                        tracing::debug!(peer = %addr, "入站连接数超过上限，关闭连接");
                        drop(stream);
                        continue;
                    };
                    let router = router.clone();
                    tokio::spawn(async move {
                        let _guard = guard;
                        dispatch_inbound(stream, addr, router).await;
                    });
                }
                Err(err) => tracing::debug!(error = %err, "BT 监听 accept 失败"),
            },
        }
    }
    tracing::debug!("共享 BT 监听已停止");
}

/// 窥视入站连接的首个 BT 握手，按 `info_hash` 路由到对应 torrent 的入站队列。
///
/// 先窥视前 20 字节：若是明文协议头（`\x13BitTorrent protocol`）则继续窥视完整 68 字节握手头，
/// 按其中 `info_hash` 路由（不消费字节，握手仍由 torrent 入站任务读取）；否则按 MSE/PE
/// 加密连接处理（M24）：读入 20 字节前缀后完成响应方路由阶段（DH 公钥交换、找同步哈希、
/// 解出 `HASH('req2', info_hash)`），匹配到 torrent 后把流与响应方状态投递给它的入站任务
/// 完成剩余握手。握手不完整/超时、协议非法、info_hash 未知或已释放时直接关闭连接。
async fn dispatch_inbound(mut stream: TcpStream, addr: SocketAddr, router: InboundRouter) {
    // 1. 窥视前 20 字节，区分明文协议头与 MSE（加密握手首字节是随机 DH 公钥）。
    let mut first = [0u8; 20];
    let prefix_ok = tokio::time::timeout(HANDSHAKE_TIMEOUT, peek_exact(&stream, &mut first)).await;
    if !matches!(prefix_ok, Ok(true)) {
        tracing::debug!(peer = %addr, "入站连接握手头读取失败或超时，关闭");
        return;
    }
    if first[0] == 19 && &first[1..20] == handshake::PROTOCOL.as_slice() {
        // 明文握手：继续窥视完整 68 字节（peek 不消费流，后续由入站任务重新读取）。
        let mut header = [0u8; handshake::HANDSHAKE_LEN];
        let full_ok =
            tokio::time::timeout(HANDSHAKE_TIMEOUT, peek_exact(&stream, &mut header)).await;
        if !matches!(full_ok, Ok(true)) {
            tracing::debug!(peer = %addr, "入站连接明文握手不完整或超时，关闭");
            return;
        }
        let mut info_hash = [0u8; 20];
        info_hash.copy_from_slice(&header[28..48]);
        match router.route(&info_hash) {
            Some(tx) => {
                // 有界队列（M30）：队列满时等待引擎消费（占用全局入站并发槽位，超限的新连接被拒）。
                if tx
                    .send(InboundConnection::plain(stream, addr))
                    .await
                    .is_err()
                {
                    tracing::debug!(peer = %addr, "入站连接投递失败（torrent 任务已结束）");
                }
            }
            None => tracing::debug!(peer = %addr, "未知 info_hash 的入站连接，关闭"),
        }
        return;
    }
    // 全零前缀既不是合法 MSE DH 公钥也不是明文协议头（例如全零非法握手），立即关闭。
    if first.iter().all(|&byte| byte == 0) {
        tracing::debug!(peer = %addr, "入站连接握手头非法，关闭");
        return;
    }
    // 2. MSE 加密连接：完成响应方路由阶段后按 req2 哈希匹配 torrent。
    let routed = tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
        stream.read_exact(&mut first).await?;
        let mut responder = mse::MseResponder::accept_public(&mut stream, &first).await?;
        let req2 = responder.read_obfuscated_req2(&mut stream).await?;
        Ok::<_, mse::MseError>((responder, req2))
    })
    .await;
    let (responder, req2) = match routed {
        Ok(Ok(value)) => value,
        _ => {
            tracing::debug!(peer = %addr, "入站连接 MSE 握手失败或超时，关闭");
            return;
        }
    };
    match router.route_by_req2(&req2) {
        Some((info_hash, tx)) => {
            let conn = InboundConnection {
                stream: btd_core::peer::conn::PeerIo::Tcp(stream),
                addr,
                mse: Some(InboundMse {
                    responder,
                    info_hash,
                }),
            };
            if tx.send(conn).await.is_err() {
                tracing::debug!(peer = %addr, "入站连接投递失败（torrent 任务已结束）");
            }
        }
        None => tracing::debug!(peer = %addr, "未知 info_hash 的加密入站连接，关闭"),
    }
}

/// 窥视并等待流中至少 `buf.len()` 字节（不消费）；超时/关闭由调用方处理。
async fn peek_exact(stream: &TcpStream, buf: &mut [u8]) -> bool {
    loop {
        match stream.peek(buf).await {
            Ok(0) | Err(_) => return false,
            Ok(n) if n >= buf.len() => return true,
            Ok(_) => {
                // peek 在数据不足时可能只填充一部分；稍等后重试（从头重新窥视到 buf）。
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }
    }
}

/// 会话级队列并发上限（M15）：0 = 不限。
#[derive(Debug)]
struct QueueLimits {
    max_active_downloads: AtomicU64,
    max_active_seeds: AtomicU64,
}

impl QueueLimits {
    fn new(max_active_downloads: u64, max_active_seeds: u64) -> Self {
        Self {
            max_active_downloads: AtomicU64::new(max_active_downloads),
            max_active_seeds: AtomicU64::new(max_active_seeds),
        }
    }

    fn max_active_downloads(&self) -> u64 {
        self.max_active_downloads.load(Ordering::Relaxed)
    }

    fn max_active_seeds(&self) -> u64 {
        self.max_active_seeds.load(Ordering::Relaxed)
    }

    fn set(&self, max_active_downloads: Option<u64>, max_active_seeds: Option<u64>) {
        if let Some(value) = max_active_downloads {
            self.max_active_downloads.store(value, Ordering::Relaxed);
        }
        if let Some(value) = max_active_seeds {
            self.max_active_seeds.store(value, Ordering::Relaxed);
        }
    }
}

/// 当前占用的并发槽位（M15）。
///
/// - 下载槽：处于 `verifying`/`downloading` 且未完成过的任务；
/// - 做种槽：`seeding`，或已完成任务（`entry.completed`）在重校验期间占用的槽位。
#[derive(Debug, Default, Clone, Copy)]
struct SlotUsage {
    downloads: u64,
    seeds: u64,
}

/// 计算除 `skip_id` 之外各条目的槽位占用。
fn current_slot_usage(entries: &BTreeMap<u64, Entry>, skip_id: Option<u64>) -> SlotUsage {
    let mut usage = SlotUsage::default();
    for (id, entry) in entries {
        if Some(*id) == skip_id {
            continue;
        }
        match entry.handle.state() {
            TorrentState::Verifying | TorrentState::Downloading => {
                if entry.completed {
                    usage.seeds += 1;
                } else {
                    usage.downloads += 1;
                }
            }
            TorrentState::Seeding => usage.seeds += 1,
            _ => {}
        }
    }
    usage
}

/// 给定任务类型（已完成 → 需要做种槽，否则需要下载槽）下是否还有空槽位。
fn slot_available(completed: bool, usage: SlotUsage, limits: &QueueLimits) -> bool {
    if completed {
        let max = limits.max_active_seeds();
        max == 0 || usage.seeds < max
    } else {
        let max = limits.max_active_downloads();
        max == 0 || usage.downloads < max
    }
}

/// 为条目启动后台任务（M15 统一入口：重置取消令牌、状态、入站队列与速度统计）。
///
/// 调用方必须已确认槽位可用（见 [`slot_available`]）。
fn start_entry_task(
    entry: &mut Entry,
    router: &InboundRouter,
    events: &broadcast::Sender<SessionEvent>,
    bt_port: u16,
) {
    entry.cancel = CancellationToken::new();
    entry.handle.set_state(TorrentState::Verifying);
    let (inbound_tx, inbound_rx) =
        mpsc::channel::<InboundConnection>(btd_core::engine::INBOUND_BACKLOG);
    router.register(entry.metainfo.info_hash, inbound_tx);
    entry.join = Some(spawn_torrent(
        &entry.handle,
        &entry.metainfo,
        &entry.config,
        &entry.cancel,
        events,
        inbound_rx,
        bt_port,
    ));
    entry.handle.down_bps.store(0, Ordering::Relaxed);
    entry.handle.up_bps.store(0, Ordering::Relaxed);
    entry.last_bytes = entry.handle.downloaded_bytes();
    entry.last_uploaded = entry.handle.uploaded_bytes();
    entry.last_instant = Instant::now();
}

/// 尝试启动一个 `queued` 条目；槽位不足时保持 `queued` 并返回 false。
fn try_start_entry(
    entry: &mut Entry,
    usage: SlotUsage,
    limits: &QueueLimits,
    router: &InboundRouter,
    events: &broadcast::Sender<SessionEvent>,
    bt_port: u16,
) -> bool {
    if entry.join.is_some() || entry.handle.state() != TorrentState::Queued {
        return false;
    }
    if !slot_available(entry.completed, usage, limits) {
        return false;
    }
    start_entry_task(entry, router, events, bt_port);
    tracing::info!(
        id = entry.handle.id,
        info_hash = %entry.handle.info_hash,
        completed = entry.completed,
        "queued torrent 开始运行"
    );
    true
}

/// 按 id 升序尽可能提升 `queued` 的条目（M15）；每启动一个后重新计算槽位占用。
fn promote_queued(
    entries: &mut BTreeMap<u64, Entry>,
    limits: &QueueLimits,
    router: &InboundRouter,
    events: &broadcast::Sender<SessionEvent>,
    bt_port: u16,
) {
    let ids: Vec<u64> = entries
        .iter()
        .filter(|(_, entry)| entry.handle.state() == TorrentState::Queued && entry.join.is_none())
        .map(|(id, _)| *id)
        .collect();
    for id in ids {
        let usage = current_slot_usage(entries, Some(id));
        if let Some(entry) = entries.get_mut(&id) {
            try_start_entry(entry, usage, limits, router, events, bt_port);
        }
    }
}

/// 会话入口（可 Clone 共享）：向 actor 任务发命令、订阅事件广播。
#[derive(Clone)]
struct Session {
    cmd_tx: mpsc::Sender<SessionCommand>,
    events: broadcast::Sender<SessionEvent>,
    default_out_dir: Arc<PathBuf>,
    /// 全局下载/上传限速桶（M14；跨全部 torrent 共享，可动态改速率）。
    global_down: Arc<RateLimiter>,
    global_up: Arc<RateLimiter>,
    /// 会话级队列并发上限（M15；与 actor 共享）。
    queue_limits: Arc<QueueLimits>,
    /// 共享 BT 监听的关闭令牌与任务句柄（关闭时等待监听退出，释放端口）。
    bt_cancel: CancellationToken,
    bt_task: Arc<Mutex<Option<JoinHandle<()>>>>,
    /// MSE 出站加密策略（M28 适配：magnet 元数据获取遵循 serve 的 `--encrypt`）。
    encryption: btd_core::mse::EncryptionPolicy,
    /// 共享 BT 监听实际端口（M28 适配：magnet announce 的 `port` 参数）。
    bt_port: u16,
    /// 出站 SOCKS5 代理（M28 适配：HTTP 下载 `.torrent` 链接经代理）。
    socks5: Option<btd_core::socks5::Socks5Proxy>,
    /// DHT 配置（M28 适配）：`Some` 时每个 torrent 与 magnet 元数据获取都会启动 DHT 节点
    /// （绑定随机 UDP 端口；bootstrap 已在启动时解析）。
    dht: Option<btd_core::dht::DhtConfig>,
}

/// Session actor 中的一个条目。
struct Entry {
    handle: Arc<TorrentHandle>,
    /// 解析后的元数据（恢复时重新启动引擎用）。
    metainfo: Arc<Metainfo>,
    /// 引擎配置（peer_id 在一次添加期间保持不变）。
    config: EngineConfig,
    /// 每 torrent 下载/上传限速桶（M14；与引擎共享同一个 `Arc`，可动态改速率）。
    download_limit: Arc<RateLimiter>,
    upload_limit: Arc<RateLimiter>,
    /// 当前后台任务的取消令牌（恢复时换成新的）。
    cancel: CancellationToken,
    /// 当前后台任务句柄；暂停、排队并等待结束后为 None。
    join: Option<JoinHandle<()>>,
    /// 是否已完成过下载（M15）：已完成任务重校验/做种占做种槽，否则占下载槽。
    completed: bool,
    /// 上次计算速度时的已校验字节数。
    last_bytes: u64,
    /// 上次计算速度时的已上传字节数。
    last_uploaded: u64,
    /// 上次计算速度的时刻。
    last_instant: Instant,
}

impl Session {
    /// 启动 Session actor 与共享 BT 监听（需要处于 tokio 运行时内）。
    ///
    /// `bt_listener` 已绑定；其端口用于向 tracker 通告并转发给各引擎。
    /// `seeding` 为 false 时（`--no-seed`）任务完成后停在 `done` 并停止做种。
    /// `max_down_bps`/`max_up_bps`/`max_active_downloads`/`max_active_seeds` 为全局限速与队列
    /// 并发上限的启动初值（`None` = 命令行与配置都未显式指定：启用状态目录时优先使用状态文件
    /// 保存值，否则为 0 = 不限；M27）。
    /// `ipv4_only`/`announce_ip`/`announce_port` 为网络选项（M18）。
    /// `state_dir` 为可选状态目录（M27）：`Some` 时创建目录、读取保存的会话状态并在 actor
    /// 启动时恢复 torrent 列表；`None` 时不读写任何状态文件（行为与旧版一致）。
    /// `dht_bootstrap`（M28 适配）：`None` 关闭 DHT；`Some(bootstrap 表达式列表)` 启用 DHT，
    /// 启动时用 `lookup_host` 解析域名（解析失败 warn 忽略），每个 torrent/magnet 各绑定随机 UDP 端口。
    #[allow(clippy::too_many_arguments)]
    async fn start(
        default_out_dir: PathBuf,
        bt_listener: InboundListener,
        seeding: bool,
        max_down_bps: Option<u64>,
        max_up_bps: Option<u64>,
        max_active_downloads: Option<u64>,
        max_active_seeds: Option<u64>,
        ipv4_only: bool,
        announce_ip: Option<IpAddr>,
        announce_port: Option<u16>,
        socks5: Option<btd_core::socks5::Socks5Proxy>,
        encryption: btd_core::mse::EncryptionPolicy,
        state_dir: Option<PathBuf>,
        dht_bootstrap: Option<Vec<String>>,
    ) -> anyhow::Result<Self> {
        let bt_port = bt_listener
            .local_addr()
            .context("获取 BT 监听地址失败")?
            .port();
        // M28 适配：DHT 配置（None = 关闭；Some = 启用）。bootstrap 表达式（域名或 IP:port）
        // 在此解析为 SocketAddr；解析失败的条目忽略（离线环境下 DHT 仍启动但不联网）。
        let dht = match dht_bootstrap {
            None => None,
            Some(entries) => {
                let mut bootstrap: Vec<SocketAddr> = Vec::new();
                for entry in entries {
                    match tokio::net::lookup_host(&entry).await {
                        Ok(addrs) => {
                            for addr in addrs {
                                // DHT 简化实现仅 IPv4：域名可能同时解析出 AAAA，IPv6 地址忽略。
                                if !addr.is_ipv4() {
                                    continue;
                                }
                                if !bootstrap.contains(&addr) {
                                    bootstrap.push(addr);
                                }
                            }
                        }
                        Err(err) => tracing::warn!(
                            bootstrap = %entry,
                            error = %err,
                            "DHT bootstrap 地址解析失败，已忽略"
                        ),
                    }
                }
                tracing::info!(bootstrap = ?bootstrap, "DHT 已启用（每任务随机 UDP 端口）");
                let mut config = btd_core::dht::DhtConfig::new(0);
                config.bootstrap = bootstrap;
                // M28 适配：公网 DHT 节点通常 <500 ms 响应；1 s 超时让不响应节点更快出局，
                // 并行迭代能在 20 s 的 DHT 查找预算内收敛到持有目标 info_hash 的节点。
                config.request_timeout = Duration::from_millis(1000);
                Some(config)
            }
        };
        let (cmd_tx, cmd_rx) = mpsc::channel(64);
        let (events, _) = broadcast::channel(256);
        let default_out_dir = Arc::new(default_out_dir);
        let router = InboundRouter::new();
        // M27：状态目录（可选）。启用时创建目录并读取会话状态；保存的全局设置只在命令行与
        // 配置文件都未显式指定时作为初值（CLI 显式 > 配置文件 > 状态文件 > 默认 0）。
        let store = match state_dir {
            Some(dir) => {
                let display = dir.display().to_string();
                let store = StateStore::new(dir);
                store
                    .ensure_dirs()
                    .with_context(|| format!("准备状态目录 {display} 失败"))?;
                Some(Arc::new(store))
            }
            None => None,
        };
        let saved = match &store {
            Some(store) => store.load_session(),
            None => PersistedState::default(),
        };
        let max_down_bps = max_down_bps.or(saved.settings.max_down_bps).unwrap_or(0);
        let max_up_bps = max_up_bps.or(saved.settings.max_up_bps).unwrap_or(0);
        let max_active_downloads = max_active_downloads
            .or(saved.settings.max_active_downloads)
            .unwrap_or(0);
        let max_active_seeds = max_active_seeds
            .or(saved.settings.max_active_seeds)
            .unwrap_or(0);
        let global_down = Arc::new(RateLimiter::new(max_down_bps));
        let global_up = Arc::new(RateLimiter::new(max_up_bps));
        let queue_limits = Arc::new(QueueLimits::new(max_active_downloads, max_active_seeds));
        let bt_cancel = CancellationToken::new();
        let bt_task = tokio::spawn(run_bt_listener(
            bt_listener,
            router.clone(),
            bt_cancel.clone(),
        ));
        // M28 适配：链接添加（magnet 策略/端口、HTTP .torrent 下载代理）需要这些配置的副本。
        let socks5_for_session = socks5.clone();
        tokio::spawn(session_actor(
            cmd_rx,
            events.clone(),
            Arc::clone(&default_out_dir),
            router,
            bt_port,
            seeding,
            Arc::clone(&global_down),
            Arc::clone(&global_up),
            Arc::clone(&queue_limits),
            ipv4_only,
            announce_ip,
            announce_port,
            socks5,
            encryption,
            store,
            saved,
            dht.clone(),
        ));
        Ok(Self {
            cmd_tx,
            events,
            default_out_dir,
            global_down,
            global_up,
            queue_limits,
            bt_cancel,
            bt_task: Arc::new(Mutex::new(Some(bt_task))),
            encryption,
            bt_port,
            socks5: socks5_for_session,
            dht,
        })
    }

    /// 当前会话信息（版本、默认目录、全局限速与队列并发上限）。
    fn info(&self) -> SessionInfo {
        SessionInfo {
            version: env!("CARGO_PKG_VERSION"),
            default_out_dir: self.default_out_dir.display().to_string(),
            max_down_bps: self.global_down.rate(),
            max_up_bps: self.global_up.rate(),
            max_active_downloads: self.queue_limits.max_active_downloads(),
            max_active_seeds: self.queue_limits.max_active_seeds(),
        }
    }

    /// 动态更新队列并发上限（M15）并让 actor 立即重排 queued 任务。
    async fn set_queue_limits(
        &self,
        max_active_downloads: Option<u64>,
        max_active_seeds: Option<u64>,
    ) {
        self.queue_limits
            .set(max_active_downloads, max_active_seeds);
        let (reply, rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(SessionCommand::Reschedule { reply })
            .await
            .is_ok()
        {
            let _ = rx.await;
        }
    }

    /// 订阅会话事件（SSE 使用）。
    fn subscribe(&self) -> broadcast::Receiver<SessionEvent> {
        self.events.subscribe()
    }

    /// 添加 torrent：成功返回新摘要；重复 info_hash 返回 [`AddError::Duplicate`]。
    ///
    /// `torrent_bytes` 为原始 `.torrent` 字节（M27：启用状态目录时保存到
    /// `<state-dir>/torrents/` 以便重启恢复；`None` 时该条目无法持久化恢复）。
    async fn add(
        &self,
        metainfo: Metainfo,
        torrent_bytes: Option<Vec<u8>>,
    ) -> Result<TorrentSummary, AddError> {
        let (reply, rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(SessionCommand::Add {
                metainfo: Box::new(metainfo),
                torrent_bytes,
                reply,
            })
            .await
            .is_err()
        {
            return Err(AddError::Closed);
        }
        rx.await.unwrap_or(Err(AddError::Closed))
    }

    /// 删除 torrent：取消并等待任务结束后，可选删除其文件。
    async fn remove(&self, id: u64, delete_files: bool) -> Result<(), RemoveError> {
        let (reply, rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(SessionCommand::Remove {
                id,
                delete_files,
                reply,
            })
            .await
            .is_err()
        {
            return Err(RemoveError::Closed);
        }
        rx.await.unwrap_or(Err(RemoveError::Closed))
    }

    /// 暂停 torrent：取消并等待当前任务结束后返回详情（对已暂停的幂等）。
    async fn pause(&self, id: u64) -> Result<TorrentDetail, ControlError> {
        let (reply, rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(SessionCommand::Pause { id, reply })
            .await
            .is_err()
        {
            return Err(ControlError::Closed);
        }
        rx.await.unwrap_or(Err(ControlError::Closed))
    }

    /// 恢复已暂停的 torrent：重新启动任务（会重校验已有数据）并返回详情。
    async fn resume(&self, id: u64) -> Result<TorrentDetail, ControlError> {
        let (reply, rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(SessionCommand::Resume { id, reply })
            .await
            .is_err()
        {
            return Err(ControlError::Closed);
        }
        rx.await.unwrap_or(Err(ControlError::Closed))
    }

    /// 更新文件选择/优先级（M13）：`paused` 只保存，其余活动状态重启任务以应用新选择。
    async fn set_file_priorities(
        &self,
        id: u64,
        priorities: Vec<FilePriority>,
    ) -> Result<TorrentDetail, SelectionError> {
        let (reply, rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(SessionCommand::SetFilePriorities {
                id,
                priorities,
                reply,
            })
            .await
            .is_err()
        {
            return Err(SelectionError::Closed);
        }
        rx.await.unwrap_or(Err(SelectionError::Closed))
    }

    /// 动态更新每 torrent 限速（M14；不重启任务），返回更新后的详情。
    async fn set_torrent_limits(
        &self,
        id: u64,
        max_down_bps: u64,
        max_up_bps: u64,
    ) -> Result<TorrentDetail, LimitsError> {
        let (reply, rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(SessionCommand::SetTorrentLimits {
                id,
                max_down_bps,
                max_up_bps,
                reply,
            })
            .await
            .is_err()
        {
            return Err(LimitsError::Closed);
        }
        rx.await.unwrap_or(Err(LimitsError::Closed))
    }

    /// 把当前会话状态写入状态目录（M27；未启用状态目录时为无操作）。
    async fn persist(&self) {
        let (reply, rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(SessionCommand::Persist { reply })
            .await
            .is_ok()
        {
            let _ = rx.await;
        }
    }

    /// 查询全局传输统计（M28 适配：`GET /api/v1/transfer`）。
    async fn transfer(&self) -> TransferInfo {
        let (reply, rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(SessionCommand::Transfer { reply })
            .await
            .is_err()
        {
            return TransferInfo::default();
        }
        rx.await.unwrap_or_default()
    }

    /// 全部 torrent 摘要（按 id 升序）。
    async fn list(&self) -> Vec<TorrentSummary> {
        let (reply, rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(SessionCommand::List { reply })
            .await
            .is_err()
        {
            return Vec::new();
        }
        rx.await.unwrap_or_default()
    }

    /// 单个 torrent 详情。
    async fn detail(&self, id: u64) -> Option<TorrentDetail> {
        let (reply, rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(SessionCommand::Detail { id, reply })
            .await
            .is_err()
        {
            return None;
        }
        rx.await.ok().flatten()
    }

    /// 关闭会话：取消并等待全部 torrent 任务与共享 BT 监听结束（释放端口）。
    async fn shutdown(&self) {
        let (reply, rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(SessionCommand::Shutdown { reply })
            .await
            .is_ok()
        {
            let _ = rx.await;
        }
        self.bt_cancel.cancel();
        // 先取出句柄再 await，避免 MutexGuard 跨 await 导致 future 不是 Send。
        let task = self
            .bt_task
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(task) = task {
            let _ = task.await;
        }
    }
}

/// 构造单个 torrent 的引擎配置（添加与恢复共用；M27）。
///
/// `file_priorities` 为空表示全部 `Normal`；`resume_dir` 为 `Some` 时 fastresume 缓存写到
/// 状态目录的 `fastresume/`（`None` 保持 M17 的 `<out_dir>` 隐藏文件）。
#[allow(clippy::too_many_arguments)]
fn make_engine_config(
    seeding: bool,
    ipv4_only: bool,
    announce_ip: Option<IpAddr>,
    announce_port: Option<u16>,
    socks5: &Option<btd_core::socks5::Socks5Proxy>,
    encryption: btd_core::mse::EncryptionPolicy,
    file_priorities: Vec<FilePriority>,
    resume_dir: Option<PathBuf>,
    download_limit: &Arc<RateLimiter>,
    upload_limit: &Arc<RateLimiter>,
    global_download: &Arc<RateLimiter>,
    global_upload: &Arc<RateLimiter>,
    dht: &Option<btd_core::dht::DhtConfig>,
) -> EngineConfig {
    EngineConfig {
        // 每个 torrent 使用一次性随机 peer_id。
        peer_id: btd_core::tracker::generate_peer_id(),
        seed_after_complete: seeding,
        ipv4_only,
        announce_ip,
        announce_port,
        socks5: socks5.clone(),
        encryption,
        file_priorities,
        rate_limits: RateLimitHandles {
            download: Some(Arc::clone(download_limit)),
            upload: Some(Arc::clone(upload_limit)),
            global_download: Some(Arc::clone(global_download)),
            global_upload: Some(Arc::clone(global_upload)),
        },
        resume_dir,
        // M28 适配：每个 torrent 启动 DHT 节点（随机 UDP 端口；bootstrap 已在启动时解析）。
        dht: dht.clone(),
        ..EngineConfig::default()
    }
}

/// 从状态目录恢复一个 torrent 条目（M27）。
///
/// 校验 `info_hash`（40 位 hex）、读取并解析保存的 `.torrent`、核对哈希一致；优先级解析失败/
/// 长度不符/全 `skip` 时回退为全部 `Normal` 并 warn。元数据缺失或非法时记录 warn 并返回
/// `None`（调用方跳过该条目）。`paused` 条目恢复为 `paused` 状态（不自动启动）。
#[allow(clippy::too_many_arguments)]
fn restore_entry(
    persisted: &PersistedTorrent,
    store: &StateStore,
    default_out_dir: &Path,
    seeding: bool,
    ipv4_only: bool,
    announce_ip: Option<IpAddr>,
    announce_port: Option<u16>,
    socks5: &Option<btd_core::socks5::Socks5Proxy>,
    encryption: btd_core::mse::EncryptionPolicy,
    global_download: &Arc<RateLimiter>,
    global_upload: &Arc<RateLimiter>,
    dht: &Option<btd_core::dht::DhtConfig>,
) -> Option<Entry> {
    let info_hash = persisted.info_hash.clone();
    if !is_valid_info_hash_hex(&info_hash) {
        tracing::warn!(id = persisted.id, info_hash = %info_hash, "状态条目的 info_hash 非法，已跳过");
        return None;
    }
    let Some(bytes) = store.load_torrent(&info_hash) else {
        tracing::warn!(id = persisted.id, info_hash = %info_hash, "状态条目缺少保存的 .torrent，已跳过");
        return None;
    };
    let metainfo = match metainfo::from_bytes(&bytes) {
        Ok(metainfo) => metainfo,
        Err(err) => {
            tracing::warn!(id = persisted.id, info_hash = %info_hash, error = %err, "状态条目的 .torrent 解析失败，已跳过");
            return None;
        }
    };
    if !crate::hex_lower(&metainfo.info_hash).eq_ignore_ascii_case(&info_hash) {
        tracing::warn!(id = persisted.id, info_hash = %info_hash, "状态条目的 .torrent 哈希不匹配，已跳过");
        return None;
    }
    // 文件优先级：解析字符串；长度不符/含非法值/全 skip 时回退为全部 Normal（保持 API 约束）。
    let parsed: Option<Vec<FilePriority>> = persisted
        .file_priorities
        .iter()
        .map(|text| parse_priority(text))
        .collect();
    let priorities = match parsed {
        Some(priorities)
            if priorities.len() == metainfo.files.len()
                && priorities
                    .iter()
                    .any(|priority| *priority != FilePriority::Skip) =>
        {
            priorities
        }
        _ => {
            if !persisted.file_priorities.is_empty() {
                tracing::warn!(
                    id = persisted.id,
                    info_hash = %info_hash,
                    "状态条目的文件优先级无效，回退为全部 normal"
                );
            }
            vec![FilePriority::Normal; metainfo.files.len()]
        }
    };
    let id = persisted.id;
    let handle = Arc::new(TorrentHandle::new(
        id,
        &metainfo,
        info_hash,
        default_out_dir.to_path_buf(),
    ));
    handle.set_limits(persisted.max_down_bps, persisted.max_up_bps);
    if persisted.paused {
        handle.set_state(TorrentState::Paused);
    }
    let download_limit = Arc::new(RateLimiter::new(persisted.max_down_bps));
    let upload_limit = Arc::new(RateLimiter::new(persisted.max_up_bps));
    let config = make_engine_config(
        seeding,
        ipv4_only,
        announce_ip,
        announce_port,
        socks5,
        encryption,
        priorities,
        Some(store.fastresume_dir()),
        &download_limit,
        &upload_limit,
        global_download,
        global_upload,
        dht,
    );
    handle.set_file_priorities(config.file_priorities.clone());
    Some(Entry {
        handle,
        metainfo: Arc::new(metainfo),
        config,
        download_limit,
        upload_limit,
        cancel: CancellationToken::new(),
        join: None,
        completed: persisted.completed,
        last_bytes: 0,
        last_uploaded: 0,
        last_instant: Instant::now(),
    })
}

/// 构造当前会话的持久化快照（M27）。
///
/// `completed` 记录 `entry.completed || state ∈ {done, seeding}`（已完成过下载，重启后占做种槽）；
/// `paused` 记录当前是否处于 `paused`；活动运行态（verifying/downloading/queued/error）不保存，
/// 重启后由引擎重新推导。
fn snapshot_persisted(
    entries: &BTreeMap<u64, Entry>,
    next_id: u64,
    global_download: &RateLimiter,
    global_upload: &RateLimiter,
    queue_limits: &QueueLimits,
) -> PersistedState {
    PersistedState {
        version: STATE_VERSION,
        next_id,
        settings: crate::state::PersistedSettings {
            max_down_bps: Some(global_download.rate()),
            max_up_bps: Some(global_upload.rate()),
            max_active_downloads: Some(queue_limits.max_active_downloads()),
            max_active_seeds: Some(queue_limits.max_active_seeds()),
        },
        torrents: entries
            .values()
            .map(|entry| {
                let state = entry.handle.state();
                PersistedTorrent {
                    id: entry.handle.id,
                    info_hash: entry.handle.info_hash.clone(),
                    file_priorities: entry
                        .handle
                        .file_priorities()
                        .iter()
                        .map(|priority| priority_to_str(*priority).to_string())
                        .collect(),
                    max_down_bps: entry.download_limit.rate(),
                    max_up_bps: entry.upload_limit.rate(),
                    paused: state == TorrentState::Paused,
                    completed: entry.completed
                        || matches!(state, TorrentState::Done | TorrentState::Seeding),
                }
            })
            .collect(),
    }
}

/// 汇总当前会话的全局传输统计（M28 适配：`GET /api/v1/transfer` 与 SSE `transfer` 事件共用）。
fn transfer_info(
    entries: &BTreeMap<u64, Entry>,
    global_download: &RateLimiter,
    global_upload: &RateLimiter,
    queue_limits: &QueueLimits,
) -> TransferInfo {
    let mut info = TransferInfo {
        max_down_bps: global_download.rate(),
        max_up_bps: global_upload.rate(),
        max_active_downloads: queue_limits.max_active_downloads(),
        max_active_seeds: queue_limits.max_active_seeds(),
        ..TransferInfo::default()
    };
    for entry in entries.values() {
        let summary = entry.handle.summary();
        info.down_bps = info.down_bps.saturating_add(summary.down_bps);
        info.up_bps = info.up_bps.saturating_add(summary.up_bps);
        info.connections = info.connections.saturating_add(summary.peers as u64);
        info.downloaded_bytes = info
            .downloaded_bytes
            .saturating_add(summary.downloaded_bytes);
        info.uploaded_bytes = info
            .uploaded_bytes
            .saturating_add(entry.handle.uploaded_bytes());
        info.counts.all += 1;
        match entry.handle.state() {
            TorrentState::Queued => info.counts.queued += 1,
            TorrentState::Verifying => info.counts.verifying += 1,
            TorrentState::Downloading => info.counts.downloading += 1,
            TorrentState::Paused => info.counts.paused += 1,
            TorrentState::Done => info.counts.done += 1,
            TorrentState::Seeding => info.counts.seeding += 1,
            TorrentState::Error => info.counts.error += 1,
        }
    }
    info
}

/// 把当前会话状态原子写入状态目录（M27）；未启用状态目录时为无操作，写失败仅记录 warn。
fn persist_state(
    store: &Option<Arc<StateStore>>,
    entries: &BTreeMap<u64, Entry>,
    next_id: u64,
    global_download: &RateLimiter,
    global_upload: &RateLimiter,
    queue_limits: &QueueLimits,
) {
    let Some(store) = store else {
        return;
    };
    let state = snapshot_persisted(
        entries,
        next_id,
        global_download,
        global_upload,
        queue_limits,
    );
    if let Err(err) = store.save_session(&state) {
        tracing::warn!(error = %err, "写入会话状态失败");
    }
}

/// Session actor 主循环：串行处理命令，并每秒计算速度、检测下载完成、广播快照。
///
/// M27：启用状态目录（`store = Some`）时，actor 启动前按 `saved` 恢复 torrent 列表与状态
/// （`paused` 保持暂停，其余条目进入 `queued` 后按槽位提升），并在各状态变更点调用
/// `persist_state` 原子写入状态文件。
#[allow(clippy::too_many_arguments)]
async fn session_actor(
    mut cmd_rx: mpsc::Receiver<SessionCommand>,
    events: broadcast::Sender<SessionEvent>,
    default_out_dir: Arc<PathBuf>,
    router: InboundRouter,
    bt_port: u16,
    seeding: bool,
    global_download: Arc<RateLimiter>,
    global_upload: Arc<RateLimiter>,
    queue_limits: Arc<QueueLimits>,
    ipv4_only: bool,
    announce_ip: Option<IpAddr>,
    announce_port: Option<u16>,
    socks5: Option<btd_core::socks5::Socks5Proxy>,
    encryption: btd_core::mse::EncryptionPolicy,
    store: Option<Arc<StateStore>>,
    saved: PersistedState,
    dht: Option<btd_core::dht::DhtConfig>,
) {
    let mut entries: BTreeMap<u64, Entry> = BTreeMap::new();
    let mut next_id: u64 = saved.next_id.max(1);
    // M27：恢复保存的 torrent 列表（仅启用状态目录时）。非法条目跳过；若有跳过则立刻重写状态。
    if let Some(state_store) = &store {
        let mut skipped = false;
        for persisted in &saved.torrents {
            // id 0 / u64::MAX 为非法值（后者会导致 next_id 溢出）；重复 id 也跳过。
            if persisted.id == 0 || persisted.id == u64::MAX || entries.contains_key(&persisted.id)
            {
                skipped = true;
                tracing::warn!(
                    id = persisted.id,
                    info_hash = %persisted.info_hash,
                    "状态文件中的 torrent 条目 id 非法或重复，已跳过"
                );
                continue;
            }
            match restore_entry(
                persisted,
                state_store,
                default_out_dir.as_path(),
                seeding,
                ipv4_only,
                announce_ip,
                announce_port,
                &socks5,
                encryption,
                &global_download,
                &global_upload,
                &dht,
            ) {
                Some(entry) => {
                    next_id = next_id.max(entry.handle.id.saturating_add(1));
                    entries.insert(entry.handle.id, entry);
                }
                None => skipped = true,
            }
        }
        if skipped {
            persist_state(
                &store,
                &entries,
                next_id,
                &global_download,
                &global_upload,
                &queue_limits,
            );
        }
        if !entries.is_empty() {
            tracing::info!(count = entries.len(), "已从状态目录恢复 torrent 列表");
        }
        promote_queued(&mut entries, &queue_limits, &router, &events, bt_port);
    }
    let mut ticker = tokio::time::interval(SNAPSHOT_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticker.tick().await; // 第一次立即触发，跳过

    loop {
        tokio::select! {
            biased;
            cmd = cmd_rx.recv() => {
                let Some(cmd) = cmd else { break; };
                match cmd {
                    SessionCommand::Add { metainfo, torrent_bytes, reply } => {
                        let metainfo = *metainfo;
                        let info_hash = crate::hex_lower(&metainfo.info_hash);
                        if entries.values().any(|entry| entry.handle.info_hash == info_hash) {
                            let _ = reply.send(Err(AddError::Duplicate));
                            continue;
                        }
                        let id = next_id;
                        next_id = next_id.saturating_add(1);
                        let handle = Arc::new(TorrentHandle::new(
                            id,
                            &metainfo,
                            info_hash.clone(),
                            default_out_dir.as_ref().clone(),
                        ));
                        let metainfo = Arc::new(metainfo);
                        // 每 torrent 限速桶（M14）：初值 0（不单独限制），可由 API 动态改速率。
                        let download_limit = Arc::new(RateLimiter::new(0));
                        let upload_limit = Arc::new(RateLimiter::new(0));
                        // 每个 torrent 使用一次性随机 peer_id；默认在下载完成后保持做种（M12），
                        // `--no-seed` 时改为完成后停在 `done`。M27：启用状态目录时 fastresume 缓存
                        // 统一写到 `<state-dir>/fastresume/`。
                        let config = make_engine_config(
                            seeding,
                            ipv4_only,
                            announce_ip,
                            announce_port,
                            &socks5,
                            encryption,
                            Vec::new(),
                            store.as_ref().map(|state_store| state_store.fastresume_dir()),
                            &download_limit,
                            &upload_limit,
                            &global_download,
                            &global_upload,
                            &dht,
                        );
                        entries.insert(
                            id,
                            Entry {
                                handle,
                                metainfo,
                                config,
                                download_limit,
                                upload_limit,
                                cancel: CancellationToken::new(),
                                join: None,
                                completed: false,
                                last_bytes: 0,
                                last_uploaded: 0,
                                last_instant: Instant::now(),
                            },
                        );
                        // M15：槽位可用才立即启动，否则保持 queued 等待调度。
                        let usage = current_slot_usage(&entries, Some(id));
                        let summary = if let Some(entry) = entries.get_mut(&id) {
                            try_start_entry(entry, usage, &queue_limits, &router, &events, bt_port);
                            entry.handle.summary()
                        } else {
                            let _ = reply.send(Err(AddError::Closed));
                            continue;
                        };
                        tracing::info!(id, info_hash = %info_hash, state = summary.state, "torrent 已添加");
                        // M27：启用状态目录时保存原始 .torrent 字节并原子写入会话状态。
                        if let Some(state_store) = &store {
                            match &torrent_bytes {
                                Some(bytes) => {
                                    if let Err(err) = state_store.save_torrent(&info_hash, bytes) {
                                        tracing::warn!(
                                            id,
                                            info_hash = %info_hash,
                                            error = %err,
                                            "保存 .torrent 到状态目录失败"
                                        );
                                    }
                                }
                                None => tracing::warn!(
                                    id,
                                    info_hash = %info_hash,
                                    "未提供原始 .torrent 字节，重启后无法恢复该 torrent"
                                ),
                            }
                            persist_state(
                                &store,
                                &entries,
                                next_id,
                                &global_download,
                                &global_upload,
                                &queue_limits,
                            );
                        }
                        let _ = events.send(SessionEvent::json("added", &summary));
                        let _ = reply.send(Ok(summary));
                    }
                    SessionCommand::Remove { id, delete_files, reply } => {
                        let Some(mut entry) = entries.remove(&id) else {
                            let _ = reply.send(Err(RemoveError::NotFound));
                            continue;
                        };
                        router.unregister(&entry.metainfo.info_hash);
                        entry.cancel.cancel();
                        if let Some(join) = entry.join.take() {
                            let _ = tokio::time::timeout(TASK_STOP_TIMEOUT, join).await;
                        }
                        if delete_files {
                            delete_torrent_files(&entry.handle).await;
                        }
                        tracing::info!(id, info_hash = %entry.handle.info_hash, "torrent 已移除");
                        // M27：清理状态目录中该 torrent 的 .torrent 与 fastresume 文件并写入状态。
                        if let Some(state_store) = &store {
                            state_store.remove_torrent_files(&entry.handle.info_hash);
                            persist_state(
                                &store,
                                &entries,
                                next_id,
                                &global_download,
                                &global_upload,
                                &queue_limits,
                            );
                        }
                        let _ = events.send(SessionEvent::json("removed", &serde_json::json!({ "id": id })));
                        let _ = reply.send(Ok(()));
                        promote_queued(&mut entries, &queue_limits, &router, &events, bt_port);
                    }
                    SessionCommand::Pause { id, reply } => {
                        let Some(entry) = entries.get_mut(&id) else {
                            let _ = reply.send(Err(ControlError::NotFound));
                            continue;
                        };
                        let state = entry.handle.state();
                        let mut changed = false;
                        match state {
                            TorrentState::Paused => {
                                // 幂等：已在暂停状态，不重复发事件。
                                let _ = reply.send(Ok(entry.handle.detail()));
                            }
                            TorrentState::Done | TorrentState::Error => {
                                let _ = reply.send(Err(ControlError::InvalidState(state)));
                            }
                            TorrentState::Queued
                            | TorrentState::Verifying
                            | TorrentState::Downloading
                            | TorrentState::Seeding => {
                                // 先注销入站路由并写入受保护的 paused 状态再取消任务，
                                // 旧任务随后退出时不会覆盖。
                                router.unregister(&entry.metainfo.info_hash);
                                entry.handle.set_state(TorrentState::Paused);
                                entry.cancel.cancel();
                                if let Some(join) = entry.join.take() {
                                    let _ = tokio::time::timeout(TASK_STOP_TIMEOUT, join).await;
                                }
                                entry.handle.down_bps.store(0, Ordering::Relaxed);
                                entry.handle.up_bps.store(0, Ordering::Relaxed);
                                entry.last_bytes = entry.handle.downloaded_bytes();
                                entry.last_uploaded = entry.handle.uploaded_bytes();
                                entry.last_instant = Instant::now();
                                tracing::info!(id, info_hash = %entry.handle.info_hash, "torrent 已暂停");
                                let summary = entry.handle.summary();
                                let _ = events.send(SessionEvent::json("paused", &summary));
                                let _ = reply.send(Ok(entry.handle.detail()));
                                changed = true;
                            }
                        }
                        promote_queued(&mut entries, &queue_limits, &router, &events, bt_port);
                        if changed {
                            persist_state(
                                &store,
                                &entries,
                                next_id,
                                &global_download,
                                &global_upload,
                                &queue_limits,
                            );
                        }
                    }
                    SessionCommand::Resume { id, reply } => {
                        let Some(state) = entries.get(&id).map(|entry| entry.handle.state())
                        else {
                            let _ = reply.send(Err(ControlError::NotFound));
                            continue;
                        };
                        if state != TorrentState::Paused {
                            let _ = reply.send(Err(ControlError::InvalidState(state)));
                            continue;
                        }
                        let usage = current_slot_usage(&entries, Some(id));
                        let Some(entry) = entries.get_mut(&id) else {
                            let _ = reply.send(Err(ControlError::NotFound));
                            continue;
                        };
                        if slot_available(entry.completed, usage, &queue_limits) {
                            start_entry_task(entry, &router, &events, bt_port);
                            tracing::info!(id, info_hash = %entry.handle.info_hash, "torrent 已恢复");
                        } else {
                            // 槽位已满（M15）：转为 queued，等待槽位释放后提升。
                            entry.handle.set_state(TorrentState::Queued);
                            tracing::info!(
                                id,
                                info_hash = %entry.handle.info_hash,
                                completed = entry.completed,
                                "torrent 已恢复但进入排队"
                            );
                        }
                        let summary = entry.handle.summary();
                        let _ = events.send(SessionEvent::json("resumed", &summary));
                        let _ = reply.send(Ok(entry.handle.detail()));
                        persist_state(
                            &store,
                            &entries,
                            next_id,
                            &global_download,
                            &global_upload,
                            &queue_limits,
                        );
                    }
                    SessionCommand::SetFilePriorities { id, priorities, reply } => {
                        let Some((expected, state)) = entries
                            .get(&id)
                            .map(|entry| (entry.metainfo.files.len(), entry.handle.state()))
                        else {
                            let _ = reply.send(Err(SelectionError::NotFound));
                            continue;
                        };
                        if priorities.len() != expected {
                            let _ = reply.send(Err(SelectionError::Invalid(format!(
                                "priorities 长度 {} 与文件数 {expected} 不符",
                                priorities.len()
                            ))));
                            continue;
                        }
                        if priorities.iter().all(|p| *p == FilePriority::Skip) {
                            let _ = reply.send(Err(SelectionError::Invalid(
                                "至少保留一个非跳过文件".to_string(),
                            )));
                            continue;
                        }
                        if state == TorrentState::Error {
                            let _ = reply.send(Err(SelectionError::InvalidState(state)));
                            continue;
                        }
                        if state == TorrentState::Paused {
                            // 暂停中只保存，恢复时生效。
                            if let Some(entry) = entries.get_mut(&id) {
                                entry.config.file_priorities = priorities.clone();
                                entry.handle.set_file_priorities(priorities);
                                let _ = reply.send(Ok(entry.handle.detail()));
                            }
                            persist_state(
                                &store,
                                &entries,
                                next_id,
                                &global_download,
                                &global_upload,
                                &queue_limits,
                            );
                            continue;
                        }
                        // 取消当前任务（保留已落盘数据），并把任务放回 queued 再按槽位重新启动或排队。
                        let old_join = if let Some(entry) = entries.get_mut(&id) {
                            entry.config.file_priorities = priorities.clone();
                            entry.handle.set_file_priorities(priorities);
                            // 选择变更后需要重校验 needed piece：重置完成标记（占下载槽）。
                            entry.completed = false;
                            router.unregister(&entry.metainfo.info_hash);
                            entry.cancel.cancel();
                            entry.handle.set_state(TorrentState::Queued);
                            entry.handle.down_bps.store(0, Ordering::Relaxed);
                            entry.handle.up_bps.store(0, Ordering::Relaxed);
                            entry.last_bytes = entry.handle.downloaded_bytes();
                            entry.last_uploaded = entry.handle.uploaded_bytes();
                            entry.last_instant = Instant::now();
                            entry.join.take()
                        } else {
                            let _ = reply.send(Err(SelectionError::NotFound));
                            continue;
                        };
                        if let Some(join) = old_join {
                            let _ = tokio::time::timeout(TASK_STOP_TIMEOUT, join).await;
                        }
                        let usage = current_slot_usage(&entries, Some(id));
                        let detail = if let Some(entry) = entries.get_mut(&id) {
                            if slot_available(false, usage, &queue_limits) {
                                start_entry_task(entry, &router, &events, bt_port);
                                tracing::info!(
                                    id,
                                    info_hash = %entry.handle.info_hash,
                                    "已更新文件选择并重启任务"
                                );
                            } else {
                                tracing::info!(
                                    id,
                                    info_hash = %entry.handle.info_hash,
                                    "已更新文件选择，任务进入排队"
                                );
                            }
                            entry.handle.detail()
                        } else {
                            let _ = reply.send(Err(SelectionError::NotFound));
                            continue;
                        };
                        let _ = reply.send(Ok(detail));
                        promote_queued(&mut entries, &queue_limits, &router, &events, bt_port);
                        persist_state(
                            &store,
                            &entries,
                            next_id,
                            &global_download,
                            &global_upload,
                            &queue_limits,
                        );
                    }
                    SessionCommand::SetTorrentLimits {
                        id,
                        max_down_bps,
                        max_up_bps,
                        reply,
                    } => {
                        let Some(entry) = entries.get(&id) else {
                            let _ = reply.send(Err(LimitsError::NotFound));
                            continue;
                        };
                        // 直接改共享令牌桶速率（M14）：不重启任务、不改变状态。
                        entry.download_limit.set_rate(max_down_bps);
                        entry.upload_limit.set_rate(max_up_bps);
                        entry.handle.set_limits(max_down_bps, max_up_bps);
                        tracing::info!(
                            id,
                            info_hash = %entry.handle.info_hash,
                            max_down_bps,
                            max_up_bps,
                            "已更新 torrent 限速"
                        );
                        let _ = reply.send(Ok(entry.handle.detail()));
                        persist_state(
                            &store,
                            &entries,
                            next_id,
                            &global_download,
                            &global_upload,
                            &queue_limits,
                        );
                    }
                    SessionCommand::Reschedule { reply } => {
                        promote_queued(&mut entries, &queue_limits, &router, &events, bt_port);
                        let _ = reply.send(());
                    }
                    SessionCommand::Persist { reply } => {
                        persist_state(
                            &store,
                            &entries,
                            next_id,
                            &global_download,
                            &global_upload,
                            &queue_limits,
                        );
                        let _ = reply.send(());
                    }
                    SessionCommand::Transfer { reply } => {
                        let info = transfer_info(
                            &entries,
                            &global_download,
                            &global_upload,
                            &queue_limits,
                        );
                        let _ = reply.send(info);
                    }
                    SessionCommand::List { reply } => {
                        let list: Vec<TorrentSummary> =
                            entries.values().map(|entry| entry.handle.summary()).collect();
                        let _ = reply.send(list);
                    }
                    SessionCommand::Detail { id, reply } => {
                        let detail = entries.get(&id).map(|entry| entry.handle.detail());
                        let _ = reply.send(detail);
                    }
                    SessionCommand::Shutdown { reply } => {
                        for entry in entries.values() {
                            router.unregister(&entry.metainfo.info_hash);
                            entry.cancel.cancel();
                        }
                        // M27：关闭前再保存一次状态（记录最新的 paused/completed/选择/限速等）。
                        persist_state(
                            &store,
                            &entries,
                            next_id,
                            &global_download,
                            &global_upload,
                            &queue_limits,
                        );
                        let drained = std::mem::take(&mut entries);
                        for (_, mut entry) in drained {
                            if let Some(join) = entry.join.take() {
                                let _ = tokio::time::timeout(TASK_STOP_TIMEOUT, join).await;
                            }
                        }
                        let _ = reply.send(());
                        break;
                    }
                }
            }
            _ = ticker.tick() => {
                let now = Instant::now();
                // 1) 下载完成检测（M12 + M15）：开启做种时引擎完成下载后不返回，校验收齐全部
                //    piece 时按做种槽位决定进入 seeding 还是排队等待做种槽；`--no-seed` 由
                //    run_torrent 走 done 路径，这里不处理。
                let completed_ids: Vec<u64> = entries
                    .iter()
                    .filter(|(_, entry)| {
                        seeding
                            && entry.handle.state() == TorrentState::Downloading
                            && entry.handle.current_progress().is_some_and(|progress| {
                                progress.pieces_done() == progress.pieces_total()
                            })
                    })
                    .map(|(id, _)| *id)
                    .collect();
                for id in completed_ids {
                    if entries
                        .get(&id)
                        .is_none_or(|entry| entry.handle.state() != TorrentState::Downloading)
                    {
                        continue;
                    }
                    let usage = current_slot_usage(&entries, Some(id));
                    let max_seeds = queue_limits.max_active_seeds();
                    let allow_seed = max_seeds == 0 || usage.seeds < max_seeds;
                    let mut join_to_stop = None;
                    if let Some(entry) = entries.get_mut(&id) {
                        entry.completed = true;
                        if allow_seed
                            && entry
                                .handle
                                .set_state_unless_paused_or_queued(TorrentState::Seeding)
                        {
                            tracing::info!(
                                id = entry.handle.id,
                                info_hash = %entry.handle.info_hash,
                                "torrent 下载完成，进入做种"
                            );
                            let summary = entry.handle.summary();
                            let _ = events.send(SessionEvent::json("completed", &summary));
                        } else if !allow_seed
                            && entry
                                .handle
                                .set_state_unless_paused_or_queued(TorrentState::Queued)
                        {
                            // 做种槽已满：取消引擎并进入 queued，等待做种槽释放后重新校验做种。
                            router.unregister(&entry.metainfo.info_hash);
                            entry.cancel.cancel();
                            join_to_stop = entry.join.take();
                            entry.handle.down_bps.store(0, Ordering::Relaxed);
                            entry.handle.up_bps.store(0, Ordering::Relaxed);
                            entry.last_bytes = entry.handle.downloaded_bytes();
                            entry.last_uploaded = entry.handle.uploaded_bytes();
                            entry.last_instant = now;
                            tracing::info!(
                                id = entry.handle.id,
                                info_hash = %entry.handle.info_hash,
                                "做种槽已满，torrent 进入排队"
                            );
                        }
                    }
                    // M27：completed/进入 seeding 的状态变化持久化（每轮至多一次）。
                    persist_state(
                        &store,
                        &entries,
                        next_id,
                        &global_download,
                        &global_upload,
                        &queue_limits,
                    );
                    if let Some(join) = join_to_stop {
                        let _ = tokio::time::timeout(TASK_STOP_TIMEOUT, join).await;
                    }
                }
                // 2) 速度统计。
                for entry in entries.values_mut() {
                    let bytes = entry.handle.downloaded_bytes();
                    let uploaded = entry.handle.uploaded_bytes();
                    let elapsed = now.duration_since(entry.last_instant).as_secs_f64();
                    let rate = |current: u64, previous: u64| -> u64 {
                        if elapsed > 0.0 && current >= previous {
                            ((current - previous) as f64 / elapsed).round() as u64
                        } else {
                            0
                        }
                    };
                    let down = rate(bytes, entry.last_bytes);
                    let up = rate(uploaded, entry.last_uploaded);
                    entry.handle.down_bps.store(down, Ordering::Relaxed);
                    entry.handle.up_bps.store(up, Ordering::Relaxed);
                    entry.last_bytes = bytes;
                    entry.last_uploaded = uploaded;
                    entry.last_instant = now;
                    // M28：刷新每 peer 列表与速率（详情 DTO 的 peers 字段）。
                    entry.handle.update_peer_stats(now);
                }
                // 3) 槽位释放/任务出错后兜底提升 queued（ticker 每秒重排一次）。
                promote_queued(&mut entries, &queue_limits, &router, &events, bt_port);
                // 4) 广播快照。
                let summaries: Vec<TorrentSummary> =
                    entries.values().map(|entry| entry.handle.summary()).collect();
                let _ = events.send(SessionEvent::json("snapshot", &summaries));
                // M28 适配：每秒同时广播全局传输统计（新版 Web UI 的传输总览）。
                let transfer = transfer_info(
                    &entries,
                    &global_download,
                    &global_upload,
                    &queue_limits,
                );
                let _ = events.send(SessionEvent::json("transfer", &transfer));
            }
        }
    }
}

/// 为条目启动一次 `run_torrent` 后台任务（添加与恢复共用）。
#[allow(clippy::too_many_arguments)]
fn spawn_torrent(
    handle: &Arc<TorrentHandle>,
    metainfo: &Arc<Metainfo>,
    config: &EngineConfig,
    cancel: &CancellationToken,
    events: &broadcast::Sender<SessionEvent>,
    inbound_rx: btd_core::engine::InboundStreams,
    bt_port: u16,
) -> JoinHandle<()> {
    tokio::spawn(run_torrent(
        Arc::clone(handle),
        (**metainfo).clone(),
        config.clone(),
        cancel.clone(),
        events.clone(),
        inbound_rx,
        bt_port,
    ))
}

/// 后台任务：对一个已添加的 torrent 运行 `TorrentEngine`，并广播完成/失败事件。
///
/// 任务可能在任意 await 点被暂停/移除/关闭取消：取消后不再改写状态或广播事件；对状态的写入
/// 统一走 [`TorrentHandle::set_state_unless_paused_or_queued`]，保证暂停期间旧任务不会覆盖 `paused`。
/// 入站连接来自共享监听的路由队列（M12），与通告端口一起注入引擎。
#[allow(clippy::too_many_arguments)]
async fn run_torrent(
    handle: Arc<TorrentHandle>,
    metainfo: Metainfo,
    config: EngineConfig,
    cancel: CancellationToken,
    events: broadcast::Sender<SessionEvent>,
    inbound_rx: btd_core::engine::InboundStreams,
    bt_port: u16,
) {
    if cancel.is_cancelled() {
        return;
    }
    if !handle.set_state_unless_paused_or_queued(TorrentState::Verifying) {
        return;
    }
    let engine = match TorrentEngine::new(metainfo, &handle.out_dir, config).await {
        Ok(engine) => engine.with_inbound_streams(inbound_rx, bt_port),
        Err(err) => {
            fail_and_notify(&handle, &events, err.to_string());
            return;
        }
    };
    // 重校验期间被暂停：放弃本次结果，保留暂停前的进度显示。
    if cancel.is_cancelled() {
        return;
    }
    handle.set_progress(engine.progress());
    // 若此刻已被暂停，状态保持 paused；run() 会立刻观察到取消并返回 Cancelled。
    let _ = handle.set_state_unless_paused_or_queued(TorrentState::Downloading);
    match engine.run(cancel).await {
        Ok(stats) => {
            // 下载完成由 ticker 检测进入 seeding；这里只兜底非做种模式返回 Ok 的情形，
            // 且不覆盖 paused/seeding（暂停做种时取消会让引擎返回 Ok）。
            if handle.finish_download() {
                tracing::info!(
                    id = handle.id,
                    info_hash = %handle.info_hash,
                    pieces = stats.pieces,
                    downloaded = stats.downloaded_pieces,
                    resumed = stats.resumed_pieces,
                    "torrent 下载完成"
                );
                let summary = handle.summary();
                let _ = events.send(SessionEvent::json("completed", &summary));
            }
        }
        // 主动取消（暂停/移除/关闭）不是错误，也不广播 error 事件。
        Err(EngineError::Cancelled) => {}
        Err(err) => fail_and_notify(&handle, &events, err.to_string()),
    }
}

/// 记录失败状态并广播 `error` 事件；暂停中不覆盖状态也不广播。
fn fail_and_notify(
    handle: &TorrentHandle,
    events: &broadcast::Sender<SessionEvent>,
    message: String,
) {
    if !handle.fail(message) {
        return;
    }
    let summary = handle.summary();
    tracing::warn!(id = handle.id, info_hash = %handle.info_hash, error = ?summary.error, "torrent 失败");
    let _ = events.send(SessionEvent::json("error", &summary));
}

/// 删除某个 torrent 列出的输出文件（不存在则忽略；失败仅记录日志）。
///
/// 路径规则与 `Storage::prepare` 一致：单文件位于 `out_dir/<name>`，多文件位于
/// `out_dir/<name>/<path 组件...>`。
async fn delete_torrent_files(handle: &TorrentHandle) {
    let root = if handle.is_single_file {
        handle.out_dir.clone()
    } else {
        handle.out_dir.join(&handle.name)
    };
    for file in &handle.files {
        let mut path = root.clone();
        for component in &file.path {
            path.push(component);
        }
        match tokio::fs::remove_file(&path).await {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => tracing::warn!(path = %path.display(), error = %err, "删除文件失败"),
        }
    }
}

// ---------------------------------------------------------------------------
// HTTP API
// ---------------------------------------------------------------------------

/// API 状态（所有处理器共享）。
#[derive(Clone)]
struct AppState {
    session: Session,
}

/// 统一错误 JSON：`{code, message}`。
struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
}

impl ApiError {
    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
        }
    }

    fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid_request", message)
    }

    fn invalid_torrent(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid_torrent", message)
    }

    fn torrent_too_large() -> Self {
        Self::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "torrent_too_large",
            "torrent 文件超过 10 MiB 上限",
        )
    }

    fn duplicate(info_hash: &str) -> Self {
        Self::new(
            StatusCode::CONFLICT,
            "duplicate_info_hash",
            format!("已存在相同 info_hash 的 torrent：{info_hash}"),
        )
    }

    fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, "not_found", message)
    }

    fn forbidden() -> Self {
        Self::new(StatusCode::FORBIDDEN, "forbidden", "Host/Origin 不被允许")
    }

    fn invalid_state(message: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, "invalid_state", message)
    }

    fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", message)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = serde_json::json!({ "code": self.code, "message": self.message });
        (self.status, Json(body)).into_response()
    }
}

/// 把 multipart 解析错误映射为统一 JSON 错误（超限 → 413，其余 → 400）。
fn multipart_error(status: StatusCode, detail: impl Into<String>) -> ApiError {
    if status == StatusCode::PAYLOAD_TOO_LARGE {
        ApiError::torrent_too_large()
    } else {
        ApiError::bad_request(format!("multipart 解析失败：{}", detail.into()))
    }
}

/// `GET /api/v1/session`
async fn get_session(State(state): State<AppState>) -> Json<SessionInfo> {
    Json(state.session.info())
}

/// `GET /api/v1/transfer`（M28 适配新版 Web UI 传输总览）：全局速率/连接数/状态计数/限速与队列上限。
async fn get_transfer(State(state): State<AppState>) -> Json<TransferInfo> {
    Json(state.session.transfer().await)
}

/// `PATCH /api/v1/session` 与 `PATCH /api/v1/torrents/{id}/limits` 的请求体（M14）。
#[derive(Debug, Deserialize)]
struct LimitsRequest {
    /// 下载限速（字节/秒；0 = 不限）。
    max_down_bps: u64,
    /// 上传限速（字节/秒；0 = 不限）。
    max_up_bps: u64,
}

/// `PATCH /api/v1/session` 的请求体（M14/M15）：字段均可选，缺省表示保持原值。
#[derive(Debug, Default, Deserialize)]
struct PatchSessionRequest {
    /// 全局下载限速（字节/秒；0 = 不限）。
    max_down_bps: Option<u64>,
    /// 全局上传限速（字节/秒；0 = 不限）。
    max_up_bps: Option<u64>,
    /// 最大同时下载任务数（0 = 不限；M15）。
    max_active_downloads: Option<u64>,
    /// 最大同时做种任务数（0 = 不限；M15）。
    max_active_seeds: Option<u64>,
}

/// `PATCH /api/v1/session`：动态更新全局限速与队列并发上限（M14/M15）；返回更新后的 SessionInfo。
async fn patch_session(
    State(state): State<AppState>,
    payload: Result<Json<PatchSessionRequest>, JsonRejection>,
) -> Result<Json<SessionInfo>, ApiError> {
    let Json(request) =
        payload.map_err(|err| ApiError::bad_request(format!("请求体无效：{}", err.body_text())))?;
    if let Some(down) = request.max_down_bps {
        state.session.global_down.set_rate(down);
    }
    if let Some(up) = request.max_up_bps {
        state.session.global_up.set_rate(up);
    }
    if request.max_active_downloads.is_some() || request.max_active_seeds.is_some() {
        state
            .session
            .set_queue_limits(request.max_active_downloads, request.max_active_seeds)
            .await;
    }
    // M27：启用状态目录时把更新后的全局设置持久化（未启用时为无操作）。
    state.session.persist().await;
    tracing::info!(
        max_down_bps = request.max_down_bps,
        max_up_bps = request.max_up_bps,
        max_active_downloads = request.max_active_downloads,
        max_active_seeds = request.max_active_seeds,
        "已更新会话设置"
    );
    Ok(Json(state.session.info()))
}

/// `PATCH /api/v1/torrents/{id}/limits`：动态更新每 torrent 限速（M14；不重启任务）。
async fn patch_torrent_limits(
    State(state): State<AppState>,
    id: Result<AxumPath<u64>, PathRejection>,
    payload: Result<Json<LimitsRequest>, JsonRejection>,
) -> Result<Json<TorrentDetail>, ApiError> {
    let AxumPath(id) = id.map_err(|_| ApiError::bad_request("torrent id 必须是正整数"))?;
    let Json(request) =
        payload.map_err(|err| ApiError::bad_request(format!("请求体无效：{}", err.body_text())))?;
    state
        .session
        .set_torrent_limits(id, request.max_down_bps, request.max_up_bps)
        .await
        .map(Json)
        .map_err(|err| match err {
            LimitsError::NotFound => ApiError::not_found(format!("torrent {id} 不存在")),
            LimitsError::Closed => ApiError::internal("会话已关闭"),
        })
}

/// `GET /api/v1/torrents`
async fn list_torrents(State(state): State<AppState>) -> Json<Vec<TorrentSummary>> {
    Json(state.session.list().await)
}

/// `POST /api/v1/torrents` 的 JSON 请求体（M28 适配网页「添加 BT 链接」）。
#[derive(Debug, Deserialize)]
struct AddLinkRequest {
    /// `magnet:?xt=...` 磁力链接或 `http(s)://.../.torrent` 种子链接。
    link: String,
}

/// `POST /api/v1/torrents`：添加 torrent（multipart 上传或 JSON 链接）。
///
/// 支持两种请求体（M28 适配网页添加 BT 链接）：
/// - `multipart/form-data`：上传 `.torrent` 文件（字段 `file`，≤ 10 MiB），直接解析并添加；
/// - `application/json`：`{"link": "<magnet:?… 或 http(s)://…/.torrent>"}`——magnet 链接经
///   BEP 9/10 拉取元数据（整体超时 [`METADATA_RESOLVE_TIMEOUT`]；候选 peer 来自 magnet 的
///   `tr` tracker；出站遵循 serve 的 `--encrypt`），HTTP(S) 链接直接下载 `.torrent`
///   （整体超时 [`TORRENT_URL_FETCH_TIMEOUT`]、上限 10 MiB；配置 SOCKS5 时经代理）。
///
/// 成功返回 201 + 摘要；重复 409 `duplicate_info_hash`；链接无效 400 `invalid_request`；
/// 链接获取失败 502 `metadata_failed` / `torrent_fetch_failed`（超时为 504）；会话关闭 500。
async fn add_torrent(
    State(state): State<AppState>,
    request: Request,
) -> Result<(StatusCode, Json<TorrentSummary>), ApiError> {
    let content_type = request
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();
    if content_type.starts_with("application/json") {
        let Json(payload) = Json::<AddLinkRequest>::from_request(request, &state)
            .await
            .map_err(|err| ApiError::bad_request(format!("请求体无效：{}", err.body_text())))?;
        return add_torrent_link(&state, &payload.link).await;
    }
    // 其余按 multipart 解析（保留原有上传行为）。
    let mut multipart = Multipart::from_request(request, &state)
        .await
        .map_err(|rejection| multipart_error(rejection.status(), rejection.body_text()))?;
    let mut torrent_bytes: Option<Vec<u8>> = None;
    loop {
        let field = match multipart.next_field().await {
            Ok(Some(field)) => field,
            Ok(None) => break,
            Err(err) => return Err(multipart_error(err.status(), err.to_string())),
        };
        // 接受名为 file 的字段，或任意带 filename 的文件字段。
        if field.name() != Some("file") && field.file_name().is_none() {
            continue;
        }
        let bytes = field
            .bytes()
            .await
            .map_err(|err| multipart_error(err.status(), err.to_string()))?;
        if bytes.len() > MAX_TORRENT_SIZE {
            return Err(ApiError::torrent_too_large());
        }
        torrent_bytes = Some(bytes.to_vec());
        break;
    }
    let Some(bytes) = torrent_bytes else {
        return Err(ApiError::bad_request(
            "multipart 中缺少名为 file 的文件字段",
        ));
    };
    let metainfo =
        metainfo::from_bytes(&bytes).map_err(|err| ApiError::invalid_torrent(err.to_string()))?;
    add_metainfo(&state, metainfo, Some(bytes)).await
}

/// 把解析好的元数据加入会话（multipart 上传与链接添加共用）：重复 409、关闭 500；成功 201。
async fn add_metainfo(
    state: &AppState,
    metainfo: Metainfo,
    torrent_bytes: Option<Vec<u8>>,
) -> Result<(StatusCode, Json<TorrentSummary>), ApiError> {
    let info_hash = crate::hex_lower(&metainfo.info_hash);
    let summary = state
        .session
        .add(metainfo, torrent_bytes)
        .await
        .map_err(|err| match err {
            AddError::Duplicate => ApiError::duplicate(&info_hash),
            AddError::Closed => ApiError::internal("会话已关闭"),
        })?;
    Ok((StatusCode::CREATED, Json(summary)))
}

/// 通过链接添加 torrent（M28 适配网页添加 BT 链接）：自动识别 `magnet:` 与 `http(s)://`。
///
/// # 错误
/// - 空链接/过长/格式不支持/magnet 语法无效：400 `invalid_request`；
/// - magnet 元数据获取失败（含无候选 peer/tracker 失败）：502 `metadata_failed`，超时 504；
/// - `.torrent` 链接下载失败：502 `torrent_fetch_failed`，超时 504；超过 10 MiB：413；
/// - 下载内容不是合法 `.torrent`：400 `invalid_torrent`；重复 info_hash：409。
async fn add_torrent_link(
    state: &AppState,
    link: &str,
) -> Result<(StatusCode, Json<TorrentSummary>), ApiError> {
    let link = link.trim();
    if link.is_empty() {
        return Err(ApiError::bad_request("链接不能为空"));
    }
    if link.len() > MAX_LINK_LENGTH {
        return Err(ApiError::bad_request(format!(
            "链接过长（上限 {MAX_LINK_LENGTH} 字节）"
        )));
    }
    let lower = link.to_ascii_lowercase();
    let (metainfo, torrent_bytes) = if lower.starts_with("magnet:") {
        let parsed = btd_core::magnet::parse_magnet(link)
            .map_err(|err| ApiError::bad_request(format!("magnet 链接无效：{err}")))?;
        let mut options =
            btd_core::magnet::MagnetOptions::new(btd_core::tracker::generate_peer_id());
        options.port = state.session.bt_port;
        options.encryption = state.session.encryption;
        options.dht = state.session.dht.clone();
        options.connect_timeout = MAGNET_CONNECT_TIMEOUT;
        options.handshake_timeout = MAGNET_HANDSHAKE_TIMEOUT;
        options.request_timeout = MAGNET_REQUEST_TIMEOUT;
        let resolved = tokio::time::timeout(
            METADATA_RESOLVE_TIMEOUT,
            btd_core::magnet::resolve_metadata(&parsed, &options),
        )
        .await
        .map_err(|_| {
            ApiError::new(
                StatusCode::GATEWAY_TIMEOUT,
                "metadata_failed",
                "获取磁力元数据超时",
            )
        })?
        .map_err(|err| {
            ApiError::new(
                StatusCode::BAD_GATEWAY,
                "metadata_failed",
                format!("获取磁力元数据失败：{err}"),
            )
        })?;
        (resolved.metainfo, resolved.torrent_bytes)
    } else if lower.starts_with("http://") || lower.starts_with("https://") {
        let bytes = fetch_torrent_url(state, link).await?;
        let metainfo = metainfo::from_bytes(&bytes)
            .map_err(|err| ApiError::invalid_torrent(err.to_string()))?;
        (metainfo, bytes)
    } else {
        return Err(ApiError::bad_request(
            "链接格式不支持：请输入 magnet: 或 http(s):// 链接",
        ));
    };
    add_metainfo(state, metainfo, Some(torrent_bytes)).await
}

/// 下载 `http(s)://` `.torrent` 链接（M28 适配）：整体超时 [`TORRENT_URL_FETCH_TIMEOUT`]、
/// 响应体上限 [`MAX_TORRENT_SIZE`]、配置 SOCKS5 时经代理。
///
/// # 错误
/// - 非 2xx 或网络错误：502 `torrent_fetch_failed`；整体超时：504 `torrent_fetch_failed`；
/// - 响应体超过 10 MiB：413 `torrent_too_large`。
async fn fetch_torrent_url(state: &AppState, url: &str) -> Result<Vec<u8>, ApiError> {
    let client = btd_core::tracker::build_http_client_with_proxy(
        btd_core::CONNECT_TIMEOUT,
        state.session.socks5.as_ref(),
    )
    .map_err(|err| ApiError::internal(format!("创建 HTTP 客户端失败：{err}")))?;
    let fetch_failed =
        |message: String| ApiError::new(StatusCode::BAD_GATEWAY, "torrent_fetch_failed", message);
    tokio::time::timeout(TORRENT_URL_FETCH_TIMEOUT, async {
        let response = client
            .get(url)
            .send()
            .await
            .map_err(|err| fetch_failed(format!("下载 .torrent 链接失败：{err}")))?;
        let status = response.status();
        if !status.is_success() {
            return Err(fetch_failed(format!(
                "下载 .torrent 链接失败：HTTP {}",
                status.as_u16()
            )));
        }
        if let Some(length) = response.content_length() {
            if length > MAX_TORRENT_SIZE as u64 {
                return Err(ApiError::torrent_too_large());
            }
        }
        let mut bytes = Vec::new();
        let mut stream = response.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk =
                chunk.map_err(|err| fetch_failed(format!("读取 .torrent 响应失败：{err}")))?;
            if bytes.len() + chunk.len() > MAX_TORRENT_SIZE {
                return Err(ApiError::torrent_too_large());
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok::<Vec<u8>, ApiError>(bytes)
    })
    .await
    .map_err(|_| {
        ApiError::new(
            StatusCode::GATEWAY_TIMEOUT,
            "torrent_fetch_failed",
            "下载 .torrent 链接超时",
        )
    })?
}

/// `GET /api/v1/torrents/{id}`
async fn get_torrent(
    State(state): State<AppState>,
    id: Result<AxumPath<u64>, PathRejection>,
) -> Result<Json<TorrentDetail>, ApiError> {
    let AxumPath(id) = id.map_err(|_| ApiError::bad_request("torrent id 必须是正整数"))?;
    state
        .session
        .detail(id)
        .await
        .map(Json)
        .ok_or_else(|| ApiError::not_found(format!("torrent {id} 不存在")))
}

/// `DELETE /api/v1/torrents/{id}?delete_files=false` 的查询参数。
#[derive(Debug, Deserialize)]
struct DeleteQuery {
    #[serde(default)]
    delete_files: bool,
}

/// `DELETE /api/v1/torrents/{id}?delete_files=false`：移除 torrent（可选删除其文件）。
async fn delete_torrent(
    State(state): State<AppState>,
    id: Result<AxumPath<u64>, PathRejection>,
    query: Result<Query<DeleteQuery>, QueryRejection>,
) -> Result<StatusCode, ApiError> {
    let AxumPath(id) = id.map_err(|_| ApiError::bad_request("torrent id 必须是正整数"))?;
    let Query(query) =
        query.map_err(|err| ApiError::bad_request(format!("查询参数无效：{err}")))?;
    match state.session.remove(id, query.delete_files).await {
        Ok(()) => Ok(StatusCode::NO_CONTENT),
        Err(RemoveError::NotFound) => Err(ApiError::not_found(format!("torrent {id} 不存在"))),
        Err(RemoveError::Closed) => Err(ApiError::internal("会话已关闭")),
    }
}

/// `POST /api/v1/torrents/{id}/pause`：暂停 torrent（取消任务、断开 peer、保留文件）。
async fn pause_torrent(
    State(state): State<AppState>,
    id: Result<AxumPath<u64>, PathRejection>,
) -> Result<Json<TorrentDetail>, ApiError> {
    let AxumPath(id) = id.map_err(|_| ApiError::bad_request("torrent id 必须是正整数"))?;
    state
        .session
        .pause(id)
        .await
        .map(Json)
        .map_err(|err| control_error(id, "暂停", err))
}

/// `POST /api/v1/torrents/{id}/resume`：恢复已暂停的 torrent（重新启动并重校验）。
async fn resume_torrent(
    State(state): State<AppState>,
    id: Result<AxumPath<u64>, PathRejection>,
) -> Result<Json<TorrentDetail>, ApiError> {
    let AxumPath(id) = id.map_err(|_| ApiError::bad_request("torrent id 必须是正整数"))?;
    state
        .session
        .resume(id)
        .await
        .map(Json)
        .map_err(|err| control_error(id, "恢复", err))
}

/// `PATCH /api/v1/torrents/{id}/files` 的请求体（M13）。
#[derive(Debug, Deserialize)]
struct SetFilesRequest {
    /// 每个文件的优先级（与详情 `files` 顺序一致）：`skip` / `normal` / `high`。
    priorities: Vec<String>,
}

/// `PATCH /api/v1/torrents/{id}/files`：更新文件选择/优先级（M13）。
///
/// 请求体 `{"priorities": ["normal","skip",...]}`，长度必须等于文件数且至少一个非 `skip`。
/// 成功返回 200 + 详情 DTO；`paused` 只保存待恢复生效，其余活动状态重启任务并重校验 needed piece。
async fn set_torrent_files(
    State(state): State<AppState>,
    id: Result<AxumPath<u64>, PathRejection>,
    payload: Result<Json<SetFilesRequest>, JsonRejection>,
) -> Result<Json<TorrentDetail>, ApiError> {
    let AxumPath(id) = id.map_err(|_| ApiError::bad_request("torrent id 必须是正整数"))?;
    let Json(request) =
        payload.map_err(|err| ApiError::bad_request(format!("请求体无效：{}", err.body_text())))?;
    let mut priorities = Vec::with_capacity(request.priorities.len());
    for text in &request.priorities {
        let Some(priority) = parse_priority(text) else {
            return Err(ApiError::bad_request(format!(
                "无效的文件优先级：{text}（可选 skip/normal/high）"
            )));
        };
        priorities.push(priority);
    }
    state
        .session
        .set_file_priorities(id, priorities)
        .await
        .map(Json)
        .map_err(|err| match err {
            SelectionError::NotFound => ApiError::not_found(format!("torrent {id} 不存在")),
            SelectionError::InvalidState(state) => ApiError::invalid_state(format!(
                "torrent {id} 当前状态为 {}，无法更新文件选择",
                state.as_str()
            )),
            SelectionError::Invalid(message) => ApiError::bad_request(message),
            SelectionError::Closed => ApiError::internal("会话已关闭"),
        })
}

/// 把暂停/恢复命令的错误映射为统一 JSON 错误。
fn control_error(id: u64, action: &str, err: ControlError) -> ApiError {
    match err {
        ControlError::NotFound => ApiError::not_found(format!("torrent {id} 不存在")),
        ControlError::InvalidState(state) => ApiError::invalid_state(format!(
            "torrent {id} 当前状态为 {}，无法{action}",
            state.as_str()
        )),
        ControlError::Closed => ApiError::internal("会话已关闭"),
    }
}

/// 未匹配的 API 路径：统一 JSON 404。
async fn api_not_found() -> ApiError {
    ApiError::not_found("未知的 API 路径")
}

/// `GET /api/v1/events`：SSE 事件流（`snapshot` 1 Hz + 即时 `added`/`completed`/`error`/`removed`/`paused`/`resumed`）。
async fn events_handler(
    State(state): State<AppState>,
) -> Sse<impl tokio_stream::Stream<Item = Result<Event, Infallible>>> {
    let rx = state.session.subscribe();
    let stream = BroadcastStream::new(rx).filter_map(|item| match item {
        Ok(session_event) => Some(Ok(Event::default()
            .event(session_event.event)
            .data(session_event.data))),
        // 广播落后（Lagged）时跳过丢失的事件：1 Hz 快照会补齐最新状态。
        Err(_) => None,
    });
    Sse::new(stream).keep_alive(KeepAlive::default())
}

/// HTTP 安全配置（M29）：绑定地址与访问令牌。
///
/// 默认（`127.0.0.1` + 无令牌）与 M28 行为一致：只接受回环 Host/Origin、不鉴权。
#[derive(Debug, Clone)]
struct SecurityConfig {
    /// HTTP 监听绑定地址（非回环地址启用远程访问模式，启动前已要求必须设置令牌）。
    bind: IpAddr,
    /// 访问令牌（`None` = 不鉴权）。
    token: Option<String>,
}

impl Default for SecurityConfig {
    fn default() -> Self {
        Self {
            bind: IpAddr::V4(Ipv4Addr::LOCALHOST),
            token: None,
        }
    }
}

/// 每个客户端 IP 的限流突发容量（令牌桶容量；M29）。
const RATE_LIMIT_BURST: f64 = 120.0;
/// 每个客户端 IP 的限流补充速率（请求/秒；M29）。
const RATE_LIMIT_PER_SECOND: f64 = 60.0;
/// 访问令牌 Cookie 名（M29；首次带 `?token=` 打开 HTML 时下发）。
const AUTH_COOKIE_NAME: &str = "shoals_token";

/// 内部共享安全状态（M29）：Host/Origin 策略、访问令牌与限流器（中间件间共享）。
struct SecurityState {
    /// 是否绑定在回环地址（决定 Host/Origin 校验策略）。
    bind_is_loopback: bool,
    /// 访问令牌（`None` = 不鉴权）。
    token: Option<String>,
    /// 每 IP 令牌桶限流器。
    rate_limiter: RateLimiterState,
}

/// 每 IP 令牌桶限流器（M29）：容量 [`RATE_LIMIT_BURST`]、速率 [`RATE_LIMIT_PER_SECOND`]。
#[derive(Debug, Default)]
struct RateLimiterState {
    /// `客户端 IP → 令牌桶`。
    buckets: Mutex<HashMap<IpAddr, RateBucket>>,
}

/// 单个 IP 的令牌桶状态。
#[derive(Debug)]
struct RateBucket {
    /// 当前可用令牌数。
    tokens: f64,
    /// 上次扣减/补充时刻。
    last: Instant,
}

impl RateLimiterState {
    /// 尝试为 `ip` 扣除一个令牌；不足返回 `false`（调用方应响应 429）。
    fn allow(&self, ip: IpAddr, now: Instant) -> bool {
        let mut buckets = self
            .buckets
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // 防止桶表随来源 IP 增长而无限膨胀：超过 1024 个 IP 时清理 60 秒未活跃的条目。
        if buckets.len() > 1024 {
            buckets.retain(|_, bucket| {
                now.saturating_duration_since(bucket.last) < Duration::from_secs(60)
            });
        }
        let bucket = buckets.entry(ip).or_insert(RateBucket {
            tokens: RATE_LIMIT_BURST,
            last: now,
        });
        let elapsed = now.saturating_duration_since(bucket.last).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * RATE_LIMIT_PER_SECOND).min(RATE_LIMIT_BURST);
        bucket.last = now;
        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

/// 请求限流中间件（M29）：按客户端 IP 令牌桶限速，超出返回 429 `rate_limited` + `Retry-After: 1`。
///
/// 位于最外层（先于 Host/Origin 与鉴权检查），同时约束未授权请求，缓解令牌暴力猜测。
/// 请求扩展中没有 `ConnectInfo<SocketAddr>`（例如测试里直接调用 router）时放行不限流。
async fn rate_limit_guard(
    State(security): State<Arc<SecurityState>>,
    request: Request,
    next: Next,
) -> Response {
    if let Some(connect) = request
        .extensions()
        .get::<axum::extract::ConnectInfo<SocketAddr>>()
    {
        if !security.rate_limiter.allow(connect.0.ip(), Instant::now()) {
            let mut response = ApiError::new(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limited",
                "请求过于频繁，请稍后重试",
            )
            .into_response();
            response.headers_mut().insert(
                axum::http::header::RETRY_AFTER,
                HeaderValue::from_static("1"),
            );
            return response;
        }
    }
    next.run(request).await
}

/// 访问令牌校验中间件（M29）：配置令牌时校验 `Authorization: Bearer`、`?token=` 或 Cookie。
///
/// - 未配置令牌：直接放行（默认行为不变）；
/// - `/api/` 路径未授权：401 JSON `{code:"unauthorized"}` + `WWW-Authenticate: Bearer`；
/// - 其它（静态资源/HTML）未授权：401 纯文本（提示用 `/?token=<令牌>` 打开）；
/// - 带有效 `?token=` 访问 HTML 页面时：在 200 `text/html` 响应上下发
///   `Set-Cookie: shoals_token=<令牌>; Path=/; HttpOnly; SameSite=Strict`，供 `/assets/*` 等
///   静态子请求自动携带（浏览器无法给 `<script>` 请求添加 Authorization 头）。
async fn auth_guard(
    State(security): State<Arc<SecurityState>>,
    request: Request,
    next: Next,
) -> Response {
    let Some(expected) = security.token.as_deref() else {
        return next.run(request).await;
    };
    let headers = request.headers();
    let query_token = query_param(request.uri().query(), "token");
    let bearer = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    let cookie = headers
        .get(axum::http::header::COOKIE)
        .and_then(|value| value.to_str().ok())
        .and_then(|cookies| cookie_value(cookies, AUTH_COOKIE_NAME));
    let query_ok = query_token
        .as_deref()
        .is_some_and(|token| token_eq(expected, token));
    let authorized = query_ok
        || bearer.is_some_and(|token| token_eq(expected, token))
        || cookie.is_some_and(|token| token_eq(expected, token));
    let is_api = request.uri().path().starts_with("/api/");
    if !authorized {
        if is_api {
            let mut response = ApiError::new(
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "未授权：需要访问令牌",
            )
            .into_response();
            response.headers_mut().insert(
                axum::http::header::WWW_AUTHENTICATE,
                HeaderValue::from_static("Bearer"),
            );
            return response;
        }
        return (
            StatusCode::UNAUTHORIZED,
            [(
                axum::http::header::CONTENT_TYPE,
                "text/plain; charset=utf-8",
            )],
            "需要访问令牌：请使用 /?token=<令牌> 打开页面",
        )
            .into_response();
    }
    let set_cookie = query_ok && !is_api;
    let mut response = next.run(request).await;
    if set_cookie && response.status() == StatusCode::OK {
        let is_html = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|content_type| content_type.starts_with("text/html"));
        if is_html {
            if let Ok(value) = HeaderValue::from_str(&format!(
                "{AUTH_COOKIE_NAME}={expected}; Path=/; HttpOnly; SameSite=Strict"
            )) {
                response
                    .headers_mut()
                    .append(axum::http::header::SET_COOKIE, value);
            }
        }
    }
    response
}

/// 校验 `Host`/`Origin` 头（M29 扩展）：回环绑定时只允许 loopback 主机名（防 DNS rebinding）；
/// 非回环绑定（远程访问模式）时只要求 Host 语法合法（防 rebinding 依赖访问令牌），
/// 且 Origin 若存在必须与请求 Host 同源（防跨站带令牌请求）或为回环页面。
async fn host_origin_guard(
    State(security): State<Arc<SecurityState>>,
    request: Request,
    next: Next,
) -> Response {
    let headers = request.headers();
    let host = headers
        .get(axum::http::header::HOST)
        .and_then(|value| value.to_str().ok());
    let host_ok = match host {
        Some(value) if security.bind_is_loopback => host_allowed(value),
        Some(value) => any_host_allowed(value),
        None => false,
    };
    if !host_ok {
        return ApiError::forbidden().into_response();
    }
    if let Some(origin) = headers.get(axum::http::header::ORIGIN) {
        let origin_ok = origin.to_str().ok().is_some_and(|origin| {
            if security.bind_is_loopback {
                origin_allowed(origin)
            } else {
                origin_allowed(origin) || host.is_some_and(|host| origin_matches_host(origin, host))
            }
        });
        if !origin_ok {
            return ApiError::forbidden().into_response();
        }
    }
    next.run(request).await
}

/// 静态资源缓存策略（`docs/plan.md` §3.6）：
/// - `/assets/` 下的 hash 资源（Vite 构建产物）长缓存 `public, max-age=31536000, immutable`；
/// - HTML（index.html 与 SPA 回退）`no-cache`，保证发版后能拿到新的资源引用。
async fn cache_headers_guard(request: Request, next: Next) -> Response {
    let path = request.uri().path().to_string();
    let mut response = next.run(request).await;
    if response.status() == StatusCode::OK {
        let is_html = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|content_type| content_type.starts_with("text/html"));
        if path.starts_with("/assets/") {
            response.headers_mut().insert(
                CACHE_CONTROL,
                HeaderValue::from_static("public, max-age=31536000, immutable"),
            );
        } else if is_html {
            response
                .headers_mut()
                .insert(CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        }
    }
    response
}

/// `Host` 头是否指向本机（`localhost`、`127.0.0.1`、`[::1]`，可带数字端口）。
fn host_allowed(value: &str) -> bool {
    let host = if let Some(rest) = value.strip_prefix('[') {
        // IPv6 字面量：形如 [::1] 或 [::1]:3030。
        let Some(end) = rest.find(']') else {
            return false;
        };
        let after = &rest[end + 1..];
        if !after.is_empty() {
            let Some(port) = after.strip_prefix(':') else {
                return false;
            };
            if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
                return false;
            }
        }
        &value[..end + 2]
    } else {
        match value.split_once(':') {
            Some((name, port)) => {
                if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
                    return false;
                }
                name
            }
            None => value,
        }
    };
    host.eq_ignore_ascii_case("localhost") || host == "127.0.0.1" || host == "[::1]"
}

/// `Origin` 头是否来自本机页面（`http(s)://localhost|127.0.0.1|[::1][:port]`）。
fn origin_allowed(origin: &str) -> bool {
    let Some((scheme, rest)) = origin.split_once("://") else {
        return false;
    };
    if !(scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")) {
        return false;
    }
    host_allowed(rest)
}

/// 非回环绑定模式的 Host 语法校验（M29）：允许任意主机名或 IP 字面量，带可选数字端口。
///
/// 防 DNS rebinding 由访问令牌承担（所有 API/静态资源都需要令牌），这里只拒绝明显畸形值。
fn any_host_allowed(value: &str) -> bool {
    if value.is_empty()
        || value.bytes().any(|byte| {
            byte <= 0x20 || byte == 0x7f || byte == b'/' || byte == b'\\' || byte == b'@'
        })
    {
        return false;
    }
    if let Some(rest) = value.strip_prefix('[') {
        // IPv6 字面量：形如 [::1] 或 [::1]:3030。
        let Some(end) = rest.find(']') else {
            return false;
        };
        let after = &rest[end + 1..];
        if after.is_empty() {
            return true;
        }
        return after
            .strip_prefix(':')
            .is_some_and(|port| !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()));
    }
    // 未加括号的 IPv6 或多余冒号视为非法 Host。
    if value.bytes().filter(|byte| *byte == b':').count() > 1 {
        return false;
    }
    match value.rsplit_once(':') {
        Some((name, port)) => {
            !name.is_empty() && !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit())
        }
        None => true,
    }
}

/// 非回环模式的 Origin 校验（M29）：`http(s)://<authority>` 的 authority 必须与请求 Host 一致。
fn origin_matches_host(origin: &str, host: &str) -> bool {
    let Some((scheme, rest)) = origin.split_once("://") else {
        return false;
    };
    if !(scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")) {
        return false;
    }
    rest.eq_ignore_ascii_case(host)
}

/// 常量时间字符串比较（M29）：用于访问令牌校验，避免按字节提前返回的时序侧信道。
fn token_eq(expected: &str, provided: &str) -> bool {
    let expected = expected.as_bytes();
    let provided = provided.as_bytes();
    if expected.len() != provided.len() {
        return false;
    }
    let mut diff = 0u8;
    for (a, b) in expected.iter().zip(provided.iter()) {
        diff |= a ^ b;
    }
    diff == 0
}

/// 从查询串中取 `name` 参数的值（M29；percent 解码，`+` 视为空格）。
fn query_param(query: Option<&str>, name: &str) -> Option<String> {
    let query = query?;
    for pair in query.split('&') {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        if key == name {
            return Some(percent_decode(value));
        }
    }
    None
}

/// 最小 percent 解码（M29）：`%XX` 十六进制转字节、`+` 转空格；非法序列保持原样。
fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => {
                out.push(b' ');
                index += 1;
            }
            b'%' if index + 2 < bytes.len() => {
                let high = (bytes[index + 1] as char).to_digit(16);
                let low = (bytes[index + 2] as char).to_digit(16);
                match (high, low) {
                    (Some(high), Some(low)) => {
                        out.push((high * 16 + low) as u8);
                        index += 3;
                    }
                    _ => {
                        out.push(bytes[index]);
                        index += 1;
                    }
                }
            }
            byte => {
                out.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// 从 `Cookie` 请求头中取指定名称的 cookie 值（M29；`a=b; name=value`）。
fn cookie_value<'a>(cookies: &'a str, name: &str) -> Option<&'a str> {
    for part in cookies.split(';') {
        let Some((key, value)) = part.trim().split_once('=') else {
            continue;
        };
        if key.trim() == name {
            return Some(value.trim());
        }
    }
    None
}

/// 构建完整路由：`/api/v1` 嵌套 API 路由 + `/api/v1` 外静态资源（SPA 回退 index.html）+ 安全中间件。
///
/// 中间件顺序（由外到内）：cache_headers → rate_limit → host_origin → auth → 路由（M29）。
fn build_router(session: Session, web_dir: PathBuf, security: SecurityConfig) -> Router {
    let api = Router::new()
        .route("/session", get(get_session).patch(patch_session))
        .route("/transfer", get(get_transfer))
        .route(
            "/torrents",
            get(list_torrents)
                .post(add_torrent)
                .layer(DefaultBodyLimit::max(UPLOAD_BODY_LIMIT)),
        )
        .route("/torrents/{id}", get(get_torrent).delete(delete_torrent))
        .route("/torrents/{id}/pause", post(pause_torrent))
        .route("/torrents/{id}/resume", post(resume_torrent))
        .route("/torrents/{id}/files", patch(set_torrent_files))
        .route("/torrents/{id}/limits", patch(patch_torrent_limits))
        .route("/events", get(events_handler))
        .fallback(api_not_found)
        .with_state(AppState { session });

    let state = Arc::new(SecurityState {
        bind_is_loopback: security.bind.is_loopback(),
        token: security.token,
        rate_limiter: RateLimiterState::default(),
    });
    let index = web_dir.join("index.html");
    // M33：静态资源来源——工作目录存在 web/dist/index.html 时用文件系统（开发模式），否则使用
    // 构建时嵌入的资源（发布单二进制）；两者都没有时回退文件系统（保持 404 行为）。
    let app = if index.is_file() || embedded::EMBEDDED_ASSETS.is_empty() {
        let static_service = ServeDir::new(&web_dir).fallback(ServeFile::new(index));
        Router::new()
            .nest("/api/v1", api)
            .fallback_service(static_service)
    } else {
        Router::new()
            .nest("/api/v1", api)
            .fallback(embedded_assets_handler)
    };
    app.layer(middleware::from_fn_with_state(
        Arc::clone(&state),
        auth_guard,
    ))
    .layer(middleware::from_fn_with_state(
        Arc::clone(&state),
        host_origin_guard,
    ))
    .layer(middleware::from_fn_with_state(
        Arc::clone(&state),
        rate_limit_guard,
    ))
    .layer(middleware::from_fn(cache_headers_guard))
}

/// 托管构建时嵌入的 `web/dist` 资源（M33）：命中返回字节与 Content-Type；非 `/assets/` 的
/// 未知路径回退 `index.html`（SPA）；`/assets/` 未命中返回 404。缓存头由 `cache_headers_guard` 统一添加。
async fn embedded_assets_handler(uri: axum::extract::OriginalUri) -> Response {
    let path = uri.0.path().trim_start_matches('/');
    let path = if path.is_empty() { "index.html" } else { path };
    if let Some((name, bytes)) = embedded::EMBEDDED_ASSETS
        .iter()
        .find(|(name, _)| *name == path)
    {
        return embedded_response(name, bytes);
    }
    if !path.starts_with("assets/") {
        if let Some((name, bytes)) = embedded::EMBEDDED_ASSETS
            .iter()
            .find(|(name, _)| *name == "index.html")
        {
            return embedded_response(name, bytes);
        }
    }
    (StatusCode::NOT_FOUND, "not found").into_response()
}

/// 构造嵌入资源的 HTTP 响应（Content-Type 按扩展名推断）。
fn embedded_response(path: &str, bytes: &'static [u8]) -> Response {
    let content_type = match path.rsplit('.').next().unwrap_or("") {
        "html" => "text/html; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "ico" => "image/x-icon",
        "json" | "map" => "application/json",
        "webmanifest" => "application/manifest+json",
        "txt" => "text/plain; charset=utf-8",
        "woff2" => "font/woff2",
        _ => "application/octet-stream",
    };
    ([(CONTENT_TYPE, content_type)], bytes).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha1::{Digest, Sha1};
    use std::net::SocketAddr;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use btd_core::peer::handshake::Handshake;
    use btd_core::peer::message::{self, Message};

    use btd_core::bencode::Node;

    /// 测试服务器的句柄；丢弃最后一个引用会触发优雅关闭（shutdown 发送端随之关闭）。
    struct TestServer {
        base: String,
        /// 共享 BT 监听端口（随机分配）。
        bt_port: u16,
        #[allow(dead_code)]
        session: Session,
        shutdown: Option<oneshot::Sender<()>>,
        task: JoinHandle<anyhow::Result<()>>,
        out_dir: tempfile::TempDir,
        web_dir: tempfile::TempDir,
    }

    impl TestServer {
        /// 显式关闭服务器并等待其退出。
        async fn stop(mut self) {
            if let Some(tx) = self.shutdown.take() {
                let _ = tx.send(());
            }
            let result = tokio::time::timeout(Duration::from_secs(5), &mut self.task)
                .await
                .expect("关闭服务器超时")
                .expect("服务器任务不应 panic");
            result.expect("服务器应正常退出");
        }
    }

    /// 启动测试服务器（可指定是否做种与 M29 安全配置）。
    async fn start_server_with_security(
        out_dir: tempfile::TempDir,
        web_dir: tempfile::TempDir,
        seeding: bool,
        security: SecurityConfig,
    ) -> TestServer {
        start_server_with_options(out_dir, web_dir, seeding, security, None).await
    }

    /// 以自定义 DHT bootstrap 启动测试服务器（M28 适配：默认回环 + 不鉴权）。
    async fn start_server_with_dht(
        out_dir: tempfile::TempDir,
        web_dir: tempfile::TempDir,
        seeding: bool,
        dht: Option<Vec<String>>,
    ) -> TestServer {
        start_server_with_options(out_dir, web_dir, seeding, SecurityConfig::default(), dht).await
    }

    /// 测试服务器公共实现：`security` 为 M29 鉴权配置，`dht` 为 M28 DHT bootstrap 配置。
    async fn start_server_with_options(
        out_dir: tempfile::TempDir,
        web_dir: tempfile::TempDir,
        seeding: bool,
        security: SecurityConfig,
        dht: Option<Vec<String>>,
    ) -> TestServer {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("绑定失败");
        let addr = listener.local_addr().expect("获取地址失败");
        let bt_listener = btd_core::engine::bind_inbound_listener(0, false)
            .await
            .expect("绑定 BT 端口失败");
        let bt_port = bt_listener.local_addr().expect("获取 BT 地址失败").port();
        let session = Session::start(
            out_dir.path().to_path_buf(),
            bt_listener,
            seeding,
            None,
            None,
            None,
            None,
            false,
            None,
            None,
            None,
            btd_core::mse::EncryptionPolicy::Disabled,
            None,
            dht,
        )
        .await
        .expect("启动 Session 失败");
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let task = tokio::spawn(run_server(
            listener,
            session.clone(),
            web_dir.path().to_path_buf(),
            security,
            async move {
                let _ = shutdown_rx.await;
            },
        ));
        TestServer {
            base: format!("http://{addr}"),
            bt_port,
            session,
            shutdown: Some(shutdown_tx),
            task,
            out_dir,
            web_dir,
        }
    }

    /// 启动测试服务器（可指定下载完成后是否做种；默认回环 + 不鉴权）。
    async fn start_server_with_seeding(
        out_dir: tempfile::TempDir,
        web_dir: tempfile::TempDir,
        seeding: bool,
    ) -> TestServer {
        start_server_with_security(out_dir, web_dir, seeding, SecurityConfig::default()).await
    }

    /// 启动带默认 web 目录（含 index.html）的测试服务器（默认开启做种）。
    async fn start_test_server() -> TestServer {
        start_test_server_with_seeding(true).await
    }

    /// 启动带默认 web 目录（含 index.html）的测试服务器（可指定是否做种）。
    async fn start_test_server_with_seeding(seeding: bool) -> TestServer {
        let out_dir = tempfile::tempdir().expect("创建临时目录失败");
        let web_dir = tempfile::tempdir().expect("创建临时目录失败");
        std::fs::write(web_dir.path().join("index.html"), "<html>index</html>")
            .expect("写入 index.html 失败");
        start_server_with_seeding(out_dir, web_dir, seeding).await
    }

    /// 生成确定性数据。
    fn sample_data(len: usize, seed: u8) -> Vec<u8> {
        (0..len)
            .map(|index| (index as u8).wrapping_mul(31).wrapping_add(seed))
            .collect()
    }

    /// 构造带真实 piece 哈希的单文件 torrent（无 tracker）。
    fn build_torrent(name: &str, data: &[u8], piece_length: u32) -> Vec<u8> {
        let pieces: Vec<u8> = data
            .chunks(piece_length as usize)
            .flat_map(|chunk| <[u8; 20]>::from(Sha1::digest(chunk)))
            .collect();
        let info = Node::dict(vec![
            ("length", Node::integer(data.len() as i64)),
            ("name", Node::bytes(name)),
            ("piece length", Node::integer(i64::from(piece_length))),
            ("pieces", Node::bytes(pieces)),
        ]);
        Node::dict(vec![("info", info)]).encode()
    }

    /// 构造带真实 piece 哈希的多文件 torrent（目录名 `name`：`a.txt` + `sub/b.bin`）。
    fn build_multifile_torrent(name: &str, a: &[u8], b: &[u8], piece_length: u32) -> Vec<u8> {
        let mut data = a.to_vec();
        data.extend_from_slice(b);
        let pieces: Vec<u8> = data
            .chunks(piece_length as usize)
            .flat_map(|chunk| <[u8; 20]>::from(Sha1::digest(chunk)))
            .collect();
        let files = Node::list(vec![
            Node::dict(vec![
                ("length", Node::integer(a.len() as i64)),
                ("path", Node::list(vec![Node::bytes("a.txt")])),
            ]),
            Node::dict(vec![
                ("length", Node::integer(b.len() as i64)),
                (
                    "path",
                    Node::list(vec![Node::bytes("sub"), Node::bytes("b.bin")]),
                ),
            ]),
        ]);
        let info = Node::dict(vec![
            ("files", files),
            ("name", Node::bytes(name)),
            ("piece length", Node::integer(i64::from(piece_length))),
            ("pieces", Node::bytes(pieces)),
        ]);
        Node::dict(vec![("info", info)]).encode()
    }

    /// 构造带 announce URL 的单文件 torrent（真实 piece 哈希）。
    fn build_torrent_with_announce(
        name: &str,
        data: &[u8],
        piece_length: u32,
        announce: &str,
    ) -> Vec<u8> {
        let pieces: Vec<u8> = data
            .chunks(piece_length as usize)
            .flat_map(|chunk| <[u8; 20]>::from(Sha1::digest(chunk)))
            .collect();
        let info = Node::dict(vec![
            ("length", Node::integer(data.len() as i64)),
            ("name", Node::bytes(name)),
            ("piece length", Node::integer(i64::from(piece_length))),
            ("pieces", Node::bytes(pieces)),
        ]);
        Node::dict(vec![("announce", Node::bytes(announce)), ("info", info)]).encode()
    }

    /// 启动一个“沉默 peer”：接受 TCP 连接并读取字节，但从不回应握手。
    /// 返回其地址、连接建立通知与连接关闭通知（读到 EOF 或出错时触发）。
    async fn start_silent_peer() -> (
        SocketAddr,
        mpsc::UnboundedReceiver<()>,
        mpsc::UnboundedReceiver<()>,
    ) {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("绑定沉默 peer 失败");
        let addr = listener.local_addr().expect("获取地址失败");
        let (accepted_tx, accepted_rx) = mpsc::unbounded_channel();
        let (closed_tx, closed_rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let accepted_tx = accepted_tx.clone();
                let closed_tx = closed_tx.clone();
                let _ = accepted_tx.send(());
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    loop {
                        match stream.read(&mut buf).await {
                            Ok(0) | Err(_) => {
                                let _ = closed_tx.send(());
                                break;
                            }
                            Ok(_) => {}
                        }
                    }
                });
            }
        });
        (addr, accepted_rx, closed_rx)
    }

    /// 极简 HTTP tracker：记录每次 announce 的 `event` 参数，并返回固定的 compact peer 列表。
    async fn start_mock_tracker(peer: SocketAddr) -> (String, mpsc::UnboundedReceiver<String>) {
        let SocketAddr::V4(peer_v4) = peer else {
            panic!("测试仅支持 IPv4 peer");
        };
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("绑定 mock tracker 失败");
        let addr = listener.local_addr().expect("获取地址失败");
        let (event_tx, event_rx) = mpsc::unbounded_channel();
        let mut body = Vec::new();
        body.extend_from_slice(b"d8:intervali60e5:peers6:");
        body.extend_from_slice(&peer_v4.ip().octets());
        body.extend_from_slice(&peer_v4.port().to_be_bytes());
        body.push(b'e');
        let body = Arc::new(body);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let event_tx = event_tx.clone();
                let body = Arc::clone(&body);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let mut request = Vec::new();
                    loop {
                        match stream.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => {
                                request.extend_from_slice(&buf[..n]);
                                if request.windows(4).any(|window| window == b"\r\n\r\n") {
                                    break;
                                }
                            }
                        }
                    }
                    let text = String::from_utf8_lossy(&request);
                    let event = text
                        .split_whitespace()
                        .nth(1)
                        .and_then(|target| target.split('?').nth(1))
                        .and_then(|query| {
                            query
                                .split('&')
                                .find_map(|pair| pair.strip_prefix("event="))
                        })
                        .unwrap_or("")
                        .to_string();
                    let _ = event_tx.send(event);
                    let header = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(header.as_bytes()).await;
                    let _ = stream.write_all(&body).await;
                });
            }
        });
        (format!("http://{addr}/announce"), event_rx)
    }

    /// 处于“下载中且不会完成”的测试 torrent（mock tracker 返回沉默 peer）。
    struct StallingTorrent {
        id: u64,
        data: Vec<u8>,
        closed_rx: mpsc::UnboundedReceiver<()>,
        tracker_rx: mpsc::UnboundedReceiver<String>,
    }

    /// 上传一个会一直停在 downloading 状态的 torrent，并等到 engine 实际连上沉默 peer。
    async fn upload_stalling_torrent(
        server: &TestServer,
        client: &reqwest::Client,
    ) -> StallingTorrent {
        upload_stalling_torrent_named(server, client, "pause.bin", 77).await
    }

    /// 同 [`upload_stalling_torrent`]，可指定文件名与数据种子（保证不同 info_hash）。
    async fn upload_stalling_torrent_named(
        server: &TestServer,
        client: &reqwest::Client,
        name: &str,
        seed: u8,
    ) -> StallingTorrent {
        let (peer_addr, mut accepted_rx, closed_rx) = start_silent_peer().await;
        let (tracker_url, tracker_rx) = start_mock_tracker(peer_addr).await;
        let data = sample_data(40_000, seed);
        let torrent = build_torrent_with_announce(name, &data, 16384, &tracker_url);
        let created: serde_json::Value = upload(client, &server.base, &torrent)
            .await
            .json()
            .await
            .expect("JSON");
        let id = created["id"].as_u64().expect("id");
        let detail = wait_for_state(client, &server.base, id, "downloading").await;
        assert_eq!(detail["state"], "downloading", "应进入下载中：{detail}");
        // 等到 engine 连上沉默 peer（此时 tracker 的 started announce 已完成）。
        tokio::time::timeout(Duration::from_secs(5), accepted_rx.recv())
            .await
            .expect("等待 peer 连接超时")
            .expect("连接通知通道关闭");
        StallingTorrent {
            id,
            data,
            closed_rx,
            tracker_rx,
        }
    }

    /// 通过 multipart 上传 `.torrent`（字段名 file）。
    async fn upload(
        client: &reqwest::Client,
        base: &str,
        torrent_bytes: &[u8],
    ) -> reqwest::Response {
        let boundary = "----shoals-boundary-7MA4YWxkTrZu0gW";
        let mut body = Vec::new();
        body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"x.torrent\"\r\nContent-Type: application/x-bittorrent\r\n\r\n"
            )
            .as_bytes(),
        );
        body.extend_from_slice(torrent_bytes);
        body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        client
            .post(format!("{base}/api/v1/torrents"))
            .header(
                "content-type",
                format!("multipart/form-data; boundary={boundary}"),
            )
            .body(body)
            .send()
            .await
            .expect("上传请求失败")
    }

    /// 轮询详情直到 `state == want`（最多 5 秒），返回最后一次详情 JSON。
    async fn wait_for_state(
        client: &reqwest::Client,
        base: &str,
        id: u64,
        want: &str,
    ) -> serde_json::Value {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let value: serde_json::Value = client
                .get(format!("{base}/api/v1/torrents/{id}"))
                .send()
                .await
                .expect("请求失败")
                .json()
                .await
                .expect("JSON 解析失败");
            if value["state"] == want || Instant::now() >= deadline {
                return value;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// 断言是统一错误 JSON：`{code, message}` 两个字符串字段。
    async fn assert_error_json(
        response: reqwest::Response,
        status: u16,
        code: &str,
    ) -> serde_json::Value {
        assert_eq!(response.status().as_u16(), status, "状态码不符");
        let value: serde_json::Value = response.json().await.expect("错误响应应为 JSON");
        let object = value.as_object().expect("错误响应应为对象");
        let mut keys: Vec<&str> = object.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            vec!["code", "message"],
            "错误 JSON 只应有 code/message"
        );
        assert_eq!(value["code"], code);
        assert!(
            value["message"].as_str().is_some_and(|m| !m.is_empty()),
            "message 应为非空字符串"
        );
        value
    }

    #[tokio::test]
    async fn session_info_and_empty_list() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();
        let response = client
            .get(format!("{}/api/v1/session", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let value: serde_json::Value = response.json().await.expect("JSON");
        assert_eq!(value["version"], env!("CARGO_PKG_VERSION"));
        assert_eq!(
            value["default_out_dir"],
            server.out_dir.path().display().to_string()
        );

        let response = client
            .get(format!("{}/api/v1/torrents", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let list: serde_json::Value = response.json().await.expect("JSON");
        assert_eq!(list, serde_json::json!([]));
        server.stop().await;
    }

    #[tokio::test]
    async fn upload_list_detail_delete_flow() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();
        let data = sample_data(1000, 7);
        // 预置完整文件：上传后引擎重校验为已完成，无需任何 peer。
        std::fs::write(server.out_dir.path().join("movie.bin"), &data).expect("写入预置文件失败");
        let torrent = build_torrent("movie.bin", &data, 16384);

        let response = upload(&client, &server.base, &torrent).await;
        assert_eq!(response.status(), 201);
        let created: serde_json::Value = response.json().await.expect("JSON");
        let id = created["id"].as_u64().expect("应有 id");
        assert_eq!(created["name"], "movie.bin");
        let info_hash = created["info_hash"].as_str().expect("应有 info_hash");
        assert_eq!(info_hash.len(), 40);

        let detail = wait_for_state(&client, &server.base, id, "seeding").await;
        assert_eq!(detail["state"], "seeding");
        assert_eq!(detail["id"], id);
        assert_eq!(detail["total_bytes"], 1000);
        assert_eq!(detail["downloaded_bytes"], 1000);
        assert_eq!(detail["progress"], 1.0);
        assert_eq!(detail["up_bps"], 0);
        assert_eq!(detail["error"], serde_json::Value::Null);
        assert_eq!(
            detail["files"],
            serde_json::json!([{ "path": "movie.bin", "length": 1000, "priority": "normal" }])
        );
        // 摘要字段齐全（plan §3.5）。
        for key in [
            "id",
            "name",
            "info_hash",
            "state",
            "total_bytes",
            "downloaded_bytes",
            "progress",
            "down_bps",
            "up_bps",
            "peers",
            "error",
        ] {
            assert!(detail.get(key).is_some(), "详情缺少字段 {key}");
        }

        // 列表包含该 torrent。
        let list: serde_json::Value = client
            .get(format!("{}/api/v1/torrents", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON");
        assert_eq!(list.as_array().map(Vec::len), Some(1));
        assert_eq!(list[0]["id"], id);
        assert_eq!(list[0]["state"], "seeding");

        // 删除（delete_files=true）→ 204，文件被删，详情 404。
        let response = client
            .delete(format!(
                "{}/api/v1/torrents/{id}?delete_files=true",
                server.base
            ))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 204);
        assert!(
            !server.out_dir.path().join("movie.bin").exists(),
            "delete_files=true 应删除输出文件"
        );
        let response = client
            .get(format!("{}/api/v1/torrents/{id}", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 404, "not_found").await;
        let list: serde_json::Value = client
            .get(format!("{}/api/v1/torrents", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON");
        assert_eq!(list, serde_json::json!([]));
        server.stop().await;
    }

    #[tokio::test]
    async fn delete_multi_file_torrent_removes_files_under_name_dir() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();
        let a = sample_data(1000, 1);
        let b = sample_data(700, 2);
        let torrent = build_multifile_torrent("bundle", &a, &b, 16384);
        // 预置完整数据：多文件按标准布局放在 <out>/bundle/ 下（与 Storage::prepare 一致）。
        let root = server.out_dir.path().join("bundle");
        std::fs::create_dir_all(root.join("sub")).expect("创建目录失败");
        std::fs::write(root.join("a.txt"), &a).expect("写入预置文件失败");
        std::fs::write(root.join("sub").join("b.bin"), &b).expect("写入预置文件失败");

        let created: serde_json::Value = upload(&client, &server.base, &torrent)
            .await
            .json()
            .await
            .expect("JSON");
        let id = created["id"].as_u64().expect("应有 id");
        wait_for_state(&client, &server.base, id, "seeding").await;

        let response = client
            .delete(format!(
                "{}/api/v1/torrents/{id}?delete_files=true",
                server.base
            ))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 204);
        assert!(
            !root.join("a.txt").exists(),
            "delete_files=true 应删除 <name>/a.txt"
        );
        assert!(
            !root.join("sub").join("b.bin").exists(),
            "delete_files=true 应删除 <name>/sub/b.bin"
        );
        server.stop().await;
    }

    #[tokio::test]
    async fn delete_without_flag_keeps_files() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();
        let data = sample_data(500, 3);
        std::fs::write(server.out_dir.path().join("keep.bin"), &data).expect("写入预置文件失败");
        let torrent = build_torrent("keep.bin", &data, 16384);
        let created: serde_json::Value = upload(&client, &server.base, &torrent)
            .await
            .json()
            .await
            .expect("JSON");
        let id = created["id"].as_u64().expect("应有 id");
        wait_for_state(&client, &server.base, id, "seeding").await;

        let response = client
            .delete(format!("{}/api/v1/torrents/{id}", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 204);
        assert!(
            server.out_dir.path().join("keep.bin").exists(),
            "默认 delete_files=false 不应删除文件"
        );
        server.stop().await;
    }

    #[tokio::test]
    async fn duplicate_info_hash_returns_409() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();
        let data = sample_data(300, 1);
        let torrent = build_torrent("dup.bin", &data, 16384);
        let first = upload(&client, &server.base, &torrent).await;
        assert_eq!(first.status(), 201);
        let first_value: serde_json::Value = first.json().await.expect("JSON");

        let second = upload(&client, &server.base, &torrent).await;
        let error = assert_error_json(second, 409, "duplicate_info_hash").await;
        assert!(
            error["message"]
                .as_str()
                .is_some_and(|m| m.contains(first_value["info_hash"].as_str().unwrap_or(""))),
            "重复错误应包含 info_hash：{error}"
        );
        // 仍然只有一个 torrent。
        let list: serde_json::Value = client
            .get(format!("{}/api/v1/torrents", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON");
        assert_eq!(list.as_array().map(Vec::len), Some(1));
        server.stop().await;
    }

    #[tokio::test]
    async fn invalid_uploads_return_unified_json_errors() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();

        // 1) 不是合法 torrent。
        let response = upload(&client, &server.base, b"definitely not bencode").await;
        assert_error_json(response, 400, "invalid_torrent").await;

        // 2) multipart 中没有文件字段。
        let response = client
            .post(format!("{}/api/v1/torrents", server.base))
            .header("content-type", "multipart/form-data; boundary=----b")
            .body("------b\r\nContent-Disposition: form-data; name=\"note\"\r\n\r\nhello\r\n------b--\r\n")
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 400, "invalid_request").await;

        // 3) 不是 multipart。
        let response = client
            .post(format!("{}/api/v1/torrents", server.base))
            .header("content-type", "application/json")
            .body("{}")
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 400, "invalid_request").await;

        // 4) 超过 10 MiB 上限。
        let oversized = vec![b'x'; MAX_TORRENT_SIZE + 1];
        let response = upload(&client, &server.base, &oversized).await;
        assert_error_json(response, 413, "torrent_too_large").await;

        // 出错后服务仍正常响应（不 panic）。
        let response = client
            .get(format!("{}/api/v1/session", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        server.stop().await;
    }

    #[tokio::test]
    async fn failed_download_reports_error_state() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();
        let data = sample_data(1000, 9);
        // 不预置文件、torrent 无 tracker 也无 --peer：引擎很快以 NoPeers 失败。
        let torrent = build_torrent("missing.bin", &data, 16384);
        let created: serde_json::Value = upload(&client, &server.base, &torrent)
            .await
            .json()
            .await
            .expect("JSON");
        let id = created["id"].as_u64().expect("应有 id");
        let detail = wait_for_state(&client, &server.base, id, "error").await;
        assert_eq!(detail["state"], "error");
        assert!(
            detail["error"].as_str().is_some_and(|m| !m.is_empty()),
            "error 字段应说明原因：{detail}"
        );
        assert_eq!(detail["progress"], 0.0);
        server.stop().await;
    }

    #[tokio::test]
    async fn pause_disconnects_peers_and_resume_completes() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();
        let mut stalling = upload_stalling_torrent(&server, &client).await;

        // 下载中不允许 resume。
        let response = client
            .post(format!(
                "{}/api/v1/torrents/{}/resume",
                server.base, stalling.id
            ))
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 409, "invalid_state").await;

        // 暂停：200 + 详情，状态 paused，速度与 peers 归零。
        let response = client
            .post(format!(
                "{}/api/v1/torrents/{}/pause",
                server.base, stalling.id
            ))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let paused: serde_json::Value = response.json().await.expect("JSON");
        assert_eq!(paused["id"], stalling.id);
        assert_eq!(paused["state"], "paused");
        assert_eq!(paused["down_bps"], 0);
        assert_eq!(paused["up_bps"], 0);
        assert_eq!(paused["peers"], 0);
        assert_eq!(paused["progress"], 0.0);
        assert_eq!(paused["files"].as_array().map(Vec::len), Some(1));

        // peer 连接被关闭（沉默 peer 读到 EOF）。
        tokio::time::timeout(Duration::from_secs(5), stalling.closed_rx.recv())
            .await
            .expect("等待 peer 断开超时")
            .expect("断开通知通道关闭");

        // tracker 收到 stopped。
        let stopped = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(event) = stalling.tracker_rx.recv().await {
                if event == "stopped" {
                    return true;
                }
            }
            false
        })
        .await
        .expect("等待 stopped announce 超时");
        assert!(stopped, "暂停应 announce stopped");

        // 幂等：再次 pause 仍是 200 paused。
        let response = client
            .post(format!(
                "{}/api/v1/torrents/{}/pause",
                server.base, stalling.id
            ))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let again: serde_json::Value = response.json().await.expect("JSON");
        assert_eq!(again["state"], "paused");

        // 暂停后状态保持 paused（不会因 peer 超时变成 error）。
        tokio::time::sleep(Duration::from_millis(200)).await;
        let detail: serde_json::Value = client
            .get(format!("{}/api/v1/torrents/{}", server.base, stalling.id))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON");
        assert_eq!(detail["state"], "paused");

        // 补全数据后恢复：返回非 paused，重新校验后完成。
        std::fs::write(server.out_dir.path().join("pause.bin"), &stalling.data)
            .expect("写入完整数据失败");
        let response = client
            .post(format!(
                "{}/api/v1/torrents/{}/resume",
                server.base, stalling.id
            ))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let resumed: serde_json::Value = response.json().await.expect("JSON");
        assert_eq!(resumed["id"], stalling.id);
        assert_ne!(resumed["state"], "paused");
        assert!(
            matches!(
                resumed["state"].as_str(),
                Some("verifying" | "downloading" | "seeding" | "done")
            ),
            "恢复后的状态异常：{resumed}"
        );

        let seeded = wait_for_state(&client, &server.base, stalling.id, "seeding").await;
        assert_eq!(
            seeded["state"], "seeding",
            "恢复后应完成并进入做种：{seeded}"
        );
        assert_eq!(seeded["progress"], 1.0);
        assert_eq!(seeded["downloaded_bytes"], stalling.data.len() as u64);

        // 做种中 resume 不合法（非 paused）；pause 可停止做种，resume 后重新进入 seeding。
        let response = client
            .post(format!(
                "{}/api/v1/torrents/{}/resume",
                server.base, stalling.id
            ))
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 409, "invalid_state").await;

        let response = client
            .post(format!(
                "{}/api/v1/torrents/{}/pause",
                server.base, stalling.id
            ))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let paused: serde_json::Value = response.json().await.expect("JSON");
        assert_eq!(paused["state"], "paused");

        let response = client
            .post(format!(
                "{}/api/v1/torrents/{}/resume",
                server.base, stalling.id
            ))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let seeded_again = wait_for_state(&client, &server.base, stalling.id, "seeding").await;
        assert_eq!(
            seeded_again["state"], "seeding",
            "暂停做种后恢复应重新进入 seeding：{seeded_again}"
        );
        server.stop().await;
    }

    #[tokio::test]
    async fn pause_and_resume_validate_state_and_ids() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();

        // 不存在 / 非法 id。
        for action in ["pause", "resume"] {
            let response = client
                .post(format!("{}/api/v1/torrents/999/{action}", server.base))
                .send()
                .await
                .expect("请求失败");
            assert_error_json(response, 404, "not_found").await;

            let response = client
                .post(format!(
                    "{}/api/v1/torrents/not-a-number/{action}",
                    server.base
                ))
                .send()
                .await
                .expect("请求失败");
            assert_error_json(response, 400, "invalid_request").await;
        }

        // 已完成的 torrent 进入 seeding：resume 不合法（非 paused）→ 409；
        // pause 可停止做种，resume 后重新回到 seeding。
        let data = sample_data(1000, 44);
        std::fs::write(server.out_dir.path().join("done.bin"), &data).expect("写入失败");
        let torrent = build_torrent("done.bin", &data, 16384);
        let created: serde_json::Value = upload(&client, &server.base, &torrent)
            .await
            .json()
            .await
            .expect("JSON");
        let id = created["id"].as_u64().expect("id");
        let detail = wait_for_state(&client, &server.base, id, "seeding").await;
        assert_eq!(detail["state"], "seeding");
        let response = client
            .post(format!("{}/api/v1/torrents/{id}/resume", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 409, "invalid_state").await;
        let response = client
            .post(format!("{}/api/v1/torrents/{id}/pause", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let paused: serde_json::Value = response.json().await.expect("JSON");
        assert_eq!(paused["state"], "paused");
        let response = client
            .post(format!("{}/api/v1/torrents/{id}/resume", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let detail = wait_for_state(&client, &server.base, id, "seeding").await;
        assert_eq!(detail["state"], "seeding");

        // 出错的 torrent：pause / resume 都 409。
        let missing = sample_data(500, 55);
        let torrent = build_torrent("missing.bin", &missing, 16384);
        let created: serde_json::Value = upload(&client, &server.base, &torrent)
            .await
            .json()
            .await
            .expect("JSON");
        let id = created["id"].as_u64().expect("id");
        let detail = wait_for_state(&client, &server.base, id, "error").await;
        assert_eq!(detail["state"], "error");
        for action in ["pause", "resume"] {
            let response = client
                .post(format!("{}/api/v1/torrents/{id}/{action}", server.base))
                .send()
                .await
                .expect("请求失败");
            assert_error_json(response, 409, "invalid_state").await;
        }
        server.stop().await;
    }

    #[tokio::test]
    async fn delete_works_on_paused_torrent() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();
        let stalling = upload_stalling_torrent(&server, &client).await;

        let response = client
            .post(format!(
                "{}/api/v1/torrents/{}/pause",
                server.base, stalling.id
            ))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);

        let response = client
            .delete(format!(
                "{}/api/v1/torrents/{}?delete_files=false",
                server.base, stalling.id
            ))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 204);

        let response = client
            .get(format!("{}/api/v1/torrents/{}", server.base, stalling.id))
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 404, "not_found").await;
        server.stop().await;
    }

    /// 作为普通 BT 对端连接共享监听端口并发送握手。
    async fn bt_connect(bt_port: u16, info_hash: [u8; 20], peer_id: [u8; 20]) -> TcpStream {
        let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, bt_port))
            .await
            .expect("连接共享 BT 端口失败");
        stream
            .write_all(&Handshake::new(info_hash, peer_id).encode())
            .await
            .expect("发送握手失败");
        stream.flush().await.expect("flush 握手失败");
        stream
    }

    /// 读取服务端握手并校验（info_hash 一致、peer_id 不是自己）。
    async fn read_server_handshake(
        stream: &mut TcpStream,
        info_hash: [u8; 20],
        own_peer_id: [u8; 20],
    ) -> Handshake {
        let mut buf = [0u8; handshake::HANDSHAKE_LEN];
        tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut buf))
            .await
            .expect("等待服务端握手超时")
            .expect("读取服务端握手失败");
        handshake::parse(&buf, &info_hash, &own_peer_id).expect("服务端握手应合法")
    }

    /// 断言服务端关闭连接（读到 EOF；Windows 下可能是连接重置）。
    async fn expect_peer_closed(stream: &mut TcpStream) {
        let mut buf = [0u8; 1];
        let result = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf))
            .await
            .expect("等待服务端关闭连接超时");
        match result {
            Ok(0) => {}
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::ConnectionAborted
                        | std::io::ErrorKind::BrokenPipe
                        | std::io::ErrorKind::UnexpectedEof
                ) => {}
            Ok(n) => panic!("服务端应关闭连接，却读到 {n} 字节"),
            Err(err) => panic!("等待关闭时出现非预期错误：{err}"),
        }
    }

    /// 读取下一条非 keepalive 的协议消息。
    async fn read_non_keepalive(stream: &mut TcpStream) -> Message {
        loop {
            let msg = tokio::time::timeout(Duration::from_secs(5), message::read_message(stream))
                .await
                .expect("等待消息超时")
                .expect("消息应合法");
            if !matches!(msg, Message::KeepAlive) {
                return msg;
            }
        }
    }

    #[tokio::test]
    async fn shared_listener_routes_and_serves_seeded_data() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();

        // 两个预置完整的 torrent（A、B）→ 进入 seeding。
        let data_a = sample_data(40_000, 91);
        let data_b = sample_data(25_000, 92);
        std::fs::write(server.out_dir.path().join("a.bin"), &data_a).expect("写入失败");
        std::fs::write(server.out_dir.path().join("b.bin"), &data_b).expect("写入失败");
        let torrent_a = build_torrent("a.bin", &data_a, 16384);
        let torrent_b = build_torrent("b.bin", &data_b, 16384);
        let hash_a = metainfo::from_bytes(&torrent_a).expect("A 合法").info_hash;
        let hash_b = metainfo::from_bytes(&torrent_b).expect("B 合法").info_hash;

        let created_a: serde_json::Value = upload(&client, &server.base, &torrent_a)
            .await
            .json()
            .await
            .expect("JSON");
        let id_a = created_a["id"].as_u64().expect("id");
        let created_b: serde_json::Value = upload(&client, &server.base, &torrent_b)
            .await
            .json()
            .await
            .expect("JSON");
        let id_b = created_b["id"].as_u64().expect("id");
        assert_eq!(
            wait_for_state(&client, &server.base, id_a, "seeding").await["state"],
            "seeding"
        );
        assert_eq!(
            wait_for_state(&client, &server.base, id_b, "seeding").await["state"],
            "seeding"
        );

        // 未知 info_hash：立即关闭。
        let mut unknown = bt_connect(server.bt_port, [0xEE; 20], [0x11; 20]).await;
        expect_peer_closed(&mut unknown).await;

        // 非法握手头：立即关闭。
        let mut invalid = TcpStream::connect((Ipv4Addr::LOCALHOST, server.bt_port))
            .await
            .expect("连接共享 BT 端口失败");
        invalid
            .write_all(&[0u8; handshake::HANDSHAKE_LEN])
            .await
            .expect("写入非法握手失败");
        invalid.flush().await.expect("flush 失败");
        expect_peer_closed(&mut invalid).await;

        // A：握手响应 info_hash 为 A → bitfield 声明全部 3 个 piece → interested/unchoke →
        // 请求首块并校验数据与源文件一致。
        let peer_id_a = [0x22; 20];
        let mut peer_a = bt_connect(server.bt_port, hash_a, peer_id_a).await;
        let handshake_a = read_server_handshake(&mut peer_a, hash_a, peer_id_a).await;
        assert_eq!(handshake_a.info_hash, hash_a);
        match read_non_keepalive(&mut peer_a).await {
            Message::Bitfield(bytes) => {
                assert_eq!(bytes.len(), 1, "3 个 piece 的位图应为 1 字节");
                assert_eq!(bytes[0] & 0b1110_0000, 0b1110_0000, "应声明拥有全部 piece");
            }
            other => panic!("应先收到 bitfield，实际：{other:?}"),
        }
        message::write_message(&mut peer_a, &Message::Interested)
            .await
            .expect("发送 interested 失败");
        match read_non_keepalive(&mut peer_a).await {
            Message::Unchoke => {}
            other => panic!("应收到 unchoke，实际：{other:?}"),
        }
        message::write_message(
            &mut peer_a,
            &Message::Request {
                index: 0,
                begin: 0,
                length: 16384,
            },
        )
        .await
        .expect("发送 request 失败");
        match read_non_keepalive(&mut peer_a).await {
            Message::Piece {
                index,
                begin,
                block,
            } => {
                assert_eq!((index, begin), (0, 0));
                assert_eq!(block, data_a[..16384]);
            }
            other => panic!("应收到 piece，实际：{other:?}"),
        }

        // B 同样经共享端口路由到 B 的引擎（握手 info_hash 与位图）。
        let peer_id_b = [0x33; 20];
        let mut peer_b = bt_connect(server.bt_port, hash_b, peer_id_b).await;
        let handshake_b = read_server_handshake(&mut peer_b, hash_b, peer_id_b).await;
        assert_eq!(handshake_b.info_hash, hash_b);
        match read_non_keepalive(&mut peer_b).await {
            Message::Bitfield(bytes) => {
                assert_eq!(bytes.len(), 1, "2 个 piece 的位图应为 1 字节");
                assert_eq!(bytes[0] & 0b1100_0000, 0b1100_0000, "应声明拥有全部 piece");
            }
            other => panic!("B 应先收到 bitfield，实际：{other:?}"),
        }

        // 暂停 A：已有连接被关闭，新连接因路由释放立即关闭。
        let response = client
            .post(format!("{}/api/v1/torrents/{id_a}/pause", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        expect_peer_closed(&mut peer_a).await;
        let mut rejected = bt_connect(server.bt_port, hash_a, [0x44; 20]).await;
        expect_peer_closed(&mut rejected).await;

        // 恢复 A：重新注册路由，新握手可被路由到 A 的引擎。
        let response = client
            .post(format!("{}/api/v1/torrents/{id_a}/resume", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        assert_eq!(
            wait_for_state(&client, &server.base, id_a, "seeding").await["state"],
            "seeding"
        );
        let peer_id_a2 = [0x55; 20];
        let mut peer_a2 = bt_connect(server.bt_port, hash_a, peer_id_a2).await;
        let handshake_a2 = read_server_handshake(&mut peer_a2, hash_a, peer_id_a2).await;
        assert_eq!(handshake_a2.info_hash, hash_a);

        // 删除 B：已有连接被关闭，新连接因路由释放立即关闭。
        let response = client
            .delete(format!("{}/api/v1/torrents/{id_b}", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 204);
        let mut b_gone = bt_connect(server.bt_port, hash_b, [0x66; 20]).await;
        expect_peer_closed(&mut b_gone).await;
        expect_peer_closed(&mut peer_b).await;
        server.stop().await;
    }

    #[tokio::test]
    async fn no_seed_finishes_in_done_and_closes_inbound() {
        let server = start_test_server_with_seeding(false).await;
        let client = reqwest::Client::new();

        // 先订阅 SSE，确认 --no-seed 下完成仍广播 completed（状态为 done）。
        let response = client
            .get(format!("{}/api/v1/events", server.base))
            .send()
            .await
            .expect("连接 SSE 失败");
        assert_eq!(response.status(), 200);
        let mut stream = Box::pin(response.bytes_stream());
        let mut buffer = String::new();

        let data = sample_data(20_000, 66);
        std::fs::write(server.out_dir.path().join("noseed.bin"), &data).expect("写入失败");
        let torrent = build_torrent("noseed.bin", &data, 16384);
        let info_hash = metainfo::from_bytes(&torrent)
            .expect("torrent 应合法")
            .info_hash;
        let created: serde_json::Value = upload(&client, &server.base, &torrent)
            .await
            .json()
            .await
            .expect("JSON");
        let id = created["id"].as_u64().expect("id");

        let detail = wait_for_state(&client, &server.base, id, "done").await;
        assert_eq!(
            detail["state"], "done",
            "关闭做种后完成态应为 done：{detail}"
        );
        assert_eq!(detail["progress"], 1.0);
        read_sse_until(&mut stream, &mut buffer, |text| {
            text.contains("event: added") && text.contains("event: completed")
        })
        .await;
        let events = parse_sse_events(&buffer);
        let completed = events
            .iter()
            .find(|(name, _)| name == "completed")
            .expect("应有 completed 事件");
        let completed: serde_json::Value = serde_json::from_str(&completed.1).expect("JSON");
        assert_eq!(completed["id"], id);
        assert_eq!(completed["state"], "done");

        // 不再做种：新入站握手立即被关闭；done 状态不可暂停/恢复。
        let mut inbound = bt_connect(server.bt_port, info_hash, [0x77; 20]).await;
        expect_peer_closed(&mut inbound).await;
        for action in ["pause", "resume"] {
            let response = client
                .post(format!("{}/api/v1/torrents/{id}/{action}", server.base))
                .send()
                .await
                .expect("请求失败");
            assert_error_json(response, 409, "invalid_state").await;
        }
        server.stop().await;
    }

    #[tokio::test]
    async fn patch_files_updates_priorities_and_restarts_task() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();

        // 两个文件预置完整数据（同一 piece 覆盖两文件），添加后进入 seeding。
        let a = sample_data(1000, 21);
        let b = sample_data(700, 22);
        let torrent = build_multifile_torrent("bundle", &a, &b, 16384);
        let root = server.out_dir.path().join("bundle");
        std::fs::create_dir_all(root.join("sub")).expect("创建目录失败");
        std::fs::write(root.join("a.txt"), &a).expect("写入 a 失败");
        std::fs::write(root.join("sub").join("b.bin"), &b).expect("写入 b 失败");
        let created: serde_json::Value = upload(&client, &server.base, &torrent)
            .await
            .json()
            .await
            .expect("JSON");
        let id = created["id"].as_u64().expect("id");
        let detail = wait_for_state(&client, &server.base, id, "seeding").await;
        assert_eq!(
            detail["files"][0]["priority"], "normal",
            "默认文件优先级为 normal：{detail}"
        );

        // 更新选择：跳过第二个文件 → 200 + 详情（state 回到 verifying 并重启任务）。
        let response = client
            .patch(format!("{}/api/v1/torrents/{id}/files", server.base))
            .json(&serde_json::json!({ "priorities": ["normal", "skip"] }))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let updated: serde_json::Value = response.json().await.expect("JSON");
        assert_eq!(updated["state"], "verifying");
        assert_eq!(updated["files"][0]["priority"], "normal");
        assert_eq!(updated["files"][1]["priority"], "skip");
        // 数据已完整：重启后重新校验 needed piece 并回到 seeding。
        let detail = wait_for_state(&client, &server.base, id, "seeding").await;
        assert_eq!(
            detail["state"], "seeding",
            "更新选择后应回到 seeding：{detail}"
        );
        assert_eq!(detail["files"][1]["priority"], "skip");

        // 暂停中只保存选择；恢复时应用。
        let response = client
            .post(format!("{}/api/v1/torrents/{id}/pause", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let response = client
            .patch(format!("{}/api/v1/torrents/{id}/files", server.base))
            .json(&serde_json::json!({ "priorities": ["high", "normal"] }))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let paused: serde_json::Value = response.json().await.expect("JSON");
        assert_eq!(paused["state"], "paused");
        assert_eq!(paused["files"][0]["priority"], "high");
        assert_eq!(paused["files"][1]["priority"], "normal");
        let response = client
            .post(format!("{}/api/v1/torrents/{id}/resume", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        assert_eq!(
            wait_for_state(&client, &server.base, id, "seeding").await["state"],
            "seeding"
        );

        // 校验错误：长度不符、全部 skip、非法取值、非法 JSON、不存在。
        let response = client
            .patch(format!("{}/api/v1/torrents/{id}/files", server.base))
            .json(&serde_json::json!({ "priorities": ["normal"] }))
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 400, "invalid_request").await;

        let response = client
            .patch(format!("{}/api/v1/torrents/{id}/files", server.base))
            .json(&serde_json::json!({ "priorities": ["skip", "skip"] }))
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 400, "invalid_request").await;

        let response = client
            .patch(format!("{}/api/v1/torrents/{id}/files", server.base))
            .json(&serde_json::json!({ "priorities": ["normal", "turbo"] }))
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 400, "invalid_request").await;

        let response = client
            .patch(format!("{}/api/v1/torrents/{id}/files", server.base))
            .header("content-type", "application/json")
            .body("{not json")
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 400, "invalid_request").await;

        let response = client
            .patch(format!("{}/api/v1/torrents/999/files", server.base))
            .json(&serde_json::json!({ "priorities": ["normal"] }))
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 404, "not_found").await;

        // error 状态：409。
        let missing = sample_data(500, 23);
        let missing_torrent = build_torrent("missing.bin", &missing, 16384);
        let created: serde_json::Value = upload(&client, &server.base, &missing_torrent)
            .await
            .json()
            .await
            .expect("JSON");
        let missing_id = created["id"].as_u64().expect("id");
        let detail = wait_for_state(&client, &server.base, missing_id, "error").await;
        assert_eq!(detail["state"], "error");
        let response = client
            .patch(format!(
                "{}/api/v1/torrents/{missing_id}/files",
                server.base
            ))
            .json(&serde_json::json!({ "priorities": ["normal"] }))
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 409, "invalid_state").await;
        server.stop().await;
    }

    #[tokio::test]
    async fn limits_api_updates_global_and_per_torrent() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();

        // 初始全局限速为 0（不限）。
        let info: serde_json::Value = client
            .get(format!("{}/api/v1/session", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON");
        assert_eq!(info["max_down_bps"], 0);
        assert_eq!(info["max_up_bps"], 0);

        // PATCH /session 动态更新全局限速并返回新 SessionInfo。
        let response = client
            .patch(format!("{}/api/v1/session", server.base))
            .json(&serde_json::json!({ "max_down_bps": 123456, "max_up_bps": 7890 }))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let updated: serde_json::Value = response.json().await.expect("JSON");
        assert_eq!(updated["max_down_bps"], 123456);
        assert_eq!(updated["max_up_bps"], 7890);
        let info: serde_json::Value = client
            .get(format!("{}/api/v1/session", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON");
        assert_eq!(info["max_down_bps"], 123456);
        assert_eq!(info["max_up_bps"], 7890);

        // 非法请求体（非 JSON / 负数）→ 400。
        let response = client
            .patch(format!("{}/api/v1/session", server.base))
            .header("content-type", "application/json")
            .body("{not json")
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 400, "invalid_request").await;
        let response = client
            .patch(format!("{}/api/v1/session", server.base))
            .json(&serde_json::json!({ "max_down_bps": -1, "max_up_bps": 0 }))
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 400, "invalid_request").await;

        // 添加完整 torrent（进入 seeding），详情默认每 torrent 限速 0。
        let data = sample_data(1000, 31);
        std::fs::write(server.out_dir.path().join("limited.bin"), &data).expect("写入失败");
        let torrent = build_torrent("limited.bin", &data, 16384);
        let created: serde_json::Value = upload(&client, &server.base, &torrent)
            .await
            .json()
            .await
            .expect("JSON");
        let id = created["id"].as_u64().expect("id");
        let detail = wait_for_state(&client, &server.base, id, "seeding").await;
        assert_eq!(detail["max_down_bps"], 0);
        assert_eq!(detail["max_up_bps"], 0);

        // PATCH /torrents/{id}/limits：动态更新，不改变任务状态（不重启）。
        let response = client
            .patch(format!("{}/api/v1/torrents/{id}/limits", server.base))
            .json(&serde_json::json!({ "max_down_bps": 1111, "max_up_bps": 2222 }))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let updated: serde_json::Value = response.json().await.expect("JSON");
        assert_eq!(updated["state"], "seeding", "改限速不应重启任务");
        assert_eq!(updated["max_down_bps"], 1111);
        assert_eq!(updated["max_up_bps"], 2222);
        let detail: serde_json::Value = client
            .get(format!("{}/api/v1/torrents/{id}", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON");
        assert_eq!(detail["max_down_bps"], 1111);
        assert_eq!(detail["max_up_bps"], 2222);
        // 全局限速保持独立。
        let info: serde_json::Value = client
            .get(format!("{}/api/v1/session", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON");
        assert_eq!(info["max_down_bps"], 123456);

        // 不存在 / 非法请求体。
        let response = client
            .patch(format!("{}/api/v1/torrents/999/limits", server.base))
            .json(&serde_json::json!({ "max_down_bps": 1, "max_up_bps": 1 }))
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 404, "not_found").await;
        let response = client
            .patch(format!("{}/api/v1/torrents/{id}/limits", server.base))
            .header("content-type", "application/json")
            .body("{bad")
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 400, "invalid_request").await;
        server.stop().await;
    }

    #[tokio::test]
    async fn queue_download_limit_promotes_on_completion_pause_and_delete() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();

        // 限制最多 1 个下载任务（做种不限）。
        let response = client
            .patch(format!("{}/api/v1/session", server.base))
            .json(&serde_json::json!({ "max_active_downloads": 1 }))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let info: serde_json::Value = response.json().await.expect("JSON");
        assert_eq!(info["max_active_downloads"], 1);
        assert_eq!(info["max_active_seeds"], 0);

        // 预置完整数据：先添加 T（占下载槽校验），立即添加 U → U 排队；
        // T 校验完成进入 seeding 释放下载槽 → U 被提升并完成。
        let data_t = sample_data(1000, 41);
        let data_u = sample_data(1200, 42);
        std::fs::write(server.out_dir.path().join("t.bin"), &data_t).expect("写入失败");
        std::fs::write(server.out_dir.path().join("u.bin"), &data_u).expect("写入失败");
        let created_t: serde_json::Value = upload(
            &client,
            &server.base,
            &build_torrent("t.bin", &data_t, 16384),
        )
        .await
        .json()
        .await
        .expect("JSON");
        let id_t = created_t["id"].as_u64().expect("id");
        let created_u: serde_json::Value = upload(
            &client,
            &server.base,
            &build_torrent("u.bin", &data_u, 16384),
        )
        .await
        .json()
        .await
        .expect("JSON");
        let id_u = created_u["id"].as_u64().expect("id");
        assert_eq!(created_u["state"], "queued", "下载槽已满，新任务应排队");
        assert_eq!(
            wait_for_state(&client, &server.base, id_t, "seeding").await["state"],
            "seeding"
        );
        assert_eq!(
            wait_for_state(&client, &server.base, id_u, "seeding").await["state"],
            "seeding",
            "下载槽释放后应自动提升排队任务"
        );

        // 暂停释放：下载任务 S1 占下载槽，D 排队；暂停 S1 → D 被提升。
        let stall1 = upload_stalling_torrent_named(&server, &client, "stall1.bin", 101).await;
        let data_d = sample_data(900, 43);
        std::fs::write(server.out_dir.path().join("d.bin"), &data_d).expect("写入失败");
        let created_d: serde_json::Value = upload(
            &client,
            &server.base,
            &build_torrent("d.bin", &data_d, 16384),
        )
        .await
        .json()
        .await
        .expect("JSON");
        let id_d = created_d["id"].as_u64().expect("id");
        assert_eq!(created_d["state"], "queued");
        let response = client
            .post(format!(
                "{}/api/v1/torrents/{}/pause",
                server.base, stall1.id
            ))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        assert_eq!(
            wait_for_state(&client, &server.base, id_d, "seeding").await["state"],
            "seeding",
            "暂停释放下载槽后应提升排队任务"
        );

        // 删除释放：S2 占下载槽，E 排队；删除 S2 → E 被提升。
        let stall2 = upload_stalling_torrent_named(&server, &client, "stall2.bin", 102).await;
        let data_e = sample_data(800, 44);
        std::fs::write(server.out_dir.path().join("e.bin"), &data_e).expect("写入失败");
        let created_e: serde_json::Value = upload(
            &client,
            &server.base,
            &build_torrent("e.bin", &data_e, 16384),
        )
        .await
        .json()
        .await
        .expect("JSON");
        let id_e = created_e["id"].as_u64().expect("id");
        assert_eq!(created_e["state"], "queued");
        let response = client
            .delete(format!("{}/api/v1/torrents/{}", server.base, stall2.id))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 204);
        assert_eq!(
            wait_for_state(&client, &server.base, id_e, "seeding").await["state"],
            "seeding",
            "删除释放下载槽后应提升排队任务"
        );
        server.stop().await;
    }

    #[tokio::test]
    async fn queue_seed_limit_and_dynamic_limits() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();

        // 做种并发上限 1（下载不限）。
        let response = client
            .patch(format!("{}/api/v1/session", server.base))
            .json(&serde_json::json!({ "max_active_seeds": 1 }))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let info: serde_json::Value = response.json().await.expect("JSON");
        assert_eq!(info["max_active_downloads"], 0);
        assert_eq!(info["max_active_seeds"], 1);

        let data_a = sample_data(1000, 51);
        let data_b = sample_data(1100, 52);
        std::fs::write(server.out_dir.path().join("sa.bin"), &data_a).expect("写入失败");
        std::fs::write(server.out_dir.path().join("sb.bin"), &data_b).expect("写入失败");
        let created_a: serde_json::Value = upload(
            &client,
            &server.base,
            &build_torrent("sa.bin", &data_a, 16384),
        )
        .await
        .json()
        .await
        .expect("JSON");
        let id_a = created_a["id"].as_u64().expect("id");
        assert_eq!(
            wait_for_state(&client, &server.base, id_a, "seeding").await["state"],
            "seeding"
        );

        // 第二个完整 torrent：校验完成后做种槽已满 → 进入 queued 等待做种槽。
        let created_b: serde_json::Value = upload(
            &client,
            &server.base,
            &build_torrent("sb.bin", &data_b, 16384),
        )
        .await
        .json()
        .await
        .expect("JSON");
        let id_b = created_b["id"].as_u64().expect("id");
        let detail_b = wait_for_state(&client, &server.base, id_b, "queued").await;
        assert_eq!(detail_b["state"], "queued", "做种槽已满应排队：{detail_b}");
        assert_eq!(detail_b["progress"], 1.0, "完成的任务排队做种仍应保留进度");

        // 暂停 A 释放做种槽 → B 被提升并进入 seeding。
        let response = client
            .post(format!("{}/api/v1/torrents/{id_a}/pause", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        assert_eq!(
            wait_for_state(&client, &server.base, id_b, "seeding").await["state"],
            "seeding",
            "做种槽释放后应提升排队做种的任务"
        );

        // 恢复已暂停的 A：做种槽仍被 B 占用 → 重新进入 queued。
        let response = client
            .post(format!("{}/api/v1/torrents/{id_a}/resume", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let resumed: serde_json::Value = response.json().await.expect("JSON");
        assert_eq!(
            resumed["state"], "queued",
            "满槽时恢复应重新排队：{resumed}"
        );

        // 动态调大做种上限到 2：立即提升 A 并进入 seeding；未给出的字段保持原值。
        let response = client
            .patch(format!("{}/api/v1/session", server.base))
            .json(&serde_json::json!({ "max_active_seeds": 2 }))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let info: serde_json::Value = response.json().await.expect("JSON");
        assert_eq!(info["max_active_seeds"], 2);
        assert_eq!(info["max_down_bps"], 0, "未给出的字段应保持原值");
        assert_eq!(
            wait_for_state(&client, &server.base, id_a, "seeding").await["state"],
            "seeding",
            "调大上限后应立即提升排队任务"
        );

        // 非法值（负数）→ 400。
        let response = client
            .patch(format!("{}/api/v1/session", server.base))
            .json(&serde_json::json!({ "max_active_downloads": -1 }))
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 400, "invalid_request").await;
        server.stop().await;
    }

    #[tokio::test]
    async fn pause_and_resume_emit_sse_events_and_snapshots() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();

        let response = client
            .get(format!("{}/api/v1/events", server.base))
            .send()
            .await
            .expect("连接 SSE 失败");
        assert_eq!(response.status(), 200);
        let mut stream = Box::pin(response.bytes_stream());
        let mut buffer = String::new();

        let stalling = upload_stalling_torrent(&server, &client).await;
        read_sse_until(&mut stream, &mut buffer, |text| {
            text.contains("event: added") && text.contains("event: snapshot")
        })
        .await;

        let response = client
            .post(format!(
                "{}/api/v1/torrents/{}/pause",
                server.base, stalling.id
            ))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        read_sse_until(&mut stream, &mut buffer, |text| {
            text.contains("event: paused")
        })
        .await;
        read_sse_until(&mut stream, &mut buffer, |text| {
            has_snapshot_with_state(text, stalling.id, "paused")
        })
        .await;

        std::fs::write(server.out_dir.path().join("pause.bin"), &stalling.data)
            .expect("写入完整数据失败");
        let response = client
            .post(format!(
                "{}/api/v1/torrents/{}/resume",
                server.base, stalling.id
            ))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        read_sse_until(&mut stream, &mut buffer, |text| {
            text.contains("event: resumed") && text.contains("event: completed")
        })
        .await;

        let events = parse_sse_events(&buffer);
        let names: Vec<&str> = events.iter().map(|(name, _)| name.as_str()).collect();
        for expected in ["added", "paused", "resumed", "completed"] {
            assert!(
                names.contains(&expected),
                "应包含 {expected} 事件：{names:?}"
            );
        }
        let paused = events
            .iter()
            .find(|(name, _)| name == "paused")
            .expect("应有 paused 事件");
        let paused: serde_json::Value = serde_json::from_str(&paused.1).expect("JSON");
        assert_eq!(paused["id"], stalling.id);
        assert_eq!(paused["state"], "paused");
        let resumed = events
            .iter()
            .find(|(name, _)| name == "resumed")
            .expect("应有 resumed 事件");
        let resumed: serde_json::Value = serde_json::from_str(&resumed.1).expect("JSON");
        assert_eq!(resumed["id"], stalling.id);
        assert_ne!(resumed["state"], "paused");
        server.stop().await;
    }

    /// 累计 SSE 缓冲中是否存在包含指定 id 且状态为 `state` 的 `snapshot`。
    fn has_snapshot_with_state(buffer: &str, id: u64, state: &str) -> bool {
        parse_sse_events(buffer)
            .iter()
            .filter(|(name, _)| name == "snapshot")
            .filter_map(|(_, data)| serde_json::from_str::<serde_json::Value>(data).ok())
            .any(|value| {
                value.as_array().is_some_and(|items| {
                    items
                        .iter()
                        .any(|item| item["id"] == id && item["state"] == state)
                })
            })
    }

    #[tokio::test]
    async fn unknown_routes_and_missing_resources_return_json() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();

        let response = client
            .get(format!("{}/api/v1/unknown", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 404, "not_found").await;

        for action in ["pause", "resume"] {
            let response = client
                .post(format!("{}/api/v1/torrents/1/{action}", server.base))
                .send()
                .await
                .expect("请求失败");
            assert_error_json(response, 404, "not_found").await;
        }

        let response = client
            .delete(format!("{}/api/v1/torrents/999", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 404, "not_found").await;

        let response = client
            .get(format!("{}/api/v1/torrents/not-a-number", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 400, "invalid_request").await;

        let response = client
            .delete(format!(
                "{}/api/v1/torrents/1?delete_files=maybe",
                server.base
            ))
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 400, "invalid_request").await;
        server.stop().await;
    }

    #[tokio::test]
    async fn host_and_origin_guard_rejects_non_loopback_origins() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();
        let url = format!("{}/api/v1/session", server.base);

        // 非本机 Host → 403 JSON。
        let response = client
            .get(&url)
            .header("host", "evil.example")
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 403, "forbidden").await;

        // 非本机 Origin → 403 JSON。
        for origin in [
            "http://evil.example",
            "null",
            "http://127.0.0.1.evil.example",
        ] {
            let response = client
                .get(&url)
                .header("origin", origin)
                .send()
                .await
                .expect("请求失败");
            assert_error_json(response, 403, "forbidden").await;
        }

        // 本机 Host / Origin → 放行。
        let response = client
            .get(&url)
            .header("host", "localhost:3030")
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let response = client
            .get(&url)
            .header("origin", "http://localhost:3030")
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        server.stop().await;
    }

    #[tokio::test]
    async fn static_hosting_serves_index_assets_and_spa_fallback() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();
        std::fs::create_dir_all(server.web_dir.path().join("assets")).expect("创建目录失败");
        std::fs::write(
            server.web_dir.path().join("assets").join("app.js"),
            "console.log('shoals');",
        )
        .expect("写入静态资源失败");

        // 根路径 → index.html。
        let response = client.get(&server.base).send().await.expect("请求失败");
        assert_eq!(response.status(), 200);
        let root_cache_control = response
            .headers()
            .get("cache-control")
            .and_then(|value| value.to_str().ok())
            .map(ToString::to_string);
        let body = response.text().await.expect("读取响应失败");
        assert!(body.contains("<html>index</html>"), "body：{body}");

        // 根路径的 HTML 不缓存。
        assert_eq!(
            root_cache_control.as_deref(),
            Some("no-cache"),
            "index.html 应 no-cache"
        );

        // 静态资源（hash 资源长缓存）。
        let response = client
            .get(format!("{}/assets/app.js", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        assert_eq!(
            response
                .headers()
                .get("cache-control")
                .and_then(|value| value.to_str().ok()),
            Some("public, max-age=31536000, immutable"),
            "hash 资源应长缓存"
        );
        assert_eq!(
            response.text().await.expect("读取响应失败"),
            "console.log('shoals');"
        );

        // SPA 未知路径 → 回退 index.html（HTML 不缓存）。
        let response = client
            .get(format!("{}/torrents/42", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        assert_eq!(
            response
                .headers()
                .get("cache-control")
                .and_then(|value| value.to_str().ok()),
            Some("no-cache"),
            "SPA 回退的 index.html 应 no-cache"
        );
        assert!(
            response
                .text()
                .await
                .expect("读取响应失败")
                .contains("<html>index</html>")
        );

        // API 未知路径不走静态回退，返回 JSON 404。
        let response = client
            .get(format!("{}/api/v1/nope", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_error_json(response, 404, "not_found").await;
        server.stop().await;
    }

    #[tokio::test]
    async fn concurrent_torrents_do_not_interfere() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();

        // A、B 预置完整数据（应进入 seeding）；C 缺数据且无 peer（应 error）。
        let data_a = sample_data(1000, 11);
        let data_b = sample_data(3000, 22);
        let data_c = sample_data(500, 33);
        std::fs::write(server.out_dir.path().join("a.bin"), &data_a).expect("写入失败");
        std::fs::write(server.out_dir.path().join("b.bin"), &data_b).expect("写入失败");
        let torrent_a = build_torrent("a.bin", &data_a, 16384);
        let torrent_b = build_torrent("b.bin", &data_b, 16384);
        let torrent_c = build_torrent("c.bin", &data_c, 16384);

        let id_a = upload(&client, &server.base, &torrent_a)
            .await
            .json::<serde_json::Value>()
            .await
            .expect("JSON")["id"]
            .as_u64()
            .expect("id");
        let id_b = upload(&client, &server.base, &torrent_b)
            .await
            .json::<serde_json::Value>()
            .await
            .expect("JSON")["id"]
            .as_u64()
            .expect("id");
        let id_c = upload(&client, &server.base, &torrent_c)
            .await
            .json::<serde_json::Value>()
            .await
            .expect("JSON")["id"]
            .as_u64()
            .expect("id");

        let detail_a = wait_for_state(&client, &server.base, id_a, "seeding").await;
        let detail_b = wait_for_state(&client, &server.base, id_b, "seeding").await;
        let detail_c = wait_for_state(&client, &server.base, id_c, "error").await;
        assert_eq!(detail_a["state"], "seeding");
        assert_eq!(detail_b["state"], "seeding");
        assert_eq!(detail_b["total_bytes"], 3000);
        assert_eq!(detail_c["state"], "error");

        let list: serde_json::Value = client
            .get(format!("{}/api/v1/torrents", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON");
        let list = list.as_array().expect("应为数组");
        assert_eq!(list.len(), 3);
        assert_eq!(list[0]["id"], id_a);
        assert_eq!(list[1]["id"], id_b);
        assert_eq!(list[2]["id"], id_c);

        // 删除 A（含文件）不影响 B。
        let response = client
            .delete(format!(
                "{}/api/v1/torrents/{id_a}?delete_files=true",
                server.base
            ))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 204);
        assert!(!server.out_dir.path().join("a.bin").exists());
        assert!(server.out_dir.path().join("b.bin").exists());
        let detail_b: serde_json::Value = client
            .get(format!("{}/api/v1/torrents/{id_b}", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON");
        assert_eq!(detail_b["state"], "seeding");
        assert_eq!(detail_b["name"], "b.bin");
        server.stop().await;
    }

    /// 解析已累积的 SSE 文本为 `(event, data)` 列表。
    fn parse_sse_events(buffer: &str) -> Vec<(String, String)> {
        buffer
            .split("\n\n")
            .filter_map(|block| {
                let mut event: Option<String> = None;
                let mut data = String::new();
                for line in block.lines() {
                    if let Some(value) = line.strip_prefix("event:") {
                        event = Some(value.trim().to_string());
                    } else if let Some(value) = line.strip_prefix("data:") {
                        data.push_str(value.trim());
                    }
                }
                event.map(|name| (name, data))
            })
            .collect()
    }

    /// 读取 SSE 流直到 `pred` 对累计缓冲成立（8 秒超时）。
    async fn read_sse_until<S, B, E>(
        stream: &mut S,
        buffer: &mut String,
        predicate: impl Fn(&str) -> bool,
    ) where
        S: tokio_stream::Stream<Item = Result<B, E>> + Unpin,
        B: AsRef<[u8]>,
        E: std::fmt::Display,
    {
        let deadline = Instant::now() + Duration::from_secs(8);
        while !predicate(buffer) {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "等待 SSE 事件超时：\n{buffer}");
            match tokio::time::timeout(remaining, stream.next()).await {
                Ok(Some(Ok(chunk))) => buffer.push_str(&String::from_utf8_lossy(chunk.as_ref())),
                Ok(Some(Err(err))) => panic!("读取 SSE 失败：{err}"),
                Ok(None) => break,
                Err(_) => panic!("等待 SSE 事件超时：\n{buffer}"),
            }
        }
        assert!(predicate(buffer), "未收到预期 SSE 事件：\n{buffer}");
    }

    #[tokio::test]
    async fn sse_stream_emits_added_snapshot_completed_and_removed() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();

        let response = client
            .get(format!("{}/api/v1/events", server.base))
            .send()
            .await
            .expect("连接 SSE 失败");
        assert_eq!(response.status(), 200);
        let content_type = response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(
            content_type.starts_with("text/event-stream"),
            "SSE content-type：{content_type}"
        );
        let mut stream = Box::pin(response.bytes_stream());
        let mut buffer = String::new();

        // 添加一个预置完整数据的 torrent → added、snapshot（1 Hz）、completed 事件。
        let data = sample_data(1000, 55);
        std::fs::write(server.out_dir.path().join("evt.bin"), &data).expect("写入失败");
        let torrent = build_torrent("evt.bin", &data, 16384);
        let created: serde_json::Value = upload(&client, &server.base, &torrent)
            .await
            .json()
            .await
            .expect("JSON");
        let id = created["id"].as_u64().expect("id");

        read_sse_until(&mut stream, &mut buffer, |text| {
            text.contains("event: added")
                && text.contains("event: snapshot")
                && text.contains("event: completed")
                && text.contains("event: transfer")
        })
        .await;

        // 删除 → removed 事件。
        let response = client
            .delete(format!(
                "{}/api/v1/torrents/{id}?delete_files=false",
                server.base
            ))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 204);
        read_sse_until(&mut stream, &mut buffer, |text| {
            text.contains("event: removed")
        })
        .await;

        let events = parse_sse_events(&buffer);
        let names: Vec<&str> = events.iter().map(|(name, _)| name.as_str()).collect();
        for expected in ["added", "snapshot", "completed", "transfer", "removed"] {
            assert!(
                names.contains(&expected),
                "应包含 {expected} 事件：{names:?}"
            );
        }
        // snapshot 的 data 是 JSON 数组，并且至少有一个快照包含该 torrent。
        let snapshot_has_torrent = events
            .iter()
            .filter(|(name, _)| name == "snapshot")
            .filter_map(|(_, data)| serde_json::from_str::<serde_json::Value>(data).ok())
            .any(|value| {
                value.as_array().is_some_and(|items| {
                    items
                        .iter()
                        .any(|item| item["id"] == id && item["name"] == "evt.bin")
                })
            });
        assert!(snapshot_has_torrent, "snapshot 应包含该 torrent：{buffer}");
        // transfer 事件（M28 适配）：data 为全局传输统计 JSON，应反映该 torrent 的计数。
        let transfer_has_torrent = events
            .iter()
            .filter(|(name, _)| name == "transfer")
            .filter_map(|(_, data)| serde_json::from_str::<serde_json::Value>(data).ok())
            .any(|value| {
                value["counts"]["all"].as_u64().unwrap_or(0) >= 1
                    && value["down_bps"].is_u64()
                    && value["connections"].is_u64()
            });
        assert!(
            transfer_has_torrent,
            "transfer 事件应包含 torrent 计数与全局字段：{buffer}"
        );
        // removed 的 data 为 {"id": id}。
        let removed = events
            .iter()
            .find(|(name, _)| name == "removed")
            .expect("应有 removed");
        let removed_data: serde_json::Value =
            serde_json::from_str(&removed.1).expect("removed data 应为 JSON");
        assert_eq!(removed_data, serde_json::json!({ "id": id }));
        server.stop().await;
    }

    #[tokio::test]
    async fn shutdown_cancels_tasks_and_releases_port() {
        let out_dir = tempfile::tempdir().expect("创建临时目录失败");
        let web_dir = tempfile::tempdir().expect("创建临时目录失败");
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("绑定失败");
        let addr = listener.local_addr().expect("获取地址失败");
        let bt_listener = btd_core::engine::bind_inbound_listener(0, false)
            .await
            .expect("绑定 BT 端口失败");
        let bt_addr = bt_listener.local_addr().expect("获取 BT 地址失败");
        let session = Session::start(
            out_dir.path().to_path_buf(),
            bt_listener,
            true,
            None,
            None,
            None,
            None,
            false,
            None,
            None,
            None,
            btd_core::mse::EncryptionPolicy::Disabled,
            None,
            None,
        )
        .await
        .expect("启动 Session 失败");
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

        // 放一个未完成的 torrent（无 peer，会很快进入 error；不影响关闭验证）。
        let data = sample_data(1000, 1);
        let torrent = build_torrent("x.bin", &data, 16384);
        let metainfo = metainfo::from_bytes(&torrent).expect("torrent 应合法");
        let _ = session.add(metainfo, None).await.expect("添加应成功");

        let task = tokio::spawn(run_server(
            listener,
            session.clone(),
            web_dir.path().to_path_buf(),
            SecurityConfig::default(),
            async move {
                let _ = shutdown_rx.await;
            },
        ));
        // 确认服务可用。
        let client = reqwest::Client::new();
        let response = client
            .get(format!("http://{addr}/api/v1/session"))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);

        let _ = shutdown_tx.send(());
        let result = tokio::time::timeout(Duration::from_secs(6), task)
            .await
            .expect("关闭超时")
            .expect("服务器任务不应 panic");
        result.expect("服务器应正常退出");

        // 端口已释放：可以重新绑定同一地址。
        let rebound = std::net::TcpListener::bind(addr);
        assert!(rebound.is_ok(), "退出后端口应被释放：{rebound:?}");
        let rebound_bt = std::net::TcpListener::bind(bt_addr);
        assert!(
            rebound_bt.is_ok(),
            "退出后共享 BT 端口应被释放：{rebound_bt:?}"
        );
    }

    #[tokio::test]
    async fn shared_listener_routes_and_serves_encrypted_peers() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();
        let data_a = sample_data(40_000, 91);
        let data_b = sample_data(25_000, 92);
        std::fs::write(server.out_dir.path().join("a.bin"), &data_a).expect("写入失败");
        std::fs::write(server.out_dir.path().join("b.bin"), &data_b).expect("写入失败");
        let torrent_a = build_torrent("a.bin", &data_a, 16384);
        let torrent_b = build_torrent("b.bin", &data_b, 16384);
        let hash_a = metainfo::from_bytes(&torrent_a).expect("A 合法").info_hash;
        let hash_b = metainfo::from_bytes(&torrent_b).expect("B 合法").info_hash;
        let created_a: serde_json::Value = upload(&client, &server.base, &torrent_a)
            .await
            .json()
            .await
            .expect("JSON");
        let id_a = created_a["id"].as_u64().expect("id");
        let created_b: serde_json::Value = upload(&client, &server.base, &torrent_b)
            .await
            .json()
            .await
            .expect("JSON");
        let id_b = created_b["id"].as_u64().expect("id");
        assert_eq!(
            wait_for_state(&client, &server.base, id_a, "seeding").await["state"],
            "seeding"
        );
        assert_eq!(
            wait_for_state(&client, &server.base, id_b, "seeding").await["state"],
            "seeding"
        );

        // MSE 加密连接按 HASH('req2', info_hash) 路由到对应 torrent 并正常做种。
        for (hash, data, peer_id) in [
            (hash_a, data_a.clone(), [0x22u8; 20]),
            (hash_b, data_b.clone(), [0x33u8; 20]),
        ] {
            let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, server.bt_port))
                .await
                .expect("连接共享 BT 端口失败");
            let local = Handshake::new(hash, peer_id).encode();
            let negotiated = tokio::time::timeout(
                Duration::from_secs(5),
                btd_core::mse::initiate(
                    &mut stream,
                    &hash,
                    &local,
                    &peer_id,
                    btd_core::mse::EncryptionPolicy::Enabled,
                ),
            )
            .await
            .expect("MSE 握手超时")
            .expect("MSE 握手应成功");
            assert_eq!(negotiated.mode, btd_core::mse::CryptoMode::Rc4);
            assert_eq!(negotiated.remote_handshake.info_hash, hash);
            let (read_half, write_half) = tokio::io::split(stream);
            let mut reader =
                btd_core::mse::Rc4Reader::new(read_half, negotiated.recv, negotiated.leftover);
            let mut writer = btd_core::mse::Rc4Writer::new(write_half, negotiated.send);
            // 应先收到声明拥有全部 piece 的 bitfield。
            let bitfield = loop {
                match tokio::time::timeout(
                    Duration::from_secs(5),
                    message::read_message(&mut reader),
                )
                .await
                .expect("等待 bitfield 超时")
                .expect("读取消息失败")
                {
                    Message::Bitfield(bytes) => break bytes,
                    Message::KeepAlive => continue,
                    other => panic!("期望 Bitfield，实际：{other:?}"),
                }
            };
            assert!(!bitfield.is_empty() && bitfield[0] & 0x80 != 0);
            message::write_message(&mut writer, &Message::Interested)
                .await
                .expect("发送 interested 失败");
            loop {
                match tokio::time::timeout(
                    Duration::from_secs(5),
                    message::read_message(&mut reader),
                )
                .await
                .expect("等待 unchoke 超时")
                .expect("读取消息失败")
                {
                    Message::Unchoke => break,
                    Message::KeepAlive => continue,
                    _ => {}
                }
            }
            let first_len = data.len().min(16384) as u32;
            message::write_message(
                &mut writer,
                &Message::Request {
                    index: 0,
                    begin: 0,
                    length: first_len,
                },
            )
            .await
            .expect("发送 request 失败");
            let block = loop {
                match tokio::time::timeout(
                    Duration::from_secs(5),
                    message::read_message(&mut reader),
                )
                .await
                .expect("等待 piece 超时")
                .expect("读取消息失败")
                {
                    Message::Piece {
                        index: 0,
                        begin: 0,
                        block,
                    } => break block,
                    Message::KeepAlive => continue,
                    other => panic!("期望 Piece，实际：{other:?}"),
                }
            };
            assert_eq!(block, data[..first_len as usize]);
        }

        // 未知 info_hash 的加密连接会被关闭（握手失败而不是挂起）。
        let unknown = [0xEEu8; 20];
        let peer_id = [0x44u8; 20];
        let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, server.bt_port))
            .await
            .expect("连接共享 BT 端口失败");
        let local = Handshake::new(unknown, peer_id).encode();
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            btd_core::mse::initiate(
                &mut stream,
                &unknown,
                &local,
                &peer_id,
                btd_core::mse::EncryptionPolicy::Enabled,
            ),
        )
        .await
        .expect("未知 info_hash 的加密握手不应挂起");
        assert!(result.is_err(), "未知 info_hash 的加密连接应失败");

        server.stop().await;
    }

    // ---------- M27：配置与会话持久化 ----------

    /// 带/不带状态目录的测试服务器句柄（M27）：目录由调用方持有，可在同一目录上重启。
    struct StateServer {
        base: String,
        #[allow(dead_code)]
        session: Session,
        shutdown: Option<oneshot::Sender<()>>,
        task: JoinHandle<anyhow::Result<()>>,
        /// 静态资源目录（保持存活直到服务器停止）。
        _web_dir: tempfile::TempDir,
    }

    impl StateServer {
        /// 显式关闭服务器并等待其退出。
        async fn stop(mut self) {
            if let Some(tx) = self.shutdown.take() {
                let _ = tx.send(());
            }
            let result = tokio::time::timeout(Duration::from_secs(5), &mut self.task)
                .await
                .expect("关闭服务器超时")
                .expect("服务器任务不应 panic");
            result.expect("服务器应正常退出");
        }
    }

    /// 启动测试服务器（M27：可带状态目录与显式会话设置初值；目录由调用方持有以便重启）。
    #[allow(clippy::too_many_arguments)]
    async fn start_state_server(
        out_dir: &Path,
        state_dir: Option<&Path>,
        seeding: bool,
        max_down: Option<u64>,
        max_up: Option<u64>,
        max_active_downloads: Option<u64>,
        max_active_seeds: Option<u64>,
    ) -> StateServer {
        let web_dir = tempfile::tempdir().expect("创建临时目录失败");
        std::fs::write(web_dir.path().join("index.html"), "<html>index</html>")
            .expect("写入 index.html 失败");
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("绑定失败");
        let addr = listener.local_addr().expect("获取地址失败");
        let bt_listener = btd_core::engine::bind_inbound_listener(0, false)
            .await
            .expect("绑定 BT 端口失败");
        let session = Session::start(
            out_dir.to_path_buf(),
            bt_listener,
            seeding,
            max_down,
            max_up,
            max_active_downloads,
            max_active_seeds,
            false,
            None,
            None,
            None,
            btd_core::mse::EncryptionPolicy::Disabled,
            state_dir.map(Path::to_path_buf),
            None,
        )
        .await
        .expect("启动 Session 失败");
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let task = tokio::spawn(run_server(
            listener,
            session.clone(),
            web_dir.path().to_path_buf(),
            SecurityConfig::default(),
            async move {
                let _ = shutdown_rx.await;
            },
        ));
        StateServer {
            base: format!("http://{addr}"),
            session,
            shutdown: Some(shutdown_tx),
            task,
            _web_dir: web_dir,
        }
    }

    #[tokio::test]
    async fn state_dir_persists_and_restores_list_choices_limits_and_pause() {
        let out_dir = tempfile::tempdir().expect("创建临时目录失败");
        let state_dir = tempfile::tempdir().expect("创建临时目录失败");
        // 预置完整多文件数据：bundle/a.txt(20000) + bundle/sub/b.bin(5000)，piece 16384。
        let a = sample_data(20000, 5);
        let b = sample_data(5000, 9);
        let torrent = build_multifile_torrent("bundle", &a, &b, 16384);
        let meta = metainfo::from_bytes(&torrent).expect("torrent 应合法");
        let info_hash = crate::hex_lower(&meta.info_hash);
        let root = out_dir.path().join("bundle");
        std::fs::create_dir_all(root.join("sub")).expect("创建目录失败");
        std::fs::write(root.join("a.txt"), &a).expect("写 a.txt 失败");
        std::fs::write(root.join("sub").join("b.bin"), &b).expect("写 b.bin 失败");
        let client = reqwest::Client::new();

        // 第一次启动：上传 → 重校验 → seeding；修改选择/限速/全局设置后暂停。
        let server = start_state_server(
            out_dir.path(),
            Some(state_dir.path()),
            true,
            None,
            None,
            None,
            None,
        )
        .await;
        let response = upload(&client, &server.base, &torrent).await;
        assert_eq!(response.status(), 201);
        let added: serde_json::Value = response.json().await.expect("JSON 解析失败");
        let id = added["id"].as_u64().expect("应有 id");
        let seeded = wait_for_state(&client, &server.base, id, "seeding").await;
        assert_eq!(seeded["state"], "seeding", "数据完整时应进入做种：{seeded}");
        // 文件选择：跳过 a.txt，保留 sub/b.bin。
        let response = client
            .patch(format!("{}/api/v1/torrents/{id}/files", server.base))
            .json(&serde_json::json!({ "priorities": ["skip", "normal"] }))
            .send()
            .await
            .expect("PATCH files 失败");
        assert_eq!(response.status(), 200);
        let reseeded = wait_for_state(&client, &server.base, id, "seeding").await;
        assert_eq!(reseeded["state"], "seeding");
        // 每 torrent 限速。
        let response = client
            .patch(format!("{}/api/v1/torrents/{id}/limits", server.base))
            .json(&serde_json::json!({ "max_down_bps": 111, "max_up_bps": 222 }))
            .send()
            .await
            .expect("PATCH limits 失败");
        assert_eq!(response.status(), 200);
        // 全局设置。
        let response = client
            .patch(format!("{}/api/v1/session", server.base))
            .json(&serde_json::json!({
                "max_down_bps": 333,
                "max_up_bps": 444,
                "max_active_downloads": 1,
                "max_active_seeds": 2,
            }))
            .send()
            .await
            .expect("PATCH session 失败");
        assert_eq!(response.status(), 200);
        // 暂停（seeding 可暂停）。
        let response = client
            .post(format!("{}/api/v1/torrents/{id}/pause", server.base))
            .send()
            .await
            .expect("pause 失败");
        assert_eq!(response.status(), 200);
        let paused = wait_for_state(&client, &server.base, id, "paused").await;
        assert_eq!(paused["state"], "paused");
        // 状态目录文件已生成；fastresume 统一在状态目录，out_dir 不再有旧路径缓存。
        assert!(state_dir.path().join("session.json").is_file());
        assert!(
            state_dir
                .path()
                .join("torrents")
                .join(format!("{info_hash}.torrent"))
                .is_file(),
            "应保存原始 .torrent"
        );
        assert!(
            state_dir
                .path()
                .join("fastresume")
                .join(format!("{info_hash}.state"))
                .is_file(),
            "fastresume 应写到 state_dir/fastresume"
        );
        assert!(
            !out_dir
                .path()
                .join(format!(".shoals-resume-{info_hash}.state"))
                .exists(),
            "启用状态目录时 out_dir 不应出现旧路径缓存"
        );
        server.stop().await;

        // 重启（不显式给会话设置）：恢复列表/暂停状态/选择/限速/全局设置。
        let server = start_state_server(
            out_dir.path(),
            Some(state_dir.path()),
            true,
            None,
            None,
            None,
            None,
        )
        .await;
        let info: serde_json::Value = client
            .get(format!("{}/api/v1/session", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON 解析失败");
        assert_eq!(info["max_down_bps"], 333, "保存的全局下载限速应恢复");
        assert_eq!(info["max_up_bps"], 444, "保存的全局上传限速应恢复");
        assert_eq!(info["max_active_downloads"], 1);
        assert_eq!(info["max_active_seeds"], 2);
        let list: Vec<serde_json::Value> = client
            .get(format!("{}/api/v1/torrents", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON 解析失败");
        assert_eq!(list.len(), 1, "应恢复 1 个 torrent：{list:?}");
        assert_eq!(list[0]["id"], id, "应保持原 id");
        assert_eq!(list[0]["info_hash"], info_hash.as_str());
        assert_eq!(list[0]["state"], "paused", "暂停状态应恢复且不自动启动");
        let detail: serde_json::Value = client
            .get(format!("{}/api/v1/torrents/{id}", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON 解析失败");
        assert_eq!(detail["max_down_bps"], 111, "每 torrent 限速应恢复");
        assert_eq!(detail["max_up_bps"], 222);
        let files = detail["files"].as_array().expect("files 应为数组");
        assert_eq!(files[0]["priority"], "skip", "文件选择应恢复");
        assert_eq!(files[1]["priority"], "normal");
        // 恢复后重新启动并回到 seeding（数据完整，重校验/断点缓存命中）。
        let response = client
            .post(format!("{}/api/v1/torrents/{id}/resume", server.base))
            .send()
            .await
            .expect("resume 失败");
        assert_eq!(response.status(), 200);
        let resumed = wait_for_state(&client, &server.base, id, "seeding").await;
        assert_eq!(
            resumed["state"], "seeding",
            "恢复后应重新进入做种：{resumed}"
        );
        // 删除 torrent（不删文件）→ 状态目录中的 .torrent 与 fastresume 被清理。
        let response = client
            .delete(format!(
                "{}/api/v1/torrents/{id}?delete_files=false",
                server.base
            ))
            .send()
            .await
            .expect("remove 失败");
        assert_eq!(response.status(), 204, "删除成功应返回 204");
        assert!(
            !state_dir
                .path()
                .join("torrents")
                .join(format!("{info_hash}.torrent"))
                .exists()
        );
        assert!(
            !state_dir
                .path()
                .join("fastresume")
                .join(format!("{info_hash}.state"))
                .exists()
        );
        assert!(
            root.join("a.txt").is_file(),
            "delete_files=false 不应删除输出文件"
        );
        server.stop().await;

        // 再次重启：列表为空（已删除的 torrent 不再恢复）。
        let server = start_state_server(
            out_dir.path(),
            Some(state_dir.path()),
            true,
            None,
            None,
            None,
            None,
        )
        .await;
        let list: Vec<serde_json::Value> = client
            .get(format!("{}/api/v1/torrents", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON 解析失败");
        assert!(list.is_empty(), "删除后重启不应恢复：{list:?}");
        server.stop().await;
    }

    #[tokio::test]
    async fn state_dir_skips_invalid_entries_and_recovers_from_corrupt_session() {
        let out_dir = tempfile::tempdir().expect("创建临时目录失败");
        let state_dir = tempfile::tempdir().expect("创建临时目录失败");
        let client = reqwest::Client::new();

        // 损坏的 session.json：按空会话启动，不崩溃。
        std::fs::write(state_dir.path().join("session.json"), b"{ not valid json")
            .expect("写坏状态失败");
        let server = start_state_server(
            out_dir.path(),
            Some(state_dir.path()),
            true,
            None,
            None,
            None,
            None,
        )
        .await;
        let list: Vec<serde_json::Value> = client
            .get(format!("{}/api/v1/torrents", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON 解析失败");
        assert!(list.is_empty(), "损坏状态应按空会话启动");
        server.stop().await;

        // 含非法条目的状态文件：id 0、非法 info_hash、缺 .torrent、合法但优先级非法。
        let data = sample_data(1000, 3);
        let torrent = build_torrent("good.bin", &data, 16384);
        let meta = metainfo::from_bytes(&torrent).expect("torrent 应合法");
        let good_hash = crate::hex_lower(&meta.info_hash);
        std::fs::create_dir_all(state_dir.path().join("torrents")).expect("创建目录失败");
        std::fs::write(
            state_dir
                .path()
                .join("torrents")
                .join(format!("{good_hash}.torrent")),
            &torrent,
        )
        .expect("写 .torrent 失败");
        let state = serde_json::json!({
            "version": 1,
            "next_id": 7,
            "settings": { "max_down_bps": 123, "max_up_bps": 456 },
            "torrents": [
                { "id": 0, "info_hash": good_hash, "file_priorities": ["normal"] },
                { "id": 3, "info_hash": "zz".repeat(20), "file_priorities": [] },
                { "id": 4, "info_hash": "ab".repeat(20), "file_priorities": [] },
                {
                    "id": 2,
                    "info_hash": good_hash,
                    "file_priorities": ["bogus"],
                    "max_down_bps": 11,
                    "max_up_bps": 22,
                    "paused": true,
                    "completed": false
                }
            ],
        });
        std::fs::write(
            state_dir.path().join("session.json"),
            serde_json::to_vec(&state).expect("序列化失败"),
        )
        .expect("写状态失败");
        let server = start_state_server(
            out_dir.path(),
            Some(state_dir.path()),
            true,
            None,
            None,
            None,
            None,
        )
        .await;
        let info: serde_json::Value = client
            .get(format!("{}/api/v1/session", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON 解析失败");
        assert_eq!(info["max_down_bps"], 123, "保存的全局设置应生效");
        assert_eq!(info["max_up_bps"], 456);
        let list: Vec<serde_json::Value> = client
            .get(format!("{}/api/v1/torrents", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON 解析失败");
        assert_eq!(list.len(), 1, "非法条目应被跳过：{list:?}");
        assert_eq!(list[0]["id"], 2);
        assert_eq!(list[0]["state"], "paused");
        let detail: serde_json::Value = client
            .get(format!("{}/api/v1/torrents/2", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON 解析失败");
        assert_eq!(
            detail["files"][0]["priority"], "normal",
            "非法优先级应回退为 normal"
        );
        assert_eq!(detail["max_down_bps"], 11);
        // 跳过非法条目后状态文件被重写清理（只剩 1 条），next_id 保留。
        let saved: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(state_dir.path().join("session.json")).expect("读状态失败"),
        )
        .expect("状态应为合法 JSON");
        assert_eq!(
            saved["torrents"].as_array().map(Vec::len),
            Some(1),
            "非法条目应被清理：{saved}"
        );
        assert_eq!(saved["next_id"], 7);
        // 新添加的 torrent 使用保存的 next_id（7）。
        let next_torrent = build_torrent("next.bin", &sample_data(2000, 4), 16384);
        let response = upload(&client, &server.base, &next_torrent).await;
        assert_eq!(response.status(), 201);
        let added: serde_json::Value = response.json().await.expect("JSON 解析失败");
        assert_eq!(added["id"], 7, "新条目应使用保存的 next_id");
        server.stop().await;
    }

    #[tokio::test]
    async fn state_dir_fastresume_skips_reverify_after_restart() {
        let out_dir = tempfile::tempdir().expect("创建临时目录失败");
        let state_dir = tempfile::tempdir().expect("创建临时目录失败");
        let data = sample_data(20_000, 7);
        let torrent = build_torrent("file.bin", &data, 16_384);
        let meta = metainfo::from_bytes(&torrent).expect("torrent 应合法");
        let info_hash = crate::hex_lower(&meta.info_hash);
        let file_path = out_dir.path().join("file.bin");
        std::fs::write(&file_path, &data).expect("写数据失败");
        let original_mtime = std::fs::metadata(&file_path)
            .expect("metadata")
            .modified()
            .expect("mtime");
        let client = reqwest::Client::new();

        // 第一次启动：重校验通过并进入 seeding，fastresume 写到状态目录。
        let server = start_state_server(
            out_dir.path(),
            Some(state_dir.path()),
            true,
            None,
            None,
            None,
            None,
        )
        .await;
        let response = upload(&client, &server.base, &torrent).await;
        assert_eq!(response.status(), 201);
        let added: serde_json::Value = response.json().await.expect("JSON 解析失败");
        let id = added["id"].as_u64().expect("应有 id");
        let seeded = wait_for_state(&client, &server.base, id, "seeding").await;
        assert_eq!(seeded["state"], "seeding");
        let fastresume = state_dir
            .path()
            .join("fastresume")
            .join(format!("{info_hash}.state"));
        assert!(fastresume.is_file(), "fastresume 应写到状态目录");
        server.stop().await;

        // 同长度篡改数据但恢复 mtime：文件快照仍匹配 → 重启后应跳过重校验（直接做种）。
        let garbage = vec![0xFFu8; data.len()];
        std::fs::write(&file_path, &garbage).expect("写垃圾数据失败");
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(&file_path)
            .expect("打开文件失败");
        file.set_modified(original_mtime).expect("恢复 mtime 失败");
        drop(file);
        let server = start_state_server(
            out_dir.path(),
            Some(state_dir.path()),
            true,
            None,
            None,
            None,
            None,
        )
        .await;
        let seeded = wait_for_state(&client, &server.base, id, "seeding").await;
        assert_eq!(
            seeded["state"], "seeding",
            "快照匹配时应命中 fastresume 跳过重校验：{seeded}"
        );
        server.stop().await;

        // 删除 fastresume 缓存：重启后重校验发现数据损坏，无 peer → error
        // （证明上面的 seeding 确实来自跳过重校验）。
        std::fs::remove_file(&fastresume).expect("删除 fastresume 失败");
        let server = start_state_server(
            out_dir.path(),
            Some(state_dir.path()),
            true,
            None,
            None,
            None,
            None,
        )
        .await;
        let failed = wait_for_state(&client, &server.base, id, "error").await;
        assert_eq!(
            failed["state"], "error",
            "无缓存时应重校验并因无 peer 失败：{failed}"
        );
        server.stop().await;
    }

    #[tokio::test]
    async fn state_dir_no_seed_completed_restores_as_done() {
        let out_dir = tempfile::tempdir().expect("创建临时目录失败");
        let state_dir = tempfile::tempdir().expect("创建临时目录失败");
        let data = sample_data(5_000, 2);
        let torrent = build_torrent("file.bin", &data, 16_384);
        std::fs::write(out_dir.path().join("file.bin"), &data).expect("写数据失败");
        let client = reqwest::Client::new();
        let server = start_state_server(
            out_dir.path(),
            Some(state_dir.path()),
            false,
            None,
            None,
            None,
            None,
        )
        .await;
        let response = upload(&client, &server.base, &torrent).await;
        assert_eq!(response.status(), 201);
        let added: serde_json::Value = response.json().await.expect("JSON 解析失败");
        let id = added["id"].as_u64().expect("应有 id");
        let done = wait_for_state(&client, &server.base, id, "done").await;
        assert_eq!(
            done["state"], "done",
            "数据完整且 --no-seed 应立即完成：{done}"
        );
        server.stop().await;
        // 重启（同样 --no-seed）：恢复列表并再次完成 → done。
        let server = start_state_server(
            out_dir.path(),
            Some(state_dir.path()),
            false,
            None,
            None,
            None,
            None,
        )
        .await;
        let done = wait_for_state(&client, &server.base, id, "done").await;
        assert_eq!(done["state"], "done", "重启后应恢复为 done：{done}");
        server.stop().await;
    }

    // ---------- M28：详情 DTO 扩展（out_dir / trackers / peers） ----------

    /// 构造带 `announce` 与多层 `announce-list` 的 torrent（M28 tracker 列表测试用）。
    fn build_torrent_with_announce_list(
        name: &str,
        data: &[u8],
        piece_length: u32,
        announce: &str,
        tiers: &[&[&str]],
    ) -> Vec<u8> {
        let pieces: Vec<u8> = data
            .chunks(piece_length as usize)
            .flat_map(|chunk| <[u8; 20]>::from(Sha1::digest(chunk)))
            .collect();
        let info = Node::dict(vec![
            ("length", Node::integer(data.len() as i64)),
            ("name", Node::bytes(name)),
            ("piece length", Node::integer(i64::from(piece_length))),
            ("pieces", Node::bytes(pieces)),
        ]);
        let announce_list = Node::list(
            tiers
                .iter()
                .map(|tier| {
                    Node::list(tier.iter().map(|url| Node::bytes(*url)).collect::<Vec<_>>())
                })
                .collect::<Vec<_>>(),
        );
        Node::dict(vec![
            ("announce", Node::bytes(announce)),
            ("announce-list", announce_list),
            ("info", info),
        ])
        .encode()
    }

    /// GET 详情并解析 JSON（测试辅助）。
    async fn get_detail(client: &reqwest::Client, base: &str, id: u64) -> serde_json::Value {
        client
            .get(format!("{base}/api/v1/torrents/{id}"))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON 解析失败")
    }

    /// 轮询详情直到 `peers` 满足条件（最多 4 秒）；返回最后一次详情 JSON。
    async fn wait_detail_peers(
        client: &reqwest::Client,
        base: &str,
        id: u64,
        mut cond: impl FnMut(&[serde_json::Value]) -> bool,
    ) -> serde_json::Value {
        let deadline = Instant::now() + Duration::from_secs(4);
        loop {
            let detail = get_detail(client, base, id).await;
            let peers = detail["peer_list"].as_array().cloned().unwrap_or_default();
            if cond(&peers) || Instant::now() >= deadline {
                return detail;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    #[tokio::test]
    async fn detail_includes_out_dir_and_configured_trackers() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();
        let data = sample_data(40000, 11);
        let torrent = build_torrent_with_announce_list(
            "file.bin",
            &data,
            16384,
            "http://tracker-a.example.invalid/announce",
            &[
                &[
                    "http://tracker-a.example.invalid/announce",
                    "http://tracker-b.example.invalid/announce",
                ],
                &["http://tracker-c.example.invalid/announce"],
            ],
        );
        let response = upload(&client, &server.base, &torrent).await;
        assert_eq!(response.status(), 201);
        let added: serde_json::Value = response.json().await.expect("JSON 解析失败");
        let id = added["id"].as_u64().expect("应有 id");
        let detail = get_detail(&client, &server.base, id).await;
        assert_eq!(
            detail["out_dir"],
            server.out_dir.path().display().to_string().as_str(),
            "详情应包含保存路径 out_dir"
        );
        let trackers = detail["trackers"].as_array().expect("trackers 应为数组");
        assert_eq!(trackers.len(), 3, "应列出全部配置的 tracker：{trackers:?}");
        assert_eq!(
            trackers[0]["url"],
            "http://tracker-a.example.invalid/announce"
        );
        assert_eq!(trackers[0]["tier"], 1);
        assert_eq!(
            trackers[1]["url"],
            "http://tracker-b.example.invalid/announce"
        );
        assert_eq!(trackers[1]["tier"], 1);
        assert_eq!(
            trackers[2]["url"],
            "http://tracker-c.example.invalid/announce"
        );
        assert_eq!(trackers[2]["tier"], 2);
        assert!(
            detail["peer_list"]
                .as_array()
                .expect("peer_list 应为数组")
                .is_empty(),
            "没有连接时 peer_list 应为空数组"
        );
        server.stop().await;
    }

    #[tokio::test]
    async fn detail_peers_show_inbound_connection_up_bytes_and_rate() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();
        let data = sample_data(40000, 21);
        let torrent = build_torrent("file.bin", &data, 16384);
        let meta = metainfo::from_bytes(&torrent).expect("torrent 应合法");
        std::fs::write(server.out_dir.path().join("file.bin"), &data).expect("写入失败");
        let response = upload(&client, &server.base, &torrent).await;
        assert_eq!(response.status(), 201);
        let added: serde_json::Value = response.json().await.expect("JSON 解析失败");
        let id = added["id"].as_u64().expect("应有 id");
        let seeded = wait_for_state(&client, &server.base, id, "seeding").await;
        assert_eq!(seeded["state"], "seeding");

        // 明文 leecher：握手 → interested → unchoke → 请求块并保持连接。
        let peer_id = [0x44u8; 20];
        let mut stream = bt_connect(server.bt_port, meta.info_hash, peer_id).await;
        read_server_handshake(&mut stream, meta.info_hash, peer_id).await;
        message::write_message(&mut stream, &Message::Interested)
            .await
            .expect("发送 interested 失败");
        loop {
            let msg =
                tokio::time::timeout(Duration::from_secs(5), message::read_message(&mut stream))
                    .await
                    .expect("等待 unchoke 超时")
                    .expect("读取消息失败");
            if matches!(msg, Message::Unchoke) {
                break;
            }
        }
        message::write_message(
            &mut stream,
            &Message::Request {
                index: 0,
                begin: 0,
                length: 16_384,
            },
        )
        .await
        .expect("发送 request 失败");
        loop {
            let msg =
                tokio::time::timeout(Duration::from_secs(5), message::read_message(&mut stream))
                    .await
                    .expect("等待 piece 超时")
                    .expect("读取消息失败");
            if let Message::Piece { block, .. } = msg {
                assert_eq!(block.len(), 16_384);
                break;
            }
        }

        // ticker 每秒采样一次：等待 detail 的 peers 出现该入站连接。
        let detail = wait_detail_peers(&client, &server.base, id, |peers| {
            peers.iter().any(|peer| {
                peer["direction"] == "inbound" && peer["up_bytes"].as_u64().unwrap_or(0) >= 16_384
            })
        })
        .await;
        let peers = detail["peer_list"].as_array().expect("peer_list 应为数组");
        assert_eq!(peers.len(), 1, "应只有一个活跃 peer：{peers:?}");
        let peer = &peers[0];
        assert_eq!(peer["direction"], "inbound");
        assert_eq!(peer["transport"], "tcp");
        assert_eq!(peer["encrypted"], false);
        assert!(
            peer["addr"]
                .as_str()
                .is_some_and(|addr| addr.starts_with("127.0.0.1:")),
            "addr 应为对端地址：{peer:?}"
        );
        assert_eq!(peer["down_bytes"], 0, "入站做种连接不计下载字节");
        assert!(
            peer["up_bytes"].as_u64().unwrap_or(0) >= 16_384,
            "应累计上传块字节：{peer:?}"
        );

        // 再请求一个块后等待下一次采样：up_bps 应大于 0（差分速率）。
        message::write_message(
            &mut stream,
            &Message::Request {
                index: 1,
                begin: 0,
                length: 16_384,
            },
        )
        .await
        .expect("发送第二个 request 失败");
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut up_bps = 0u64;
        while Instant::now() < deadline {
            let detail = get_detail(&client, &server.base, id).await;
            let peers = detail["peer_list"].as_array().cloned().unwrap_or_default();
            if let Some(peer) = peers.first() {
                up_bps = peer["up_bps"].as_u64().unwrap_or(0);
                if up_bps > 0 {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(up_bps > 0, "持续上传时每秒采样的 up_bps 应大于 0");

        // 断开连接：ticker 下一次采样后 peers 清空。
        drop(stream);
        let detail = wait_detail_peers(&client, &server.base, id, |peers| peers.is_empty()).await;
        assert!(
            detail["peer_list"].as_array().is_some_and(Vec::is_empty),
            "连接断开后 peer_list 应清空：{detail}"
        );
        server.stop().await;
    }

    #[tokio::test]
    async fn detail_peers_mark_mse_encrypted_inbound_connection() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();
        let data = sample_data(20000, 31);
        let torrent = build_torrent("file.bin", &data, 16384);
        let meta = metainfo::from_bytes(&torrent).expect("torrent 应合法");
        std::fs::write(server.out_dir.path().join("file.bin"), &data).expect("写入失败");
        let response = upload(&client, &server.base, &torrent).await;
        assert_eq!(response.status(), 201);
        let added: serde_json::Value = response.json().await.expect("JSON 解析失败");
        let id = added["id"].as_u64().expect("应有 id");
        assert_eq!(
            wait_for_state(&client, &server.base, id, "seeding").await["state"],
            "seeding"
        );

        let peer_id = [0x45u8; 20];
        let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, server.bt_port))
            .await
            .expect("连接共享 BT 端口失败");
        let local = Handshake::new(meta.info_hash, peer_id).encode();
        let negotiated = tokio::time::timeout(
            Duration::from_secs(5),
            btd_core::mse::initiate(
                &mut stream,
                &meta.info_hash,
                &local,
                &peer_id,
                btd_core::mse::EncryptionPolicy::Forced,
            ),
        )
        .await
        .expect("MSE 握手超时")
        .expect("MSE 握手应成功");
        assert_eq!(negotiated.mode, btd_core::mse::CryptoMode::Rc4);

        let detail = wait_detail_peers(&client, &server.base, id, |peers| {
            peers.iter().any(|peer| peer["encrypted"] == true)
        })
        .await;
        let peers = detail["peer_list"].as_array().expect("peer_list 应为数组");
        assert_eq!(peers.len(), 1, "应观察到加密入站 peer：{peers:?}");
        assert_eq!(peers[0]["direction"], "inbound");
        assert_eq!(peers[0]["transport"], "tcp");
        assert_eq!(peers[0]["encrypted"], true, "MSE/RC4 流应标记为加密");

        drop(stream);
        let detail = wait_detail_peers(&client, &server.base, id, |peers| peers.is_empty()).await;
        assert!(
            detail["peer_list"].as_array().is_some_and(Vec::is_empty),
            "连接断开后 peer_list 应清空"
        );
        server.stop().await;
    }

    // ---------- M29：远程访问与鉴权 ----------

    /// 启动带访问令牌的测试服务器（回环绑定 + token）。
    async fn start_token_server(token: &str) -> TestServer {
        let out_dir = tempfile::tempdir().expect("创建临时目录失败");
        let web_dir = tempfile::tempdir().expect("创建临时目录失败");
        std::fs::write(web_dir.path().join("index.html"), "<html>index</html>")
            .expect("写入 index.html 失败");
        start_server_with_security(
            out_dir,
            web_dir,
            true,
            SecurityConfig {
                bind: IpAddr::V4(Ipv4Addr::LOCALHOST),
                token: Some(token.to_string()),
            },
        )
        .await
    }

    /// 用原始 TCP 发一条 HTTP/1.1 请求（可自定义 Host/Origin 等头），返回状态码。
    async fn raw_http_status(base: &str, request: &str) -> u16 {
        let host_port = base.strip_prefix("http://").expect("base 应带 http://");
        let mut stream = TcpStream::connect(host_port).await.expect("连接失败");
        stream
            .write_all(request.as_bytes())
            .await
            .expect("写请求失败");
        stream.flush().await.expect("flush 失败");
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.expect("读响应失败");
        let text = String::from_utf8_lossy(&response);
        text.lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|code| code.parse().ok())
            .unwrap_or(0)
    }

    #[test]
    fn auth_helper_functions_match_expected_semantics() {
        // token_eq：常量时间相等。
        assert!(token_eq("s3cret", "s3cret"));
        assert!(!token_eq("s3cret", "s3creT"));
        assert!(!token_eq("s3cret", "s3cre"));
        assert!(token_eq("", ""));

        // percent_decode：%XX 与 '+'。
        assert_eq!(percent_decode("a%2Bb+c%2Fd"), "a+b c/d");
        assert_eq!(percent_decode("plain"), "plain");
        assert_eq!(percent_decode("%zz"), "%zz");
        assert_eq!(percent_decode("abc%"), "abc%");
        assert_eq!(percent_decode("%41%42"), "AB");

        // query_param：取指定参数并解码。
        assert_eq!(
            query_param(Some("a=1&token=s3%2Bcret&b=2"), "token").as_deref(),
            Some("s3+cret")
        );
        assert_eq!(query_param(Some("a=1"), "token"), None);
        assert_eq!(query_param(None, "token"), None);

        // cookie_value：按名称取 cookie 值。
        assert_eq!(
            cookie_value("a=1; shoals_token=xyz; b=2", "shoals_token"),
            Some("xyz")
        );
        assert_eq!(cookie_value("other=1", "shoals_token"), None);

        // any_host_allowed：宽松 Host 语法（非回环模式）。
        for ok in [
            "example.com",
            "example.com:3030",
            "127.0.0.1:80",
            "[::1]",
            "[::1]:8080",
            "my-host.local:1",
        ] {
            assert!(any_host_allowed(ok), "应允许：{ok}");
        }
        for bad in [
            "",
            "bad host",
            "a/b",
            "user@host",
            "example.com:",
            "example.com:abc",
            "::1",
            "host\t",
        ] {
            assert!(!any_host_allowed(bad), "应拒绝：{bad:?}");
        }

        // origin_matches_host：同源（忽略大小写）才通过。
        assert!(origin_matches_host(
            "http://example.com:3030",
            "example.com:3030"
        ));
        assert!(origin_matches_host("https://Example.COM", "example.com"));
        assert!(!origin_matches_host("http://evil.example", "example.com"));
        assert!(!origin_matches_host("ftp://example.com", "example.com"));
        assert!(!origin_matches_host("example.com", "example.com"));
    }

    #[tokio::test]
    async fn auth_requires_token_for_api_sse_and_static_assets() {
        let server = start_token_server("s3cret").await;
        let client = reqwest::Client::new();
        let base = &server.base;

        // API 无令牌：401 JSON + WWW-Authenticate: Bearer。
        let response = client
            .get(format!("{base}/api/v1/session"))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 401);
        assert_eq!(
            response
                .headers()
                .get("www-authenticate")
                .and_then(|value| value.to_str().ok()),
            Some("Bearer")
        );
        let body: serde_json::Value = response.json().await.expect("JSON 解析失败");
        assert_eq!(body["code"], "unauthorized");

        // Authorization: Bearer 通过；错误令牌 401。
        let response = client
            .get(format!("{base}/api/v1/session"))
            .header("authorization", "Bearer s3cret")
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let response = client
            .get(format!("{base}/api/v1/session"))
            .header("authorization", "Bearer wrong")
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 401);

        // ?token= 通过（API）；错误值 401。
        let response = client
            .get(format!("{base}/api/v1/torrents?token=s3cret"))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let response = client
            .get(format!("{base}/api/v1/torrents?token=wrong"))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 401);

        // Cookie 通过（含其他 cookie）；错误 Cookie 401。
        let response = client
            .get(format!("{base}/api/v1/session"))
            .header("cookie", "other=1; shoals_token=s3cret; another=2")
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let response = client
            .get(format!("{base}/api/v1/session"))
            .header("cookie", "shoals_token=wrong")
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 401);

        // SSE：无令牌 401；带 ?token= 返回 200 text/event-stream。
        let response = client
            .get(format!("{base}/api/v1/events"))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 401);
        let response = client
            .get(format!("{base}/api/v1/events?token=s3cret"))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        assert!(
            response
                .headers()
                .get("content-type")
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value.starts_with("text/event-stream")),
            "SSE 应返回 text/event-stream"
        );
        drop(response);

        // 静态首页：无令牌 401 纯文本提示；?token= 200 且下发 Cookie。
        let response = client
            .get(format!("{base}/"))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 401);
        let text = response.text().await.expect("读取响应失败");
        assert!(
            text.contains("需要访问令牌"),
            "静态资源 401 应提示令牌：{text}"
        );

        let response = client
            .get(format!("{base}/?token=s3cret"))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        let set_cookie = response
            .headers()
            .get("set-cookie")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_string();
        assert!(
            set_cookie.contains("shoals_token=s3cret"),
            "应下发令牌 Cookie：{set_cookie}"
        );
        assert!(
            set_cookie.contains("Path=/"),
            "Cookie 应 Path=/：{set_cookie}"
        );
        assert!(
            set_cookie.contains("HttpOnly"),
            "Cookie 应 HttpOnly：{set_cookie}"
        );
        assert!(
            set_cookie.contains("SameSite=Strict"),
            "Cookie 应 SameSite=Strict：{set_cookie}"
        );

        // 带 Cookie 访问静态资源（模拟 /assets 子请求）通过。
        let response = client
            .get(format!("{base}/index.html"))
            .header("cookie", "shoals_token=s3cret")
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);

        // 错误 query 令牌访问首页 401。
        let response = client
            .get(format!("{base}/?token=wrong"))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 401);

        server.stop().await;
    }

    #[tokio::test]
    async fn non_loopback_mode_relaxes_host_and_checks_origin() {
        let out_dir = tempfile::tempdir().expect("创建临时目录失败");
        let web_dir = tempfile::tempdir().expect("创建临时目录失败");
        std::fs::write(web_dir.path().join("index.html"), "<html>index</html>")
            .expect("写入 index.html 失败");
        let server = start_server_with_security(
            out_dir,
            web_dir,
            true,
            SecurityConfig {
                bind: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                token: Some("tok".to_string()),
            },
        )
        .await;
        let base = &server.base;

        // 任意合法 Host + 令牌放行。
        assert_eq!(
            raw_http_status(
                base,
                "GET /api/v1/session HTTP/1.1\r\nHost: example.com\r\nAuthorization: Bearer tok\r\nConnection: close\r\n\r\n"
            )
            .await,
            200
        );
        // 带端口的自定义 Host 同样放行。
        assert_eq!(
            raw_http_status(
                base,
                "GET /api/v1/session HTTP/1.1\r\nHost: media.example.lan:8443\r\nAuthorization: Bearer tok\r\nConnection: close\r\n\r\n"
            )
            .await,
            200
        );
        // 同源 Origin 放行。
        assert_eq!(
            raw_http_status(
                base,
                "GET /api/v1/session HTTP/1.1\r\nHost: example.com\r\nOrigin: http://example.com\r\nAuthorization: Bearer tok\r\nConnection: close\r\n\r\n"
            )
            .await,
            200
        );
        // 跨源 Origin 被拒绝（CSRF 防护）。
        assert_eq!(
            raw_http_status(
                base,
                "GET /api/v1/session HTTP/1.1\r\nHost: example.com\r\nOrigin: http://evil.example\r\nAuthorization: Bearer tok\r\nConnection: close\r\n\r\n"
            )
            .await,
            403
        );
        // 无令牌 401。
        assert_eq!(
            raw_http_status(
                base,
                "GET /api/v1/session HTTP/1.1\r\nHost: example.com\r\nConnection: close\r\n\r\n"
            )
            .await,
            401
        );
        // 畸形 Host 403。
        assert_eq!(
            raw_http_status(
                base,
                "GET /api/v1/session HTTP/1.1\r\nHost: bad host\r\nAuthorization: Bearer tok\r\nConnection: close\r\n\r\n"
            )
            .await,
            403
        );
        // 回环 Origin 视作本机页面放行。
        assert_eq!(
            raw_http_status(
                base,
                "GET /api/v1/session HTTP/1.1\r\nHost: example.com\r\nOrigin: http://127.0.0.1:3030\r\nAuthorization: Bearer tok\r\nConnection: close\r\n\r\n"
            )
            .await,
            200
        );
        server.stop().await;

        // 回环绑定时保持严格 Host 白名单（非 loopback Host 403，即使带令牌）。
        let loopback = start_token_server("tok").await;
        assert_eq!(
            raw_http_status(
                &loopback.base,
                "GET /api/v1/session HTTP/1.1\r\nHost: example.com\r\nAuthorization: Bearer tok\r\nConnection: close\r\n\r\n"
            )
            .await,
            403
        );
        loopback.stop().await;
    }

    #[tokio::test]
    async fn rate_limit_returns_429_after_burst() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();
        let attempts = RATE_LIMIT_BURST as usize + 20;
        let mut limited = None;
        for _ in 0..attempts {
            let response = client
                .get(format!("{}/api/v1/session", server.base))
                .send()
                .await
                .expect("请求失败");
            if response.status() == 429 {
                limited = Some(response);
                break;
            }
            assert_eq!(response.status(), 200, "突发限额内应正常返回");
        }
        let response = limited.expect("超过突发容量后应返回 429");
        assert_eq!(
            response
                .headers()
                .get("retry-after")
                .and_then(|value| value.to_str().ok()),
            Some("1")
        );
        let body: serde_json::Value = response.json().await.expect("JSON 解析失败");
        assert_eq!(body["code"], "rate_limited");
        server.stop().await;
    }

    #[tokio::test]
    async fn transfer_api_reports_global_stats() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();
        // 初始：全部为 0，限速/队列字段与 session 初值一致。
        let initial: serde_json::Value = client
            .get(format!("{}/api/v1/transfer", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON 解析失败");
        assert_eq!(initial["down_bps"], 0);
        assert_eq!(initial["up_bps"], 0);
        assert_eq!(initial["connections"], 0);
        assert_eq!(initial["downloaded_bytes"], 0);
        assert_eq!(initial["uploaded_bytes"], 0);
        assert_eq!(initial["counts"]["all"], 0);
        assert_eq!(initial["counts"]["seeding"], 0);
        assert_eq!(initial["max_down_bps"], 0);
        assert_eq!(initial["max_active_downloads"], 0);

        // 上传两个数据完整的 torrent → 都进入 seeding。
        let data_a = sample_data(30_000, 71);
        let data_b = sample_data(20_000, 72);
        std::fs::write(server.out_dir.path().join("ta.bin"), &data_a).expect("写入失败");
        std::fs::write(server.out_dir.path().join("tb.bin"), &data_b).expect("写入失败");
        let torrent_a = build_torrent("ta.bin", &data_a, 16384);
        let torrent_b = build_torrent("tb.bin", &data_b, 16384);
        let created_a: serde_json::Value = upload(&client, &server.base, &torrent_a)
            .await
            .json()
            .await
            .expect("JSON 解析失败");
        let id_a = created_a["id"].as_u64().expect("应有 id");
        let created_b: serde_json::Value = upload(&client, &server.base, &torrent_b)
            .await
            .json()
            .await
            .expect("JSON 解析失败");
        let id_b = created_b["id"].as_u64().expect("应有 id");
        assert_eq!(
            wait_for_state(&client, &server.base, id_a, "seeding").await["state"],
            "seeding"
        );
        assert_eq!(
            wait_for_state(&client, &server.base, id_b, "seeding").await["state"],
            "seeding"
        );

        // 修改全局限速与队列上限后，transfer 反映最新值。
        let response = client
            .patch(format!("{}/api/v1/session", server.base))
            .json(&serde_json::json!({
                "max_down_bps": 2048,
                "max_up_bps": 4096,
                "max_active_downloads": 3,
                "max_active_seeds": 5,
            }))
            .send()
            .await
            .expect("PATCH session 失败");
        assert_eq!(response.status(), 200);

        let info: serde_json::Value = client
            .get(format!("{}/api/v1/transfer", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON 解析失败");
        assert_eq!(info["counts"]["all"], 2);
        assert_eq!(info["counts"]["seeding"], 2);
        assert_eq!(info["counts"]["downloading"], 0);
        assert_eq!(info["counts"]["paused"], 0);
        assert_eq!(info["connections"], 0);
        // 瞬时速率在进入 seeding 的过渡 tick 可能非 0：只校验字段类型。
        assert!(info["down_bps"].is_u64());
        assert!(info["up_bps"].is_u64());
        assert_eq!(info["downloaded_bytes"], 50_000);
        assert_eq!(info["max_down_bps"], 2048);
        assert_eq!(info["max_up_bps"], 4096);
        assert_eq!(info["max_active_downloads"], 3);
        assert_eq!(info["max_active_seeds"], 5);

        // 暂停一个：seeding 1 / paused 1。
        let response = client
            .post(format!("{}/api/v1/torrents/{id_a}/pause", server.base))
            .send()
            .await
            .expect("pause 失败");
        assert_eq!(response.status(), 200);
        assert_eq!(
            wait_for_state(&client, &server.base, id_a, "paused").await["state"],
            "paused"
        );
        let info: serde_json::Value = client
            .get(format!("{}/api/v1/transfer", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON 解析失败");
        assert_eq!(info["counts"]["all"], 2);
        assert_eq!(info["counts"]["paused"], 1);
        assert_eq!(info["counts"]["seeding"], 1);
        server.stop().await;
    }

    // ---------- M28 适配：网页通过 BT 链接添加 torrent（magnet / .torrent URL） ----------

    /// 极简 HTTP 服务器（固定状态行与响应体），用于测试 `.torrent` 链接下载。
    async fn spawn_http_fixture(status_line: &'static str, body: Vec<u8>) -> SocketAddr {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("绑定 HTTP 测试服务器失败");
        let addr = listener.local_addr().expect("获取地址失败");
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let body = body.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    let mut request = Vec::new();
                    loop {
                        match stream.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => {
                                request.extend_from_slice(&buf[..n]);
                                if request.windows(4).any(|window| window == b"\r\n\r\n") {
                                    break;
                                }
                            }
                        }
                    }
                    let header = format!(
                        "HTTP/1.1 {status_line}\r\nContent-Type: application/x-bittorrent\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(header.as_bytes()).await;
                    let _ = stream.write_all(&body).await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        addr
    }

    /// 构造原始 info 字典字节（真实 piece 哈希），用于 magnet 元数据获取测试。
    fn build_info_bytes(name: &str, data: &[u8], piece_length: u32) -> Vec<u8> {
        let pieces: Vec<u8> = data
            .chunks(piece_length as usize)
            .flat_map(|chunk| <[u8; 20]>::from(Sha1::digest(chunk)))
            .collect();
        Node::dict(vec![
            ("length", Node::integer(data.len() as i64)),
            ("name", Node::bytes(name)),
            ("piece length", Node::integer(i64::from(piece_length))),
            ("pieces", Node::bytes(pieces)),
        ])
        .encode()
    }

    /// 启动 mock 元数据对端：BEP 10 扩展握手 + BEP 9 `ut_metadata` 分片响应。
    async fn spawn_metadata_peer(info_bytes: Vec<u8>, info_hash: [u8; 20]) -> SocketAddr {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("绑定元数据对端失败");
        let addr = listener.local_addr().expect("获取地址失败");
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let info_bytes = info_bytes.clone();
                tokio::spawn(async move {
                    let mut handshake_bytes = [0u8; handshake::HANDSHAKE_LEN];
                    if stream.read_exact(&mut handshake_bytes).await.is_err() {
                        return;
                    }
                    let mut own = Handshake::new(info_hash, [0x99u8; 20]);
                    own.reserved[5] |= 0x10;
                    if stream.write_all(&own.encode()).await.is_err() {
                        return;
                    }
                    let payload =
                        btd_core::magnet::build_extension_handshake(Some(info_bytes.len()));
                    if message::write_message(&mut stream, &Message::Extended { id: 0, payload })
                        .await
                        .is_err()
                    {
                        return;
                    }
                    loop {
                        let Ok(msg) = message::read_message(&mut stream).await else {
                            break;
                        };
                        if let Message::Extended { id: 1, payload } = msg {
                            if let Ok(btd_core::magnet::UtMetadataMessage::Request { piece }) =
                                btd_core::magnet::parse_ut_metadata(&payload)
                            {
                                let total = info_bytes.len();
                                let start = piece as usize * btd_core::magnet::METADATA_PIECE_SIZE;
                                if start >= total {
                                    continue;
                                }
                                let end =
                                    (start + btd_core::magnet::METADATA_PIECE_SIZE).min(total);
                                let response = btd_core::magnet::encode_ut_metadata_data(
                                    piece,
                                    total,
                                    &info_bytes[start..end],
                                );
                                if message::write_message(
                                    &mut stream,
                                    &Message::Extended {
                                        id: btd_core::magnet::OUR_UT_METADATA_ID,
                                        payload: response,
                                    },
                                )
                                .await
                                .is_err()
                                {
                                    break;
                                }
                            }
                        }
                    }
                });
            }
        });
        addr
    }

    #[tokio::test]
    async fn add_torrent_by_http_link_downloads_and_reports_errors() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();
        let data = sample_data(30_000, 51);
        std::fs::write(server.out_dir.path().join("remote.bin"), &data).expect("写入失败");
        let torrent = build_torrent("remote.bin", &data, 16384);
        let remote = spawn_http_fixture("200 OK", torrent.clone()).await;
        let link = format!("http://{remote}/remote.torrent");

        // JSON 链接添加 → 201 + 摘要，预置数据完整 → 进入 seeding。
        let response = client
            .post(format!("{}/api/v1/torrents", server.base))
            .json(&serde_json::json!({ "link": link }))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 201);
        let created: serde_json::Value = response.json().await.expect("JSON 解析失败");
        assert_eq!(created["name"], "remote.bin");
        let id = created["id"].as_u64().expect("应有 id");
        assert_eq!(
            wait_for_state(&client, &server.base, id, "seeding").await["state"],
            "seeding"
        );

        // 重复添加同一链接 → 409 duplicate_info_hash。
        let response = client
            .post(format!("{}/api/v1/torrents", server.base))
            .json(&serde_json::json!({ "link": link }))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 409);
        let body: serde_json::Value = response.json().await.expect("JSON 解析失败");
        assert_eq!(body["code"], "duplicate_info_hash");

        // 404：502 torrent_fetch_failed。
        let missing = spawn_http_fixture("404 Not Found", b"not found".to_vec()).await;
        let response = client
            .post(format!("{}/api/v1/torrents", server.base))
            .json(&serde_json::json!({ "link": format!("http://{missing}/missing.torrent") }))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 502);
        let body: serde_json::Value = response.json().await.expect("JSON 解析失败");
        assert_eq!(body["code"], "torrent_fetch_failed");

        // 响应体不是合法 torrent：400 invalid_torrent。
        let garbage = spawn_http_fixture("200 OK", b"not a torrent".to_vec()).await;
        let response = client
            .post(format!("{}/api/v1/torrents", server.base))
            .json(&serde_json::json!({ "link": format!("http://{garbage}/bad.torrent") }))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 400);
        let body: serde_json::Value = response.json().await.expect("JSON 解析失败");
        assert_eq!(body["code"], "invalid_torrent");

        // 不支持的链接格式与空链接：400 invalid_request。
        for bad in ["ftp://example.com/a.torrent", "   ", "not-a-link"] {
            let response = client
                .post(format!("{}/api/v1/torrents", server.base))
                .json(&serde_json::json!({ "link": bad }))
                .send()
                .await
                .expect("请求失败");
            assert_eq!(response.status(), 400, "链接 {bad:?} 应 400");
            let body: serde_json::Value = response.json().await.expect("JSON 解析失败");
            assert_eq!(body["code"], "invalid_request");
        }
        // 缺少 link 字段的 JSON：400 invalid_request。
        let response = client
            .post(format!("{}/api/v1/torrents", server.base))
            .json(&serde_json::json!({}))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 400);
        server.stop().await;
    }

    #[tokio::test]
    async fn add_torrent_by_magnet_link_fetches_metadata_and_handles_errors() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();
        let data = sample_data(20_000, 61);
        std::fs::write(server.out_dir.path().join("magnet.bin"), &data).expect("写入失败");
        let info_bytes = build_info_bytes("magnet.bin", &data, 16384);
        let info_hash: [u8; 20] = Sha1::digest(&info_bytes).into();
        let hash_hex = crate::hex_lower(&info_hash);
        let peer_addr = spawn_metadata_peer(info_bytes.clone(), info_hash).await;
        let (tracker_url, _announce_rx) = start_mock_tracker(peer_addr).await;
        let magnet = format!("magnet:?xt=urn:btih:{hash_hex}&tr={tracker_url}");

        // 通过 magnet 链接添加：经 tracker 发现 mock 元数据对端 → 拉取并校验 info → 添加并做种。
        let response = client
            .post(format!("{}/api/v1/torrents", server.base))
            .json(&serde_json::json!({ "link": magnet }))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 201);
        let created: serde_json::Value = response.json().await.expect("JSON 解析失败");
        assert_eq!(created["name"], "magnet.bin");
        assert_eq!(created["info_hash"], hash_hex.as_str());
        let id = created["id"].as_u64().expect("应有 id");
        assert_eq!(
            wait_for_state(&client, &server.base, id, "seeding").await["state"],
            "seeding"
        );

        // 非法 magnet 语法：400 invalid_request。
        let response = client
            .post(format!("{}/api/v1/torrents", server.base))
            .json(&serde_json::json!({ "link": "magnet:?xt=bogus" }))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 400);
        let body: serde_json::Value = response.json().await.expect("JSON 解析失败");
        assert_eq!(body["code"], "invalid_request");

        // 无 tracker 也无候选 peer 的 magnet：502 metadata_failed。
        let lonely = format!("magnet:?xt=urn:btih:{}", "a".repeat(40));
        let response = client
            .post(format!("{}/api/v1/torrents", server.base))
            .json(&serde_json::json!({ "link": lonely }))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 502);
        let body: serde_json::Value = response.json().await.expect("JSON 解析失败");
        assert_eq!(body["code"], "metadata_failed");
        server.stop().await;
    }

    /// 解析 serve CLI 参数并合并配置文件（M28 适配 DHT 选项测试用）。
    fn resolve_serve_for_test(args: &[&str]) -> anyhow::Result<ResolvedServeArgs> {
        use clap::{CommandFactory, FromArgMatches};
        let matches = crate::Cli::command()
            .try_get_matches_from(args)
            .expect("CLI 解析失败");
        let cli = crate::Cli::from_arg_matches(&matches).expect("构造 Cli 失败");
        let crate::Command::Serve(serve_args) = cli.command else {
            panic!("应为 serve 子命令");
        };
        let serve_matches = matches
            .subcommand_matches("serve")
            .expect("缺少 serve 子命令解析结果");
        resolve_serve_args(&serve_args, serve_matches)
    }

    #[test]
    fn resolve_serve_args_merges_dht_defaults_and_overrides() {
        // 默认启用 DHT，使用默认 bootstrap 列表。
        let resolved = resolve_serve_for_test(&["btd", "serve", "--out", "dl"]).expect("应成功");
        assert_eq!(
            resolved.dht,
            Some(
                DEFAULT_DHT_BOOTSTRAP
                    .iter()
                    .map(|item| (*item).to_string())
                    .collect::<Vec<_>>()
            )
        );
        // --no-dht 关闭 DHT。
        let resolved =
            resolve_serve_for_test(&["btd", "serve", "--out", "dl", "--no-dht"]).expect("应成功");
        assert!(resolved.dht.is_none());
        // --dht-bootstrap 替代默认列表。
        let resolved = resolve_serve_for_test(&[
            "btd",
            "serve",
            "--out",
            "dl",
            "--dht-bootstrap",
            "127.0.0.1:7001",
            "--dht-bootstrap",
            "127.0.0.1:7002",
        ])
        .expect("应成功");
        assert_eq!(
            resolved.dht,
            Some(vec![
                "127.0.0.1:7001".to_string(),
                "127.0.0.1:7002".to_string()
            ])
        );

        // 配置文件：dht = false 关闭；显式 --dht-bootstrap 覆盖配置的关闭。
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let config_path = dir.path().join("serve.toml");
        std::fs::write(&config_path, "out = \"dl\"\ndht = false\n").expect("写配置失败");
        let config_str = config_path.to_str().expect("路径应为 UTF-8");
        let resolved =
            resolve_serve_for_test(&["btd", "serve", "--config", config_str]).expect("应成功");
        assert!(resolved.dht.is_none(), "配置 dht = false 应关闭 DHT");
        let resolved = resolve_serve_for_test(&[
            "btd",
            "serve",
            "--config",
            config_str,
            "--dht-bootstrap",
            "127.0.0.1:7003",
        ])
        .expect("应成功");
        assert_eq!(resolved.dht, Some(vec!["127.0.0.1:7003".to_string()]));

        // --no-dht 与 --dht-bootstrap 互斥（clap 用法错误）。
        use clap::CommandFactory;
        let matches = crate::Cli::command().try_get_matches_from([
            "btd",
            "serve",
            "--out",
            "dl",
            "--no-dht",
            "--dht-bootstrap",
            "127.0.0.1:7004",
        ]);
        assert!(matches.is_err(), "--no-dht 与 --dht-bootstrap 应互斥");
    }

    #[tokio::test]
    async fn add_torrent_by_magnet_link_uses_dht_when_no_tracker() {
        // 本地 DHT 节点：把 mock 元数据对端登记为该 info_hash 的 peer（磁力链接无任何 tracker）。
        let data = sample_data(20_000, 63);
        let info_bytes = build_info_bytes("dht.bin", &data, 16384);
        let info_hash: [u8; 20] = Sha1::digest(&info_bytes).into();
        let hash_hex = crate::hex_lower(&info_hash);
        let peer_addr = spawn_metadata_peer(info_bytes.clone(), info_hash).await;
        let (peers_tx, _peers_rx) = mpsc::unbounded_channel::<Vec<SocketAddr>>();
        let dht_cancel = CancellationToken::new();
        let handle = btd_core::dht::spawn_dht(
            btd_core::dht::DhtConfig::new(0),
            info_hash,
            peer_addr,
            peers_tx,
            dht_cancel.clone(),
        )
        .await
        .expect("启动本地 DHT 节点失败");
        tokio::time::sleep(Duration::from_millis(50)).await;

        let out_dir = tempfile::tempdir().expect("创建临时目录失败");
        std::fs::write(out_dir.path().join("dht.bin"), &data).expect("写入失败");
        let web_dir = tempfile::tempdir().expect("创建临时目录失败");
        std::fs::write(web_dir.path().join("index.html"), "<html></html>").expect("写入失败");
        let bootstrap = vec![format!("127.0.0.1:{}", handle.local_addr.port())];
        let server = start_server_with_dht(out_dir, web_dir, true, Some(bootstrap)).await;
        let client = reqwest::Client::new();

        // 无 tr 的 magnet 链接：经 DHT bootstrap 节点发现 mock 元数据对端 → 获取 metadata → 添加。
        let magnet = format!("magnet:?xt=urn:btih:{hash_hex}");
        let response = client
            .post(format!("{}/api/v1/torrents", server.base))
            .json(&serde_json::json!({ "link": magnet }))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 201);
        let created: serde_json::Value = response.json().await.expect("JSON 解析失败");
        assert_eq!(created["name"], "dht.bin");
        assert_eq!(created["info_hash"], hash_hex.as_str());
        let id = created["id"].as_u64().expect("应有 id");
        assert_eq!(
            wait_for_state(&client, &server.base, id, "seeding").await["state"],
            "seeding"
        );

        server.stop().await;
        dht_cancel.cancel();
        let _ = handle.server.await;
        let _ = handle.client.await;
    }

    #[test]
    fn inbound_limiter_enforces_limit_and_releases_on_drop() {
        let limiter = InboundLimiter::new(2);
        let first = limiter.try_acquire().expect("第 1 个应成功");
        let second = limiter.try_acquire().expect("第 2 个应成功");
        assert!(limiter.try_acquire().is_none(), "达到上限后应拒绝");
        drop(first);
        let third = limiter.try_acquire().expect("释放后应可再次占用");
        drop(second);
        drop(third);
        // 全部释放后可以再次占满上限。
        let a = limiter.try_acquire().expect("应成功");
        let b = limiter.try_acquire().expect("应成功");
        assert!(limiter.try_acquire().is_none());
        drop(a);
        drop(b);
    }

    #[tokio::test]
    async fn output_path_conflict_reports_error_state_without_crashing() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();
        let data = sample_data(1000, 77);
        // 在输出目录预置与目标文件同名的目录 → 准备输出文件（打开/设长）失败。
        std::fs::create_dir_all(server.out_dir.path().join("blocked.bin"))
            .expect("创建冲突目录失败");
        let torrent = build_torrent("blocked.bin", &data, 16384);
        let created: serde_json::Value = upload(&client, &server.base, &torrent)
            .await
            .json()
            .await
            .expect("JSON 解析失败");
        let id = created["id"].as_u64().expect("应有 id");
        let detail = wait_for_state(&client, &server.base, id, "error").await;
        assert_eq!(detail["state"], "error");
        assert!(
            detail["error"].as_str().is_some_and(|m| !m.is_empty()),
            "error 字段应说明原因：{detail}"
        );
        // 写失败后服务仍正常响应（不 panic）。
        let response = client
            .get(format!("{}/api/v1/session", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        server.stop().await;
    }

    // ---------- M32：API 与 CLI 输出契约（schema 快照 + 文档一致性） ----------

    /// 收集 JSON 对象的字段名（排序）。
    fn sorted_keys(value: &serde_json::Value) -> Vec<String> {
        let mut keys: Vec<String> = value
            .as_object()
            .expect("应为 JSON 对象")
            .keys()
            .cloned()
            .collect();
        keys.sort();
        keys
    }

    #[tokio::test]
    async fn api_contract_dto_field_sets_match_documented_schema() {
        let server = start_test_server().await;
        let client = reqwest::Client::new();
        // 预置完整数据并上传一个 torrent，使摘要/详情字段齐全。
        let data = sample_data(1000, 91);
        std::fs::write(server.out_dir.path().join("contract.bin"), &data).expect("写入失败");
        let torrent = build_torrent("contract.bin", &data, 16384);
        let created: serde_json::Value = upload(&client, &server.base, &torrent)
            .await
            .json()
            .await
            .expect("JSON 解析失败");
        let id = created["id"].as_u64().expect("应有 id");
        assert_eq!(
            wait_for_state(&client, &server.base, id, "seeding").await["state"],
            "seeding"
        );

        let session: serde_json::Value = client
            .get(format!("{}/api/v1/session", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON 解析失败");
        assert_eq!(
            sorted_keys(&session),
            [
                "default_out_dir",
                "max_active_downloads",
                "max_active_seeds",
                "max_down_bps",
                "max_up_bps",
                "version"
            ]
        );

        let transfer: serde_json::Value = client
            .get(format!("{}/api/v1/transfer", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON 解析失败");
        assert_eq!(
            sorted_keys(&transfer),
            [
                "connections",
                "counts",
                "down_bps",
                "downloaded_bytes",
                "max_active_downloads",
                "max_active_seeds",
                "max_down_bps",
                "max_up_bps",
                "up_bps",
                "uploaded_bytes"
            ]
        );
        assert_eq!(
            sorted_keys(&transfer["counts"]),
            [
                "all",
                "done",
                "downloading",
                "error",
                "paused",
                "queued",
                "seeding",
                "verifying"
            ]
        );

        let summary_keys = [
            "down_bps",
            "downloaded_bytes",
            "error",
            "id",
            "info_hash",
            "name",
            "peers",
            "progress",
            "state",
            "total_bytes",
            "up_bps",
        ];
        assert_eq!(sorted_keys(&created), summary_keys);
        let list: serde_json::Value = client
            .get(format!("{}/api/v1/torrents", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON 解析失败");
        let first = &list.as_array().expect("应为数组")[0];
        assert_eq!(sorted_keys(first), summary_keys);

        let detail: serde_json::Value = client
            .get(format!("{}/api/v1/torrents/{id}", server.base))
            .send()
            .await
            .expect("请求失败")
            .json()
            .await
            .expect("JSON 解析失败");
        let mut detail_keys: Vec<String> = summary_keys.iter().map(|k| k.to_string()).collect();
        detail_keys.extend(
            [
                "files",
                "max_down_bps",
                "max_up_bps",
                "out_dir",
                "peer_list",
                "trackers",
            ]
            .iter()
            .map(|k| k.to_string()),
        );
        detail_keys.sort();
        assert_eq!(sorted_keys(&detail), detail_keys);
        let file = &detail["files"][0];
        assert_eq!(sorted_keys(file), ["length", "path", "priority"]);

        // 错误响应统一为 {code, message}。
        let response = client
            .get(format!("{}/api/v1/torrents/999999", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 404);
        let body: serde_json::Value = response.json().await.expect("JSON 解析失败");
        assert_eq!(sorted_keys(&body), ["code", "message"]);
        assert_eq!(body["code"], "not_found");
        server.stop().await;
    }

    #[test]
    fn contract_docs_cover_dto_fields_error_codes_events_and_cli_json() {
        let docs = include_str!("../../../docs/api.md");
        // DTO 字段（文档以反引号列出字段名）。
        for field in [
            // TorrentSummary
            "id",
            "name",
            "info_hash",
            "state",
            "total_bytes",
            "downloaded_bytes",
            "progress",
            "down_bps",
            "up_bps",
            "peers",
            "error",
            // TorrentDetail 额外字段与子 DTO
            "files",
            "max_down_bps",
            "max_up_bps",
            "out_dir",
            "trackers",
            "peer_list",
            "path",
            "length",
            "priority",
            "url",
            "tier",
            "addr",
            "direction",
            "transport",
            "encrypted",
            "down_bytes",
            "up_bytes",
            // SessionInfo / TransferInfo / TorrentCounts
            "version",
            "default_out_dir",
            "max_active_downloads",
            "max_active_seeds",
            "connections",
            "counts",
            "uploaded_bytes",
            "all",
            "queued",
            "verifying",
            "downloading",
            "paused",
            "done",
            "seeding",
            // 请求体
            "link",
            "priorities",
            "delete_files",
            // CLI JSON
            "single_file",
            "piece_length",
            "piece_count",
            "private",
            "interval",
            "ok",
            "peer_id",
            "reserved",
            "extensions",
            "extended",
            "dht",
            "fast",
            "pieces",
            "have",
            "total",
            "resumed_pieces",
            "downloaded_pieces",
            "peers_used",
            "checks",
            "status",
            "detail",
        ] {
            assert!(
                docs.contains(&format!("`{field}`")),
                "docs/api.md 应记录字段 `{field}`"
            );
        }
        // 错误码。
        for code in [
            "unauthorized",
            "forbidden",
            "rate_limited",
            "invalid_request",
            "invalid_torrent",
            "torrent_too_large",
            "duplicate_info_hash",
            "not_found",
            "invalid_state",
            "metadata_failed",
            "torrent_fetch_failed",
        ] {
            assert!(docs.contains(code), "docs/api.md 应记录错误码 {code}");
        }
        // SSE 事件名。
        for event in [
            "snapshot",
            "transfer",
            "added",
            "completed",
            "error",
            "removed",
            "paused",
            "resumed",
        ] {
            assert!(
                docs.contains(&format!("`{event}`")),
                "docs/api.md 应记录 SSE 事件 `{event}`"
            );
        }
        // CLI 子命令与 --json 覆盖。
        for sub in ["info", "peers", "probe", "download", "doctor", "serve"] {
            assert!(
                docs.contains(&format!("`{sub}`")),
                "docs/api.md 应记录子命令 `{sub}`"
            );
        }
    }

    #[tokio::test]
    async fn embedded_assets_served_when_web_dir_missing() {
        if embedded::EMBEDDED_ASSETS.is_empty() {
            // 构建时没有 web/dist（例如未构建前端的 CI test job）：跳过；发布构建与本地构建了
            // 前端时该表非空并执行以下断言（M33）。
            return;
        }
        let out_dir = tempfile::tempdir().expect("创建临时目录失败");
        let web_dir = tempfile::tempdir().expect("创建临时目录失败"); // 空目录：无 index.html
        let server = start_server_with_seeding(out_dir, web_dir, true).await;
        let client = reqwest::Client::new();

        // 根路径返回嵌入的 index.html，且带 no-cache。
        let response = client.get(&server.base).send().await.expect("请求失败");
        assert_eq!(response.status(), 200);
        let content_type = response
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .to_string();
        assert!(
            content_type.starts_with("text/html"),
            "content-type 应为 html：{content_type}"
        );
        assert_eq!(
            response
                .headers()
                .get("cache-control")
                .and_then(|value| value.to_str().ok()),
            Some("no-cache")
        );
        let body = response.text().await.expect("读取响应失败");
        assert!(
            body.contains("<div id=\"app\">"),
            "嵌入 index.html 应含 #app：{body}"
        );

        // /assets/ 命中返回 200 + 长缓存；未命中 404。
        let asset_path = embedded::EMBEDDED_ASSETS
            .iter()
            .map(|(name, _)| *name)
            .find(|name| name.starts_with("assets/"))
            .expect("嵌入资源应包含 assets/ 文件");
        let response = client
            .get(format!("{}/{}", server.base, asset_path))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        assert_eq!(
            response
                .headers()
                .get("cache-control")
                .and_then(|value| value.to_str().ok()),
            Some("public, max-age=31536000, immutable")
        );
        assert!(!response.bytes().await.expect("读取响应失败").is_empty());
        let response = client
            .get(format!("{}/assets/missing-file.js", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 404, "未命中的 assets 路径应 404");

        // SPA 回退：非 /assets/ 未知路径返回嵌入 index.html。
        let response = client
            .get(format!("{}/some/spa/route", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        assert!(
            response
                .text()
                .await
                .expect("读取响应失败")
                .contains("<div id=\"app\">")
        );

        // API 照常工作。
        let response = client
            .get(format!("{}/api/v1/session", server.base))
            .send()
            .await
            .expect("请求失败");
        assert_eq!(response.status(), 200);
        server.stop().await;
    }
}
