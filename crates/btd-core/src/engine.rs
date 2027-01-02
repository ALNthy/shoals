//! 下载引擎 `TorrentEngine`：把 tracker、多 peer 连接、[`PieceManager`] 与 [`Storage`] 组装成一次下载（M5）。
//!
//! 结构（`docs/plan.md` §3.3）：
//! - **主循环**（[`TorrentEngine::run`]）：驱动拨号（[`PeerManager`]）、处理 piece/peer/tracker 事件、
//!   响应取消令牌；M10 起还接收 DHT（BEP 5）发现的 peer 并周期通过 PEX（BEP 11）分享已知候选；
//! - **tracker 任务**：本轮 announce（`event=started`）→ 按 interval 周期 announce → 完成时
//!   `completed` → 结束时 `stopped`；全部 tracker 失败则报告并退出；
//! - **每连接一个 peer 任务**（`peer::conn::run_peer_task`）：握手、interested/unchoke、
//!   流水线（每 peer 在途 ≤ `pipeline_depth`，默认 8）、keepalive、空闲/请求超时、
//!   向 PieceManager 领任务并回传块；
//! - **PieceManager actor**：状态由 `PieceManager` 独占，经 mpsc 收命令；
//!   M26 起 piece 收齐后的哈希校验在阻塞线程池（`spawn_blocking`）执行（结果经通道回传 actor），
//!   校验通过的 piece 进入待写批次（满 [`WRITE_BATCH_MAX`] 或等待 [`WRITE_BATCH_DELAY`] 触发），
//!   在阻塞线程池调用 [`Storage::write_pieces`] 批量落盘，成功后**落盘 → 标记拥有 → 广播 have**
//!   （顺序不可交换，§3.4）。
//!
//! 续传：`TorrentEngine::new` 会准备输出文件并对已有数据做整盘 SHA-1 重校验，重建已拥有位图；
//! 已拥有的 piece 不会再被下载；若全部已拥有，`run` 直接返回成功。
//!
//! 内存上界：同时在组装/校验/待写盘的 piece 合计 ≤ [`crate::piece::MAX_ACTIVE_PIECES`]（4）；
//! 每 peer 在途块 ≤ `pipeline_depth`（默认 8 ≤ 16）；单条消息 ≤ `MAX_MESSAGE_SIZE`（1 MiB）。
//!
//! 日志：core 只发出 `tracing` 事件（`info_hash`/`peer`/`piece` 字段），由 `btd` 初始化 subscriber。

use std::collections::{HashMap, HashSet, VecDeque};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{broadcast, mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::metainfo::{FilePriority, Metainfo};
use crate::peer::bitfield::Bitfield;
use crate::peer::manager::{
    INITIAL_BACKOFF, MAX_BACKOFF, MAX_BAD_SCORE, MAX_CONCURRENT_PEERS, MAX_CONNECT_FAILURES,
    PeerManager,
};
use crate::piece::{
    BlockOutcome, BlockRequest, CancelNotice, DEFAULT_LEASE_TIMEOUT, PeerId, PieceManager,
};
use crate::rate::RateLimitHandles;
use crate::resume::ResumeCache;
use crate::storage::{Storage, StorageError};
use crate::tracker::{self, AnnounceEvent, AnnounceParams};
use crate::{
    CONNECT_TIMEOUT, HANDSHAKE_TIMEOUT, KEEPALIVE_INTERVAL, MESSAGE_IDLE_TIMEOUT, REQUEST_TIMEOUT,
};

/// 单个 peer 的在途块上限（流水线深度；`docs/plan.md` §3.3 要求每 peer 在途块 ≤ 16、流水线 8–16）。
pub const PIPELINE_DEPTH: usize = 8;

/// 连续块请求超时次数上限：达到即断开该 peer（避免对无响应 peer 无限重发请求）。
pub const MAX_CONSECUTIVE_TIMEOUTS: u32 = 5;

/// 待写批次的最大等待时间（M26）：校验通过的首个 piece 进入待写队列后最多等待该时长即提交
/// 批量写（单 piece/低流量时限制 have 广播延迟；高流量时由 [`WRITE_BATCH_MAX`] 提前触发）。
pub const WRITE_BATCH_DELAY: Duration = Duration::from_millis(2);

/// 待写批次的最大 piece 数（M26）：达到即立即提交批量写；与组装配额一致（同时组装/校验/
/// 待写盘的 piece ≤ `MAX_ACTIVE_PIECES`，§3.3 内存上界不变）。
pub const WRITE_BATCH_MAX: usize = crate::piece::MAX_ACTIVE_PIECES;

/// 引擎配置（默认值来自 `docs/plan.md` §3.3 常量；测试可缩短各类超时）。
#[derive(Debug, Clone)]
pub struct EngineConfig {
    /// 本端 peer_id。
    pub peer_id: [u8; 20],
    /// 额外的候选 peer（CLI `--peer`），与 tracker 返回的候选合并。
    pub extra_peers: Vec<SocketAddr>,
    /// 入站监听端口：`Some(port)` 时绑定 `0.0.0.0:port` 接受入站连接（做种）；
    /// `port == 0` 由系统分配；`None` 不监听。announce 时上报实际绑定的端口（未监听时上报 6881）。
    pub listen_port: Option<u16>,
    /// 下载完成后是否继续做种（保持监听、入站服务与 tracker 周期 announce）直到取消。
    pub seed_after_complete: bool,
    /// 入站并发连接上限。
    pub max_inbound_peers: usize,
    /// 做种时同时 unchoke 的入站 peer 上限（`docs/plan.md` §6 M8：最多 4 个）。
    pub max_unchoked_inbound: usize,
    /// 做种时 unchoke 的周期轮换间隔。
    pub unchoke_rotate_interval: Duration,
    /// announce 的 `numwant`。
    pub numwant: u32,
    /// TCP 连接超时。
    pub connect_timeout: Duration,
    /// 握手超时。
    pub handshake_timeout: Duration,
    /// 消息空闲超时（超过该时长未收到任何消息即断开重连）。
    pub idle_timeout: Duration,
    /// keepalive 发送间隔。
    pub keepalive_interval: Duration,
    /// 单个块请求超时；也用作发送消息的写超时。
    pub request_timeout: Duration,
    /// 每 peer 在途块上限（流水线深度）。
    pub pipeline_depth: usize,
    /// piece 租约空闲超时。
    pub lease_timeout: Duration,
    /// PieceManager actor 检查租约到期的周期。
    pub lease_check_interval: Duration,
    /// peer 任务在可发请求但没有任务时的轮询间隔（用于等待租约归还/其它 peer 完成）。
    pub work_poll_interval: Duration,
    /// 主循环调度 tick（驱动退避到期的重试拨号）。
    pub scheduler_tick: Duration,
    /// 并发连接上限。
    pub max_concurrent_peers: usize,
    /// 坏 peer 计分拉黑阈值。
    pub max_bad_score: u32,
    /// 连续连接失败拉黑阈值。
    pub max_connect_failures: u32,
    /// 连接失败退避初始时长。
    pub initial_backoff: Duration,
    /// 退避上限。
    pub max_backoff: Duration,
    /// 单次 tracker announce 的总超时。
    pub announce_timeout: Duration,
    /// 覆盖 tracker 返回的 announce 间隔（仅用于测试缩短周期）。
    pub announce_interval_override: Option<Duration>,
    /// tracker 失败后的初始退避（M16，默认 30 秒）。
    pub tracker_retry_initial: Duration,
    /// tracker 失败退避上限（M16，默认 30 分钟）。
    pub tracker_retry_max: Duration,
    /// 是否仅使用 IPv4（M18）：不拨号 IPv6、监听仅绑 0.0.0.0、DHT 忽略 IPv6 通告地址。
    pub ipv4_only: bool,
    /// 向 tracker/DHT 通告的本端 IP（M18；`None` = tracker 自动识别 / DHT 用 127.0.0.1）。
    pub announce_ip: Option<IpAddr>,
    /// 向 tracker/DHT 通告的本端端口（M18；`None` 使用实际监听端口）。
    pub announce_port: Option<u16>,
    /// 本地服务发现 LSD（M20，BEP 14）；`None` = 关闭。
    pub lsd: Option<crate::lsd::LsdConfig>,
    /// NAT-PMP/UPnP 端口映射（M20）；`None` = 关闭。
    pub port_mapping: Option<crate::portmap::PortMapConfig>,
    /// 是否启用 web seed（BEP 19，M21；仅当 `Metainfo::url_list` 非空时生效）。默认 true。
    pub web_seed_enabled: bool,
    /// 单个 web seed HTTP Range 请求超时（M21，默认 10s）。
    pub web_seed_timeout: Duration,
    /// 出站 SOCKS5 代理（M22）：peer 连接与 HTTP(S) tracker/web seed 请求经代理；默认 None。
    pub socks5: Option<crate::socks5::Socks5Proxy>,
    /// 出站 MSE/PE 加密策略（M24）：默认 [`crate::mse::EncryptionPolicy::Disabled`]（明文）；
    /// `Enabled` 先尝试 MSE、失败回退明文重连；`Forced` 仅加密。入站始终同时接受明文与加密。
    pub encryption: crate::mse::EncryptionPolicy,
    /// 是否启用 uTP（M25，BEP 29）：默认 false（仅 TCP）。启用后出站优先 uTP（失败/超时回退 TCP），
    /// 监听时同时绑定 UDP uTP 端口；共享监听注入模式（`btd serve`）下仅作纯出站端点。
    pub utp_enabled: bool,
    /// uTP UDP 端口（`None` = 与 `listen_port` 相同；`0` = 系统分配随机端口）。
    pub utp_port: Option<u16>,
    /// uTP 端点配置（超时/包长；测试可缩短超时）。
    pub utp_config: crate::utp::UtpConfig,
    /// DHT（BEP 5，M10）配置；`None` 表示不启用 DHT。
    pub dht: Option<crate::dht::DhtConfig>,
    /// 是否启用 PEX（BEP 11 `ut_pex`，M10）：出站连接声明并收发 PEX，主循环周期分享已知 peer。
    pub pex_enabled: bool,
    /// PEX 发送周期。
    pub pex_interval: Duration,
    /// 每个文件的优先级（M13）：空表示全部 `Normal`；非空时长度必须等于文件数，
    /// 否则 [`TorrentEngine::new`] 返回 [`EngineError::InvalidSelection`]。
    pub file_priorities: Vec<FilePriority>,
    /// 顺序下载（M13）：按 piece index 升序挑选，忽略优先级与 rarest-first。
    pub sequential: bool,
    /// 限速器句柄（M14）：每 torrent 与全局的下载/上传令牌桶；默认全部 `None` = 不限速。
    pub rate_limits: RateLimitHandles,
    /// fastresume 缓存目录（M27）：`None` = 沿用 M17 行为写到
    /// `<out_dir>/.shoals-resume-<info_hash hex>.state`；`Some(dir)` = 读写
    /// `<dir>/<info_hash hex>.state`（serve 状态目录统一位置）。目录由调用方准备；
    /// 写失败只记录日志（缓存是优化，不影响正确性）。
    pub resume_dir: Option<PathBuf>,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            peer_id: [0u8; 20],
            extra_peers: Vec::new(),
            listen_port: None,
            seed_after_complete: false,
            max_inbound_peers: 30,
            max_unchoked_inbound: 4,
            unchoke_rotate_interval: Duration::from_secs(30),
            numwant: tracker::DEFAULT_NUMWANT,
            connect_timeout: CONNECT_TIMEOUT,
            handshake_timeout: HANDSHAKE_TIMEOUT,
            idle_timeout: MESSAGE_IDLE_TIMEOUT,
            keepalive_interval: KEEPALIVE_INTERVAL,
            request_timeout: REQUEST_TIMEOUT,
            pipeline_depth: PIPELINE_DEPTH,
            lease_timeout: DEFAULT_LEASE_TIMEOUT,
            lease_check_interval: Duration::from_secs(1),
            work_poll_interval: Duration::from_millis(200),
            scheduler_tick: Duration::from_millis(50),
            max_concurrent_peers: MAX_CONCURRENT_PEERS,
            max_bad_score: MAX_BAD_SCORE,
            max_connect_failures: MAX_CONNECT_FAILURES,
            initial_backoff: INITIAL_BACKOFF,
            max_backoff: MAX_BACKOFF,
            announce_timeout: tracker::DEFAULT_ANNOUNCE_TIMEOUT,
            announce_interval_override: None,
            tracker_retry_initial: Duration::from_secs(30),
            tracker_retry_max: Duration::from_secs(1800),
            ipv4_only: false,
            announce_ip: None,
            announce_port: None,
            lsd: None,
            port_mapping: None,
            web_seed_enabled: true,
            web_seed_timeout: Duration::from_secs(10),
            socks5: None,
            encryption: crate::mse::EncryptionPolicy::Disabled,
            utp_enabled: false,
            utp_port: None,
            utp_config: crate::utp::UtpConfig::default(),
            dht: None,
            pex_enabled: true,
            pex_interval: Duration::from_secs(60),
            file_priorities: Vec::new(),
            sequential: false,
            rate_limits: RateLimitHandles::default(),
            resume_dir: None,
        }
    }
}

/// 下载进度的共享原子计数（可被 CLI/UI 并发读取）。
#[derive(Debug, Default)]
pub struct Progress {
    pieces_total: AtomicU32,
    pieces_done: AtomicU32,
    downloaded_bytes: AtomicU64,
    /// 需要下载（needed）piece 覆盖的总字节数（M13）：进度分母；全部 Normal 时等于 torrent 总长度。
    target_bytes: AtomicU64,
    received_bytes: AtomicU64,
    uploaded_bytes: AtomicU64,
    peers_connected: AtomicUsize,
    /// 活跃 peer 连接统计注册表（M28；供 serve 读取每 peer 列表与速率）。
    peer_registry: crate::peer::stats::PeerRegistry,
}

impl Progress {
    /// piece 总数（M13 起为需要下载的 piece 数）。
    pub fn pieces_total(&self) -> u32 {
        self.pieces_total.load(Ordering::Relaxed)
    }

    /// 需要下载的 piece 覆盖的总字节数（M13；进度分母；全部 Normal 时等于 torrent 总长度）。
    pub fn target_bytes(&self) -> u64 {
        self.target_bytes.load(Ordering::Relaxed)
    }

    /// 已通过校验并落盘的 piece 数（含续传时重校验已拥有的）。
    pub fn pieces_done(&self) -> u32 {
        self.pieces_done.load(Ordering::Relaxed)
    }

    /// 已通过校验的字节数（含续传已有部分）。
    pub fn downloaded_bytes(&self) -> u64 {
        self.downloaded_bytes.load(Ordering::Relaxed)
    }

    /// 本次运行收到的块字节总数（含坏块/重复块）。
    pub fn received_bytes(&self) -> u64 {
        self.received_bytes.load(Ordering::Relaxed)
    }

    /// 已经由做种（入站连接）发出的块字节总数。
    pub fn uploaded_bytes(&self) -> u64 {
        self.uploaded_bytes.load(Ordering::Relaxed)
    }

    /// 当前已连接的 peer 数（含出站下载连接与入站做种连接）。
    pub fn peers_connected(&self) -> usize {
        self.peers_connected.load(Ordering::Relaxed)
    }

    /// 当前活跃 peer 连接的累计计数快照（M28；按注册顺序，速率由调用方按采样间隔差分计算）。
    pub fn peer_snapshots(&self) -> Vec<crate::peer::stats::PeerSnapshot> {
        self.peer_registry.snapshots()
    }

    /// 活跃 peer 统计注册表（M28）：连接任务注册/注销并累加块字节。
    pub(crate) fn peer_registry(&self) -> crate::peer::stats::PeerRegistry {
        self.peer_registry.clone()
    }

    /// 连接建立：已连接 peer 计数 +1（供 peer 任务内部使用）。
    pub(crate) fn peer_connected(&self) {
        self.peers_connected.fetch_add(1, Ordering::Relaxed);
    }

    /// 连接断开：已连接 peer 计数 -1（供 peer 任务内部使用）。
    pub(crate) fn peer_disconnected(&self) {
        self.peers_connected.fetch_sub(1, Ordering::Relaxed);
    }

    /// 累加做种发出的块字节数（供入站任务内部使用）。
    pub(crate) fn add_uploaded_bytes(&self, bytes: u64) {
        self.uploaded_bytes.fetch_add(bytes, Ordering::Relaxed);
    }
}

/// 下载完成的统计。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadStats {
    /// 总字节数。
    pub total_bytes: u64,
    /// piece 总数。
    pub pieces: u32,
    /// 启动时重校验即已拥有（续传）的 piece 数。
    pub resumed_pieces: u32,
    /// 本次运行实际下载完成的 piece 数。
    pub downloaded_pieces: u32,
    /// 本次运行建立过成功连接的 peer 地址数。
    pub peers_used: usize,
}

/// 引擎错误。
#[derive(Debug, thiserror::Error)]
pub enum EngineError {
    /// 存储错误（准备、重校验读、落盘写）。
    #[error("存储错误：{0}")]
    Storage(#[from] StorageError),
    /// 被取消令牌中止（已落盘的 piece 保留，可续传）。
    #[error("下载已取消")]
    Cancelled,
    /// 没有任何可用 peer（候选全部拉黑且没有 tracker 继续提供候选）。
    #[error("没有可用的 peer")]
    NoPeers,
    /// 绑定入站监听端口失败（见 [`EngineConfig::listen_port`]）。
    #[error("监听 {addr} 失败：{source}")]
    Listen {
        /// 尝试绑定的地址。
        addr: SocketAddr,
        /// 底层 IO 错误。
        #[source]
        source: std::io::Error,
    },
    /// 启动 DHT 失败（UDP 端口绑定失败等）。
    #[error("DHT 错误：{0}")]
    Dht(String),
    /// 某个 piece 的校验失败次数达到上限。
    #[error("piece {index} 校验失败次数过多（已重试 {attempts} 次）")]
    PieceFailed {
        /// piece 索引。
        index: u32,
        /// 累计失败次数。
        attempts: u8,
    },
    /// 内部任务异常（通道关闭、存储任务 panic 等）。
    #[error("内部错误：{0}")]
    Internal(String),
    /// 文件优先级数量与 torrent 文件数不符（M13）。
    #[error("文件优先级数量 {actual} 与文件数 {expected} 不符")]
    InvalidSelection {
        /// torrent 的文件数。
        expected: usize,
        /// 传入的优先级数量。
        actual: usize,
    },
}

/// 运行期辅助任务（LSD/端口映射）的取消守卫（M20）：`TorrentEngine::run` 返回或 future 被
/// 丢弃时取消子令牌，确保辅助任务不会在引擎结束后残留（取消时端口映射任务会释放映射）。
struct CancelOnDrop(CancellationToken);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// 入站监听（M18）：可能同时持有 IPv4 与 IPv6 两个监听套接字（Windows 的 `[::]` 默认 `V6ONLY`；
/// Linux 上 `[::]` 双栈已覆盖 IPv4 时只需一个）。
pub struct InboundListener {
    primary: tokio::net::TcpListener,
    secondary: Option<tokio::net::TcpListener>,
}

impl InboundListener {
    /// 仅包装一个已有监听套接字（测试/兼容用）。
    pub fn from_listener(primary: tokio::net::TcpListener) -> Self {
        Self {
            primary,
            secondary: None,
        }
    }

    /// 监听地址（用于获取随机分配的端口）。
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.primary.local_addr()
    }

    /// 接受下一个连接（同时等待两个套接字）。
    pub async fn accept(&self) -> std::io::Result<(tokio::net::TcpStream, SocketAddr)> {
        match &self.secondary {
            None => self.primary.accept().await,
            Some(secondary) => {
                tokio::select! {
                    result = self.primary.accept() => result,
                    result = secondary.accept() => result,
                }
            }
        }
    }
}

/// 绑定 BT 入站监听（M18）：默认同时服务 IPv4 与 IPv6（`ipv4_only` 仅绑 `0.0.0.0`）。
///
/// 先尝试绑定 `[::]:port`：Linux 上其双栈已接受 IPv4，再绑 IPv4 会冲突而只用 IPv6 套接字；
/// Windows 上 `[::]` 默认仅 IPv6，再补绑 `0.0.0.0:port`。系统无 IPv6 时退回仅 IPv4。
pub async fn bind_inbound_listener(port: u16, ipv4_only: bool) -> std::io::Result<InboundListener> {
    if ipv4_only {
        let primary = tokio::net::TcpListener::bind(SocketAddr::from(([0u8; 4], port))).await?;
        return Ok(InboundListener {
            primary,
            secondary: None,
        });
    }
    let Ok(v6) = tokio::net::TcpListener::bind(SocketAddr::from(([0u16; 8], port))).await else {
        let primary = tokio::net::TcpListener::bind(SocketAddr::from(([0u8; 4], port))).await?;
        return Ok(InboundListener {
            primary,
            secondary: None,
        });
    };
    let bound_port = v6.local_addr().map(|addr| addr.port()).unwrap_or(port);
    match tokio::net::TcpListener::bind(SocketAddr::from(([0u8; 4], bound_port))).await {
        // Linux 双栈：`[::]` 已覆盖 IPv4。
        Err(_) => Ok(InboundListener {
            primary: v6,
            secondary: None,
        }),
        // Windows（V6ONLY）：两个套接字分别服务 IPv4/IPv6。
        Ok(v4) => Ok(InboundListener {
            primary: v4,
            secondary: Some(v6),
        }),
    }
}

/// engine 内部：peer 任务 → PieceManager actor 的命令。
pub(crate) enum PieceCommand {
    /// 注册 peer（初始可用位图为空）。
    RegisterPeer {
        /// peer 标识。
        peer: PeerId,
    },
    /// 注销 peer（释放租约与在途请求）。
    UnregisterPeer {
        /// peer 标识。
        peer: PeerId,
    },
    /// 设置 peer 的完整可用位图（来自对端 bitfield 消息）。
    PeerBitfield {
        /// peer 标识。
        peer: PeerId,
        /// 对端位图。
        bitfield: Bitfield,
    },
    /// 对端新增拥有一个 piece（have 消息）。
    PeerHave {
        /// peer 标识。
        peer: PeerId,
        /// piece 索引。
        index: u32,
    },
    /// 请求下一块要下载的块；回复经 oneshot 返回。
    RequestWork {
        /// peer 标识。
        peer: PeerId,
        /// 回复通道。
        reply: oneshot::Sender<Option<BlockRequest>>,
    },
    /// 收到一个块的数据。
    BlockReceived {
        /// peer 标识。
        peer: PeerId,
        /// 对应的在途请求。
        request: BlockRequest,
        /// 块数据。
        data: Vec<u8>,
    },
    /// 块请求超时。
    BlockTimeout {
        /// peer 标识。
        peer: PeerId,
        /// 超时的请求。
        request: BlockRequest,
    },
    /// 块请求被对端拒绝（M19 fast reject）。
    BlockRejected {
        /// peer 标识。
        peer: PeerId,
        /// 被拒绝的请求。
        request: BlockRequest,
    },
    /// 查询当前已拥有的位图（做种端发送 bitfield 用）。
    GetOwned {
        /// 回复通道。
        reply: oneshot::Sender<Bitfield>,
    },
}

/// engine 内部：PieceManager actor → 主循环的事件。
pub(crate) enum PieceEvent {
    /// 需要向若干 peer 发送 cancel。
    Cancels(Vec<CancelNotice>),
    /// 一个 piece 已校验通过、落盘并广播 have。
    PieceVerified {
        /// piece 索引。
        index: u32,
    },
    /// 一个 piece 校验失败并重置；`peer` 是触发失败的块的发送者。
    PieceFailed {
        /// piece 索引。
        index: u32,
        /// 被归责的 peer。
        peer: PeerId,
        /// 累计失败次数。
        attempts: u8,
        /// 是否达到上限。
        exhausted: bool,
    },
    /// 全部 piece 已完成。
    Completed,
    /// 致命错误（落盘失败等）。
    Fatal(String),
}

/// engine 内部：主循环 → 单个 peer 连接任务的指令。
pub(crate) enum PeerDirective {
    /// 取消某个在途请求（endgame 去重或租约到期）。
    Cancel(BlockRequest),
    /// 向对端发送 PEX（BEP 11）新增 peer 列表（对端未声明 `ut_pex` 时忽略）。
    SendPex {
        /// 新增 peer 地址。
        added: Vec<SocketAddr>,
    },
    /// 断开连接并退出任务。
    Shutdown,
}

/// engine 内部：peer 任务结束的原因。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PeerCloseKind {
    /// 连接或握手失败（计入连接失败退避）。
    DialFailed,
    /// 已连接后断开（IO/空闲/超时等）。
    Disconnected,
    /// 协议错误（坏消息/非法 bitfield 等，计入坏 peer 计分）。
    Bad,
}

/// engine 内部：peer 任务 → 主循环的事件。
pub(crate) enum PeerEvent {
    /// 握手成功并已注册。
    Connected {
        /// peer 标识。
        peer: PeerId,
        /// 对端地址。
        addr: SocketAddr,
    },
    /// 连接任务结束。
    Closed {
        /// peer 标识。
        peer: PeerId,
        /// 对端地址。
        addr: SocketAddr,
        /// 结束原因。
        kind: PeerCloseKind,
    },
    /// 对端通过 PEX（BEP 11）通告了新的 peer 地址。
    PeersDiscovered {
        /// 提供列表的 peer 标识。
        peer: PeerId,
        /// 新增 peer 地址。
        peers: Vec<SocketAddr>,
    },
}

/// engine 内部：tracker 任务 → 主循环的事件。
enum TrackerEvent {
    /// 本轮 announce 得到的候选 peer（已去重保序）。
    Peers(Vec<SocketAddr>),
    /// 本轮所有 tracker 都失败：任务结束，不再提供候选。
    AllFailed,
}

/// engine 内部：主循环 → tracker 任务的指令。
enum TrackerCommand {
    /// 下载完成：发一次 `completed` 并继续周期 announce（做种中，不停止）。
    Completed,
    /// 结束：可选先发 `completed`，随后一定发 `stopped`。
    Stop { completed: bool },
}

/// 已连接 peer 的运行时信息。
struct PeerRuntime {
    /// 对端地址。
    addr: SocketAddr,
    /// 向该 peer 任务发送指令的通道。
    directive_tx: mpsc::UnboundedSender<PeerDirective>,
    /// 是否已握手成功（`Connected` 事件之后）。
    connected: bool,
}

/// 一条入站连接：TCP 流、对端地址，以及共享监听已完成 MSE 路由阶段时的状态（M24）。
pub struct InboundConnection {
    /// 入站传输流：TCP（明文或 MSE 加密握手）或 uTP（M25）。
    pub stream: crate::peer::conn::PeerIo,
    /// 对端地址。
    pub addr: SocketAddr,
    /// 共享监听已完成的 MSE 响应方路由阶段（含 `info_hash`）；`None` 表示由入站任务
    /// 自行检测明文/MSE 并完成握手（单 torrent 监听或共享监听的明文连接）。
    pub mse: Option<InboundMse>,
}

impl InboundConnection {
    /// 未预协商 MSE 的普通 TCP 入站连接（由入站任务自行检测明文/加密）。
    pub fn plain(stream: tokio::net::TcpStream, addr: SocketAddr) -> Self {
        Self {
            stream: crate::peer::conn::PeerIo::Tcp(stream),
            addr,
            mse: None,
        }
    }

    /// 未预协商 MSE 的 uTP 入站连接（M25）。
    pub fn utp(stream: crate::utp::UtpStream, addr: SocketAddr) -> Self {
        Self {
            stream: crate::peer::conn::PeerIo::Utp(stream),
            addr,
            mse: None,
        }
    }
}

/// 共享监听已完成 MSE 路由阶段、待对应 torrent 入站任务完成握手的连接状态。
pub struct InboundMse {
    /// 已完成「读公钥/回公钥/找 sync_hash/解出 req2 哈希」的 MSE 响应方状态。
    pub responder: crate::mse::MseResponder,
    /// 由 req2 哈希匹配出的 torrent 网络 info_hash（入站任务会再次校验）。
    pub info_hash: [u8; 20],
}

/// 共享监听（M12/M24）按 `info_hash` 路由后注入的入站连接流。
pub type InboundStreams = mpsc::Receiver<InboundConnection>;

/// 入站连接队列容量（M30 连接泛洪防护：自建监听与 serve 共享监听到每个 torrent 的入站队列
/// 为有界 channel（64）；队列满时 accept/投递等待，由内核 backlog 与 serve 的全局并发上限兜底）。
pub const INBOUND_BACKLOG: usize = 64;

/// 可复用的 torrent 下载引擎（M5：多 peer / 多文件 / 续传；M6 起由 Session 管理多个实例）。
pub struct TorrentEngine {
    /// 解析通过的元数据。
    metainfo: Arc<Metainfo>,
    /// 输出文件集合。
    storage: Arc<Storage>,
    /// 引擎配置。
    config: EngineConfig,
    /// 共享进度计数。
    progress: Arc<Progress>,
    /// 启动重校验得到的已拥有位图。
    initial_owned: Bitfield,
    /// 启动重校验即已拥有的 piece 数。
    resumed_pieces: u32,
    /// 需要下载的 piece 位图（M13；由文件优先级推导）。
    needed: Bitfield,
    /// 每个 piece 的优先级（M13；用于 PieceManager 候选排序）。
    piece_priorities: Vec<FilePriority>,
    /// 外部注入的入站连接流及其通告端口（M12，`btd serve` 共享监听）；
    /// `None` 时按 [`EngineConfig::listen_port`] 自行监听。
    inbound_streams: Mutex<Option<(InboundStreams, u16)>>,
    /// 断点缓存句柄（M17；有效缓存命中时跳过启动重校验，piece 完成后刷新）。
    resume: Option<Arc<ResumeCache>>,
}

/// engine 内部：主循环 → 入站（做种）连接任务的指令。
pub(crate) enum InboundDirective {
    /// 解除对该 peer 的 choke，开始允许 request。
    Unchoke,
    /// 对该 peer 重新 choke，忽略其 request。
    Choke,
    /// 断开并退出任务。
    Shutdown,
}

/// engine 内部：入站（做种）连接任务 → 主循环的事件。
pub(crate) enum InboundEvent {
    /// 对端发来 interested。
    Interested {
        /// peer 标识。
        peer: PeerId,
    },
    /// 入站连接任务结束（已断开）。
    Closed {
        /// peer 标识。
        peer: PeerId,
    },
}

/// 做种的 unchoke 调度（`docs/plan.md` §6 M8：简单 unchoke，最多 4 个，周期轮换）。
///
/// 纯状态机：FIFO 记录当前 unchoked 的 peer 与排队等待的 interested peer；
/// 有空槽时 interested 立即 unchoke，满员时排队；周期轮换把最老的 unchoked 换出、
/// 最老的等待者换入；unchoked 断开时立即从等待队列补位。
#[derive(Debug)]
struct UnchokeScheduler {
    /// 同时 unchoke 的上限。
    max_unchoked: usize,
    /// 已 unchoke 的 peer（队首最老）。
    unchoked: VecDeque<PeerId>,
    /// 已 interested 但尚未 unchoke 的 peer（队首最早等待）。
    waiting: VecDeque<PeerId>,
}

impl UnchokeScheduler {
    fn new(max_unchoked: usize) -> Self {
        Self {
            max_unchoked: max_unchoked.max(1),
            unchoked: VecDeque::new(),
            waiting: VecDeque::new(),
        }
    }

    /// 记录 peer 的 interested：有空槽时立即 unchoke（返回 `true`），否则排队（返回 `false`）。
    /// 已在 unchoked/waiting 中的 peer 重复 interested 返回 `false`。
    fn on_interested(&mut self, peer: PeerId) -> bool {
        if self.unchoked.contains(&peer) || self.waiting.contains(&peer) {
            return false;
        }
        if self.unchoked.len() < self.max_unchoked {
            self.unchoked.push_back(peer);
            true
        } else {
            self.waiting.push_back(peer);
            false
        }
    }

    /// peer 断开：移出 unchoked/waiting；若空出槽位且有等待者，返回应立即 unchoke 的 peer。
    fn on_closed(&mut self, peer: PeerId) -> Option<PeerId> {
        self.waiting.retain(|p| *p != peer);
        let position = self.unchoked.iter().position(|p| *p == peer)?;
        self.unchoked.remove(position);
        let next = self.waiting.pop_front()?;
        self.unchoked.push_back(next);
        Some(next)
    }

    /// 周期轮换：若有等待者，choke 最老的 unchoked 并 unchoke 最老的等待者。
    ///
    /// 返回需要下发指令的 `(peer, 是否 unchoke)` 列表（被换出的 peer 回到等待队列尾部）。
    fn rotate(&mut self) -> Vec<(PeerId, bool)> {
        let Some(next) = self.waiting.pop_front() else {
            return Vec::new();
        };
        let mut actions = Vec::new();
        if let Some(oldest) = self.unchoked.pop_front() {
            actions.push((oldest, false));
            self.waiting.push_back(oldest);
        }
        self.unchoked.push_back(next);
        actions.push((next, true));
        actions
    }
}

impl TorrentEngine {
    /// 创建引擎：准备输出文件并**重校验已有数据**重建已拥有位图（续传）。
    ///
    /// 重校验在阻塞线程池（`spawn_blocking`）中进行，不阻塞异步运行时。
    /// M13：文件优先级决定需要下载（needed）的 piece；重校验只覆盖 needed piece，
    /// `Skip` 文件不预先创建（`Storage::prepare_with_priorities`）。
    ///
    /// # 错误
    /// - 文件优先级数量与文件数不符：[`EngineError::InvalidSelection`]；
    /// - 准备输出目录/文件失败：[`EngineError::Storage`]；
    /// - 读取或校验已有数据失败：[`EngineError::Storage`]；
    /// - 阻塞任务异常终止：[`EngineError::Internal`]。
    pub async fn new(
        metainfo: Metainfo,
        out_dir: &Path,
        config: EngineConfig,
    ) -> Result<Self, EngineError> {
        let priorities = if config.file_priorities.is_empty() {
            vec![FilePriority::Normal; metainfo.files.len()]
        } else if config.file_priorities.len() != metainfo.files.len() {
            return Err(EngineError::InvalidSelection {
                expected: metainfo.files.len(),
                actual: config.file_priorities.len(),
            });
        } else {
            config.file_priorities.clone()
        };
        let piece_priorities = metainfo.piece_priorities(&priorities);
        let needed = metainfo.needed_pieces(&priorities);
        let storage = Arc::new(Storage::prepare_with_priorities(
            out_dir,
            &metainfo,
            &priorities,
        )?);
        // M17 断点缓存：在输出文件准备完成后快照文件大小/mtime；缓存有效时跳过全量重校验。
        let resume =
            ResumeCache::prepare_with_cache_dir(config.resume_dir.as_deref(), out_dir, &metainfo);
        let cached_owned = resume.load();
        let metainfo = Arc::new(metainfo);
        let (initial_owned, resume_cache) = match cached_owned {
            Some(cached) => {
                // 只保留 needed piece 位（选择变更后忽略不再需要的已缓存 piece）。
                let mut masked = Bitfield::empty(metainfo.piece_count);
                for index in 0..metainfo.piece_count {
                    if needed.has(index) && cached.has(index) {
                        masked.set(index);
                    }
                }
                tracing::info!(
                    info_hash = %hex::encode(metainfo.info_hash),
                    "命中断点缓存，跳过重校验"
                );
                (masked, Some(Arc::new(resume)))
            }
            None => {
                let storage_for_verify = Arc::clone(&storage);
                let metainfo_for_verify = Arc::clone(&metainfo);
                let needed_for_verify = needed.clone();
                let owned = tokio::task::spawn_blocking(move || {
                    verify_existing(
                        &metainfo_for_verify,
                        &storage_for_verify,
                        &needed_for_verify,
                    )
                })
                .await
                .map_err(|err| EngineError::Internal(format!("重校验任务异常终止：{err}")))??;
                let cache = Arc::new(resume);
                let cache_for_save = Arc::clone(&cache);
                let owned_for_save = owned.clone();
                let _ =
                    tokio::task::spawn_blocking(move || cache_for_save.save(&owned_for_save)).await;
                (owned, Some(cache))
            }
        };

        let resumed_pieces = initial_owned.count();
        let initial_owned_bytes = owned_bytes(&metainfo, &initial_owned);
        let target_bytes = needed_bytes(&metainfo, &needed);
        let progress = Arc::new(Progress {
            pieces_total: AtomicU32::new(needed.count()),
            pieces_done: AtomicU32::new(resumed_pieces),
            downloaded_bytes: AtomicU64::new(initial_owned_bytes),
            target_bytes: AtomicU64::new(target_bytes),
            received_bytes: AtomicU64::new(0),
            uploaded_bytes: AtomicU64::new(0),
            peers_connected: AtomicUsize::new(0),
            peer_registry: crate::peer::stats::PeerRegistry::new(),
        });
        Ok(Self {
            metainfo,
            storage,
            config,
            progress,
            initial_owned,
            resumed_pieces,
            needed,
            piece_priorities,
            inbound_streams: Mutex::new(None),
            resume: resume_cache,
        })
    }

    /// 共享进度计数（可在 `run` 期间并发读取，用于进度显示/统计）。
    pub fn progress(&self) -> Arc<Progress> {
        Arc::clone(&self.progress)
    }

    /// 注入由共享监听器按 `info_hash` 路由的入站连接（M12，`btd serve` 做种）。
    ///
    /// 给出后 [`run`](Self::run) 不再按 [`EngineConfig::listen_port`] 自行绑定端口，改为从
    /// `streams` 接收入站连接；`listen_port` 仅用于向 tracker/DHT 通告本端端口。
    pub fn with_inbound_streams(self, streams: InboundStreams, listen_port: u16) -> Self {
        *self
            .inbound_streams
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some((streams, listen_port));
        self
    }

    /// 运行下载直到完成、出错或被 `cancel` 取消。
    ///
    /// - 启动时如果全部 needed piece 已拥有：未开启 `seed_after_complete` 时直接返回成功；
    ///   开启时跳过下载直接进入做种。M13：只下载需要的 piece（文件优先级为 `Skip` 的纯跳过
    ///   piece 不请求、不校验、不写盘；`sequential` 时按 piece index 升序挑选）。
    /// - `listen_port` 为 `Some` 时绑定 `0.0.0.0:port` 接受入站连接：下载期间即可向入站 peer
    ///   提供已拥有的 piece；`seed_after_complete` 时下载完成后保持做种（继续监听、继续响应
    ///   request、tracker 继续周期 announce）直到被取消，取消时返回 `Ok(stats)`。
    ///   通过 [`with_inbound_streams`](Self::with_inbound_streams) 注入共享监听流时改为使用
    ///   注入的入站连接，不再自行绑定端口。
    /// - tracker（若有）在开始时 announce `event=started`，按 interval 周期 announce，
    ///   完成时 announce `completed`，结束时 announce `stopped`。
    /// - 全部 tracker 失败且没有可用候选时返回 [`EngineError::NoPeers`]，不会挂起
    ///   （启用 DHT 时继续等待 DHT 发现的 peer，不触发该错误）。
    /// - `config.dht` 为 `Some` 时启动 DHT 节点（UDP 服务 + 周期 lookup/announce），发现的 peer
    ///   作为候选加入拨号；`config.pex_enabled` 时出站连接声明 `ut_pex` 并在 `pex_interval`
    ///   周期把已知候选分享给对端，对端发来的 PEX 列表也会加入候选。
    /// - 非做种状态下被取消（或出错）时向所有 peer 发送断开指令并尽力 announce `stopped`，
    ///   已落盘的 piece 保留，下一次 `new` 会重校验并跳过它们（续传）。
    pub async fn run(&self, cancel: CancellationToken) -> Result<DownloadStats, EngineError> {
        let aux_cancel = cancel.child_token();
        let _aux_guard = CancelOnDrop(aux_cancel.clone());
        let needed_pieces = self.needed.count();
        let all_owned = self.initial_owned.count() == needed_pieces;
        if all_owned && !self.config.seed_after_complete {
            return Ok(DownloadStats {
                total_bytes: self.metainfo.total_length,
                pieces: needed_pieces,
                resumed_pieces: self.resumed_pieces,
                downloaded_pieces: 0,
                peers_used: 0,
            });
        }
        let info_hash_hex = hex::encode(self.metainfo.info_hash);
        // 初始数据即完整且要求做种：跳过下载直接进入做种。
        let mut seeding = all_owned;
        if seeding {
            tracing::info!(info_hash = %info_hash_hex, "已有数据完整，直接进入做种");
        } else {
            tracing::info!(
                info_hash = %info_hash_hex,
                pieces = self.needed.count(),
                resumed = self.resumed_pieces,
                "开始下载"
            );
        }

        // ---- 入站连接来源（可选，M8/M12） ----
        // 优先使用外部注入的共享监听流（M12：btd serve 用一个端口按 info_hash 路由到多个
        // torrent）；否则按 config.listen_port 自行绑定 0.0.0.0:port（M8 单 torrent 监听）。
        let injected = self
            .inbound_streams
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        let injected_inbound = injected.is_some();
        let (mut inbound_rx, mut accept_task, mut accept_enabled, claimed_port) =
            match (injected, self.config.listen_port) {
                (Some((streams, port)), _) => {
                    tracing::info!(info_hash = %info_hash_hex, port, "入站连接来自共享监听");
                    (streams, None, true, port)
                }
                (None, Some(port)) => {
                    let bind_addr = SocketAddr::from(([0, 0, 0, 0], port));
                    let listener = bind_inbound_listener(port, self.config.ipv4_only)
                        .await
                        .map_err(|source| EngineError::Listen {
                            addr: bind_addr,
                            source,
                        })?;
                    let local = listener
                        .local_addr()
                        .map_err(|source| EngineError::Listen {
                            addr: bind_addr,
                            source,
                        })?;
                    let claimed = local.port();
                    tracing::info!(info_hash = %info_hash_hex, port = claimed, "入站监听已启动");
                    let (inbound_tx, inbound_rx) =
                        mpsc::channel::<InboundConnection>(INBOUND_BACKLOG);
                    let handle = tokio::spawn(async move {
                        loop {
                            match listener.accept().await {
                                Ok((stream, addr)) => {
                                    // 有界队列（M30）：入站任务来不及消费时暂停 accept，由内核
                                    // backlog 兜底，避免未握手连接无限堆积占用内存与句柄。
                                    if inbound_tx
                                        .send(InboundConnection::plain(stream, addr))
                                        .await
                                        .is_err()
                                    {
                                        break;
                                    }
                                }
                                Err(err) => tracing::debug!(error = %err, "accept 入站连接失败"),
                            }
                        }
                    });
                    (inbound_rx, Some(handle), true, claimed)
                }
                (None, None) => {
                    let (_inbound_tx, inbound_rx) = mpsc::channel::<InboundConnection>(1);
                    (inbound_rx, None, false, tracker::DEFAULT_PORT)
                }
            };

        // ---- uTP 端点（M25，默认关闭）：出站优先 uTP，监听时同时接受 uTP 入站 ----
        let mut utp_endpoint: Option<crate::utp::UtpEndpoint> = None;
        let mut utp_accept_rx: Option<mpsc::UnboundedReceiver<crate::utp::UtpStream>> = None;
        if self.config.utp_enabled {
            let listen_utp = !injected_inbound
                && (self.config.listen_port.is_some() || self.config.utp_port.is_some());
            let port = self
                .config
                .utp_port
                .unwrap_or(if self.config.listen_port.is_some() {
                    claimed_port
                } else {
                    0
                });
            let bind_addr = SocketAddr::from(([0, 0, 0, 0], port));
            let endpoint = crate::utp::UtpEndpoint::bind_with_config(
                bind_addr,
                self.config.utp_config.clone(),
            )
            .await
            .map_err(|source| EngineError::Listen {
                addr: bind_addr,
                source,
            })?;
            if listen_utp {
                tracing::info!(
                    info_hash = %info_hash_hex,
                    port = endpoint.local_addr().port(),
                    "uTP 监听已启动"
                );
                let (tx, rx) = mpsc::unbounded_channel::<crate::utp::UtpStream>();
                let accept_endpoint = endpoint.clone();
                let accept_cancel = aux_cancel.clone();
                tokio::spawn(async move {
                    loop {
                        tokio::select! {
                            biased;
                            _ = accept_cancel.cancelled() => break,
                            accepted = accept_endpoint.accept() => match accepted {
                                Ok(stream) => {
                                    if tx.send(stream).is_err() {
                                        break;
                                    }
                                }
                                Err(_) => break,
                            },
                        }
                    }
                });
                utp_accept_rx = Some(rx);
            } else {
                tracing::info!(
                    info_hash = %info_hash_hex,
                    port = endpoint.local_addr().port(),
                    "uTP 已启用（仅出站）"
                );
            }
            utp_endpoint = Some(endpoint);
        }

        // ---- LSD 与端口映射（M20，默认关闭）：失败不影响下载 ----
        let mut lsd_peers_rx: Option<mpsc::UnboundedReceiver<Vec<SocketAddr>>> = None;
        if let Some(mut lsd_config) = self.config.lsd.clone() {
            if lsd_config.internal_port == 0 {
                lsd_config.internal_port = claimed_port;
            }
            let (peers_tx, peers_rx) = mpsc::unbounded_channel::<Vec<SocketAddr>>();
            match crate::lsd::spawn_lsd(
                self.metainfo.info_hash,
                lsd_config,
                peers_tx,
                aux_cancel.clone(),
            ) {
                Ok(_handle) => lsd_peers_rx = Some(peers_rx),
                Err(err) => tracing::debug!(error = %err, "LSD 启动失败（忽略）"),
            }
        }
        if let Some(mut map_config) = self.config.port_mapping.clone() {
            if map_config.internal_port == 0 {
                map_config.internal_port = claimed_port;
            }
            drop(crate::portmap::spawn_port_mapping(
                map_config,
                aux_cancel.clone(),
            ));
        }

        // ---- DHT（可选，BEP 5，M10）：UDP 服务 + 周期 lookup / announce ----
        // 通告给 DHT 的 peer 地址使用本机 BT 监听端口（127.0.0.1 仅适用于本机验证）。
        let mut dht_peers_rx: Option<mpsc::UnboundedReceiver<Vec<SocketAddr>>> = None;
        let mut dht_cancel: Option<CancellationToken> = None;
        // 保活：持有通道发送端与任务句柄，DHT 任务在被取消前不会因通道关闭而退出。
        let mut _dht_keepalive: Option<(
            mpsc::UnboundedSender<Vec<SocketAddr>>,
            crate::dht::DhtHandle,
        )> = None;
        if let Some(dht_config) = self.config.dht.clone() {
            let (peers_tx, peers_rx) = mpsc::unbounded_channel::<Vec<SocketAddr>>();
            let token = CancellationToken::new();
            // M18：DHT 通告地址可用 announce_ip（仅 IPv4；DHT 仍为 IPv4 协议）/announce_port 覆盖。
            let announce_ip = match self.config.announce_ip {
                Some(IpAddr::V4(v4)) => v4,
                _ => Ipv4Addr::LOCALHOST,
            };
            let announce_peer = SocketAddr::from((
                announce_ip,
                self.config.announce_port.unwrap_or(claimed_port),
            ));
            let handle = match crate::dht::spawn_dht(
                dht_config,
                self.metainfo.info_hash,
                announce_peer,
                peers_tx.clone(),
                token.clone(),
            )
            .await
            {
                Ok(handle) => handle,
                Err(err) => {
                    if let Some(accept) = &accept_task {
                        accept.abort();
                    }
                    return Err(EngineError::Dht(err.to_string()));
                }
            };
            dht_peers_rx = Some(peers_rx);
            dht_cancel = Some(token);
            _dht_keepalive = Some((peers_tx, handle));
        }

        // ---- 通道与任务 ----
        // M28：peer 连接统计注册表（所有出/入站连接任务注册并累加块字节）。
        let peer_registry = self.progress.peer_registry();
        let (piece_cmd_tx, piece_cmd_rx) = mpsc::channel::<PieceCommand>(256);
        let (piece_event_tx, mut piece_event_rx) = mpsc::unbounded_channel::<PieceEvent>();
        let (have_tx, _) = broadcast::channel::<u32>(1024);
        let (peer_event_tx, mut peer_event_rx) = mpsc::unbounded_channel::<PeerEvent>();
        let (inbound_event_tx, mut inbound_event_rx) = mpsc::unbounded_channel::<InboundEvent>();
        let (tracker_event_tx, mut tracker_event_rx) = mpsc::unbounded_channel::<TrackerEvent>();

        let piece_manager = PieceManager::new(
            &self.metainfo,
            self.initial_owned.clone(),
            self.config.lease_timeout,
        )
        .with_plan(
            self.needed.clone(),
            self.piece_priorities.clone(),
            self.config.sequential,
        );
        let actor_handle = tokio::spawn(piece_actor(
            piece_manager,
            Arc::clone(&self.metainfo),
            piece_cmd_rx,
            Arc::clone(&self.storage),
            have_tx.clone(),
            piece_event_tx,
            Arc::clone(&self.progress),
            info_hash_hex.clone(),
            self.config.lease_check_interval,
            // 做种模式下 actor 需要在完成后继续存活，供入站连接查询位图。
            self.config.seed_after_complete,
            self.resume.clone(),
        ));

        // web seed（BEP 19，M21）：url-list 作为伪 peer 注入 PieceManager，与真实 peer 共享
        // picker/租约/校验不变量；源全部连续失败后被禁用并注销、任务退出（真实 peer 接手，
        // 无其他候选时引擎按 NoPeers 失败）。
        let mut web_seed_handle: Option<tokio::task::JoinHandle<()>> = None;
        let mut web_seed_alive = false;
        if !seeding && self.config.web_seed_enabled && !self.metainfo.url_list.is_empty() {
            web_seed_handle = Some(tokio::spawn(crate::webseed::run_web_seed(
                Arc::clone(&self.metainfo),
                self.metainfo.url_list.clone(),
                piece_cmd_tx.clone(),
                have_tx.subscribe(),
                self.config.web_seed_timeout,
                self.config.socks5.clone(),
                aux_cancel.clone(),
            )));
            web_seed_alive = true;
        }

        // tracker 任务（有 tracker 时才启动；M16 使用保留的 BEP 12 tier 结构）。
        let mut tracker_tiers = if !self.metainfo.tracker_tiers.is_empty() {
            self.metainfo.tracker_tiers.clone()
        } else if !self.metainfo.trackers.is_empty() {
            vec![self.metainfo.trackers.clone()]
        } else {
            Vec::new()
        };
        // M22：启用 SOCKS5 时仅 TCP 经代理；UDP tracker（BEP 15）不支持走代理，直接跳过。
        if self.config.socks5.is_some() {
            for tier in &mut tracker_tiers {
                tier.retain(|url| !crate::udp_tracker::is_udp_scheme(url));
            }
            tracker_tiers.retain(|tier| !tier.is_empty());
        }
        let mut tracker_alive = !tracker_tiers.is_empty();
        let mut tracker_cmd_tx: Option<mpsc::Sender<TrackerCommand>> = None;
        let mut tracker_handle: Option<tokio::task::JoinHandle<()>> = None;
        if tracker_alive {
            let (cmd_tx, cmd_rx) = mpsc::channel::<TrackerCommand>(8);
            let mut params = AnnounceParams::new(
                self.metainfo.info_hash,
                self.config.peer_id,
                self.metainfo
                    .total_length
                    .saturating_sub(self.progress.downloaded_bytes.load(Ordering::Relaxed)),
            );
            params.port = self.config.announce_port.unwrap_or(claimed_port);
            params.ip = self.config.announce_ip;
            params.numwant = self.config.numwant;
            let handle = tokio::spawn(tracker_task(
                tracker_tiers,
                params,
                self.config.announce_timeout,
                self.config.announce_interval_override,
                self.config.tracker_retry_initial,
                self.config.tracker_retry_max,
                self.config.socks5.clone(),
                cmd_rx,
                tracker_event_tx,
            ));
            tracker_cmd_tx = Some(cmd_tx);
            tracker_handle = Some(handle);
        }
        if seeding {
            // 初始即完整：在 started 之后补发 completed，tracker 任务保持存活。
            if let Some(tx) = &tracker_cmd_tx {
                let _ = tx.send(TrackerCommand::Completed).await;
            }
        }

        // ---- 主循环状态 ----
        let mut manager = PeerManager::with_limits(
            self.config.max_concurrent_peers,
            self.config.max_bad_score,
            self.config.max_connect_failures,
            self.config.initial_backoff,
            self.config.max_backoff,
        );
        manager.add_peers(allowed_peers(&self.config, self.config.extra_peers.clone()));
        let mut peers: HashMap<PeerId, PeerRuntime> = HashMap::new();
        let mut inbound_peers: HashMap<PeerId, mpsc::UnboundedSender<InboundDirective>> =
            HashMap::new();
        let mut unchoke = UnchokeScheduler::new(self.config.max_unchoked_inbound);
        let mut rotate_ticker = tokio::time::interval(self.config.unchoke_rotate_interval);
        rotate_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        rotate_ticker.tick().await; // 第一次立即触发，跳过
        let mut next_peer_id: PeerId = 1;
        let mut peers_used: HashSet<SocketAddr> = HashSet::new();
        let mut ticker = tokio::time::interval(self.config.scheduler_tick);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        ticker.tick().await; // 第一次 tick 立即触发，先消费掉
        let mut pex_ticker = tokio::time::interval(self.config.pex_interval);
        pex_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        pex_ticker.tick().await; // 第一次立即触发，跳过

        loop {
            // 做种后不再发起新的出站拨号。
            if !seeding {
                while let Some(addr) = manager.next_dial(Instant::now()) {
                    // M18：`--ipv4-only` 跳过 IPv6 候选（不计入坏 peer）。
                    if self.config.ipv4_only && addr.is_ipv6() {
                        continue;
                    }
                    let peer = next_peer_id;
                    next_peer_id += 1;
                    let (directive_tx, directive_rx) = mpsc::unbounded_channel::<PeerDirective>();
                    peers.insert(
                        peer,
                        PeerRuntime {
                            addr,
                            directive_tx,
                            connected: false,
                        },
                    );
                    let metainfo = Arc::clone(&self.metainfo);
                    let own_peer_id = self.config.peer_id;
                    let config = self.config.clone();
                    let piece_cmd_tx = piece_cmd_tx.clone();
                    let have_rx = have_tx.subscribe();
                    let event_tx = peer_event_tx.clone();
                    let cancel = cancel.clone();
                    let utp_endpoint = utp_endpoint.clone();
                    let peer_registry = peer_registry.clone();
                    tokio::spawn(async move {
                        crate::peer::conn::run_peer_task(
                            peer,
                            addr,
                            metainfo,
                            own_peer_id,
                            config,
                            utp_endpoint,
                            piece_cmd_tx,
                            have_rx,
                            directive_rx,
                            event_tx,
                            peer_registry,
                            cancel,
                        )
                        .await;
                    });
                }
            }

            // 没有任何连接、没有可再拨的候选、tracker 不会再提供候选且未启用 DHT → 失败返回，
            // 不挂起（做种阶段已有完整数据，不适用此检查；启用 DHT 时继续等待 DHT 发现 peer）。
            if !seeding
                && manager.active_count() == 0
                && !manager.has_future_candidates()
                && !tracker_alive
                && dht_cancel.is_none()
                && !web_seed_alive
            {
                stop_all_connections(&peers, &inbound_peers, &mut accept_task);
                stop_dht(&dht_cancel);
                stop_tracker(&mut tracker_cmd_tx, &mut tracker_handle, false).await;
                actor_handle.abort();
                return Err(EngineError::NoPeers);
            }

            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    stop_all_connections(&peers, &inbound_peers, &mut accept_task);
                    stop_dht(&dht_cancel);
                    stop_tracker(&mut tracker_cmd_tx, &mut tracker_handle, false).await;
                    actor_handle.abort();
                    if seeding {
                        // 做种被取消：正常结束。
                        let pieces = self.needed.count();
                        let resumed = self.resumed_pieces;
                        return Ok(DownloadStats {
                            total_bytes: self.metainfo.total_length,
                            pieces,
                            resumed_pieces: resumed,
                            downloaded_pieces: pieces - resumed,
                            peers_used: peers_used.len(),
                        });
                    }
                    return Err(EngineError::Cancelled);
                }
                accepted = inbound_rx.recv(), if accept_enabled => {
                    match accepted {
                        Some(conn) => {
                            let addr = conn.addr;
                            if inbound_peers.len() >= self.config.max_inbound_peers {
                                tracing::debug!(info_hash = %info_hash_hex, peer = %addr, "入站连接已达上限，拒绝");
                                drop(conn);
                            } else {
                                let peer = next_peer_id;
                                next_peer_id += 1;
                                let (directive_tx, directive_rx) =
                                    mpsc::unbounded_channel::<InboundDirective>();
                                inbound_peers.insert(peer, directive_tx);
                                let metainfo = Arc::clone(&self.metainfo);
                                let own_peer_id = self.config.peer_id;
                                let config = self.config.clone();
                                let piece_cmd_tx = piece_cmd_tx.clone();
                                let storage = Arc::clone(&self.storage);
                                let have_rx = have_tx.subscribe();
                                let event_tx = inbound_event_tx.clone();
                                let progress = Arc::clone(&self.progress);
                                let cancel = cancel.clone();
                                tokio::spawn(async move {
                                    crate::peer::conn::run_inbound_task(
                                        peer, conn, metainfo, own_peer_id, config, piece_cmd_tx,
                                        storage, have_rx, directive_rx, event_tx, progress, cancel,
                                    )
                                    .await;
                                });
                            }
                        }
                        // 入站通道关闭（共享监听路由被注销 / 监听任务结束）：不再轮询该分支。
                        None => accept_enabled = false,
                    }
                }
                accepted = recv_utp_inbound(&mut utp_accept_rx) => {
                    match accepted {
                        Some(stream) => {
                            let addr = stream.remote_addr();
                            if inbound_peers.len() >= self.config.max_inbound_peers {
                                tracing::debug!(info_hash = %info_hash_hex, peer = %addr, "入站 uTP 连接已达上限，拒绝");
                                drop(stream);
                            } else {
                                let peer = next_peer_id;
                                next_peer_id += 1;
                                let (directive_tx, directive_rx) =
                                    mpsc::unbounded_channel::<InboundDirective>();
                                inbound_peers.insert(peer, directive_tx);
                                let metainfo = Arc::clone(&self.metainfo);
                                let own_peer_id = self.config.peer_id;
                                let config = self.config.clone();
                                let piece_cmd_tx = piece_cmd_tx.clone();
                                let storage = Arc::clone(&self.storage);
                                let have_rx = have_tx.subscribe();
                                let event_tx = inbound_event_tx.clone();
                                let progress = Arc::clone(&self.progress);
                                let cancel = cancel.clone();
                                tokio::spawn(async move {
                                    crate::peer::conn::run_inbound_task(
                                        peer,
                                        InboundConnection::utp(stream, addr),
                                        metainfo,
                                        own_peer_id,
                                        config,
                                        piece_cmd_tx,
                                        storage,
                                        have_rx,
                                        directive_rx,
                                        event_tx,
                                        progress,
                                        cancel,
                                    )
                                    .await;
                                });
                            }
                        }
                        None => utp_accept_rx = None,
                    }
                }
                event = inbound_event_rx.recv() => {
                    match event {
                        Some(InboundEvent::Interested { peer }) => {
                            if unchoke.on_interested(peer) {
                                if let Some(tx) = inbound_peers.get(&peer) {
                                    let _ = tx.send(InboundDirective::Unchoke);
                                }
                            }
                        }
                        Some(InboundEvent::Closed { peer }) => {
                            inbound_peers.remove(&peer);
                            if let Some(promoted) = unchoke.on_closed(peer) {
                                if let Some(tx) = inbound_peers.get(&promoted) {
                                    let _ = tx.send(InboundDirective::Unchoke);
                                }
                            }
                        }
                        None => {}
                    }
                }
                _ = rotate_ticker.tick() => {
                    // 周期轮换 unchoke：choke 最老的 unchoked，unchoke 最早等待的 peer。
                    for (peer, make_unchoke) in unchoke.rotate() {
                        if let Some(tx) = inbound_peers.get(&peer) {
                            let _ = tx.send(if make_unchoke {
                                InboundDirective::Unchoke
                            } else {
                                InboundDirective::Choke
                            });
                        }
                    }
                }
                event = piece_event_rx.recv() => {
                    let Some(event) = event else {
                        stop_all_connections(&peers, &inbound_peers, &mut accept_task);
                        stop_dht(&dht_cancel);
                        stop_tracker(&mut tracker_cmd_tx, &mut tracker_handle, false).await;
                        return Err(EngineError::Internal("PieceManager 意外退出".to_string()));
                    };
                    match event {
                        PieceEvent::Cancels(cancels) => route_cancels(&peers, cancels),
                        PieceEvent::PieceVerified { index } => {
                            tracing::info!(info_hash = %info_hash_hex, piece = index, "piece 完成");
                        }
                        PieceEvent::PieceFailed { index, peer, attempts, exhausted } => {
                            tracing::warn!(info_hash = %info_hash_hex, piece = index, peer, attempts, "piece 校验失败");
                            if let Some(runtime) = peers.get(&peer) {
                                let addr = runtime.addr;
                                if manager.record_bad(&addr) {
                                    // 坏 peer 达到拉黑阈值：断开它（其租约与在途请求随之释放）。
                                    let _ = runtime.directive_tx.send(PeerDirective::Shutdown);
                                }
                            }
                            if exhausted {
                                stop_all_connections(&peers, &inbound_peers, &mut accept_task);
                                stop_dht(&dht_cancel);
                                stop_tracker(&mut tracker_cmd_tx, &mut tracker_handle, false).await;
                                return Err(EngineError::PieceFailed { index, attempts });
                            }
                        }
                        PieceEvent::Completed => {
                            if seeding {
                                continue;
                            }
                            if self.config.seed_after_complete {
                                // 进入做种：关闭出站下载连接，保留监听/入站/actor/tracker。
                                seeding = true;
                                shutdown_peers(&peers);
                                if let Some(tx) = &tracker_cmd_tx {
                                    let _ = tx.send(TrackerCommand::Completed).await;
                                }
                                tracing::info!(info_hash = %info_hash_hex, "下载完成，进入做种");
                                continue;
                            }
                            stop_all_connections(&peers, &inbound_peers, &mut accept_task);
                            stop_dht(&dht_cancel);
                            stop_tracker(&mut tracker_cmd_tx, &mut tracker_handle, true).await;
                            let pieces = self.needed.count();
                            let resumed = self.resumed_pieces;
                            return Ok(DownloadStats {
                                total_bytes: self.metainfo.total_length,
                                pieces,
                                resumed_pieces: resumed,
                                downloaded_pieces: pieces - resumed,
                                peers_used: peers_used.len(),
                            });
                        }
                        PieceEvent::Fatal(message) => {
                            stop_all_connections(&peers, &inbound_peers, &mut accept_task);
                            stop_dht(&dht_cancel);
                            stop_tracker(&mut tracker_cmd_tx, &mut tracker_handle, false).await;
                            return Err(EngineError::Internal(message));
                        }
                    }
                }
                event = peer_event_rx.recv() => {
                    let Some(event) = event else {
                        return Err(EngineError::Internal("peer 事件通道关闭".to_string()));
                    };
                    match event {
                        PeerEvent::Connected { peer, addr } => {
                            if let Some(runtime) = peers.get_mut(&peer) {
                                runtime.connected = true;
                            }
                            let healthy = manager.on_connected(&addr);
                            peers_used.insert(addr);
                            self.progress.peers_connected.fetch_add(1, Ordering::Relaxed);
                            tracing::info!(info_hash = %info_hash_hex, peer = %addr, "已连接 peer");
                            if !healthy {
                                // 拨号期间该地址已被拉黑：立即断开。
                                if let Some(runtime) = peers.get(&peer) {
                                    let _ = runtime.directive_tx.send(PeerDirective::Shutdown);
                                }
                            }
                        }
                        PeerEvent::Closed { peer, addr, kind } => {
                            let runtime = peers.remove(&peer);
                            if runtime.as_ref().is_some_and(|r| r.connected) {
                                self.progress.peers_connected.fetch_sub(1, Ordering::Relaxed);
                            }
                            let _ = piece_cmd_tx.send(PieceCommand::UnregisterPeer { peer }).await;
                            let now = Instant::now();
                            match kind {
                                PeerCloseKind::DialFailed => manager.on_connect_failed(&addr, now),
                                PeerCloseKind::Disconnected => manager.on_disconnected(&addr, now),
                                PeerCloseKind::Bad => {
                                    manager.record_bad(&addr);
                                    manager.on_disconnected(&addr, now);
                                }
                            }
                            tracing::debug!(info_hash = %info_hash_hex, peer = %addr, ?kind, "peer 连接结束");
                        }
                        PeerEvent::PeersDiscovered { peer, peers: found } => {
                            tracing::info!(info_hash = %info_hash_hex, peer, count = found.len(), "收到 PEX peer 列表");
                            if !seeding && !found.is_empty() {
                                manager.add_peers(allowed_peers(&self.config, found));
                            }
                        }
                    }
                }
                found = recv_dht_peers(&mut dht_peers_rx) => {
                    match found {
                        Some(found) => {
                            if !seeding && !found.is_empty() {
                                tracing::debug!(info_hash = %info_hash_hex, count = found.len(), "DHT 发现 peer");
                                manager.add_peers(allowed_peers(&self.config, found));
                            }
                        }
                        // 通道关闭（DHT 任务已退出）：之后该分支永远挂起。
                        None => dht_peers_rx = None,
                    }
                }
                found = recv_lsd_peers(&mut lsd_peers_rx) => {
                    match found {
                        Some(found) if !seeding && !found.is_empty() => {
                            tracing::debug!(info_hash = %info_hash_hex, count = found.len(), "LSD 发现 peer");
                            manager.add_peers(allowed_peers(&self.config, found));
                        }
                        Some(_) => {}
                        // 通道关闭（LSD 任务已退出）：之后该分支永远挂起。
                        None => lsd_peers_rx = None,
                    }
                }
                _ = pex_ticker.tick(), if self.config.pex_enabled && !seeding && !peers.is_empty() => {
                    // 周期把已知候选（排除对端自身）通过 PEX 分享给每个出站 peer。
                    let known = manager.known_addresses();
                    for runtime in peers.values() {
                        let added: Vec<SocketAddr> = known
                            .iter()
                            .copied()
                            .filter(|addr| *addr != runtime.addr)
                            .collect();
                        if !added.is_empty() {
                            let _ = runtime.directive_tx.send(PeerDirective::SendPex { added });
                        }
                    }
                }
                event = tracker_event_rx.recv(), if tracker_alive => {
                    match event {
                        Some(TrackerEvent::Peers(new_peers)) => {
                            if !seeding && !new_peers.is_empty() {
                                manager.add_peers(allowed_peers(&self.config, new_peers));
                            }
                        }
                        Some(TrackerEvent::AllFailed) | None => {
                            tracker_alive = false;
                        }
                    }
                }
                _ = ticker.tick() => {
                    // 驱动退避到期的重试拨号；同时检测 web seed 任务是否已退出（M21）。
                    if web_seed_alive
                        && web_seed_handle
                            .as_ref()
                            .is_some_and(|handle| handle.is_finished())
                    {
                        web_seed_alive = false;
                        web_seed_handle = None;
                    }
                }
            }
        }
    }
}

/// 启动重校验：对 needed piece 批量读取已有数据并校验哈希，重建已拥有位图。
///
/// M13：只校验 `needed` 位图中的 piece；纯 `Skip` piece 不读盘、不校验、不标记拥有
/// （跨文件边界 piece 属于 needed，其 `Skip` 文件部分缺失时由存储层以 0 填充，校验失败）。
/// M26：改用 [`Storage::verify_pieces`] 的窗口批量读（每个涉及文件每窗口只打开一次）。
fn verify_existing(
    metainfo: &Metainfo,
    storage: &Storage,
    needed: &Bitfield,
) -> Result<Bitfield, EngineError> {
    Ok(storage.verify_pieces(metainfo, needed)?)
}

/// needed piece 覆盖的总字节数（M13 进度分母）。
fn needed_bytes(metainfo: &Metainfo, needed: &Bitfield) -> u64 {
    let mut total = 0u64;
    for index in 0..metainfo.piece_count {
        if needed.has(index) {
            total += u64::from(metainfo.piece_len(index));
        }
    }
    total
}

/// 已拥有 piece 的字节总数（用于初始化进度计数）。
fn owned_bytes(metainfo: &Metainfo, owned: &Bitfield) -> u64 {
    let mut total = 0u64;
    for index in 0..metainfo.piece_count {
        if owned.has(index) {
            total += u64::from(metainfo.piece_len(index));
        }
    }
    total
}

/// 向所有 peer 任务发送断开指令（尽力而为；任务退出后事件会被忽略）。
fn shutdown_peers(peers: &HashMap<PeerId, PeerRuntime>) {
    for runtime in peers.values() {
        let _ = runtime.directive_tx.send(PeerDirective::Shutdown);
    }
}

/// 关闭全部出站与入站连接，并停止接受新的入站连接（释放监听端口）。
fn stop_all_connections(
    peers: &HashMap<PeerId, PeerRuntime>,
    inbound_peers: &HashMap<PeerId, mpsc::UnboundedSender<InboundDirective>>,
    accept_task: &mut Option<tokio::task::JoinHandle<()>>,
) {
    shutdown_peers(peers);
    for tx in inbound_peers.values() {
        let _ = tx.send(InboundDirective::Shutdown);
    }
    if let Some(handle) = accept_task.take() {
        handle.abort();
    }
}

/// 取消 DHT 任务（若启用）。
fn stop_dht(cancel: &Option<CancellationToken>) {
    if let Some(token) = cancel {
        token.cancel();
    }
}

/// 等待 DHT 发现的 peer 列表；未启用 DHT（`rx` 为 `None`）时永远挂起。
async fn recv_dht_peers(
    rx: &mut Option<mpsc::UnboundedReceiver<Vec<SocketAddr>>>,
) -> Option<Vec<SocketAddr>> {
    match rx.as_mut() {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

/// 等待 LSD 发现的 peer 列表；未启用 LSD（`rx` 为 `None`）时永远挂起。
/// 等待下一条 uTP 入站连接；未启用 uTP 监听时永远挂起（供 `select!` 分支使用）。
async fn recv_utp_inbound(
    rx: &mut Option<mpsc::UnboundedReceiver<crate::utp::UtpStream>>,
) -> Option<crate::utp::UtpStream> {
    match rx {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

async fn recv_lsd_peers(
    rx: &mut Option<mpsc::UnboundedReceiver<Vec<SocketAddr>>>,
) -> Option<Vec<SocketAddr>> {
    match rx.as_mut() {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

/// 把 cancel 通知路由到对应的 peer 任务。
fn route_cancels(peers: &HashMap<PeerId, PeerRuntime>, cancels: Vec<CancelNotice>) {
    for notice in cancels {
        if let Some(runtime) = peers.get(&notice.peer) {
            let _ = runtime
                .directive_tx
                .send(PeerDirective::Cancel(notice.request));
        }
    }
}

/// 通知 tracker 任务结束（必要时先 completed 再 stopped），并等待它完成收尾 announce。
async fn stop_tracker(
    cmd_tx: &mut Option<mpsc::Sender<TrackerCommand>>,
    handle: &mut Option<tokio::task::JoinHandle<()>>,
    completed: bool,
) {
    if let Some(tx) = cmd_tx.take() {
        let _ = tx.send(TrackerCommand::Stop { completed }).await;
    }
    if let Some(handle) = handle.take() {
        // 收尾 announce 各自有 announce_timeout；这里给出有界等待，避免取消路径被 tracker 拖住。
        let _ = handle.await;
    }
}

/// 异步哈希校验结果（校验任务 → piece actor，M26）。失败归责的 peer 由 `PieceManager`
/// 在 `on_piece_verified` 时按收齐最后一块的发送者返回。
struct VerifyResult {
    /// piece 索引。
    index: u32,
    /// 校验是否通过（校验任务异常终止时为 `false`）。
    passed: bool,
    /// 校验通过时的 piece 数据（进入待写批次；失败/异常时为 `None`）。
    data: Option<Vec<u8>>,
}

/// 批量写结果（写任务 → piece actor，M26）。
struct WriteResult {
    /// 本批次写入的 piece 索引（提交顺序）。
    indices: Vec<u32>,
    /// 写盘结果；`Err` 为错误描述（调用方按 fatal 结束）。
    outcome: Result<(), String>,
}

/// 提交一次批量写（M26）：把待写队列交给阻塞线程池的写任务，结果经 `write_tx` 回传 actor。
///
/// 待写队列为空或已有写任务进行中时不做任何事（同一时刻最多一个写任务，写盘串行）。
fn flush_write_batch(
    pending: &mut Vec<(u32, Vec<u8>)>,
    deadline: &mut Option<tokio::time::Instant>,
    write_in_flight: &mut bool,
    storage: &Arc<Storage>,
    write_tx: &mpsc::Sender<WriteResult>,
) {
    if pending.is_empty() || *write_in_flight {
        return;
    }
    let batch = std::mem::take(pending);
    *deadline = None;
    *write_in_flight = true;
    let storage_handle = Arc::clone(storage);
    let tx = write_tx.clone();
    tokio::spawn(async move {
        let indices: Vec<u32> = batch.iter().map(|(index, _)| *index).collect();
        let storage_for_write = Arc::clone(&storage_handle);
        let outcome = tokio::task::spawn_blocking(move || {
            let refs: Vec<(u32, &[u8])> = batch
                .iter()
                .map(|(index, data)| (*index, data.as_slice()))
                .collect();
            storage_for_write.write_pieces(&refs)
        })
        .await;
        let outcome = match outcome {
            Ok(Ok(())) => Ok(()),
            Ok(Err(err)) => Err(err.to_string()),
            Err(err) => Err(format!("存储任务异常终止：{err}")),
        };
        let _ = tx.send(WriteResult { indices, outcome }).await;
    });
}

/// PieceManager actor 任务：独占 `PieceManager` 状态，串行处理命令。
///
/// M26：收齐 piece 的哈希校验在阻塞线程池执行（结果经 `verify_rx` 回传）；校验通过的 piece
/// 进入待写队列，达到 [`WRITE_BATCH_MAX`] 个或等待 [`WRITE_BATCH_DELAY`] 后批量写入磁盘
/// （结果经 `write_rx` 回传）；写盘成功后按顺序执行「释放 verifying 配额 → 标记拥有 →
/// 广播 have」（§3.4 顺序不可交换）。
#[allow(clippy::too_many_arguments)]
async fn piece_actor(
    mut pm: PieceManager,
    metainfo: Arc<Metainfo>,
    mut cmd_rx: mpsc::Receiver<PieceCommand>,
    storage: Arc<Storage>,
    have_tx: broadcast::Sender<u32>,
    event_tx: mpsc::UnboundedSender<PieceEvent>,
    progress: Arc<Progress>,
    info_hash_hex: String,
    lease_check_interval: Duration,
    keep_running_after_complete: bool,
    resume: Option<Arc<ResumeCache>>,
) {
    let mut lease_tick = tokio::time::interval(lease_check_interval);
    lease_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // 校验结果与写结果的回传通道：容量与 verifying 配额匹配（最多 4 个 piece 同时在途）。
    let (verify_tx, mut verify_rx) = mpsc::channel::<VerifyResult>(WRITE_BATCH_MAX.max(1));
    let (write_tx, mut write_rx) = mpsc::channel::<WriteResult>(1);
    // 待写批次（校验通过、等待批量落盘）与批处理调度状态。
    let mut pending_writes: Vec<(u32, Vec<u8>)> = Vec::new();
    let mut write_deadline: Option<tokio::time::Instant> = None;
    let mut write_in_flight = false;
    loop {
        tokio::select! {
            biased;
            cmd = cmd_rx.recv() => {
                let Some(cmd) = cmd else { break; };
                match cmd {
                    PieceCommand::RegisterPeer { peer } => pm.register_peer(peer),
                    PieceCommand::UnregisterPeer { peer } => pm.unregister_peer(peer),
                    PieceCommand::PeerBitfield { peer, bitfield } => pm.set_peer_bitfield(peer, &bitfield),
                    PieceCommand::PeerHave { peer, index } => pm.on_peer_have(peer, index),
                    PieceCommand::RequestWork { peer, reply } => {
                        let now = Instant::now();
                        let cancels = pm.expire_leases(now);
                        if !cancels.is_empty() {
                            let _ = event_tx.send(PieceEvent::Cancels(cancels));
                        }
                        let work = pm.request_work(peer, now);
                        let _ = reply.send(work);
                    }
                    PieceCommand::BlockReceived { peer, request, data } => {
                        progress.received_bytes.fetch_add(data.len() as u64, Ordering::Relaxed);
                        let outcome = pm.on_block_received(peer, request, &data, Instant::now());
                        match outcome {
                            BlockOutcome::Ignored => {}
                            BlockOutcome::Accepted { cancels } => {
                                if !cancels.is_empty() {
                                    let _ = event_tx.send(PieceEvent::Cancels(cancels));
                                }
                            }
                            BlockOutcome::PieceReady { index, data, cancels } => {
                                if !cancels.is_empty() {
                                    let _ = event_tx.send(PieceEvent::Cancels(cancels));
                                }
                                // M26：哈希校验移出 actor 主循环，在阻塞线程池执行；
                                // 结果（含通过时的数据）经 verify_tx 回传 actor 决定写盘/重试。
                                let metainfo = Arc::clone(&metainfo);
                                let verify_tx = verify_tx.clone();
                                tokio::spawn(async move {
                                    let verified = tokio::task::spawn_blocking(move || {
                                        let passed = metainfo.verify_piece(index, &data);
                                        (passed, data)
                                    })
                                    .await;
                                    let result = match verified {
                                        Ok((passed, data)) => VerifyResult {
                                            index,
                                            passed,
                                            // 校验失败时直接丢弃数据，不占用内存。
                                            data: if passed { Some(data) } else { None },
                                        },
                                        // 校验任务异常终止：按校验失败处理，避免 piece 永久占用配额。
                                        Err(_) => VerifyResult { index, passed: false, data: None },
                                    };
                                    let _ = verify_tx.send(result).await;
                                });
                            }
                            BlockOutcome::PieceFailed { index, attempts, exhausted, cancels } => {
                                // 同步失败（块长度错误等）：语义不变，归责本次块发送者。
                                if !cancels.is_empty() {
                                    let _ = event_tx.send(PieceEvent::Cancels(cancels));
                                }
                                tracing::debug!(info_hash = %info_hash_hex, piece = index, peer, attempts, "piece 同步失败，已重置重试");
                                let _ = event_tx.send(PieceEvent::PieceFailed { index, peer, attempts, exhausted });
                                if exhausted {
                                    return;
                                }
                            }
                        }
                    }
                    PieceCommand::BlockTimeout { peer, request } => pm.on_block_timeout(peer, request),
                    PieceCommand::BlockRejected { peer, request } => {
                        pm.on_block_rejected(peer, request)
                    }
                    PieceCommand::GetOwned { reply } => {
                        let _ = reply.send(pm.owned().clone());
                    }
                }
            }
            result = verify_rx.recv() => {
                let Some(result) = result else {
                    let _ = event_tx.send(PieceEvent::Fatal("校验结果通道关闭".to_string()));
                    return;
                };
                match (result.passed, result.data) {
                    (true, Some(data)) => {
                        // 校验通过：数据进入待写批次（verifying 配额保持到写盘完成）。
                        let _ = pm.on_piece_verified(result.index, true);
                        pending_writes.push((result.index, data));
                        if pending_writes.len() >= WRITE_BATCH_MAX {
                            flush_write_batch(&mut pending_writes, &mut write_deadline, &mut write_in_flight, &storage, &write_tx);
                        } else if !write_in_flight && write_deadline.is_none() {
                            write_deadline = Some(tokio::time::Instant::now() + WRITE_BATCH_DELAY);
                        }
                    }
                    _ => {
                        // 校验失败（或校验任务异常）：归责收齐该 piece 的 peer，重试/耗尽语义不变。
                        if let Some(failure) = pm.on_piece_verified(result.index, false) {
                            tracing::debug!(info_hash = %info_hash_hex, piece = failure.index, peer = failure.peer, attempts = failure.attempts, "piece 校验失败，已重置重试");
                            let _ = event_tx.send(PieceEvent::PieceFailed {
                                index: failure.index,
                                peer: failure.peer,
                                attempts: failure.attempts,
                                exhausted: failure.exhausted,
                            });
                            if failure.exhausted {
                                return;
                            }
                        }
                    }
                }
            }
            result = write_rx.recv() => {
                let Some(result) = result else {
                    let _ = event_tx.send(PieceEvent::Fatal("写盘结果通道关闭".to_string()));
                    return;
                };
                write_in_flight = false;
                match result.outcome {
                    Ok(()) => {
                        // 写盘成功后：释放 verifying 配额 → 标记拥有 → 广播 have（顺序不可交换，§3.4）。
                        for index in result.indices {
                            pm.on_piece_written(index);
                            pm.mark_owned(index);
                            let _ = have_tx.send(index);
                            progress.pieces_done.fetch_add(1, Ordering::Relaxed);
                            progress.downloaded_bytes.fetch_add(u64::from(metainfo.piece_len(index)), Ordering::Relaxed);
                            tracing::debug!(info_hash = %info_hash_hex, piece = index, "piece 校验通过并已落盘");
                            let _ = event_tx.send(PieceEvent::PieceVerified { index });
                        }
                        // M17：每批写盘成功后原子刷新一次断点缓存（原每 piece 一次）。
                        if let Some(cache) = resume.as_ref() {
                            let cache = Arc::clone(cache);
                            let owned = pm.owned().clone();
                            let _ = tokio::task::spawn_blocking(move || cache.save(&owned)).await;
                        }
                        if pm.is_complete() {
                            let _ = event_tx.send(PieceEvent::Completed);
                            // 做种模式下 actor 保持运行（入站连接还要查询位图/读取拥有状态）。
                            if !keep_running_after_complete {
                                return;
                            }
                        }
                        // 写任务空闲：已有积压（写期间校验通过的 piece）则立即提交下一批。
                        if !pending_writes.is_empty() {
                            flush_write_batch(&mut pending_writes, &mut write_deadline, &mut write_in_flight, &storage, &write_tx);
                        }
                    }
                    Err(message) => {
                        let _ = event_tx.send(PieceEvent::Fatal(format!("写入 piece 失败：{message}")));
                        return;
                    }
                }
            }
            _ = async {
                match write_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending::<()>().await,
                }
            }, if !write_in_flight => {
                // 待写批次等待超时：提交当前批次（单 piece/低流量路径的低延迟保证）。
                flush_write_batch(&mut pending_writes, &mut write_deadline, &mut write_in_flight, &storage, &write_tx);
            }
            _ = lease_tick.tick() => {
                let cancels = pm.expire_leases(Instant::now());
                if !cancels.is_empty() {
                    let _ = event_tx.send(PieceEvent::Cancels(cancels));
                }
            }
        }
    }
}

/// 单个 tracker 的失败退避状态（M16）。
#[derive(Debug, Clone, Copy)]
struct TrackerBackoff {
    /// 连续失败次数。
    fails: u32,
    /// 退避结束、允许再次尝试的时刻。
    next_allowed: Instant,
}

/// 按 `--ipv4-only` 过滤候选 peer（M18）：IPv4-only 时丢弃 IPv6 地址，不进入拨号队列。
fn allowed_peers(config: &EngineConfig, peers: Vec<SocketAddr>) -> Vec<SocketAddr> {
    if config.ipv4_only {
        peers.into_iter().filter(|addr| addr.is_ipv4()).collect()
    } else {
        peers
    }
}

/// 计算第 `fails` 次连续失败后的退避时长：初始值指数增长，封顶 `max`。
fn tracker_backoff_delay(fails: u32, initial: Duration, max: Duration) -> Duration {
    let shift = fails.saturating_sub(1).min(30);
    let factor = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
    initial.saturating_mul(factor).min(max)
}

/// tracker 池（M16，BEP 12）：按层顺序与层内轮换尝试 tracker，并记录每个 tracker 的退避。
struct TrackerPool {
    client: reqwest::Client,
    /// 按 tier 顺序展平、层内按原顺序排列的 tracker URL（同 URL 已在解析阶段去重）。
    urls: Vec<String>,
    /// 每个 tracker 的失败退避（成功后移除）。
    backoff: HashMap<String, TrackerBackoff>,
    /// 当前 tracker 下标（周期 announce 与 completed/stopped 优先使用它）。
    current: usize,
    announce_timeout: Duration,
    interval_override: Option<Duration>,
    retry_initial: Duration,
    retry_max: Duration,
}

impl TrackerPool {
    fn new(
        client: reqwest::Client,
        tiers: Vec<Vec<String>>,
        announce_timeout: Duration,
        interval_override: Option<Duration>,
        retry_initial: Duration,
        retry_max: Duration,
    ) -> Self {
        let urls = tiers.into_iter().flatten().collect();
        Self {
            client,
            urls,
            backoff: HashMap::new(),
            current: 0,
            announce_timeout,
            interval_override,
            retry_initial,
            retry_max,
        }
    }

    /// 向单个 tracker 发起一次 announce（HTTP(S) 或 UDP）。
    async fn announce_one(
        &self,
        url: &str,
        params: &AnnounceParams,
    ) -> Result<crate::tracker::AnnounceResponse, ()> {
        if crate::udp_tracker::is_udp_scheme(url) {
            crate::udp_tracker::announce(url, params, self.announce_timeout)
                .await
                .map_err(|_| ())
        } else {
            tracker::announce(&self.client, url, params, self.announce_timeout)
                .await
                .map_err(|_| ())
        }
    }

    /// 记录一次失败并按连续失败次数计算退避。
    fn record_failure(&mut self, url: &str, now: Instant) {
        let fails = self
            .backoff
            .get(url)
            .map_or(1, |state| state.fails.saturating_add(1));
        let delay = tracker_backoff_delay(fails, self.retry_initial, self.retry_max);
        self.backoff.insert(
            url.to_string(),
            TrackerBackoff {
                fails,
                next_allowed: now + delay,
            },
        );
        tracing::debug!(
            tracker = %url,
            fails,
            delay_ms = delay.as_millis() as u64,
            "tracker 失败，进入退避"
        );
    }

    /// 从 `start` 起按层顺序 + 层内轮换寻找可用的 tracker 发起一次 announce。
    ///
    /// - `respect_backoff = true`（started/周期 announce）：跳过仍在退避期的 tracker，
    ///   失败时记录退避；全部不可用返回 `None`；
    /// - `respect_backoff = false`（completed/stopped 控制事件）：忽略退避、每个 tracker 至多试一次，
    ///   不记录退避。
    ///
    /// 成功时把 `current` 更新为该 tracker（下次周期 announce 继续用它，直到失败再轮换）。
    async fn try_announce(
        &mut self,
        start: usize,
        params: &AnnounceParams,
        respect_backoff: bool,
    ) -> Option<(usize, crate::tracker::AnnounceResponse)> {
        let count = self.urls.len();
        if count == 0 {
            return None;
        }
        for offset in 0..count {
            let index = (start + offset) % count;
            let url = self.urls[index].clone();
            let now = Instant::now();
            if respect_backoff {
                if let Some(state) = self.backoff.get(&url) {
                    if now < state.next_allowed {
                        continue;
                    }
                }
            }
            match self.announce_one(&url, params).await {
                Ok(response) => {
                    // 成功即清除该 tracker 的退避记录。
                    self.backoff.remove(&url);
                    self.current = index;
                    return Some((index, response));
                }
                Err(()) => {
                    if respect_backoff {
                        self.record_failure(&url, now);
                    } else {
                        tracing::debug!(tracker = %url, "tracker 控制 announce 失败");
                    }
                }
            }
        }
        None
    }

    /// 全部 tracker 中最早结束退避的时刻（用于全在退避期时等待）。
    fn earliest_retry(&self) -> Option<Instant> {
        self.backoff.values().map(|state| state.next_allowed).min()
    }

    /// 由响应 interval 与覆盖设置得到下次 announce 间隔。
    fn interval_of(&self, response: &crate::tracker::AnnounceResponse) -> Duration {
        self.interval_override
            .unwrap_or_else(|| Duration::from_secs(response.interval))
    }
}

/// tracker 任务：started → 周期 announce →（可选）completed → stopped。
///
/// M16（BEP 12）：按 `tiers` 层顺序尝试 tracker，层内轮换；失败的 tracker 独立指数退避并
/// 切换到下一个可用的 tracker/层。首轮全部失败时上报 [`TrackerEvent::AllFailed`]（保持
/// 「无候选且无 tracker」立即失败的行为）；周期阶段全部 tracker 暂时不可用时等待最早退避
/// 结束再试、不退出（退避后可恢复）。
#[allow(clippy::too_many_arguments)]
async fn tracker_task(
    tiers: Vec<Vec<String>>,
    mut params: AnnounceParams,
    announce_timeout: Duration,
    interval_override: Option<Duration>,
    retry_initial: Duration,
    retry_max: Duration,
    socks5: Option<crate::socks5::Socks5Proxy>,
    mut cmd_rx: mpsc::Receiver<TrackerCommand>,
    event_tx: mpsc::UnboundedSender<TrackerEvent>,
) {
    let Ok(client) =
        tracker::build_http_client_with_proxy(tracker::CONNECT_TIMEOUT, socks5.as_ref())
    else {
        let _ = event_tx.send(TrackerEvent::AllFailed);
        return;
    };
    let mut pool = TrackerPool::new(
        client,
        tiers,
        announce_timeout,
        interval_override,
        retry_initial,
        retry_max,
    );

    // 首轮：event=started；按层顺序尝试直到某个 tracker 成功，全部失败则上报 AllFailed。
    params.event = Some(AnnounceEvent::Started);
    let Some((_, response)) = pool.try_announce(0, &params, true).await else {
        let _ = event_tx.send(TrackerEvent::Peers(Vec::new()));
        let _ = event_tx.send(TrackerEvent::AllFailed);
        return;
    };
    params.event = None;
    let mut next_announce = Instant::now() + pool.interval_of(&response);
    let _ = event_tx.send(TrackerEvent::Peers(response.peers));

    // 周期 announce（不带 event），直到收到 Stop。
    let mut completed = false;
    loop {
        let sleep = tokio::time::sleep_until(tokio::time::Instant::from_std(next_announce));
        tokio::pin!(sleep);
        tokio::select! {
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(TrackerCommand::Completed) => {
                        // 做种模式：下载完成只发一次 completed，之后继续周期 announce。
                        params.event = Some(AnnounceEvent::Completed);
                        if let Some((_, response)) =
                            pool.try_announce(pool.current, &params, false).await
                        {
                            let _ = event_tx.send(TrackerEvent::Peers(response.peers));
                        }
                        params.event = None;
                    }
                    Some(TrackerCommand::Stop { completed: done }) => {
                        completed = done;
                        break;
                    }
                    None => break,
                }
            }
            _ = &mut sleep => {
                params.event = None;
                match pool.try_announce(pool.current, &params, true).await {
                    Some((_, response)) => {
                        next_announce = Instant::now() + pool.interval_of(&response);
                        let _ = event_tx.send(TrackerEvent::Peers(response.peers));
                    }
                    None => {
                        // 周期阶段当前 tracker 不可用且其余 tracker 均在退避：等待最早可重试时刻，
                        // 不退出（退避结束后自动恢复）。
                        let now = Instant::now();
                        let earliest = pool.earliest_retry().unwrap_or(now + pool.retry_initial);
                        next_announce = earliest.max(now + Duration::from_millis(1));
                    }
                }
            }
        }
    }

    // 收尾：完成时先 completed，再 stopped（尽力而为，不向主循环报错）。
    if completed {
        params.event = Some(AnnounceEvent::Completed);
        let _ = pool.try_announce(pool.current, &params, false).await;
    }
    params.event = Some(AnnounceEvent::Stopped);
    let _ = pool.try_announce(pool.current, &params, false).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    use crate::bencode::Node;
    use crate::metainfo::FileEntry;
    use crate::peer::bitfield::Bitfield;
    use crate::peer::handshake::{self, HANDSHAKE_LEN, Handshake};
    use crate::peer::message::{self, Message};
    use sha1::{Digest, Sha1};

    /// 生成确定性源数据（与 fixturegen 相同的公式）。
    fn sample_data(len: usize) -> Vec<u8> {
        (0..len)
            .map(|index| ((index as u64 * 31 + 7) % 256) as u8)
            .collect()
    }

    /// 由源数据构造单文件 Metainfo（真实 piece 哈希，文件名 `file.bin`）。
    fn make_metainfo(piece_length: u32, data: &[u8]) -> Metainfo {
        let piece_hashes: Vec<[u8; 20]> = data
            .chunks(piece_length as usize)
            .map(|chunk| Sha1::digest(chunk).into())
            .collect();
        Metainfo {
            info_hash: [0x5A; 20],
            name: "file.bin".to_string(),
            piece_length,
            piece_count: piece_hashes.len() as u32,
            piece_hashes,
            total_length: data.len() as u64,
            is_single_file: true,
            files: vec![FileEntry {
                path: vec!["file.bin".to_string()],
                length: data.len() as u64,
                offset: 0,
            }],
            trackers: Vec::new(),
            tracker_tiers: Vec::new(),
            url_list: Vec::new(),
            private: false,
            version: crate::metainfo::TorrentVersion::V1,
            v2: None,
        }
    }

    /// 构造多文件 Metainfo：a.txt(20000) + sub/b.bin(5000) + empty.txt(0)，piece 16384。
    fn make_multifile_metainfo(data: &[u8]) -> Metainfo {
        let piece_hashes: Vec<[u8; 20]> = data
            .chunks(16384)
            .map(|chunk| Sha1::digest(chunk).into())
            .collect();
        Metainfo {
            info_hash: [0x6B; 20],
            name: "multi".to_string(),
            piece_length: 16384,
            piece_count: piece_hashes.len() as u32,
            piece_hashes,
            total_length: data.len() as u64,
            is_single_file: false,
            files: vec![
                FileEntry {
                    path: vec!["a.txt".to_string()],
                    length: 20000,
                    offset: 0,
                },
                FileEntry {
                    path: vec!["sub".to_string(), "b.bin".to_string()],
                    length: 5000,
                    offset: 20000,
                },
                FileEntry {
                    path: vec!["empty.txt".to_string()],
                    length: 0,
                    offset: 25000,
                },
            ],
            trackers: Vec::new(),
            tracker_tiers: Vec::new(),
            url_list: Vec::new(),
            private: false,
            version: crate::metainfo::TorrentVersion::V1,
            v2: None,
        }
    }

    /// mock 做种端的行为开关（默认正常做种）。
    #[derive(Debug, Clone, Default)]
    struct MockBehavior {
        /// 读完客户端握手后立即关闭（不回应握手）→ 连接/握手失败。
        close_after_handshake: bool,
        /// 收到请求但从不回应任何块。
        never_respond: bool,
        /// 忽略前 N 个块请求（不回应）。
        ignore_first_n_requests: usize,
        /// 对前 N 个块请求回复 reject（BEP 6 fast，M19）。
        reject_first_requests: usize,
        /// 本连接累计收到 N 个块请求后关闭连接。
        close_after_requests: Option<usize>,
        /// 第一次请求 piece 0 的块时返回翻转 1 字节的损坏数据（只损坏一次）。
        corrupt_first_piece: bool,
        /// 每次响应都返回损坏数据。
        always_corrupt: bool,
        /// 第一个块响应后额外重复发送一次（测试重复块）。
        duplicate_first_response: bool,
        /// 发完 bitfield 后发送越界/未请求的块与 have（测试忽略非法消息）。
        send_unsolicited: bool,
        /// 首次攒够 N 个请求后按相反顺序批量回应（验证流水线深度）；0 表示不批量。
        batch_first_requests: usize,
        /// 每个块响应前的延迟（模拟慢 peer）。
        response_delay: Duration,
        /// 只宣告/提供这些 piece（None 表示全部）。
        available_pieces: Option<Vec<u32>>,
        /// 发送扩展握手（BEP 10，声明 ut_pex id = 1）。
        send_ext_handshake: bool,
        /// 发送 PEX 消息（BEP 11，使用客户端声明的接收 id）通告这些 peer。
        send_pex_added: Option<Vec<SocketAddr>>,
        /// 响应 BEP 9 ut_metadata 请求（M23 magnet v2 测试）：提供该 info 原始字节。
        metadata: Option<Vec<u8>>,
        /// 响应 BEP 52 hash request（M23）：`(pieces_root, height, 完整层哈希)`。
        hash_layers: Vec<([u8; 32], u32, Vec<[u8; 32]>)>,
    }

    /// mock 做种端的统计。
    #[derive(Debug, Default)]
    struct MockStats {
        /// 收到的 (index, begin, length) 请求序列。
        requests: Vec<(u32, u32, u32)>,
        /// 收到的 have 索引。
        haves: Vec<u32>,
        /// 接受的连接数。
        connections: usize,
        /// 收到的扩展消息 (id, payload)。
        ext_received: Vec<(u8, Vec<u8>)>,
    }

    /// 启动 mock 做种端（127.0.0.1:0；接受多次连接），返回地址与统计。
    async fn spawn_mock_seeder(
        meta: Metainfo,
        data: Arc<Vec<u8>>,
        behavior: MockBehavior,
    ) -> (SocketAddr, Arc<Mutex<MockStats>>) {
        spawn_mock_seeder_bound("127.0.0.1:0", meta, data, behavior).await
    }

    /// 绑定在指定地址（如 `[::1]:0`）的 mock 做种端（M18 IPv6 测试用）。
    async fn spawn_mock_seeder_bound(
        bind: &str,
        meta: Metainfo,
        data: Arc<Vec<u8>>,
        behavior: MockBehavior,
    ) -> (SocketAddr, Arc<Mutex<MockStats>>) {
        let listener = TcpListener::bind(bind)
            .await
            .expect("绑定 mock seeder 失败");
        let addr = listener.local_addr().expect("获取 mock seeder 地址失败");
        let stats: Arc<Mutex<MockStats>> = Arc::new(Mutex::new(MockStats::default()));
        let meta = Arc::new(meta);
        let behavior = Arc::new(behavior);
        let stats_listener = Arc::clone(&stats);
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let meta = Arc::clone(&meta);
                let data = Arc::clone(&data);
                let behavior = Arc::clone(&behavior);
                let stats = Arc::clone(&stats_listener);
                tokio::spawn(async move {
                    stats.lock().expect("锁").connections += 1;
                    handle_seeder_connection(stream, meta, data, behavior, stats).await;
                });
            }
        });
        (addr, stats)
    }

    /// 处理一次做种连接。
    async fn handle_seeder_connection(
        mut stream: TcpStream,
        meta: Arc<Metainfo>,
        data: Arc<Vec<u8>>,
        behavior: Arc<MockBehavior>,
        stats: Arc<Mutex<MockStats>>,
    ) {
        let mut handshake_bytes = [0u8; HANDSHAKE_LEN];
        if stream.read_exact(&mut handshake_bytes).await.is_err() {
            return;
        }
        if behavior.close_after_handshake {
            return;
        }
        let mut own_handshake = Handshake::new(meta.info_hash, [0x99u8; 20]);
        if behavior.metadata.is_some() {
            // magnet 元数据拉取要求对端声明 BEP 10 扩展支持。
            own_handshake.reserved[5] |= 0x10;
        }
        if stream.write_all(&own_handshake.encode()).await.is_err() {
            return;
        }
        // bitfield：默认全部拥有；可用 available_pieces 限定。
        let byte_len = Bitfield::byte_len(meta.piece_count);
        let mut bits = vec![0xFFu8; byte_len];
        if let Some(available) = &behavior.available_pieces {
            bits = vec![0u8; byte_len];
            for &index in available {
                if index < meta.piece_count {
                    bits[(index / 8) as usize] |= 0x80 >> (index % 8);
                }
            }
        } else if meta.piece_count % 8 != 0 {
            bits[byte_len - 1] = 0xFFu8 << (8 - meta.piece_count % 8);
        }
        if message::write_message(&mut stream, &Message::Bitfield(bits))
            .await
            .is_err()
        {
            return;
        }
        if let Some(metadata) = &behavior.metadata {
            let payload = Node::dict(vec![
                (
                    "m",
                    Node::dict(vec![(
                        "ut_metadata",
                        Node::integer(i64::from(crate::magnet::OUR_UT_METADATA_ID)),
                    )]),
                ),
                ("metadata_size", Node::integer(metadata.len() as i64)),
            ])
            .encode();
            if message::write_message(&mut stream, &Message::Extended { id: 0, payload })
                .await
                .is_err()
            {
                return;
            }
        }
        if behavior.send_ext_handshake {
            let payload =
                Node::dict(vec![("m", Node::dict(vec![("ut_pex", Node::integer(1))]))]).encode();
            if message::write_message(&mut stream, &Message::Extended { id: 0, payload })
                .await
                .is_err()
            {
                return;
            }
        }
        if let Some(added) = &behavior.send_pex_added {
            let payload = crate::pex::encode_pex(added);
            if message::write_message(
                &mut stream,
                &Message::Extended {
                    id: crate::pex::OUR_UT_PEX_ID,
                    payload,
                },
            )
            .await
            .is_err()
            {
                return;
            }
        }
        if behavior.send_unsolicited {
            // 越界与未请求的块：客户端应忽略且不 panic。
            let _ = message::write_message(
                &mut stream,
                &Message::Piece {
                    index: 999_999,
                    begin: 0,
                    block: vec![0xAB; 8],
                },
            )
            .await;
            let _ = message::write_message(&mut stream, &Message::Have { index: 999_999 }).await;
        }

        let source = data.as_slice();
        let mut corrupted_done = false;
        let mut duplicated = false;
        let mut rejected_count = 0usize;
        let mut ignored = 0usize;
        let mut batch: Vec<(u32, u32, u32)> = Vec::new();
        let mut batch_sent = false;
        loop {
            let Ok(message) = message::read_message(&mut stream).await else {
                break;
            };
            match message {
                Message::Interested => {
                    if message::write_message(&mut stream, &Message::Unchoke)
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                Message::Have { index } => {
                    stats.lock().expect("锁").haves.push(index);
                }
                Message::Extended { id, payload } => {
                    stats
                        .lock()
                        .expect("锁")
                        .ext_received
                        .push((id, payload.clone()));
                    if id != 0 {
                        if let Some(metadata) = &behavior.metadata {
                            if let Ok(crate::magnet::UtMetadataMessage::Request { piece }) =
                                crate::magnet::parse_ut_metadata(&payload)
                            {
                                let total_size = metadata.len();
                                let start = piece as usize * crate::magnet::METADATA_PIECE_SIZE;
                                let response_payload = if start >= total_size {
                                    crate::magnet::encode_ut_metadata_reject(piece)
                                } else {
                                    let end = (start + crate::magnet::METADATA_PIECE_SIZE)
                                        .min(total_size);
                                    crate::magnet::encode_ut_metadata_data(
                                        piece,
                                        total_size,
                                        &metadata[start..end],
                                    )
                                };
                                if message::write_message(
                                    &mut stream,
                                    &Message::Extended {
                                        id: crate::magnet::OUR_UT_METADATA_ID,
                                        payload: response_payload,
                                    },
                                )
                                .await
                                .is_err()
                                {
                                    return;
                                }
                            }
                        }
                    }
                }
                Message::HashRequest {
                    pieces_root,
                    base_layer,
                    index,
                    length,
                    proof_layers,
                } => {
                    let response = match behavior
                        .hash_layers
                        .iter()
                        .find(|(root, _, _)| *root == pieces_root)
                    {
                        Some((_, height, full))
                            if *height == base_layer
                                && proof_layers == 0
                                && length >= 2
                                && length.is_power_of_two()
                                && index % length == 0 =>
                        {
                            let begin = index as usize;
                            let end = begin + length as usize;
                            if end <= full.len() {
                                let mut hashes = Vec::with_capacity(length as usize * 32);
                                for hash in &full[begin..end] {
                                    hashes.extend_from_slice(hash);
                                }
                                Message::Hashes {
                                    pieces_root,
                                    base_layer,
                                    index,
                                    length,
                                    proof_layers,
                                    hashes,
                                }
                            } else {
                                Message::HashReject {
                                    pieces_root,
                                    base_layer,
                                    index,
                                    length,
                                    proof_layers,
                                }
                            }
                        }
                        _ => Message::HashReject {
                            pieces_root,
                            base_layer,
                            index,
                            length,
                            proof_layers,
                        },
                    };
                    if message::write_message(&mut stream, &response)
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
                Message::Request {
                    index,
                    begin,
                    length,
                } => {
                    let request_count;
                    {
                        let mut guard = stats.lock().expect("锁");
                        guard.requests.push((index, begin, length));
                        request_count = guard.requests.len();
                    }
                    if let Some(limit) = behavior.close_after_requests {
                        if request_count >= limit {
                            break;
                        }
                    }
                    if rejected_count < behavior.reject_first_requests {
                        rejected_count += 1;
                        let reject = Message::RejectRequest {
                            index,
                            begin,
                            length,
                        };
                        if message::write_message(&mut stream, &reject).await.is_err() {
                            break;
                        }
                        continue;
                    }
                    if ignored < behavior.ignore_first_n_requests {
                        ignored += 1;
                        continue;
                    }
                    if behavior.never_respond {
                        continue;
                    }
                    if !batch_sent && behavior.batch_first_requests > 0 {
                        batch.push((index, begin, length));
                        if batch.len() < behavior.batch_first_requests {
                            continue;
                        }
                        batch_sent = true;
                        let reversed: Vec<(u32, u32, u32)> = batch.drain(..).rev().collect();
                        for (bi, bb, bl) in reversed {
                            let piece = seeder_piece_message(
                                source,
                                &meta,
                                bi,
                                bb,
                                bl,
                                &mut corrupted_done,
                                &behavior,
                            );
                            if message::write_message(&mut stream, &piece).await.is_err() {
                                return;
                            }
                        }
                    } else {
                        if !behavior.response_delay.is_zero() {
                            tokio::time::sleep(behavior.response_delay).await;
                        }
                        let piece = seeder_piece_message(
                            source,
                            &meta,
                            index,
                            begin,
                            length,
                            &mut corrupted_done,
                            &behavior,
                        );
                        if message::write_message(&mut stream, &piece).await.is_err() {
                            return;
                        }
                        if behavior.duplicate_first_response && !duplicated {
                            duplicated = true;
                            if message::write_message(&mut stream, &piece).await.is_err() {
                                return;
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }

    /// 从源数据切出一个块消息；按行为决定是否损坏。
    ///
    /// 通过 `meta.segments_for_piece` 组装整 piece（兼容 v1 线性布局、hybrid padding 与 v2
    /// 按文件对齐的 piece），再切出 `[begin, begin + length)` 块；源数据按文件全局偏移
    /// 排列（hybrid 的 padding 区应已填 0）。
    fn seeder_piece_message(
        data: &[u8],
        meta: &Metainfo,
        index: u32,
        begin: u32,
        length: u32,
        corrupted_done: &mut bool,
        behavior: &MockBehavior,
    ) -> Message {
        let plen = meta.piece_len(index) as usize;
        let mut full = vec![0u8; plen];
        for segment in meta.segments_for_piece(index) {
            let Some(file) = meta.files.get(segment.file_index) else {
                continue;
            };
            let src_start = (file.offset + segment.file_offset) as usize;
            let dst_start = segment.piece_offset as usize;
            let seg_len = segment.len as usize;
            if let (Some(src), Some(dst)) = (
                data.get(src_start..src_start + seg_len),
                full.get_mut(dst_start..dst_start + seg_len),
            ) {
                dst.copy_from_slice(src);
            }
        }
        let begin_usize = begin as usize;
        let end = (begin_usize + length as usize).min(full.len());
        let mut block = full
            .get(begin_usize..end)
            .map(|slice| slice.to_vec())
            .unwrap_or_default();
        let should_corrupt = behavior.always_corrupt
            || (behavior.corrupt_first_piece && index == 0 && !*corrupted_done);
        if should_corrupt {
            if behavior.corrupt_first_piece && !behavior.always_corrupt {
                *corrupted_done = true;
            }
            if let Some(last) = block.last_mut() {
                *last ^= 0xFF;
            }
        }
        Message::Piece {
            index,
            begin,
            block,
        }
    }

    /// 测试用配置：缩短各类超时，避免默认的 10–180 s 拖慢用例。
    fn test_config(peers: Vec<SocketAddr>) -> EngineConfig {
        EngineConfig {
            peer_id: [0x42u8; 20],
            extra_peers: peers,
            connect_timeout: Duration::from_secs(2),
            handshake_timeout: Duration::from_secs(2),
            idle_timeout: Duration::from_secs(10),
            keepalive_interval: Duration::from_secs(5),
            request_timeout: Duration::from_millis(500),
            lease_timeout: Duration::from_secs(5),
            lease_check_interval: Duration::from_millis(50),
            work_poll_interval: Duration::from_millis(30),
            scheduler_tick: Duration::from_millis(20),
            initial_backoff: Duration::from_millis(20),
            max_backoff: Duration::from_millis(100),
            announce_timeout: Duration::from_secs(2),
            tracker_retry_initial: Duration::from_millis(50),
            tracker_retry_max: Duration::from_millis(200),
            ..EngineConfig::default()
        }
    }

    /// 用给定配置运行一次引擎；带 15 s 超时保护，避免测试挂死。
    async fn run_engine(
        meta: Metainfo,
        out_dir: &std::path::Path,
        config: EngineConfig,
    ) -> Result<DownloadStats, EngineError> {
        let engine = TorrentEngine::new(meta, out_dir, config)
            .await
            .expect("创建引擎失败");
        tokio::time::timeout(
            Duration::from_secs(15),
            engine.run(CancellationToken::new()),
        )
        .await
        .expect("测试超时：引擎未能完成")
    }

    // ---------- 单 peer 基础 ----------

    #[tokio::test]
    async fn downloads_below_exact_and_non_multiple_of_piece_length() {
        let cases: [(usize, u32, u32); 3] =
            [(1000, 16384, 1), (32768, 16384, 2), (40000, 16384, 3)];
        for (size, piece_length, expected_pieces) in cases {
            let data = sample_data(size);
            let meta = make_metainfo(piece_length, &data);
            let (addr, stats) = spawn_mock_seeder(
                meta.clone(),
                Arc::new(data.clone()),
                MockBehavior::default(),
            )
            .await;
            let dir = tempfile::tempdir().expect("创建临时目录失败");
            let engine = TorrentEngine::new(meta, dir.path(), test_config(vec![addr]))
                .await
                .expect("创建引擎失败");
            let progress = engine.progress();
            let result = tokio::time::timeout(
                Duration::from_secs(15),
                engine.run(CancellationToken::new()),
            )
            .await
            .expect("测试超时");
            let stats_done = result.expect("下载应成功");
            assert_eq!(stats_done.total_bytes, size as u64, "size={size}");
            assert_eq!(stats_done.pieces, expected_pieces);
            assert_eq!(stats_done.resumed_pieces, 0);
            assert_eq!(stats_done.downloaded_pieces, expected_pieces);
            assert_eq!(
                std::fs::read(dir.path().join("file.bin")).expect("读回文件失败"),
                data,
                "size={size}"
            );
            assert_eq!(progress.pieces_done(), expected_pieces);
            assert_eq!(progress.downloaded_bytes(), size as u64);

            // 客户端应为每个 piece 广播 have；轮询等待 mock 端读完（最多 2 s）。
            let deadline = Instant::now() + Duration::from_secs(2);
            let mut haves = loop {
                let current = stats.lock().expect("锁").haves.clone();
                if current.len() >= expected_pieces as usize || Instant::now() >= deadline {
                    break current;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            };
            haves.sort_unstable();
            haves.dedup();
            assert_eq!(haves, (0..expected_pieces).collect::<Vec<u32>>());
        }
    }

    #[tokio::test]
    async fn downloads_multi_file_torrent_into_separate_files() {
        let data = sample_data(25000);
        let meta = make_multifile_metainfo(&data);
        let (addr, _stats) = spawn_mock_seeder(
            meta.clone(),
            Arc::new(data.clone()),
            MockBehavior::default(),
        )
        .await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let stats = run_engine(meta, dir.path(), test_config(vec![addr]))
            .await
            .expect("多文件下载应成功");
        assert_eq!(stats.pieces, 2);
        assert_eq!(stats.total_bytes, 25000);
        // 多文件输出在 <out>/<name>/ 下（name = "multi"）。
        let root = dir.path().join("multi");
        assert_eq!(
            std::fs::read(root.join("a.txt")).expect("读回 a.txt 失败"),
            &data[..20000]
        );
        assert_eq!(
            std::fs::read(root.join("sub").join("b.bin")).expect("读回 sub/b.bin 失败"),
            &data[20000..25000]
        );
        assert_eq!(
            std::fs::metadata(root.join("empty.txt"))
                .expect("empty.txt 应存在")
                .len(),
            0
        );
    }

    // ---------- 多 peer ----------

    #[tokio::test]
    async fn two_peers_download_in_parallel_and_both_contribute() {
        // 7 个 piece（每 piece 4 块）：A 只提供 0..2，B 只提供 3..6 → 两个 peer 都必须参与。
        let data = sample_data(400_000);
        let meta = make_metainfo(65_536, &data);
        let behavior_a = MockBehavior {
            available_pieces: Some(vec![0, 1, 2]),
            ..MockBehavior::default()
        };
        let (addr_a, stats_a) =
            spawn_mock_seeder(meta.clone(), Arc::new(data.clone()), behavior_a).await;
        let behavior_b = MockBehavior {
            available_pieces: Some(vec![3, 4, 5, 6]),
            ..MockBehavior::default()
        };
        let (addr_b, stats_b) =
            spawn_mock_seeder(meta.clone(), Arc::new(data.clone()), behavior_b).await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let stats = run_engine(meta, dir.path(), test_config(vec![addr_a, addr_b]))
            .await
            .expect("两个 peer 并行下载应成功");
        assert_eq!(stats.pieces, 7);
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回文件失败"),
            data
        );
        let requests_a = stats_a.lock().expect("锁").requests.clone();
        let requests_b = stats_b.lock().expect("锁").requests.clone();
        assert!(!requests_a.is_empty(), "A 应提供服务");
        assert!(!requests_b.is_empty(), "B 应提供服务");
        assert!(requests_a.iter().all(|(index, _, _)| *index <= 2));
        assert!(requests_b.iter().all(|(index, _, _)| *index >= 3));
    }

    #[tokio::test]
    async fn peer_disconnect_releases_work_for_the_other_peer() {
        // A 收到第一个请求后关闭；B 正常做种 → 引擎应完成下载。
        let data = sample_data(400_000);
        let meta = make_metainfo(65_536, &data);
        let behavior_a = MockBehavior {
            close_after_requests: Some(1),
            available_pieces: Some(vec![0, 1, 2, 3]),
            ..MockBehavior::default()
        };
        let (addr_a, stats_a) =
            spawn_mock_seeder(meta.clone(), Arc::new(data.clone()), behavior_a).await;
        let behavior_b = MockBehavior {
            response_delay: Duration::from_millis(5),
            ..MockBehavior::default()
        };
        let (addr_b, _stats_b) =
            spawn_mock_seeder(meta.clone(), Arc::new(data.clone()), behavior_b).await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let stats = run_engine(meta, dir.path(), test_config(vec![addr_a, addr_b]))
            .await
            .expect("一个 peer 断开后应由另一个完成");
        assert_eq!(stats.pieces, 7);
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回文件失败"),
            data
        );
        assert!(
            !stats_a.lock().expect("锁").requests.is_empty(),
            "A 应至少接到过一个请求"
        );
    }

    // ---------- 续传 ----------

    #[tokio::test]
    async fn resume_verifies_existing_data_and_only_downloads_missing_pieces() {
        // 3 个 piece（16384、16384、7232）：预置文件里 piece 0 与 piece 2 正确、piece 1 损坏。
        let data = sample_data(40000);
        let meta = make_metainfo(16384, &data);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let mut partial = data.clone();
        partial[16384] ^= 0xFF; // 破坏 piece 1
        std::fs::write(dir.path().join("file.bin"), &partial).expect("写入预置文件失败");

        let (addr, stats) = spawn_mock_seeder(
            meta.clone(),
            Arc::new(data.clone()),
            MockBehavior::default(),
        )
        .await;
        let stats_done = run_engine(meta, dir.path(), test_config(vec![addr]))
            .await
            .expect("续传应成功");
        assert_eq!(
            stats_done.resumed_pieces, 2,
            "piece 0 与 2 应被重校验为已拥有"
        );
        assert_eq!(stats_done.downloaded_pieces, 1, "只应下载 piece 1");
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回文件失败"),
            data
        );
        let requests = stats.lock().expect("锁").requests.clone();
        assert!(!requests.is_empty());
        assert!(
            requests.iter().all(|(index, _, _)| *index == 1),
            "只应请求缺失的 piece 1：{requests:?}"
        );
    }

    #[tokio::test]
    async fn already_complete_data_returns_immediately_without_peers() {
        let data = sample_data(40000);
        let meta = make_metainfo(16384, &data);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        std::fs::write(dir.path().join("file.bin"), &data).expect("写入预置文件失败");
        // 无 peer、无 tracker：若未识别为已完成会报 NoPeers；应直接成功。
        let stats = run_engine(meta, dir.path(), test_config(Vec::new()))
            .await
            .expect("已完整的数据应直接成功");
        assert_eq!(stats.resumed_pieces, 3);
        assert_eq!(stats.downloaded_pieces, 0);
        assert_eq!(stats.peers_used, 0);
    }

    // ---------- 取消 ----------

    #[tokio::test]
    async fn cancellation_returns_cancelled_and_releases_peers() {
        let data = sample_data(1000);
        let meta = make_metainfo(16384, &data);
        let (addr, _stats) = spawn_mock_seeder(
            meta.clone(),
            Arc::new(data),
            MockBehavior {
                never_respond: true,
                ..MockBehavior::default()
            },
        )
        .await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let mut config = test_config(vec![addr]);
        config.request_timeout = Duration::from_secs(5);
        let engine = TorrentEngine::new(meta, dir.path(), config)
            .await
            .expect("创建引擎失败");
        let cancel = CancellationToken::new();
        let cancel_task = {
            let cancel = cancel.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(120)).await;
                cancel.cancel();
            })
        };
        let result = tokio::time::timeout(Duration::from_secs(5), engine.run(cancel))
            .await
            .expect("取消后引擎应尽快返回");
        cancel_task.await.expect("取消任务不应 panic");
        assert!(
            matches!(result, Err(EngineError::Cancelled)),
            "实际：{result:?}"
        );
    }

    // ---------- peer 失败与坏块 ----------

    #[tokio::test]
    async fn dial_failures_exhaust_candidates_and_return_no_peers() {
        let data = sample_data(1000);
        let meta = make_metainfo(16384, &data);
        let (addr, _stats) = spawn_mock_seeder(
            meta.clone(),
            Arc::new(data),
            MockBehavior {
                close_after_handshake: true,
                ..MockBehavior::default()
            },
        )
        .await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let mut config = test_config(vec![addr]);
        config.max_connect_failures = 2;
        config.initial_backoff = Duration::from_millis(10);
        config.max_backoff = Duration::from_millis(20);
        let result = run_engine(meta, dir.path(), config).await;
        assert!(
            matches!(result, Err(EngineError::NoPeers)),
            "实际：{result:?}"
        );
    }

    #[tokio::test]
    async fn no_peers_and_no_trackers_returns_no_peers() {
        let data = sample_data(1000);
        let meta = make_metainfo(16384, &data);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let result = run_engine(meta, dir.path(), test_config(Vec::new())).await;
        assert!(
            matches!(result, Err(EngineError::NoPeers)),
            "实际：{result:?}"
        );
    }

    #[tokio::test]
    async fn bad_peer_blocks_are_detected_and_retried_until_success() {
        let data = sample_data(40000);
        let meta = make_metainfo(16384, &data);
        let behavior = MockBehavior {
            corrupt_first_piece: true,
            ..MockBehavior::default()
        };
        let (addr, stats) = spawn_mock_seeder(meta.clone(), Arc::new(data.clone()), behavior).await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let stats_done = run_engine(meta, dir.path(), test_config(vec![addr]))
            .await
            .expect("坏块被检出后应重试成功");
        assert_eq!(stats_done.downloaded_pieces, 3);
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回文件失败"),
            data
        );
        let piece0_requests = stats
            .lock()
            .expect("锁")
            .requests
            .iter()
            .filter(|(index, _, _)| *index == 0)
            .count();
        assert_eq!(piece0_requests, 2, "piece 0 应被重新请求一次");
    }

    #[tokio::test]
    async fn always_corrupt_peer_fails_after_max_attempts() {
        let data = sample_data(1000);
        let meta = make_metainfo(16384, &data);
        let behavior = MockBehavior {
            always_corrupt: true,
            ..MockBehavior::default()
        };
        let (addr, _stats) = spawn_mock_seeder(meta.clone(), Arc::new(data), behavior).await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let mut config = test_config(vec![addr]);
        // 只允许一个候选重试（失败 5 次前不断开）：保证走到 PieceFailed 上限。
        config.max_bad_score = 100;
        config.max_connect_failures = 100;
        let result = run_engine(meta, dir.path(), config).await;
        assert!(
            matches!(result, Err(EngineError::PieceFailed { index: 0, .. })),
            "实际：{result:?}"
        );
    }

    #[tokio::test]
    async fn duplicate_and_out_of_range_blocks_are_ignored() {
        let data = sample_data(40000);
        let meta = make_metainfo(16384, &data);
        let behavior = MockBehavior {
            duplicate_first_response: true,
            send_unsolicited: true,
            ..MockBehavior::default()
        };
        let (addr, _stats) =
            spawn_mock_seeder(meta.clone(), Arc::new(data.clone()), behavior).await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let stats = run_engine(meta, dir.path(), test_config(vec![addr]))
            .await
            .expect("重复块与越界消息应被忽略");
        assert_eq!(stats.downloaded_pieces, 3);
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回文件失败"),
            data
        );
    }

    #[tokio::test]
    async fn slow_peer_does_not_block_download() {
        // slow 只提供 piece 0 且每个响应延迟 100 ms；fast 提供 piece 1、2。双方并行完成。
        let data = sample_data(40000); // 3 个 piece，各 1 块
        let meta = make_metainfo(16384, &data);
        let behavior_slow = MockBehavior {
            response_delay: Duration::from_millis(100),
            available_pieces: Some(vec![0]),
            ..MockBehavior::default()
        };
        let (addr_slow, stats_slow) =
            spawn_mock_seeder(meta.clone(), Arc::new(data.clone()), behavior_slow).await;
        let behavior_fast = MockBehavior {
            available_pieces: Some(vec![1, 2]),
            ..MockBehavior::default()
        };
        let (addr_fast, stats_fast) =
            spawn_mock_seeder(meta.clone(), Arc::new(data.clone()), behavior_fast).await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let stats = run_engine(meta, dir.path(), test_config(vec![addr_slow, addr_fast]))
            .await
            .expect("慢 peer 不应阻塞整体下载");
        assert_eq!(stats.downloaded_pieces, 3);
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回文件失败"),
            data
        );
        assert!(!stats_slow.lock().expect("锁").requests.is_empty());
        assert!(!stats_fast.lock().expect("锁").requests.is_empty());
    }

    // ---------- M10：PEX（BEP 11） ----------

    #[tokio::test]
    async fn pex_discovered_peer_is_dialed_and_used() {
        let data = sample_data(40000); // 3 个 piece，各 1 块
        let meta = make_metainfo(16384, &data);
        // P2：正常做种，只能通过 PEX 地址被发现；P1：无数据，只发送扩展握手与 PEX 通告 P2。
        let (addr_good, stats_good) = spawn_mock_seeder(
            meta.clone(),
            Arc::new(data.clone()),
            MockBehavior::default(),
        )
        .await;
        let behavior_relay = MockBehavior {
            available_pieces: Some(Vec::new()),
            send_ext_handshake: true,
            send_pex_added: Some(vec![addr_good]),
            ..MockBehavior::default()
        };
        let (addr_relay, _stats_relay) =
            spawn_mock_seeder(meta.clone(), Arc::new(data.clone()), behavior_relay).await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let stats = run_engine(meta, dir.path(), test_config(vec![addr_relay]))
            .await
            .expect("应通过 PEX 发现 peer 并完成下载");
        assert_eq!(stats.downloaded_pieces, 3);
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回文件失败"),
            data
        );
        assert!(
            !stats_good.lock().expect("锁").requests.is_empty(),
            "P2 应被拨号并请求数据"
        );
    }

    #[tokio::test]
    async fn pex_sends_known_peers_to_supporting_peer() {
        let data = sample_data(40000); // 3 个 piece，各 1 块
        let meta = make_metainfo(16384, &data);
        // P2：慢速做种提供全部数据（让连接存活超过 PEX 周期）；
        // P1：无数据但声明 ut_pex（id = 1），应收到引擎发来的已知 peer（含 P2）。
        let behavior_slow = MockBehavior {
            response_delay: Duration::from_millis(60),
            ..MockBehavior::default()
        };
        let (addr_good, _stats_good) =
            spawn_mock_seeder(meta.clone(), Arc::new(data.clone()), behavior_slow).await;
        let behavior_support = MockBehavior {
            available_pieces: Some(Vec::new()),
            send_ext_handshake: true,
            ..MockBehavior::default()
        };
        let (addr_support, stats_support) =
            spawn_mock_seeder(meta.clone(), Arc::new(data.clone()), behavior_support).await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let mut config = test_config(vec![addr_support, addr_good]);
        config.pex_interval = Duration::from_millis(20);
        let stats = run_engine(meta, dir.path(), config)
            .await
            .expect("下载应成功");
        assert_eq!(stats.downloaded_pieces, 3);
        let guard = stats_support.lock().expect("锁");
        let saw_good = guard.ext_received.iter().any(|(id, payload)| {
            *id == 1
                && crate::pex::parse_pex(payload)
                    .map(|pex| pex.added.contains(&addr_good))
                    .unwrap_or(false)
        });
        assert!(saw_good, "引擎应向声明 ut_pex 的对端发送含 P2 的 PEX 列表");
    }

    // ---------- tracker ----------

    /// 启动只记录 query、返回固定 peers 的 mock tracker。
    async fn spawn_mock_tracker(
        peers: Vec<SocketAddr>,
        interval: i64,
    ) -> (String, Arc<Mutex<Vec<String>>>) {
        let mut compact: Vec<u8> = Vec::new();
        for peer in peers {
            if let SocketAddr::V4(v4) = peer {
                compact.extend_from_slice(&v4.ip().octets());
                compact.extend_from_slice(&v4.port().to_be_bytes());
            }
        }
        let body = Node::dict(vec![
            ("interval", Node::integer(interval)),
            ("peers", Node::bytes(compact)),
        ])
        .encode();
        let recorded: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let handler_recorded = Arc::clone(&recorded);
        let app = axum::Router::new().route(
            "/announce",
            axum::routing::get(move |uri: axum::http::Uri| {
                let recorded = Arc::clone(&handler_recorded);
                let body = body.clone();
                async move {
                    if let Ok(mut guard) = recorded.lock() {
                        guard.push(uri.query().unwrap_or("").to_string());
                    }
                    body
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("绑定 mock tracker 失败");
        let addr = listener.local_addr().expect("获取 mock tracker 地址失败");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}/announce"), recorded)
    }

    /// 从记录的 query 中提取 `event` 参数（没有则返回 `None`）。
    fn event_of(query: &str) -> Option<String> {
        query
            .split('&')
            .find_map(|pair| pair.strip_prefix("event=").map(ToString::to_string))
    }

    #[tokio::test]
    async fn tracker_receives_started_completed_and_stopped() {
        let data = sample_data(1000);
        let mut meta = make_metainfo(16384, &data);
        let (seeder_addr, _seeder_stats) = spawn_mock_seeder(
            meta.clone(),
            Arc::new(data.clone()),
            MockBehavior::default(),
        )
        .await;
        let (tracker_url, recorded) = spawn_mock_tracker(vec![seeder_addr], 1800).await;
        meta.trackers = vec![tracker_url];
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        // 不提供 --peer：候选只来自 tracker 返回的 peers。
        let stats = run_engine(meta, dir.path(), test_config(Vec::new()))
            .await
            .expect("经 tracker 获取 peer 后应下载成功");
        assert_eq!(stats.downloaded_pieces, 1);
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回文件失败"),
            data
        );
        let queries = recorded.lock().expect("锁").clone();
        let events: Vec<String> = queries.iter().filter_map(|q| event_of(q)).collect();
        assert_eq!(
            events,
            vec![
                "started".to_string(),
                "completed".to_string(),
                "stopped".to_string()
            ],
            "query 记录：{queries:?}"
        );
    }

    #[tokio::test]
    async fn tracker_periodic_announce_and_stopped_on_cancel() {
        let data = sample_data(1000);
        let mut meta = make_metainfo(16384, &data);
        // tracker 返回空 peer 列表：引擎会等待周期 announce。
        let (tracker_url, recorded) = spawn_mock_tracker(Vec::new(), 1800).await;
        meta.trackers = vec![tracker_url];
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let mut config = test_config(Vec::new());
        config.announce_interval_override = Some(Duration::from_millis(30));
        let engine = TorrentEngine::new(meta, dir.path(), config)
            .await
            .expect("创建引擎失败");
        let cancel = CancellationToken::new();
        let run_cancel = cancel.clone();
        let run_task = tokio::spawn(async move { engine.run(run_cancel).await });

        // 等待至少出现一次不带 event 的周期 announce（最多 2 s）。
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let periodic = recorded
                .lock()
                .expect("锁")
                .iter()
                .filter(|q| event_of(q).is_none())
                .count();
            if periodic >= 1 || Instant::now() >= deadline {
                assert!(periodic >= 1, "应发生周期 announce");
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        cancel.cancel();
        let result = tokio::time::timeout(Duration::from_secs(5), run_task)
            .await
            .expect("取消后应尽快返回")
            .expect("任务不应 panic");
        assert!(
            matches!(result, Err(EngineError::Cancelled)),
            "实际：{result:?}"
        );
        let queries = recorded.lock().expect("锁").clone();
        assert!(
            queries
                .iter()
                .any(|q| event_of(q).as_deref() == Some("stopped")),
            "取消后应发送 stopped：{queries:?}"
        );
        assert!(
            queries
                .iter()
                .any(|q| event_of(q).as_deref() == Some("started")),
            "开始时应发送 started：{queries:?}"
        );
    }

    #[tokio::test]
    async fn all_trackers_failing_returns_no_peers() {
        let data = sample_data(1000);
        let mut meta = make_metainfo(16384, &data);
        // 不支持的 scheme 必然失败；没有额外 --peer。
        meta.trackers = vec!["udp://tracker.example.invalid:6969/announce".to_string()];
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let result = run_engine(meta, dir.path(), test_config(Vec::new())).await;
        assert!(
            matches!(result, Err(EngineError::NoPeers)),
            "实际：{result:?}"
        );
    }
    // ---------- M8：做种（入站 + unchoke） ----------

    /// 预选一个空闲的本地端口（绑定后立即释放，供引擎监听测试使用）。
    fn pick_free_port() -> u16 {
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("绑定失败");
        listener.local_addr().expect("获取地址失败").port()
    }

    /// 等待引擎的做种端口可连接（最多 3 秒）。
    async fn wait_port_ready(addr: SocketAddr) {
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            if tokio::net::TcpStream::connect(addr).await.is_ok() {
                return;
            }
            assert!(Instant::now() < deadline, "做种端口未就绪：{addr}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[test]
    fn unchoke_scheduler_limits_and_rotates() {
        let mut scheduler = UnchokeScheduler::new(4);
        // 前 4 个 interested 立即 unchoke；第 5 个排队；重复 interested 返回 false。
        for peer in 1..=4u64 {
            assert!(scheduler.on_interested(peer), "peer {peer} 应被 unchoke");
        }
        assert!(!scheduler.on_interested(5), "满员后应排队");
        assert!(!scheduler.on_interested(1), "重复 interested 不应重复计数");

        // 轮换：最老的 1 被 choke（回到等待队列尾部），等待的 5 被 unchoke。
        assert_eq!(scheduler.rotate(), vec![(1, false), (5, true)]);
        // 再来一个 interested 排队；下一次轮换：2 被 choke、1（等待最久）被 unchoke。
        assert!(!scheduler.on_interested(6));
        assert_eq!(scheduler.rotate(), vec![(2, false), (1, true)]);
        // 断开一个 unchoked（3）：立即由等待队列最前面的 6 补位。
        assert_eq!(scheduler.on_closed(3), Some(6));
        // 断开一个 unchoked（1）：由等待的 2 补位。
        assert_eq!(scheduler.on_closed(1), Some(2));
        // 等待队列已空：再断开 unchoked 不会补位。
        assert_eq!(scheduler.on_closed(4), None);
        // 断开未知 peer 是无操作。
        assert_eq!(scheduler.on_closed(999), None);
    }

    /// 测试用下载端：连接做种端，握手、interested、等待 unchoke，请求全部块并组装数据。
    async fn leecher_download(addr: SocketAddr, meta: &Metainfo) -> Vec<u8> {
        let mut stream = TcpStream::connect(addr).await.expect("连接做种端失败");
        let own_peer_id = [0x77u8; 20];
        stream
            .write_all(&Handshake::new(meta.info_hash, own_peer_id).encode())
            .await
            .expect("发送握手失败");
        stream.flush().await.expect("flush 失败");
        handshake::read_handshake(&mut stream, &meta.info_hash, &own_peer_id)
            .await
            .expect("读取握手失败");
        message::write_message(&mut stream, &Message::Interested)
            .await
            .expect("发送 interested 失败");
        let mut unchoked = false;
        while !unchoked {
            let msg =
                tokio::time::timeout(Duration::from_secs(3), message::read_message(&mut stream))
                    .await
                    .expect("等待 unchoke 超时")
                    .expect("读取消息失败");
            if let Message::Unchoke = msg {
                unchoked = true;
            }
        }
        // 请求所有 piece 的所有块（测试数据量小，一次性流水线发送）。
        let block_size = crate::BLOCK_SIZE;
        let mut requests = Vec::new();
        for index in 0..meta.piece_count {
            let plen = meta.piece_len(index);
            let mut begin = 0u32;
            while begin < plen {
                let length = (plen - begin).min(block_size);
                requests.push((index, begin, length));
                begin += length;
            }
        }
        for &(index, begin, length) in &requests {
            message::write_message(
                &mut stream,
                &Message::Request {
                    index,
                    begin,
                    length,
                },
            )
            .await
            .expect("发送 request 失败");
        }
        let mut data = vec![0u8; meta.total_length as usize];
        let mut received = 0u64;
        while received < meta.total_length {
            let msg =
                tokio::time::timeout(Duration::from_secs(3), message::read_message(&mut stream))
                    .await
                    .expect("等待 piece 超时")
                    .expect("读取 piece 失败");
            if let Message::Piece {
                index,
                begin,
                block,
            } = msg
            {
                let offset = index as usize * meta.piece_length as usize + begin as usize;
                data[offset..offset + block.len()].copy_from_slice(&block);
                received += block.len() as u64;
            }
        }
        data
    }

    #[tokio::test]
    async fn seeding_serves_completed_data_to_inbound_leecher() {
        let data = sample_data(40000); // 3 个 piece：16384、16384、7232
        let meta = make_metainfo(16384, &data);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        std::fs::write(dir.path().join("file.bin"), &data).expect("写入预置文件失败");
        let port = pick_free_port();
        let mut config = test_config(Vec::new());
        config.listen_port = Some(port);
        config.seed_after_complete = true;
        let engine = TorrentEngine::new(meta.clone(), dir.path(), config)
            .await
            .expect("创建引擎失败");
        let progress = engine.progress();
        let cancel = CancellationToken::new();
        let run_cancel = cancel.clone();
        let run_task = tokio::spawn(async move { engine.run(run_cancel).await });

        let addr: SocketAddr = ([127, 0, 0, 1], port).into();
        wait_port_ready(addr).await;
        let received = tokio::time::timeout(Duration::from_secs(5), leecher_download(addr, &meta))
            .await
            .expect("leecher 下载超时");
        assert_eq!(received, data, "从做种端下载到的数据应与源一致");
        assert!(
            progress.uploaded_bytes() >= 40000,
            "上传计数应包含发送的块：{}",
            progress.uploaded_bytes()
        );

        // 做种中任务不返回；取消后返回 Ok（正常结束）。
        assert!(!run_task.is_finished(), "做种期间引擎应保持运行");
        cancel.cancel();
        let result = tokio::time::timeout(Duration::from_secs(5), run_task)
            .await
            .expect("做种退出超时")
            .expect("任务不应 panic");
        let stats = result.expect("做种被取消应返回 Ok");
        assert_eq!(stats.pieces, 3);
    }

    #[tokio::test]
    async fn unchoke_limits_concurrent_peers_to_four() {
        let data = sample_data(1000);
        let meta = make_metainfo(16384, &data);
        let info_hash = meta.info_hash;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        std::fs::write(dir.path().join("file.bin"), &data).expect("写入预置文件失败");
        let port = pick_free_port();
        let mut config = test_config(Vec::new());
        config.listen_port = Some(port);
        config.seed_after_complete = true;
        // 轮换间隔设长：测试期间不轮换，便于观察「最多 4 个」。
        config.unchoke_rotate_interval = Duration::from_secs(60);
        let engine = TorrentEngine::new(meta, dir.path(), config)
            .await
            .expect("创建引擎失败");
        let cancel = CancellationToken::new();
        let run_cancel = cancel.clone();
        let run_task = tokio::spawn(async move { engine.run(run_cancel).await });
        let addr: SocketAddr = ([127, 0, 0, 1], port).into();
        wait_port_ready(addr).await;

        // 5 个入站 peer 同时 interested：最多 4 个会收到 Unchoke。
        let mut tasks = Vec::new();
        for id in 0..5u8 {
            tasks.push(tokio::spawn(async move {
                let mut stream = TcpStream::connect(addr).await.expect("连接失败");
                let own = [0x60u8 + id; 20];
                stream
                    .write_all(&Handshake::new(info_hash, own).encode())
                    .await
                    .expect("发送握手失败");
                stream.flush().await.expect("flush 失败");
                let _ = tokio::time::timeout(
                    Duration::from_secs(2),
                    handshake::read_handshake(&mut stream, &info_hash, &own),
                )
                .await
                .expect("握手超时")
                .expect("握手失败");
                message::write_message(&mut stream, &Message::Interested)
                    .await
                    .expect("发送 interested 失败");
                let deadline = tokio::time::Instant::now() + Duration::from_millis(400);
                loop {
                    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                    if remaining.is_zero() {
                        return false;
                    }
                    match tokio::time::timeout(remaining, message::read_message(&mut stream)).await
                    {
                        Ok(Ok(Message::Unchoke)) => {
                            // 保持连接一段时间再返回：验证的是「同时」最多 4 个，
                            // 避免前 4 个立即断开触发补位让第 5 个也拿到 unchoke。
                            tokio::time::sleep(Duration::from_millis(600)).await;
                            return true;
                        }
                        Ok(Ok(_)) => continue,
                        _ => return false,
                    }
                }
            }));
        }
        let mut unchoked_count = 0;
        for task in tasks {
            if task.await.expect("任务不应 panic") {
                unchoked_count += 1;
            }
        }
        assert_eq!(unchoked_count, 4, "最多应同时 unchoke 4 个入站 peer");

        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(5), run_task)
            .await
            .expect("做种退出超时")
            .expect("任务不应 panic");
    }

    #[tokio::test]
    async fn invalid_inbound_requests_are_ignored_and_valid_ones_served() {
        let data = sample_data(40000);
        let meta = make_metainfo(40000, &data); // 单 piece 40000：块 16384、16384、7232
        let info_hash = meta.info_hash;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        std::fs::write(dir.path().join("file.bin"), &data).expect("写入预置文件失败");
        let port = pick_free_port();
        let mut config = test_config(Vec::new());
        config.listen_port = Some(port);
        config.seed_after_complete = true;
        config.unchoke_rotate_interval = Duration::from_secs(60);
        let engine = TorrentEngine::new(meta, dir.path(), config)
            .await
            .expect("创建引擎失败");
        let cancel = CancellationToken::new();
        let run_cancel = cancel.clone();
        let run_task = tokio::spawn(async move { engine.run(run_cancel).await });
        let addr: SocketAddr = ([127, 0, 0, 1], port).into();
        wait_port_ready(addr).await;

        let mut stream = TcpStream::connect(addr).await.expect("连接失败");
        let own = [0x55u8; 20];
        stream
            .write_all(&Handshake::new(info_hash, own).encode())
            .await
            .expect("发送握手失败");
        stream.flush().await.expect("flush 失败");
        handshake::read_handshake(&mut stream, &info_hash, &own)
            .await
            .expect("读取握手失败");
        message::write_message(&mut stream, &Message::Interested)
            .await
            .expect("发送 interested 失败");
        // 等待 Unchoke（忽略 bitfield）。
        loop {
            let msg =
                tokio::time::timeout(Duration::from_secs(2), message::read_message(&mut stream))
                    .await
                    .expect("等待 unchoke 超时")
                    .expect("读取消息失败");
            if let Message::Unchoke = msg {
                break;
            }
        }

        // 各种不合法请求：越界 index、begin 越界、len 超 16384、begin+len 越界、len 为 0。
        for (index, begin, length) in [
            (1u32, 0u32, 100u32),
            (0, 40000, 100),
            (0, 0, 20000),
            (0, 33000, 16384),
            (0, 0, 0),
        ] {
            message::write_message(
                &mut stream,
                &Message::Request {
                    index,
                    begin,
                    length,
                },
            )
            .await
            .expect("发送非法请求失败");
        }
        // 紧随其后的合法请求应被正常服务，且第一条响应必须对应这个合法请求（非法请求被忽略）。
        message::write_message(
            &mut stream,
            &Message::Request {
                index: 0,
                begin: 0,
                length: 16384,
            },
        )
        .await
        .expect("发送合法请求失败");
        let reply =
            tokio::time::timeout(Duration::from_secs(2), message::read_message(&mut stream))
                .await
                .expect("等待响应超时")
                .expect("读取响应失败");
        match reply {
            Message::Piece {
                index,
                begin,
                block,
            } => {
                assert_eq!((index, begin), (0, 0));
                assert_eq!(block, data[..16384].to_vec());
            }
            other => panic!("期望 Piece，实际：{other:?}"),
        }
        // 连接仍然可用：继续请求剩余两块（最后一块 7232 字节）。
        message::write_message(
            &mut stream,
            &Message::Request {
                index: 0,
                begin: 16384,
                length: 16384,
            },
        )
        .await
        .expect("发送请求失败");
        let reply =
            tokio::time::timeout(Duration::from_secs(2), message::read_message(&mut stream))
                .await
                .expect("等待响应超时")
                .expect("读取响应失败");
        assert!(matches!(reply, Message::Piece { begin: 16384, .. }));
        message::write_message(
            &mut stream,
            &Message::Request {
                index: 0,
                begin: 32768,
                length: 7232,
            },
        )
        .await
        .expect("发送请求失败");
        let reply =
            tokio::time::timeout(Duration::from_secs(2), message::read_message(&mut stream))
                .await
                .expect("等待响应超时")
                .expect("读取响应失败");
        match reply {
            Message::Piece { begin, block, .. } => {
                assert_eq!(begin, 32768);
                assert_eq!(block, data[32768..].to_vec());
            }
            other => panic!("期望 Piece，实际：{other:?}"),
        }

        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(5), run_task)
            .await
            .expect("做种退出超时")
            .expect("任务不应 panic");
    }

    #[tokio::test]
    async fn seeding_announces_completed_and_stopped() {
        let data = sample_data(1000);
        let mut meta = make_metainfo(16384, &data);
        let (tracker_url, recorded) = spawn_mock_tracker(Vec::new(), 1800).await;
        meta.trackers = vec![tracker_url];
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        std::fs::write(dir.path().join("file.bin"), &data).expect("写入预置文件失败");
        let mut config = test_config(Vec::new());
        config.seed_after_complete = true;
        let engine = TorrentEngine::new(meta, dir.path(), config)
            .await
            .expect("创建引擎失败");
        let cancel = CancellationToken::new();
        let run_cancel = cancel.clone();
        let run_task = tokio::spawn(async move { engine.run(run_cancel).await });

        // 做种启动后很快应记录 started 与 completed 事件。
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let events: Vec<String> = recorded
                .lock()
                .expect("锁")
                .iter()
                .filter_map(|q| event_of(q))
                .collect();
            if events.iter().any(|e| e == "started") && events.iter().any(|e| e == "completed") {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "应很快 announce started 与 completed：{events:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // 做种中任务保持运行。
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!run_task.is_finished(), "做种期间引擎应保持运行");
        cancel.cancel();
        let result = tokio::time::timeout(Duration::from_secs(5), run_task)
            .await
            .expect("做种退出超时")
            .expect("任务不应 panic");
        assert!(result.is_ok(), "做种取消应返回 Ok：{result:?}");

        let queries = recorded.lock().expect("锁").clone();
        let events: Vec<String> = queries.iter().filter_map(|q| event_of(q)).collect();
        assert_eq!(
            events.iter().filter(|e| *e == "started").count(),
            1,
            "{events:?}"
        );
        assert_eq!(
            events.iter().filter(|e| *e == "completed").count(),
            1,
            "{events:?}"
        );
        assert_eq!(
            events.iter().filter(|e| *e == "stopped").count(),
            1,
            "{events:?}"
        );
        assert_eq!(
            events.last().map(String::as_str),
            Some("stopped"),
            "{events:?}"
        );
    }
    #[tokio::test]
    async fn download_engine_can_fetch_torrent_from_our_seeding_engine() {
        // 端到端：一个引擎做种完整数据，另一个引擎作为下载端通过 peer 地址下载整份数据。
        let data = sample_data(40000);
        let meta = make_metainfo(16384, &data);
        let seed_dir = tempfile::tempdir().expect("创建临时目录失败");
        std::fs::write(seed_dir.path().join("file.bin"), &data).expect("写入预置文件失败");
        let port = pick_free_port();
        let mut seed_config = test_config(Vec::new());
        seed_config.peer_id = [0x71u8; 20]; // 与下载端的 peer_id 不同（否则判为连接到自己）
        seed_config.listen_port = Some(port);
        seed_config.seed_after_complete = true;
        let seed_engine = TorrentEngine::new(meta.clone(), seed_dir.path(), seed_config)
            .await
            .expect("创建做种引擎失败");
        let seed_cancel = CancellationToken::new();
        let seed_cancel_clone = seed_cancel.clone();
        let seed_task = tokio::spawn(async move { seed_engine.run(seed_cancel_clone).await });
        let addr: SocketAddr = ([127, 0, 0, 1], port).into();
        wait_port_ready(addr).await;

        let leech_dir = tempfile::tempdir().expect("创建临时目录失败");
        let stats = tokio::time::timeout(
            Duration::from_secs(10),
            run_engine(meta, leech_dir.path(), test_config(vec![addr])),
        )
        .await
        .expect("下载超时")
        .expect("从做种引擎下载应成功");
        assert_eq!(stats.downloaded_pieces, 3);
        assert_eq!(
            std::fs::read(leech_dir.path().join("file.bin")).expect("读回文件失败"),
            data
        );

        seed_cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(5), seed_task)
            .await
            .expect("做种退出超时")
            .expect("任务不应 panic");
    }

    // ---------- M10：DHT（BEP 5） ----------

    /// 预选一个空闲的本地 UDP 端口（绑定后立即释放）。
    fn pick_free_udp_port() -> u16 {
        let socket = std::net::UdpSocket::bind(("127.0.0.1", 0)).expect("绑定失败");
        socket.local_addr().expect("获取地址失败").port()
    }

    #[tokio::test]
    async fn two_engines_download_via_dht_only() {
        let data = sample_data(40000); // 3 个 piece，各 1 块
        let meta = make_metainfo(16384, &data);

        // A：预置完整数据并做种（监听入站端口 + DHT 监听）；没有任何 tracker / extra peer。
        let seed_dir = tempfile::tempdir().expect("创建临时目录失败");
        std::fs::write(seed_dir.path().join("file.bin"), &data).expect("写入预置文件失败");
        let seed_port = pick_free_port();
        let dht_port_a = pick_free_udp_port();
        let mut config_a = test_config(Vec::new());
        config_a.peer_id = [0x71u8; 20]; // 与下载端 peer_id 不同（否则判为连接到自己）
        config_a.listen_port = Some(seed_port);
        config_a.seed_after_complete = true;
        let mut dht_a = crate::dht::DhtConfig::new(dht_port_a);
        dht_a.lookup_interval = Duration::from_millis(100);
        dht_a.request_timeout = Duration::from_millis(500);
        config_a.dht = Some(dht_a);
        let engine_a = TorrentEngine::new(meta.clone(), seed_dir.path(), config_a)
            .await
            .expect("创建做种引擎失败");
        let cancel_a = CancellationToken::new();
        let cancel_a_run = cancel_a.clone();
        let seed_task = tokio::spawn(async move { engine_a.run(cancel_a_run).await });
        let seed_addr: SocketAddr = ([127, 0, 0, 1], seed_port).into();
        wait_port_ready(seed_addr).await;
        // 等 A 的 DHT 客户端完成首次本地登记（announce_peer 到自身 peer store）。
        tokio::time::sleep(Duration::from_millis(100)).await;

        // B：空目录、无 tracker、无 extra peer，仅通过 DHT bootstrap 发现 A。
        let leech_dir = tempfile::tempdir().expect("创建临时目录失败");
        let mut config_b = test_config(Vec::new());
        let mut dht_b = crate::dht::DhtConfig::new(0);
        dht_b.bootstrap = vec![SocketAddr::from(([127, 0, 0, 1], dht_port_a))];
        dht_b.lookup_interval = Duration::from_millis(100);
        dht_b.request_timeout = Duration::from_millis(500);
        config_b.dht = Some(dht_b);
        let stats_b = run_engine(meta, leech_dir.path(), config_b)
            .await
            .expect("应仅靠 DHT 发现种子并完成下载");
        assert_eq!(stats_b.downloaded_pieces, 3);
        assert_eq!(
            std::fs::read(leech_dir.path().join("file.bin")).expect("读回文件失败"),
            data
        );

        cancel_a.cancel();
        let result_a = tokio::time::timeout(Duration::from_secs(5), seed_task)
            .await
            .expect("做种退出超时")
            .expect("任务不应 panic");
        assert!(result_a.is_ok(), "做种取消应返回 Ok：{result_a:?}");
    }

    // ---------- M13 文件选择、优先级与顺序下载 ----------

    /// 三个等长（各 16384，恰 1 个 piece）文件的多文件元数据：`f0.bin/f1.bin/f2.bin`。
    fn make_three_file_metainfo(data: &[u8]) -> Metainfo {
        assert_eq!(data.len(), 3 * 16384);
        let piece_hashes: Vec<[u8; 20]> = data
            .chunks(16384)
            .map(|chunk| Sha1::digest(chunk).into())
            .collect();
        Metainfo {
            info_hash: [0x7Cu8; 20],
            name: "three".to_string(),
            piece_length: 16384,
            piece_count: 3,
            piece_hashes,
            total_length: data.len() as u64,
            is_single_file: false,
            files: vec![
                FileEntry {
                    path: vec!["f0.bin".to_string()],
                    length: 16384,
                    offset: 0,
                },
                FileEntry {
                    path: vec!["f1.bin".to_string()],
                    length: 16384,
                    offset: 16384,
                },
                FileEntry {
                    path: vec!["f2.bin".to_string()],
                    length: 16384,
                    offset: 32768,
                },
            ],
            trackers: Vec::new(),
            tracker_tiers: Vec::new(),
            url_list: Vec::new(),
            private: false,
            version: crate::metainfo::TorrentVersion::V1,
            v2: None,
        }
    }

    /// 跨文件边界几何：`a.bin`(20000) + `b.bin`(20000)，piece 16384：
    /// piece0 仅 a；piece1 跨 a(3616)+b(12768)；piece2 仅 b(7232)。
    fn make_boundary_metainfo(data: &[u8]) -> Metainfo {
        assert_eq!(data.len(), 40000);
        let piece_hashes: Vec<[u8; 20]> = data
            .chunks(16384)
            .map(|chunk| Sha1::digest(chunk).into())
            .collect();
        Metainfo {
            info_hash: [0x7Du8; 20],
            name: "boundary".to_string(),
            piece_length: 16384,
            piece_count: 3,
            piece_hashes,
            total_length: data.len() as u64,
            is_single_file: false,
            files: vec![
                FileEntry {
                    path: vec!["a.bin".to_string()],
                    length: 20000,
                    offset: 0,
                },
                FileEntry {
                    path: vec!["b.bin".to_string()],
                    length: 20000,
                    offset: 20000,
                },
            ],
            trackers: Vec::new(),
            tracker_tiers: Vec::new(),
            url_list: Vec::new(),
            private: false,
            version: crate::metainfo::TorrentVersion::V1,
            v2: None,
        }
    }

    #[tokio::test]
    async fn file_selection_only_requests_and_writes_needed_pieces() {
        let data = sample_data(40000);
        let meta = make_boundary_metainfo(&data);
        let (addr, mock_stats) = spawn_mock_seeder(
            meta.clone(),
            Arc::new(data.clone()),
            MockBehavior::default(),
        )
        .await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let mut config = test_config(vec![addr]);
        config.file_priorities = vec![FilePriority::Normal, FilePriority::Skip];
        let engine = TorrentEngine::new(meta.clone(), dir.path(), config)
            .await
            .expect("创建引擎失败");
        let progress = engine.progress();
        assert_eq!(
            progress.pieces_total(),
            2,
            "needed piece = piece0 + 边界 piece1"
        );
        assert_eq!(progress.target_bytes(), 32768);
        let stats = tokio::time::timeout(
            Duration::from_secs(15),
            engine.run(CancellationToken::new()),
        )
        .await
        .expect("测试超时")
        .expect("下载应成功");
        assert_eq!(stats.pieces, 2);
        assert_eq!(stats.downloaded_pieces, 2);
        assert_eq!(progress.pieces_done(), 2);
        assert_eq!(progress.downloaded_bytes(), 32768);

        // 只请求 needed piece（0 与 1），纯 Skip 的 piece2 从不请求。
        let requested: Vec<u32> = mock_stats
            .lock()
            .expect("锁")
            .requests
            .iter()
            .map(|(index, _, _)| *index)
            .collect();
        assert!(
            requested.iter().all(|index| *index != 2),
            "纯 Skip piece2 不应被请求：{requested:?}"
        );
        assert!(
            requested.contains(&0) && requested.contains(&1),
            "{requested:?}"
        );

        // a.bin（选中）完整；b.bin（Skip，仅被边界 piece 覆盖）只含边界字节。
        let root = dir.path().join("boundary");
        assert_eq!(
            std::fs::read(root.join("a.bin")).expect("读回 a.bin 失败"),
            &data[..20000]
        );
        assert_eq!(
            std::fs::read(root.join("b.bin")).expect("读回边界 b.bin 失败"),
            &data[20000..32768]
        );

        // 重启重校验：只校验 needed piece；边界 piece 可读回并通过 → 全部已拥有。
        let mut verify_config = test_config(Vec::new());
        verify_config.file_priorities = vec![FilePriority::Normal, FilePriority::Skip];
        let resumed = run_engine(meta, dir.path(), verify_config)
            .await
            .expect("重校验应成功且无需下载");
        assert_eq!(resumed.resumed_pieces, 2);
        assert_eq!(resumed.downloaded_pieces, 0);
    }

    #[tokio::test]
    async fn selection_skips_pure_skipped_file_creation_without_boundary() {
        let data = sample_data(3 * 16384);
        let meta = make_three_file_metainfo(&data);
        let (addr, mock_stats) = spawn_mock_seeder(
            meta.clone(),
            Arc::new(data.clone()),
            MockBehavior::default(),
        )
        .await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let mut config = test_config(vec![addr]);
        config.file_priorities = vec![
            FilePriority::Normal,
            FilePriority::Skip,
            FilePriority::Normal,
        ];
        let stats = run_engine(meta, dir.path(), config)
            .await
            .expect("下载应成功");
        assert_eq!(stats.pieces, 2);
        let requested: Vec<u32> = mock_stats
            .lock()
            .expect("锁")
            .requests
            .iter()
            .map(|(index, _, _)| *index)
            .collect();
        assert!(requested.iter().all(|index| *index != 1), "{requested:?}");
        let root = dir.path().join("three");
        assert_eq!(
            std::fs::read(root.join("f0.bin")).expect("读回 f0.bin 失败"),
            &data[..16384]
        );
        assert_eq!(
            std::fs::read(root.join("f2.bin")).expect("读回 f2.bin 失败"),
            &data[32768..]
        );
        assert!(
            !root.join("f1.bin").exists(),
            "纯 Skip 文件（不与选中文件共享 piece）不应被创建"
        );
    }

    #[tokio::test]
    async fn priority_and_sequential_control_request_order() {
        let data = sample_data(3 * 16384);
        let meta = make_three_file_metainfo(&data);

        // 优先级：f2 为 High → 先请求 piece2，再请求 Normal 的 piece0、piece1。
        let (addr, mock_stats) = spawn_mock_seeder(
            meta.clone(),
            Arc::new(data.clone()),
            MockBehavior::default(),
        )
        .await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let mut config = test_config(vec![addr]);
        config.file_priorities = vec![
            FilePriority::Normal,
            FilePriority::Normal,
            FilePriority::High,
        ];
        run_engine(meta.clone(), dir.path(), config)
            .await
            .expect("下载应成功");
        let order: Vec<u32> = mock_stats
            .lock()
            .expect("锁")
            .requests
            .iter()
            .map(|(index, _, _)| *index)
            .collect();
        assert_eq!(
            order.first().copied(),
            Some(2),
            "High 档 piece 应最优先：{order:?}"
        );
        assert_eq!(order.len(), 3);
        assert!(order.contains(&0) && order.contains(&1) && order.contains(&2));

        // 顺序下载：同样的优先级下按 index 升序请求 0、1、2。
        let (addr, mock_stats) = spawn_mock_seeder(
            meta.clone(),
            Arc::new(data.clone()),
            MockBehavior::default(),
        )
        .await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let mut config = test_config(vec![addr]);
        config.file_priorities = vec![
            FilePriority::Normal,
            FilePriority::Normal,
            FilePriority::High,
        ];
        config.sequential = true;
        run_engine(meta, dir.path(), config)
            .await
            .expect("顺序下载应成功");
        let order: Vec<u32> = mock_stats
            .lock()
            .expect("锁")
            .requests
            .iter()
            .map(|(index, _, _)| *index)
            .collect();
        assert_eq!(order, vec![0, 1, 2], "顺序下载应按 piece index 升序请求");
    }

    #[tokio::test]
    async fn invalid_file_priority_count_is_rejected() {
        let data = sample_data(40000);
        let meta = make_boundary_metainfo(&data);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let mut config = test_config(Vec::new());
        config.file_priorities = vec![FilePriority::Normal];
        match TorrentEngine::new(meta, dir.path(), config).await {
            Err(EngineError::InvalidSelection { expected, actual }) => {
                assert_eq!((expected, actual), (2, 1));
            }
            Ok(_) => panic!("数量不符的优先级应被拒绝"),
            Err(other) => panic!("期望 InvalidSelection，实际：{other}"),
        }
    }

    // ---------- M14 限速 ----------

    #[tokio::test]
    async fn download_rate_limit_keeps_throughput_near_target() {
        let data = sample_data(3_000_000);
        let meta = make_metainfo(16384, &data);
        let (addr, _stats) =
            spawn_mock_seeder(meta.clone(), Arc::new(data), MockBehavior::default()).await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let mut config = test_config(vec![addr]);
        config.rate_limits.download = Some(Arc::new(crate::rate::RateLimiter::new(1_000_000)));
        let start = Instant::now();
        let stats = run_engine(meta, dir.path(), config)
            .await
            .expect("下载应成功");
        let elapsed = start.elapsed().as_secs_f64();
        assert_eq!(stats.downloaded_pieces, 184, "3_000_000 字节 = 184 piece");
        let throughput = 3_000_000.0 / elapsed;
        assert!(
            (850_000.0..=1_150_000.0).contains(&throughput),
            "下载吞吐 {throughput:.0} B/s 偏离 1 MB/s 超过 15%（耗时 {elapsed:.2}s）"
        );
    }

    #[tokio::test]
    async fn upload_rate_limit_keeps_throughput_near_target() {
        let data = sample_data(2_500_000);
        let meta = make_metainfo(16384, &data);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        std::fs::write(dir.path().join("file.bin"), &data).expect("写入预置文件失败");
        let port = pick_free_port();
        let mut config = test_config(Vec::new());
        config.listen_port = Some(port);
        config.seed_after_complete = true;
        let upload_limit = Arc::new(crate::rate::RateLimiter::new(500_000));
        config.rate_limits.upload = Some(Arc::clone(&upload_limit));
        let engine = TorrentEngine::new(meta.clone(), dir.path(), config)
            .await
            .expect("创建引擎失败");
        let cancel = CancellationToken::new();
        let run_cancel = cancel.clone();
        let run_task = tokio::spawn(async move { engine.run(run_cancel).await });
        let addr: SocketAddr = ([127, 0, 0, 1], port).into();
        wait_port_ready(addr).await;
        // 等待期间令牌桶可能已累积最多 1 秒突发；先清空令牌再开始计时，避免突发污染吞吐测量。
        upload_limit.set_rate(0);
        upload_limit.set_rate(500_000);

        let start = Instant::now();
        let received = tokio::time::timeout(Duration::from_secs(15), leecher_download(addr, &meta))
            .await
            .expect("leecher 下载超时");
        let elapsed = start.elapsed().as_secs_f64();
        assert_eq!(received, data, "做种端发出的数据应与源一致");
        let throughput = 2_500_000.0 / elapsed;
        assert!(
            (425_000.0..=575_000.0).contains(&throughput),
            "上传吞吐 {throughput:.0} B/s 偏离 500 KB/s 超过 15%（耗时 {elapsed:.2}s）"
        );

        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(5), run_task)
            .await
            .expect("做种退出超时")
            .expect("任务不应 panic")
            .expect("做种被取消应返回 Ok");
    }

    // ---------- M16 多 tracker tier（BEP 12） ----------

    /// 可切换成功/失败的 mock tracker：`fail` 为 true 时返回 HTTP 500。
    async fn spawn_switchable_tracker(
        peers: Vec<SocketAddr>,
        interval: i64,
    ) -> (
        String,
        Arc<Mutex<Vec<String>>>,
        Arc<std::sync::atomic::AtomicBool>,
    ) {
        let mut compact: Vec<u8> = Vec::new();
        for peer in peers {
            if let SocketAddr::V4(v4) = peer {
                compact.extend_from_slice(&v4.ip().octets());
                compact.extend_from_slice(&v4.port().to_be_bytes());
            }
        }
        let body = Node::dict(vec![
            ("interval", Node::integer(interval)),
            ("peers", Node::bytes(compact)),
        ])
        .encode();
        let recorded: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let handler_recorded = Arc::clone(&recorded);
        let handler_fail = Arc::clone(&fail);
        let app = axum::Router::new().route(
            "/announce",
            axum::routing::get(move |uri: axum::http::Uri| {
                let recorded = Arc::clone(&handler_recorded);
                let fail = Arc::clone(&handler_fail);
                let body = body.clone();
                async move {
                    if let Ok(mut guard) = recorded.lock() {
                        guard.push(uri.query().unwrap_or("").to_string());
                    }
                    if fail.load(std::sync::atomic::Ordering::Relaxed) {
                        return Err(axum::http::StatusCode::INTERNAL_SERVER_ERROR);
                    }
                    Ok(body)
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("绑定 switchable tracker 失败");
        let addr = listener.local_addr().expect("获取地址失败");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}/announce"), recorded, fail)
    }

    /// 始终返回 HTTP 500 的 mock tracker（用于首层失败）。
    async fn spawn_http_error_tracker() -> (String, Arc<Mutex<Vec<String>>>) {
        let (url, recorded, fail) = spawn_switchable_tracker(Vec::new(), 1800).await;
        fail.store(true, std::sync::atomic::Ordering::Relaxed);
        (url, recorded)
    }

    /// 轮询等待条件成立（最多 `timeout`）。
    async fn wait_until(mut cond: impl FnMut() -> bool, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            if cond() {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn tracker_tiers_fall_back_to_next_tier_when_first_fails() {
        let data = sample_data(1000);
        let mut meta = make_metainfo(16384, &data);
        let (seeder_addr, _seeder_stats) = spawn_mock_seeder(
            meta.clone(),
            Arc::new(data.clone()),
            MockBehavior::default(),
        )
        .await;
        let (ok_url, ok_recorded) = spawn_mock_tracker(vec![seeder_addr], 1800).await;
        let (bad_url, bad_recorded) = spawn_http_error_tracker().await;
        meta.trackers = vec![bad_url.clone(), ok_url.clone()];
        meta.tracker_tiers = vec![vec![bad_url], vec![ok_url]];

        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let stats = run_engine(meta, dir.path(), test_config(Vec::new()))
            .await
            .expect("首层失败后应切换次层成功下载");
        assert_eq!(stats.downloaded_pieces, 1);
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回文件失败"),
            data
        );
        assert!(
            bad_recorded
                .lock()
                .expect("锁")
                .iter()
                .any(|q| event_of(q).as_deref() == Some("started")),
            "首层 tracker 应先被尝试"
        );
        let ok_queries = ok_recorded.lock().expect("锁").clone();
        assert!(
            ok_queries
                .iter()
                .any(|q| event_of(q).as_deref() == Some("started")),
            "次层 tracker 应接手 started：{ok_queries:?}"
        );
        assert!(
            ok_queries
                .iter()
                .any(|q| { matches!(event_of(q).as_deref(), Some("completed") | Some("stopped")) }),
            "后续控制事件应走次层 tracker：{ok_queries:?}"
        );
    }

    #[tokio::test]
    async fn tracker_rotates_within_tier_and_recovers_after_backoff() {
        let data = sample_data(1000);
        let mut meta = make_metainfo(16384, &data);
        let (url_a, rec_a, fail_a) = spawn_switchable_tracker(Vec::new(), 1800).await;
        let (url_b, rec_b, fail_b) = spawn_switchable_tracker(Vec::new(), 1800).await;
        meta.trackers = vec![url_a.clone(), url_b.clone()];
        meta.tracker_tiers = vec![vec![url_a, url_b]];
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let mut config = test_config(Vec::new());
        config.announce_interval_override = Some(Duration::from_millis(30));
        config.tracker_retry_initial = Duration::from_millis(80);
        config.tracker_retry_max = Duration::from_millis(160);
        let engine = TorrentEngine::new(meta, dir.path(), config)
            .await
            .expect("创建引擎失败");
        let cancel = CancellationToken::new();
        let run_cancel = cancel.clone();
        let run_task = tokio::spawn(async move { engine.run(run_cancel).await });

        // 首轮使用层内第一个 tracker A。
        assert!(
            wait_until(
                || rec_a
                    .lock()
                    .expect("锁")
                    .iter()
                    .any(|q| event_of(q).as_deref() == Some("started")),
                Duration::from_secs(2),
            )
            .await,
            "A 应收到 started"
        );

        // A 失败 → 同层轮换到 B 成功。
        fail_a.store(true, std::sync::atomic::Ordering::Relaxed);
        assert!(
            wait_until(
                || rec_b
                    .lock()
                    .expect("锁")
                    .iter()
                    .any(|q| event_of(q).is_none()),
                Duration::from_secs(2),
            )
            .await,
            "A 失败后应轮换到同层 B 做周期 announce"
        );

        // B 也失败、A 恢复：A 退避到期后应恢复被使用。
        fail_b.store(true, std::sync::atomic::Ordering::Relaxed);
        fail_a.store(false, std::sync::atomic::Ordering::Relaxed);
        assert!(
            wait_until(
                || rec_a
                    .lock()
                    .expect("锁")
                    .iter()
                    .filter(|q| event_of(q).is_none())
                    .count()
                    >= 1,
                Duration::from_secs(3),
            )
            .await,
            "A 退避结束后应恢复周期 announce"
        );

        cancel.cancel();
        let result = tokio::time::timeout(Duration::from_secs(5), run_task)
            .await
            .expect("取消后应尽快返回")
            .expect("任务不应 panic");
        assert!(
            matches!(result, Err(EngineError::Cancelled)),
            "实际：{result:?}"
        );
    }

    // ---------- M17 断点缓存（fastresume） ----------

    #[tokio::test]
    async fn fastresume_with_resume_dir_skips_reverify_and_keeps_cache_out_of_out_dir() {
        let data = sample_data(40000); // 3 个 piece
        let meta = make_metainfo(16384, &data);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let cache_dir = tempfile::tempdir().expect("创建临时目录失败");
        // 预置完整数据：首次 new 重校验后全部拥有，并写 fastresume 缓存到指定目录。
        std::fs::write(dir.path().join("file.bin"), &data).expect("预置数据失败");
        let make_config = || EngineConfig {
            resume_dir: Some(cache_dir.path().to_path_buf()),
            ..test_config(Vec::new())
        };
        let engine = TorrentEngine::new(meta.clone(), dir.path(), make_config())
            .await
            .expect("创建引擎失败");
        let stats = engine
            .run(CancellationToken::new())
            .await
            .expect("应直接完成");
        assert_eq!(stats.resumed_pieces, 3);
        let cache_file = cache_dir
            .path()
            .join(format!("{}.state", hex::encode(meta.info_hash)));
        assert!(cache_file.is_file(), "fastresume 应写到 resume_dir");
        let legacy_files: Vec<String> = std::fs::read_dir(dir.path())
            .expect("读目录失败")
            .filter_map(|entry| entry.ok())
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with(".shoals-resume-"))
            .collect();
        assert!(
            legacy_files.is_empty(),
            "启用 resume_dir 时 out_dir 不应出现旧路径缓存：{legacy_files:?}"
        );

        // 再次运行：命中缓存跳过重校验（无 peer 也能直接完成）。
        let engine = TorrentEngine::new(meta.clone(), dir.path(), make_config())
            .await
            .expect("创建引擎失败");
        let stats = engine
            .run(CancellationToken::new())
            .await
            .expect("命中缓存应直接完成");
        assert_eq!(stats.resumed_pieces, 3);

        // 截断输出文件：快照不匹配 → 回退完整重校验（已拥有 0 个），无 peer 时返回 NoPeers。
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(dir.path().join("file.bin"))
            .expect("打开失败");
        file.set_len(100).expect("截断失败");
        drop(file);
        let engine = TorrentEngine::new(meta, dir.path(), make_config())
            .await
            .expect("创建引擎失败");
        assert_eq!(engine.progress().pieces_done(), 0, "截断后应回退完整重校验");
        let result = engine.run(CancellationToken::new()).await;
        assert!(
            matches!(result, Err(EngineError::NoPeers)),
            "数据不完整且无 peer 应返回 NoPeers，实际：{result:?}"
        );
    }

    #[tokio::test]
    async fn fastresume_skips_reverify_and_detects_file_changes() {
        let data = sample_data(32768);
        let meta = make_metainfo(16384, &data);
        let (addr, _stats) = spawn_mock_seeder(
            meta.clone(),
            Arc::new(data.clone()),
            MockBehavior::default(),
        )
        .await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let stats = run_engine(meta.clone(), dir.path(), test_config(vec![addr]))
            .await
            .expect("首次下载应成功");
        assert_eq!(stats.downloaded_pieces, 2);
        let cache_path = dir.path().join(format!(
            ".shoals-resume-{}.state",
            hex::encode(meta.info_hash)
        ));
        assert!(cache_path.is_file(), "应写入断点缓存文件");
        let data_path = dir.path().join("file.bin");

        // 重启（数据未变、无 peer）：命中断点缓存直接完成续传。
        let cached = run_engine(meta.clone(), dir.path(), test_config(Vec::new()))
            .await
            .expect("重启应直接完成");
        assert_eq!(cached.resumed_pieces, 2);
        assert_eq!(cached.downloaded_pieces, 0);

        // 损坏缓存文件（数据完好）→ 回退完整重校验并成功。
        std::fs::write(&cache_path, b"garbage\n").expect("损坏缓存失败");
        let recovered = run_engine(meta.clone(), dir.path(), test_config(Vec::new()))
            .await
            .expect("损坏缓存应回退重校验并成功");
        assert_eq!(recovered.resumed_pieces, 2);
        assert_eq!(recovered.downloaded_pieces, 0);

        // 普通改写（mtime 变化）→ 缓存不匹配 → 回退重校验 → 发现缺 piece 且无 peer → NoPeers。
        let mut modified = data.clone();
        modified[0] ^= 0x55;
        std::fs::write(&data_path, &modified).expect("修改数据失败");
        let result = run_engine(meta.clone(), dir.path(), test_config(Vec::new())).await;
        assert!(
            matches!(result, Err(EngineError::NoPeers)),
            "文件被修改应触发重校验：{result:?}"
        );

        // 截断 → 同样检测并回退重校验。
        std::fs::OpenOptions::new()
            .write(true)
            .open(&data_path)
            .expect("打开失败")
            .set_len(100)
            .expect("截断失败");
        let result = run_engine(meta.clone(), dir.path(), test_config(Vec::new())).await;
        assert!(
            matches!(result, Err(EngineError::NoPeers)),
            "文件被截断应触发重校验：{result:?}"
        );

        // 直接证明「缓存命中会跳过重校验」：磁盘上是全 0 数据，但写入声称全部拥有的合法缓存，
        // 无 peer 运行应直接成功（若做了完整校验会因哈希不符而 NoPeers）。
        let dir2 = tempfile::tempdir().expect("创建临时目录失败");
        std::fs::write(dir2.path().join("file.bin"), vec![0u8; 32768]).expect("写入零数据失败");
        let cache = crate::resume::ResumeCache::prepare(dir2.path(), &meta);
        let mut owned = Bitfield::empty(meta.piece_count);
        for index in 0..meta.piece_count {
            owned.set(index);
        }
        cache.save(&owned);
        let skipped = run_engine(meta, dir2.path(), test_config(Vec::new()))
            .await
            .expect("缓存命中应跳过重校验直接完成");
        assert_eq!(skipped.resumed_pieces, 2);
        assert_eq!(skipped.downloaded_pieces, 0);
    }

    // ---------- M18 IPv6 与通告地址 ----------

    #[tokio::test]
    async fn ipv6_peer_download_ipv4_only_skips_and_announce_address() {
        let data = sample_data(1000);
        let meta = make_metainfo(16384, &data);
        let (addr6, _stats) = spawn_mock_seeder_bound(
            "[::1]:0",
            meta.clone(),
            Arc::new(data.clone()),
            MockBehavior::default(),
        )
        .await;
        assert!(addr6.is_ipv6(), "应绑定 IPv6 回环地址");

        // IPv6 拨号下载成功。
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let stats = run_engine(meta.clone(), dir.path(), test_config(vec![addr6]))
            .await
            .expect("IPv6 对端下载应成功");
        assert_eq!(stats.downloaded_pieces, 1);
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回文件失败"),
            data
        );

        // --ipv4-only：跳过 IPv6 候选 → 无可用 peer（不消耗连接退避）。
        let dir2 = tempfile::tempdir().expect("创建临时目录失败");
        let mut config = test_config(vec![addr6]);
        config.ipv4_only = true;
        let result = run_engine(meta.clone(), dir2.path(), config).await;
        assert!(
            matches!(result, Err(EngineError::NoPeers)),
            "--ipv4-only 不应拨号 IPv6：{result:?}"
        );

        // announce_ip / announce_port 覆盖 tracker 参数。
        let (tracker_url, recorded) = spawn_mock_tracker(Vec::new(), 1800).await;
        let mut meta_announce = meta;
        meta_announce.trackers = vec![tracker_url];
        let mut config = test_config(Vec::new());
        config.announce_ip = Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 7)));
        config.announce_port = Some(4242);
        let dir3 = tempfile::tempdir().expect("创建临时目录失败");
        let engine = TorrentEngine::new(meta_announce, dir3.path(), config)
            .await
            .expect("创建引擎失败");
        let cancel = CancellationToken::new();
        let run_cancel = cancel.clone();
        let task = tokio::spawn(async move { engine.run(run_cancel).await });
        assert!(
            wait_until(
                || recorded
                    .lock()
                    .expect("锁")
                    .iter()
                    .any(|q| q.contains("event=started")),
                Duration::from_secs(2),
            )
            .await,
            "应收到 started announce"
        );
        let query = recorded.lock().expect("锁")[0].clone();
        assert!(query.contains("ip=203.0.113.7"), "应带 ip 参数：{query}");
        assert!(query.contains("port=4242"), "应带覆盖端口：{query}");
        cancel.cancel();
        let result = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("取消后应尽快返回")
            .expect("任务不应 panic");
        assert!(
            matches!(result, Err(EngineError::Cancelled)),
            "实际：{result:?}"
        );
    }

    #[tokio::test]
    async fn ipv6_inbound_seeding_accepts_v6_and_v4() {
        let data = sample_data(20000);
        let meta = make_metainfo(16384, &data);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        std::fs::write(dir.path().join("file.bin"), &data).expect("写入预置文件失败");
        let port = pick_free_port();
        let mut config = test_config(Vec::new());
        config.listen_port = Some(port);
        config.seed_after_complete = true;
        let engine = TorrentEngine::new(meta.clone(), dir.path(), config)
            .await
            .expect("创建引擎失败");
        let cancel = CancellationToken::new();
        let run_cancel = cancel.clone();
        let task = tokio::spawn(async move { engine.run(run_cancel).await });
        let addr4: SocketAddr = ([127, 0, 0, 1], port).into();
        wait_port_ready(addr4).await;
        // IPv6 回环进入做种端下载完整数据；IPv4 回环同样可用。
        let addr6: SocketAddr = (std::net::Ipv6Addr::LOCALHOST, port).into();
        let received6 =
            tokio::time::timeout(Duration::from_secs(5), leecher_download(addr6, &meta))
                .await
                .expect("IPv6 leecher 下载超时");
        assert_eq!(received6, data, "IPv6 入站下载数据应一致");
        let received4 =
            tokio::time::timeout(Duration::from_secs(5), leecher_download(addr4, &meta))
                .await
                .expect("IPv4 leecher 下载超时");
        assert_eq!(received4, data, "IPv4 入站下载数据应一致");
        cancel.cancel();
        let result = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("退出超时")
            .expect("任务不应 panic");
        assert!(result.is_ok(), "做种取消应返回 Ok：{result:?}");
    }

    #[tokio::test]
    async fn rejected_request_is_requeued_and_retried_after_lease_timeout() {
        let data = sample_data(1000);
        let meta = make_metainfo(16384, &data);
        let (addr, stats) = spawn_mock_seeder(
            meta.clone(),
            Arc::new(data.clone()),
            MockBehavior {
                reject_first_requests: 1,
                ..MockBehavior::default()
            },
        )
        .await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let mut config = test_config(vec![addr]);
        config.lease_timeout = Duration::from_millis(150);
        config.lease_check_interval = Duration::from_millis(30);
        let result = run_engine(meta, dir.path(), config)
            .await
            .expect("reject 后应在租约到期重试并完成下载");
        assert_eq!(result.downloaded_pieces, 1);
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回失败"),
            data
        );
        assert!(
            stats.lock().expect("锁").requests.len() >= 2,
            "reject 后应重新请求同一块"
        );
    }

    // ---------- M21 web seed（BEP 19） ----------

    #[derive(Clone, Copy)]
    enum SeedMode {
        Normal,
        Error,
        Truncate,
        Slow(Duration),
        OnlyFirstPiece,
    }

    /// 本地 HTTP web seed mock：支持 Range 请求（206）；按 `mode` 注入错误/慢速/截断/仅首块。
    async fn spawn_web_seed_server(
        data: Arc<Vec<u8>>,
        mode: SeedMode,
    ) -> (String, Arc<Mutex<Vec<(usize, usize)>>>) {
        let recorded: Arc<Mutex<Vec<(usize, usize)>>> = Arc::new(Mutex::new(Vec::new()));
        let handler_recorded = Arc::clone(&recorded);
        let app = axum::Router::new().fallback(move |headers: axum::http::HeaderMap| {
            let data = Arc::clone(&data);
            let recorded = Arc::clone(&handler_recorded);
            async move {
                let range = headers
                    .get("range")
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| value.strip_prefix("bytes="))
                    .and_then(|value| value.split_once('-'))
                    .and_then(|(start, end)| {
                        Some((start.parse::<usize>().ok()?, end.parse::<usize>().ok()?))
                    });
                let Some((start, end)) = range else {
                    return (axum::http::StatusCode::BAD_REQUEST, Vec::new());
                };
                if let Ok(mut guard) = recorded.lock() {
                    guard.push((start, end));
                }
                match mode {
                    SeedMode::Error => {
                        return (axum::http::StatusCode::INTERNAL_SERVER_ERROR, Vec::new());
                    }
                    SeedMode::Slow(delay) => tokio::time::sleep(delay).await,
                    SeedMode::OnlyFirstPiece if start >= 16384 => {
                        return (axum::http::StatusCode::NOT_FOUND, Vec::new());
                    }
                    SeedMode::Normal | SeedMode::Truncate | SeedMode::OnlyFirstPiece => {}
                }
                let end_inclusive = end.min(data.len().saturating_sub(1));
                let mut body = if start <= end_inclusive {
                    data[start..=end_inclusive].to_vec()
                } else {
                    Vec::new()
                };
                if matches!(mode, SeedMode::Truncate) {
                    body.truncate(body.len() / 2);
                }
                (axum::http::StatusCode::PARTIAL_CONTENT, body)
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("绑定 web seed mock 失败");
        let addr = listener.local_addr().expect("获取地址失败");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}/"), recorded)
    }

    #[tokio::test]
    async fn web_seed_alone_downloads_each_block_once() {
        let data = sample_data(40000);
        let mut meta = make_metainfo(16384, &data);
        let (url, recorded) = spawn_web_seed_server(Arc::new(data.clone()), SeedMode::Normal).await;
        meta.url_list = vec![url];
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let stats = run_engine(meta, dir.path(), test_config(Vec::new()))
            .await
            .expect("web seed 单独下载应成功");
        assert_eq!(stats.downloaded_pieces, 3);
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回失败"),
            data
        );
        let mut ranges = recorded.lock().expect("锁").clone();
        ranges.sort_unstable();
        assert_eq!(
            ranges,
            vec![(0, 16383), (16384, 32767), (32768, 39999)],
            "每个块应恰好请求一次（同一 piece 不重复下载）"
        );
    }

    #[tokio::test]
    async fn web_seed_error_slow_truncate_fall_back_to_peer() {
        let data = sample_data(1000);
        for mode in [
            SeedMode::Error,
            SeedMode::Slow(Duration::from_millis(300)),
            SeedMode::Truncate,
        ] {
            let meta_base = make_metainfo(16384, &data);
            let (peer_addr, _peer_stats) = spawn_mock_seeder(
                meta_base.clone(),
                Arc::new(data.clone()),
                MockBehavior::default(),
            )
            .await;
            let (url, _recorded) = spawn_web_seed_server(Arc::new(data.clone()), mode).await;
            let mut meta = meta_base;
            meta.url_list = vec![url];
            let dir = tempfile::tempdir().expect("创建临时目录失败");
            let mut config = test_config(vec![peer_addr]);
            config.web_seed_timeout = Duration::from_millis(100);
            let stats = run_engine(meta, dir.path(), config)
                .await
                .expect("web seed 失败后应回退 peer 完成下载");
            assert_eq!(stats.downloaded_pieces, 1);
            assert_eq!(
                std::fs::read(dir.path().join("file.bin")).expect("读回失败"),
                data
            );
        }
    }

    #[tokio::test]
    async fn web_seed_and_peer_share_picker_without_duplicate_piece() {
        let data = sample_data(40000);
        let meta_base = make_metainfo(16384, &data);
        let (peer_addr, peer_stats) = spawn_mock_seeder(
            meta_base.clone(),
            Arc::new(data.clone()),
            MockBehavior {
                available_pieces: Some(vec![1, 2]),
                ..MockBehavior::default()
            },
        )
        .await;
        let (url, recorded) =
            spawn_web_seed_server(Arc::new(data.clone()), SeedMode::OnlyFirstPiece).await;
        let mut meta = meta_base;
        meta.url_list = vec![url];
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let mut config = test_config(vec![peer_addr]);
        config.web_seed_timeout = Duration::from_millis(300);
        let stats = run_engine(meta, dir.path(), config)
            .await
            .expect("web seed + peer 混合下载应成功");
        assert_eq!(stats.downloaded_pieces, 3);
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回失败"),
            data
        );
        // piece0 只能由 web seed 提供且恰好拉取一次；peer 补齐 piece1/2 且不重复 piece0。
        let first_piece_bytes: usize = recorded
            .lock()
            .expect("锁")
            .iter()
            .filter(|(start, _)| *start < 16384)
            .map(|(start, end)| end - start + 1)
            .sum();
        assert_eq!(
            first_piece_bytes, 16384,
            "piece0 应恰好经 web seed 拉取一次"
        );
        let peer_pieces: Vec<u32> = peer_stats
            .lock()
            .expect("锁")
            .requests
            .iter()
            .map(|(index, _, _)| *index)
            .collect();
        assert!(
            peer_pieces.contains(&1) && peer_pieces.contains(&2),
            "peer 应补齐 piece1/2：{peer_pieces:?}"
        );
        assert!(
            peer_pieces.iter().all(|index| *index != 0),
            "peer 不应重复下载已由 web seed 独占的 piece0"
        );
    }

    // ---------- M22 SOCKS5 代理 ----------

    /// 极简 SOCKS5 转发 mock（无认证；支持 IPv4 与域名目标），返回地址与 CONNECT 目标记录。
    async fn spawn_socks5_forwarder() -> (SocketAddr, Arc<Mutex<Vec<SocketAddr>>>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("绑定 mock SOCKS5 失败");
        let addr = listener.local_addr().expect("地址");
        let recorded: Arc<Mutex<Vec<SocketAddr>>> = Arc::new(Mutex::new(Vec::new()));
        let recorded_listener = Arc::clone(&recorded);
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let recorded = Arc::clone(&recorded_listener);
                tokio::spawn(async move {
                    let mut head = [0u8; 2];
                    if stream.read_exact(&mut head).await.is_err() || head[0] != 0x05 {
                        return;
                    }
                    let mut methods = vec![0u8; head[1] as usize];
                    if stream.read_exact(&mut methods).await.is_err()
                        || stream.write_all(&[0x05, 0x00]).await.is_err()
                    {
                        return;
                    }
                    let mut req = [0u8; 4];
                    if stream.read_exact(&mut req).await.is_err() {
                        return;
                    }
                    let target = match req[3] {
                        0x01 => {
                            let mut raw = [0u8; 6];
                            if stream.read_exact(&mut raw).await.is_err() {
                                return;
                            }
                            SocketAddr::from((
                                [raw[0], raw[1], raw[2], raw[3]],
                                u16::from_be_bytes([raw[4], raw[5]]),
                            ))
                        }
                        0x03 => {
                            let mut len = [0u8; 1];
                            if stream.read_exact(&mut len).await.is_err() {
                                return;
                            }
                            let mut host = vec![0u8; len[0] as usize];
                            let mut port = [0u8; 2];
                            if stream.read_exact(&mut host).await.is_err()
                                || stream.read_exact(&mut port).await.is_err()
                            {
                                return;
                            }
                            let Ok(ip) = std::str::from_utf8(&host)
                                .ok()
                                .and_then(|text| text.parse().ok())
                                .ok_or(())
                            else {
                                return;
                            };
                            SocketAddr::new(ip, u16::from_be_bytes(port))
                        }
                        _ => return,
                    };
                    recorded.lock().expect("锁").push(target);
                    let Ok(mut upstream) = TcpStream::connect(target).await else {
                        let _ = stream
                            .write_all(&[0x05, 0x05, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
                            .await;
                        return;
                    };
                    if stream
                        .write_all(&[0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
                        .await
                        .is_err()
                    {
                        return;
                    }
                    let _ = tokio::io::copy_bidirectional(&mut stream, &mut upstream).await;
                });
            }
        });
        (addr, recorded)
    }

    #[tokio::test]
    async fn socks5_routes_peer_and_http_tracker_and_skips_udp_tracker() {
        let data = sample_data(1000);
        let meta_base = make_metainfo(16384, &data);
        let (seeder_addr, _seeder_stats) = spawn_mock_seeder(
            meta_base.clone(),
            Arc::new(data.clone()),
            MockBehavior::default(),
        )
        .await;
        let (tracker_url, tracker_recorded) = spawn_mock_tracker(vec![seeder_addr], 1800).await;
        let (proxy_addr, targets) = spawn_socks5_forwarder().await;
        let mut meta = meta_base;
        meta.trackers = vec![tracker_url.clone()];
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let mut config = test_config(Vec::new());
        config.socks5 = Some(crate::socks5::Socks5Proxy::new(proxy_addr));
        let stats = run_engine(meta, dir.path(), config)
            .await
            .expect("经 SOCKS5 代理下载应成功");
        assert_eq!(stats.downloaded_pieces, 1);
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回失败"),
            data
        );
        assert!(!tracker_recorded.lock().expect("锁").is_empty());
        let tracker_addr: SocketAddr = tracker_url
            .strip_prefix("http://")
            .and_then(|rest| rest.split('/').next())
            .and_then(|addr| addr.parse().ok())
            .expect("解析 tracker 地址");
        let targets_snapshot = targets.lock().expect("锁").clone();
        assert!(
            targets_snapshot.contains(&seeder_addr),
            "peer 连接应经 SOCKS5：{targets_snapshot:?}"
        );
        assert!(
            targets_snapshot.contains(&tracker_addr),
            "HTTP tracker 应经 SOCKS5：{targets_snapshot:?}"
        );

        // 启用 SOCKS5 时 UDP tracker 被跳过（不直连、不经 TCP 代理），无其他候选则 NoPeers。
        let data2 = sample_data(1000);
        let mut udp_meta = make_metainfo(16384, &data2);
        udp_meta.trackers = vec!["udp://tracker.example.invalid:6969/announce".to_string()];
        let before = targets_snapshot.len();
        let dir2 = tempfile::tempdir().expect("创建临时目录失败");
        let mut config2 = test_config(Vec::new());
        config2.socks5 = Some(crate::socks5::Socks5Proxy::new(proxy_addr));
        let result = run_engine(udp_meta, dir2.path(), config2).await;
        assert!(
            matches!(result, Err(EngineError::NoPeers)),
            "UDP tracker 在 SOCKS5 模式下应跳过：{result:?}"
        );
        assert_eq!(
            targets.lock().expect("锁").len(),
            before,
            "UDP tracker 不应产生代理 TCP 连接"
        );
    }

    // ---------- M23：BEP 52 v2 / hybrid ----------

    fn concat_v2_hashes(hashes: &[[u8; 32]]) -> Vec<u8> {
        let mut out = Vec::with_capacity(hashes.len() * 32);
        for hash in hashes {
            out.extend_from_slice(hash);
        }
        out
    }

    /// v2 file tree 叶子节点：`{ "": { length, pieces root } }`。
    fn v2_tree_leaf(data: &[u8]) -> Node {
        let root = crate::v2::file_root(data).expect("非空文件应有 root");
        Node::dict(vec![(
            "",
            Node::dict(vec![
                ("length", Node::integer(data.len() as i64)),
                ("pieces root", Node::bytes(root.to_vec())),
            ]),
        )])
    }

    /// 零长度 v2 文件叶子（无 pieces root）。
    fn v2_tree_empty_leaf() -> Node {
        Node::dict(vec![("", Node::dict(vec![("length", Node::integer(0))]))])
    }

    fn v2_info_node(name: &str, piece_length: u32, file_tree: Node) -> Node {
        Node::dict(vec![
            ("file tree", file_tree),
            ("meta version", Node::integer(2)),
            ("name", Node::bytes(name)),
            ("piece length", Node::integer(i64::from(piece_length))),
        ])
    }

    fn v2_torrent_bytes(info: &Node, layers: Vec<([u8; 32], Vec<u8>)>) -> Vec<u8> {
        let layer_entries: Vec<(Vec<u8>, Node)> = layers
            .into_iter()
            .map(|(root, bytes)| (root.to_vec(), Node::bytes(bytes)))
            .collect();
        Node::dict(vec![
            ("info", info.clone()),
            ("piece layers", Node::dict(layer_entries)),
        ])
        .encode()
    }

    /// 构造单文件 v2 torrent 的 Metainfo（真实数据、真实 merkle 层）。
    fn make_v2_single_metainfo(name: &str, piece_length: u32, data: &[u8]) -> Metainfo {
        let root = crate::v2::file_root(data).expect("root");
        let layer = crate::v2::piece_layer(data, piece_length);
        let info = v2_info_node(
            name,
            piece_length,
            Node::dict(vec![(name, v2_tree_leaf(data))]),
        );
        let layers = if layer.is_empty() {
            Vec::new()
        } else {
            vec![(root, concat_v2_hashes(&layer))]
        };
        crate::metainfo::from_bytes(&v2_torrent_bytes(&info, layers)).expect("v2 torrent 应合法")
    }

    #[tokio::test]
    async fn v2_single_file_downloads_and_verifies_sha256_pieces() {
        let piece_length = 32768u32;
        let data = sample_data(5 * 16384); // 3 个 piece：32768、32768、16384
        let meta = make_v2_single_metainfo("file.bin", piece_length, &data);
        assert_eq!(meta.version, crate::metainfo::TorrentVersion::V2);
        assert_eq!(meta.piece_count, 3);
        let (addr, stats) = spawn_mock_seeder(
            meta.clone(),
            Arc::new(data.clone()),
            MockBehavior::default(),
        )
        .await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let result = run_engine(meta, dir.path(), test_config(vec![addr]))
            .await
            .expect("v2 下载应成功");
        assert_eq!(result.downloaded_pieces, 3);
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回失败"),
            data
        );
        let stats = stats.lock().expect("锁");
        assert_eq!(stats.connections, 1);
        assert!(
            stats.requests.iter().any(|(index, _, _)| *index == 2),
            "应请求最后一个较短 piece：{:?}",
            stats.requests
        );
    }

    #[tokio::test]
    async fn v2_multifile_downloads_into_per_file_layout() {
        let piece_length = 16384u32;
        let a = sample_data(20000);
        let b: Vec<u8> = sample_data(40000)
            .into_iter()
            .map(|byte| byte ^ 0x5A)
            .collect();
        let root_a = crate::v2::file_root(&a).expect("root a");
        let root_b = crate::v2::file_root(&b).expect("root b");
        let tree = Node::dict(vec![
            ("a.bin", v2_tree_leaf(&a)),
            ("empty.txt", v2_tree_empty_leaf()),
            ("sub", Node::dict(vec![("b.bin", v2_tree_leaf(&b))])),
        ]);
        let info = v2_info_node("bundle", piece_length, tree);
        let layers = vec![
            (
                root_a,
                concat_v2_hashes(&crate::v2::piece_layer(&a, piece_length)),
            ),
            (
                root_b,
                concat_v2_hashes(&crate::v2::piece_layer(&b, piece_length)),
            ),
        ];
        let meta =
            crate::metainfo::from_bytes(&v2_torrent_bytes(&info, layers)).expect("v2 多文件应合法");
        assert_eq!(meta.piece_count, 5);
        let mut disk = a.clone();
        disk.extend_from_slice(&b);
        let (addr, _stats) =
            spawn_mock_seeder(meta.clone(), Arc::new(disk), MockBehavior::default()).await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let result = run_engine(meta, dir.path(), test_config(vec![addr]))
            .await
            .expect("v2 多文件下载应成功");
        assert_eq!(result.downloaded_pieces, 5);
        assert_eq!(
            std::fs::read(dir.path().join("bundle").join("a.bin")).expect("读回 a"),
            a
        );
        assert_eq!(
            std::fs::read(dir.path().join("bundle").join("sub").join("b.bin")).expect("读回 b"),
            b
        );
        let empty =
            std::fs::metadata(dir.path().join("bundle").join("empty.txt")).expect("空文件应被创建");
        assert_eq!(empty.len(), 0);
    }

    #[tokio::test]
    async fn hybrid_multifile_with_padding_downloads_without_writing_padding() {
        let piece_length = 16384u32;
        let a = sample_data(20000);
        let b: Vec<u8> = sample_data(40000)
            .into_iter()
            .map(|byte| byte ^ 0x33)
            .collect();
        let root_a = crate::v2::file_root(&a).expect("root a");
        let root_b = crate::v2::file_root(&b).expect("root b");
        let pad_len = (piece_length as usize) - (a.len() % piece_length as usize);
        let mut stream = a.clone();
        stream.extend(std::iter::repeat_n(0u8, pad_len));
        stream.extend_from_slice(&b);
        let v1_pieces: Vec<u8> = stream
            .chunks(piece_length as usize)
            .flat_map(|chunk| <[u8; 20]>::from(Sha1::digest(chunk)))
            .collect();
        let tree = Node::dict(vec![
            ("a.bin", v2_tree_leaf(&a)),
            ("sub", Node::dict(vec![("b.bin", v2_tree_leaf(&b))])),
        ]);
        let pad_entry = Node::dict(vec![
            ("attr", Node::bytes("p")),
            ("length", Node::integer(pad_len as i64)),
            (
                "path",
                Node::list(vec![Node::bytes(".pad"), Node::bytes(pad_len.to_string())]),
            ),
        ]);
        let info = Node::dict(vec![
            ("file tree", tree),
            (
                "files",
                Node::list(vec![
                    Node::dict(vec![
                        ("length", Node::integer(a.len() as i64)),
                        ("path", Node::list(vec![Node::bytes("a.bin")])),
                    ]),
                    pad_entry,
                    Node::dict(vec![
                        ("length", Node::integer(b.len() as i64)),
                        (
                            "path",
                            Node::list(vec![Node::bytes("sub"), Node::bytes("b.bin")]),
                        ),
                    ]),
                ]),
            ),
            ("meta version", Node::integer(2)),
            ("name", Node::bytes("bundle")),
            ("piece length", Node::integer(i64::from(piece_length))),
            ("pieces", Node::bytes(v1_pieces)),
        ]);
        let layers = vec![
            (
                root_a,
                concat_v2_hashes(&crate::v2::piece_layer(&a, piece_length)),
            ),
            (
                root_b,
                concat_v2_hashes(&crate::v2::piece_layer(&b, piece_length)),
            ),
        ];
        let meta =
            crate::metainfo::from_bytes(&v2_torrent_bytes(&info, layers)).expect("hybrid 应合法");
        assert_eq!(meta.version, crate::metainfo::TorrentVersion::Hybrid);
        assert_eq!(meta.piece_count, 5);
        let (addr, _stats) =
            spawn_mock_seeder(meta.clone(), Arc::new(stream), MockBehavior::default()).await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let result = run_engine(meta, dir.path(), test_config(vec![addr]))
            .await
            .expect("hybrid 多文件下载应成功");
        assert_eq!(result.downloaded_pieces, 5);
        let out = dir.path().join("bundle");
        assert_eq!(std::fs::read(out.join("a.bin")).expect("读回 a"), a);
        assert_eq!(
            std::fs::read(out.join("sub").join("b.bin")).expect("读回 b"),
            b
        );
        assert!(
            !out.join(".pad").exists(),
            "BEP 47 padding 文件不应写入磁盘"
        );
    }

    #[tokio::test]
    async fn v2_corrupt_peer_is_rejected_by_sha256_verification() {
        let piece_length = 16384u32;
        let data = sample_data(40000);
        let meta = make_v2_single_metainfo("file.bin", piece_length, &data);
        let (addr, _stats) = spawn_mock_seeder(
            meta.clone(),
            Arc::new(data.clone()),
            MockBehavior {
                always_corrupt: true,
                ..MockBehavior::default()
            },
        )
        .await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        // 允许同一候选重试到校验次数上限，而不是提前因坏 peer 分数断开。
        let mut config = test_config(vec![addr]);
        config.max_bad_score = 100;
        config.max_connect_failures = 100;
        let result = run_engine(meta, dir.path(), config).await;
        match result {
            Err(EngineError::PieceFailed { attempts, .. }) => {
                assert_eq!(attempts, crate::piece::MAX_PIECE_ATTEMPTS);
            }
            other => panic!("损坏的 v2 piece 应导致 PieceFailed，实际：{other:?}"),
        }
        assert_ne!(
            std::fs::read(dir.path().join("file.bin")).unwrap_or_default(),
            data,
            "校验失败的 piece 不应写入正确数据"
        );
    }

    #[tokio::test]
    async fn v2_magnet_resolves_layers_downloads_and_verifies() {
        let piece_length = 32768u32;
        let data = sample_data(5 * 16384);
        let root = crate::v2::file_root(&data).expect("root");
        let layer = crate::v2::piece_layer(&data, piece_length);
        assert_eq!(layer.len(), 3);
        let mut full = layer.clone();
        let padded = full.len().next_power_of_two();
        full.resize(padded, crate::v2::zero_hash_at_height(1));
        assert_eq!(full.len(), 4);
        let info = v2_info_node(
            "magv2.bin",
            piece_length,
            Node::dict(vec![("magv2.bin", v2_tree_leaf(&data))]),
        );
        let info_bytes = info.encode();
        let v2_hash: [u8; 32] = sha2::Sha256::digest(&info_bytes).into();
        let mut hash20 = [0u8; 20];
        hash20.copy_from_slice(&v2_hash[..20]);
        let stored_bytes = concat_v2_hashes(&layer);
        let meta =
            crate::metainfo::from_info_bytes_with_layers(&info_bytes, &[], &[(root, stored_bytes)])
                .expect("v2 元数据应合法");
        let (addr, stats) = spawn_mock_seeder(
            meta,
            Arc::new(data.clone()),
            MockBehavior {
                metadata: Some(info_bytes),
                hash_layers: vec![(root, 1, full)],
                ..MockBehavior::default()
            },
        )
        .await;
        let link = crate::magnet::MagnetLink {
            info_hash: hash20,
            info_hash_v2: Some(v2_hash),
            v2_only: true,
            display_name: None,
            trackers: Vec::new(),
        };
        let mut options = crate::magnet::MagnetOptions::new([0x44u8; 20]);
        options.connect_timeout = Duration::from_secs(2);
        options.handshake_timeout = Duration::from_secs(2);
        options.request_timeout = Duration::from_millis(800);
        options.extra_peers = vec![addr];
        let resolved = tokio::time::timeout(
            Duration::from_secs(5),
            crate::magnet::resolve_metadata(&link, &options),
        )
        .await
        .expect("解析超时")
        .expect("v2 magnet 解析应成功");
        assert_eq!(
            resolved.metainfo.version,
            crate::metainfo::TorrentVersion::V2
        );
        assert_eq!(resolved.metainfo.piece_count, 3);
        assert_eq!(
            resolved.metainfo.v2.as_ref().expect("v2").piece_hashes,
            layer
        );
        let saved =
            crate::metainfo::from_bytes(&resolved.torrent_bytes).expect("保存的 torrent 应合法");
        assert_eq!(saved.version, crate::metainfo::TorrentVersion::V2);

        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let result = run_engine(resolved.metainfo, dir.path(), test_config(vec![addr]))
            .await
            .expect("v2 magnet 下载应成功");
        assert_eq!(result.downloaded_pieces, 3);
        assert_eq!(
            std::fs::read(dir.path().join("magv2.bin")).expect("读回失败"),
            data
        );
        let stats = stats.lock().expect("锁");
        assert!(stats.connections >= 2, "元数据连接与下载连接应分别建立");
    }

    #[tokio::test]
    async fn v2_web_seed_downloads_file_aligned_pieces() {
        let piece_length = 32768u32;
        let data = sample_data(5 * 16384);
        let mut meta = make_v2_single_metainfo("file.bin", piece_length, &data);
        let (url, _recorded) =
            spawn_web_seed_server(Arc::new(data.clone()), SeedMode::Normal).await;
        meta.url_list = vec![url];
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let result = run_engine(meta, dir.path(), test_config(Vec::new()))
            .await
            .expect("v2 web seed 下载应成功");
        assert_eq!(result.downloaded_pieces, 3);
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回失败"),
            data
        );
    }

    #[tokio::test]
    async fn seeding_v2_serves_pieces_and_responds_to_hash_request() {
        let piece_length = 32768u32;
        let data = sample_data(5 * 16384);
        let meta = make_v2_single_metainfo("file.bin", piece_length, &data);
        let root = crate::v2::file_root(&data).expect("root");
        let layer = crate::v2::piece_layer(&data, piece_length);
        let mut full_layer = layer.clone();
        let padded = full_layer.len().next_power_of_two();
        full_layer.resize(padded, crate::v2::zero_hash_at_height(1));
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        std::fs::write(dir.path().join("file.bin"), &data).expect("写入预置文件失败");
        let port = pick_free_port();
        let mut config = test_config(Vec::new());
        config.listen_port = Some(port);
        config.seed_after_complete = true;
        let engine = TorrentEngine::new(meta.clone(), dir.path(), config)
            .await
            .expect("创建引擎失败");
        let cancel = CancellationToken::new();
        let run_cancel = cancel.clone();
        let run_task = tokio::spawn(async move { engine.run(run_cancel).await });
        let addr: SocketAddr = ([127, 0, 0, 1], port).into();
        wait_port_ready(addr).await;

        // 1) 普通块请求：v2 单文件（piece 按文件对齐）可正常做种。
        let received = tokio::time::timeout(Duration::from_secs(5), leecher_download(addr, &meta))
            .await
            .expect("leecher 下载超时");
        assert_eq!(received, data);

        // 2) BEP 52 hash request：返回完整 piece 层（含零子树填充节点）。
        let mut stream = TcpStream::connect(addr).await.expect("连接做种端失败");
        let own_peer_id = [0x78u8; 20];
        stream
            .write_all(&Handshake::new(meta.info_hash, own_peer_id).encode())
            .await
            .expect("发送握手失败");
        stream.flush().await.expect("flush 失败");
        handshake::read_handshake(&mut stream, &meta.info_hash, &own_peer_id)
            .await
            .expect("读取握手失败");
        message::write_message(
            &mut stream,
            &Message::HashRequest {
                pieces_root: root,
                base_layer: 1,
                index: 0,
                length: 4,
                proof_layers: 0,
            },
        )
        .await
        .expect("发送 hash request 失败");
        let response = loop {
            let msg =
                tokio::time::timeout(Duration::from_secs(3), message::read_message(&mut stream))
                    .await
                    .expect("等待 hashes 超时")
                    .expect("读取消息失败");
            match msg {
                Message::Hashes {
                    hashes,
                    pieces_root,
                    base_layer,
                    index,
                    length,
                    proof_layers,
                } => {
                    assert_eq!(pieces_root, root);
                    assert_eq!((base_layer, index, length, proof_layers), (1, 0, 4, 0));
                    break hashes;
                }
                // 握手后的 bitfield / have / keepalive 等先到消息忽略。
                _ => continue,
            }
        };
        assert_eq!(response, concat_v2_hashes(&full_layer));
        // 不支持的请求（proof layers != 0）返回 hash reject。
        message::write_message(
            &mut stream,
            &Message::HashRequest {
                pieces_root: root,
                base_layer: 1,
                index: 0,
                length: 4,
                proof_layers: 1,
            },
        )
        .await
        .expect("发送 hash request 失败");
        let rejected = loop {
            let msg =
                tokio::time::timeout(Duration::from_secs(3), message::read_message(&mut stream))
                    .await
                    .expect("等待 hash reject 超时")
                    .expect("读取消息失败");
            match msg {
                Message::HashReject {
                    pieces_root,
                    proof_layers,
                    ..
                } => {
                    assert_eq!(pieces_root, root);
                    assert_eq!(proof_layers, 1);
                    break true;
                }
                _ => continue,
            }
        };
        assert!(rejected);

        cancel.cancel();
        let result = tokio::time::timeout(Duration::from_secs(5), run_task)
            .await
            .expect("做种退出超时")
            .expect("任务不应 panic");
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn v2_fastresume_skips_reverify_after_completion() {
        let data = sample_data(40000);
        let meta = make_v2_single_metainfo("file.bin", 16384, &data);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let (addr, _stats) = spawn_mock_seeder(
            meta.clone(),
            Arc::new(data.clone()),
            MockBehavior::default(),
        )
        .await;
        let first = run_engine(meta.clone(), dir.path(), test_config(vec![addr]))
            .await
            .expect("v2 首次下载应成功");
        assert_eq!(first.downloaded_pieces, 3);
        // 第二次无 peer：fastresume 命中则直接完成且不重校验。
        let second = run_engine(meta, dir.path(), test_config(Vec::new()))
            .await
            .expect("v2 fastresume 应直接完成");
        assert_eq!(second.resumed_pieces, 3);
        assert_eq!(second.downloaded_pieces, 0);
        assert_eq!(second.peers_used, 0);
    }

    // ---------- M24：MSE/PE 加密 ----------

    use crate::mse::{CryptoMode, EncryptionPolicy};

    #[derive(Debug, Default)]
    struct MseMockStats {
        connections: usize,
        modes: Vec<CryptoMode>,
        requests: Vec<(u32, u32, u32)>,
    }

    /// 启动要求 MSE 的 mock 做种端（响应方），支持 RC4 加密消息流与全 1 bitfield。
    async fn spawn_mse_mock_seeder(
        meta: Metainfo,
        data: Arc<Vec<u8>>,
        always_corrupt: bool,
    ) -> (SocketAddr, Arc<Mutex<MseMockStats>>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("绑定 MSE mock 做种端失败");
        let addr = listener.local_addr().expect("获取地址失败");
        let stats: Arc<Mutex<MseMockStats>> = Arc::new(Mutex::new(MseMockStats::default()));
        let stats_listener = Arc::clone(&stats);
        let meta = Arc::new(meta);
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let meta = Arc::clone(&meta);
                let data = Arc::clone(&data);
                let stats = Arc::clone(&stats_listener);
                tokio::spawn(async move {
                    let _ =
                        handle_mse_mock_connection(stream, meta, data, always_corrupt, stats).await;
                });
            }
        });
        (addr, stats)
    }

    async fn handle_mse_mock_connection(
        mut stream: TcpStream,
        meta: Arc<Metainfo>,
        data: Arc<Vec<u8>>,
        always_corrupt: bool,
        stats: Arc<Mutex<MseMockStats>>,
    ) -> Result<(), ()> {
        let peer_id = [0x99u8; 20];
        let own_handshake = Handshake::new(meta.info_hash, peer_id).encode();
        let negotiated =
            crate::mse::accept(&mut stream, &meta.info_hash, &own_handshake, &peer_id, &[])
                .await
                .map_err(|_| ())?;
        {
            let mut guard = stats.lock().expect("锁");
            guard.connections += 1;
            guard.modes.push(negotiated.mode);
        }
        let (read_half, write_half) = stream.into_split();
        let mut reader =
            crate::mse::Rc4Reader::new(read_half, negotiated.recv, negotiated.leftover);
        let mut writer = crate::mse::Rc4Writer::new(write_half, negotiated.send);
        let byte_len = Bitfield::byte_len(meta.piece_count);
        let mut bits = vec![0xFFu8; byte_len];
        if meta.piece_count % 8 != 0 {
            bits[byte_len - 1] = 0xFFu8 << (8 - meta.piece_count % 8);
        }
        message::write_message(&mut writer, &Message::Bitfield(bits))
            .await
            .map_err(|_| ())?;
        let behavior = MockBehavior {
            always_corrupt,
            ..MockBehavior::default()
        };
        let mut corrupted_done = false;
        loop {
            let Ok(msg) = message::read_message(&mut reader).await else {
                break;
            };
            match msg {
                Message::Interested => {
                    message::write_message(&mut writer, &Message::Unchoke)
                        .await
                        .map_err(|_| ())?;
                }
                Message::Request {
                    index,
                    begin,
                    length,
                } => {
                    stats
                        .lock()
                        .expect("锁")
                        .requests
                        .push((index, begin, length));
                    let piece = seeder_piece_message(
                        data.as_slice(),
                        &meta,
                        index,
                        begin,
                        length,
                        &mut corrupted_done,
                        &behavior,
                    );
                    message::write_message(&mut writer, &piece)
                        .await
                        .map_err(|_| ())?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// 作为加密 leecher 连接做种端，下载并组装 v1 单文件 torrent 的全部数据。
    async fn mse_leecher_download(
        addr: SocketAddr,
        meta: &Metainfo,
        policy: EncryptionPolicy,
    ) -> Result<Vec<u8>, String> {
        let mut stream = TcpStream::connect(addr)
            .await
            .map_err(|err| format!("连接失败：{err}"))?;
        let own_peer_id = [0x77u8; 20];
        let local_handshake = Handshake::new(meta.info_hash, own_peer_id).encode();
        let negotiated = crate::mse::initiate(
            &mut stream,
            &meta.info_hash,
            &local_handshake,
            &own_peer_id,
            policy,
        )
        .await
        .map_err(|err| format!("MSE 握手失败：{err}"))?;
        let (read_half, write_half) = stream.into_split();
        let mut reader =
            crate::mse::Rc4Reader::new(read_half, negotiated.recv, negotiated.leftover);
        let mut writer = crate::mse::Rc4Writer::new(write_half, negotiated.send);
        message::write_message(&mut writer, &Message::Interested)
            .await
            .map_err(|err| format!("发送 interested 失败：{err}"))?;
        loop {
            let msg =
                tokio::time::timeout(Duration::from_secs(3), message::read_message(&mut reader))
                    .await
                    .map_err(|_| "等待 unchoke 超时".to_string())?
                    .map_err(|err| format!("读取消息失败：{err}"))?;
            if matches!(msg, Message::Unchoke) {
                break;
            }
        }
        let mut requests = Vec::new();
        for index in 0..meta.piece_count {
            let plen = meta.piece_len(index);
            let mut begin = 0u32;
            while begin < plen {
                let length = (plen - begin).min(crate::BLOCK_SIZE);
                requests.push((index, begin, length));
                begin += length;
            }
        }
        for (index, begin, length) in &requests {
            message::write_message(
                &mut writer,
                &Message::Request {
                    index: *index,
                    begin: *begin,
                    length: *length,
                },
            )
            .await
            .map_err(|err| format!("发送 request 失败：{err}"))?;
        }
        let mut data = vec![0u8; meta.total_length as usize];
        let mut received = 0u64;
        while received < meta.total_length {
            let msg =
                tokio::time::timeout(Duration::from_secs(3), message::read_message(&mut reader))
                    .await
                    .map_err(|_| "等待 piece 超时".to_string())?
                    .map_err(|err| format!("读取消息失败：{err}"))?;
            if let Message::Piece {
                index,
                begin,
                block,
            } = msg
            {
                let offset = index as usize * meta.piece_length as usize + begin as usize;
                data[offset..offset + block.len()].copy_from_slice(&block);
                received += block.len() as u64;
            }
        }
        Ok(data)
    }

    #[tokio::test]
    async fn outbound_enabled_and_forced_use_mse_against_mse_peer() {
        for policy in [EncryptionPolicy::Enabled, EncryptionPolicy::Forced] {
            let data = sample_data(40000);
            let meta = make_metainfo(16384, &data);
            let (addr, stats) =
                spawn_mse_mock_seeder(meta.clone(), Arc::new(data.clone()), false).await;
            let dir = tempfile::tempdir().expect("创建临时目录失败");
            let mut config = test_config(vec![addr]);
            config.encryption = policy;
            let result = run_engine(meta, dir.path(), config)
                .await
                .expect("连接 MSE 对端应成功下载");
            assert_eq!(result.downloaded_pieces, 3);
            assert_eq!(
                std::fs::read(dir.path().join("file.bin")).expect("读回失败"),
                data
            );
            let guard = stats.lock().expect("锁");
            assert_eq!(guard.connections, 1, "policy={policy:?} 不应回退重连");
            assert_eq!(guard.modes, vec![CryptoMode::Rc4]);
            assert!(!guard.requests.is_empty());
        }
    }

    #[tokio::test]
    async fn outbound_enabled_falls_back_to_plaintext_peer() {
        let data = sample_data(40000);
        let meta = make_metainfo(16384, &data);
        let (addr, stats) = spawn_mock_seeder(
            meta.clone(),
            Arc::new(data.clone()),
            MockBehavior::default(),
        )
        .await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let mut config = test_config(vec![addr]);
        config.encryption = EncryptionPolicy::Enabled;
        let result = run_engine(meta, dir.path(), config)
            .await
            .expect("enabled 策略应回退明文完成下载");
        assert_eq!(result.downloaded_pieces, 3);
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回失败"),
            data
        );
        let guard = stats.lock().expect("锁");
        assert!(
            guard.connections >= 2,
            "第一次 MSE 尝试失败后应重连明文：{} 次连接",
            guard.connections
        );
        assert!(!guard.requests.is_empty());
    }

    #[tokio::test]
    async fn outbound_forced_rejects_plaintext_peer_without_fallback() {
        let data = sample_data(40000);
        let meta = make_metainfo(16384, &data);
        let (addr, stats) =
            spawn_mock_seeder(meta.clone(), Arc::new(data), MockBehavior::default()).await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let mut config = test_config(vec![addr]);
        config.encryption = EncryptionPolicy::Forced;
        config.max_connect_failures = 1;
        let result = run_engine(meta, dir.path(), config).await;
        assert!(
            matches!(result, Err(EngineError::NoPeers)),
            "forced 策略对明文对端应失败，实际：{result:?}"
        );
        let guard = stats.lock().expect("锁");
        assert_eq!(guard.connections, 1, "forced 策略不得回退重连明文");
        assert!(guard.requests.is_empty(), "不应进入明文下载阶段");
    }

    #[tokio::test]
    async fn inbound_accepts_plaintext_and_mse_leechers() {
        let data = sample_data(40000);
        let meta = make_metainfo(16384, &data);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        std::fs::write(dir.path().join("file.bin"), &data).expect("写入预置文件失败");
        let port = pick_free_port();
        let mut config = test_config(Vec::new());
        config.listen_port = Some(port);
        config.seed_after_complete = true;
        let engine = TorrentEngine::new(meta.clone(), dir.path(), config)
            .await
            .expect("创建引擎失败");
        let cancel = CancellationToken::new();
        let run_cancel = cancel.clone();
        let run_task = tokio::spawn(async move { engine.run(run_cancel).await });
        let addr: SocketAddr = ([127, 0, 0, 1], port).into();
        wait_port_ready(addr).await;

        // 明文 leecher。
        let plain = tokio::time::timeout(Duration::from_secs(5), leecher_download(addr, &meta))
            .await
            .expect("明文 leecher 超时");
        assert_eq!(plain, data);

        // MSE 加密 leecher（enabled 与 forced 两种发起策略都应被入站接受）。
        for policy in [EncryptionPolicy::Enabled, EncryptionPolicy::Forced] {
            let received = tokio::time::timeout(
                Duration::from_secs(5),
                mse_leecher_download(addr, &meta, policy),
            )
            .await
            .expect("MSE leecher 超时")
            .expect("MSE leecher 应下载成功");
            assert_eq!(received, data, "policy={policy:?}");
        }

        // 错误 info_hash 的 MSE 连接应被拒绝（解出 req2 哈希不匹配）。
        let mut other = meta.clone();
        other.info_hash[0] ^= 0xFF;
        let bad = tokio::time::timeout(
            Duration::from_secs(5),
            mse_leecher_download(addr, &other, EncryptionPolicy::Enabled),
        )
        .await
        .expect("错误 info_hash 连接不应挂起");
        assert!(bad.is_err(), "错误 info_hash 的 MSE 握手应失败");

        cancel.cancel();
        let result = tokio::time::timeout(Duration::from_secs(5), run_task)
            .await
            .expect("做种退出超时")
            .expect("任务不应 panic");
        assert!(result.is_ok());
    }

    // ---------- M25：uTP（BEP 29） ----------

    fn utp_test_config() -> crate::utp::UtpConfig {
        crate::utp::UtpConfig {
            initial_rto: Duration::from_millis(20),
            min_rto: Duration::from_millis(10),
            max_rto: Duration::from_millis(200),
            connect_timeout: Duration::from_millis(300),
            max_payload: 1000,
            initial_cwnd: 4000,
        }
    }

    #[tokio::test]
    async fn utp_loopback_download_plaintext_and_forced_mse() {
        let data = sample_data(40_000);
        let meta = make_metainfo(16384, &data);
        let seed_dir = tempfile::tempdir().expect("创建种子目录失败");
        std::fs::write(seed_dir.path().join("file.bin"), &data).expect("写入预置文件失败");
        let utp_port = pick_free_udp_port();
        let mut seed_config = test_config(Vec::new());
        // 不监听 TCP：只有 uTP 可连，确保下载确实走 uTP。
        seed_config.listen_port = None;
        seed_config.peer_id = [0x51; 20];
        seed_config.seed_after_complete = true;
        seed_config.utp_enabled = true;
        seed_config.utp_port = Some(utp_port);
        seed_config.utp_config = utp_test_config();
        let seeder = TorrentEngine::new(meta.clone(), seed_dir.path(), seed_config)
            .await
            .expect("创建 uTP 做种引擎失败");
        let seed_cancel = CancellationToken::new();
        let seed_task_cancel = seed_cancel.clone();
        let seed_task = tokio::spawn(async move { seeder.run(seed_task_cancel).await });
        // 等待 uTP 端点绑定完成（本地回环，SYN 重传也会兜底）。
        tokio::time::sleep(Duration::from_millis(80)).await;

        let peer_addr: SocketAddr = ([127, 0, 0, 1], utp_port).into();
        for policy in [EncryptionPolicy::Disabled, EncryptionPolicy::Forced] {
            let leech_dir = tempfile::tempdir().expect("创建下载目录失败");
            let mut leech_config = test_config(vec![peer_addr]);
            leech_config.utp_enabled = true;
            leech_config.utp_config = utp_test_config();
            leech_config.encryption = policy;
            let result = tokio::time::timeout(
                Duration::from_secs(10),
                run_engine(meta.clone(), leech_dir.path(), leech_config),
            )
            .await
            .unwrap_or_else(|_| panic!("policy={policy:?} uTP 下载超时"))
            .unwrap_or_else(|err| panic!("policy={policy:?} uTP 下载失败：{err:?}"));
            assert_eq!(result.downloaded_pieces, 3);
            assert_eq!(
                std::fs::read(leech_dir.path().join("file.bin")).expect("读回文件失败"),
                data,
                "policy={policy:?}"
            );
        }

        seed_cancel.cancel();
        let result = tokio::time::timeout(Duration::from_secs(5), seed_task)
            .await
            .expect("做种退出超时")
            .expect("做种任务不应 panic");
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn utp_connect_falls_back_to_tcp_peer() {
        let data = sample_data(40_000);
        let meta = make_metainfo(16384, &data);
        let (tcp_addr, stats) = spawn_mock_seeder(
            meta.clone(),
            Arc::new(data.clone()),
            MockBehavior::default(),
        )
        .await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let mut config = test_config(vec![tcp_addr]);
        config.utp_enabled = true;
        config.utp_config = utp_test_config();
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            run_engine(meta, dir.path(), config),
        )
        .await
        .expect("uTP 失败回退 TCP 下载超时")
        .expect("uTP 无响应对端时应回退 TCP 完成下载");
        assert_eq!(result.downloaded_pieces, 3);
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回文件失败"),
            data
        );
        assert!(!stats.lock().expect("锁").requests.is_empty());
    }

    // ---------- M26：大种 / 高并发 / soak（ignored 手动压测） ----------

    /// 采样当前进程的常驻内存（RSS，字节）；不支持的平台或采样失败返回 `None`。
    fn sample_rss_bytes() -> Option<u64> {
        #[cfg(target_os = "linux")]
        {
            let status = std::fs::read_to_string("/proc/self/status").ok()?;
            for line in status.lines() {
                if let Some(rest) = line.strip_prefix("VmRSS:") {
                    let kb: u64 = rest.split_whitespace().next()?.parse().ok()?;
                    return Some(kb * 1024);
                }
            }
            None
        }
        #[cfg(target_os = "windows")]
        {
            let script = format!("(Get-Process -Id {}).WorkingSet64", std::process::id());
            let output = std::process::Command::new("powershell")
                .args(["-NoProfile", "-Command", script.as_str()])
                .output()
                .ok()?;
            if !output.status.success() {
                return None;
            }
            String::from_utf8_lossy(&output.stdout).trim().parse().ok()
        }
        #[cfg(not(any(target_os = "linux", target_os = "windows")))]
        {
            None
        }
    }

    #[tokio::test]
    #[ignore = "压测：手动运行（cargo test -p btd-core --release soak -- --ignored --nocapture --test-threads=1）"]
    async fn soak_large_torrent_download() {
        // 大种：32 MiB / 16 KiB piece = 2048 piece 单文件，本地 mock 做种端完整下载。
        let data = sample_data(32 * 1024 * 1024);
        let meta = make_metainfo(16384, &data);
        assert_eq!(meta.piece_count, 2048);
        let (addr, stats) = spawn_mock_seeder(
            meta.clone(),
            Arc::new(data.clone()),
            MockBehavior::default(),
        )
        .await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let started = Instant::now();
        let engine = TorrentEngine::new(meta, dir.path(), test_config(vec![addr]))
            .await
            .expect("创建引擎失败");
        let result = tokio::time::timeout(
            Duration::from_secs(180),
            engine.run(CancellationToken::new()),
        )
        .await
        .expect("大种下载超时")
        .expect("大种下载失败");
        let elapsed = started.elapsed();
        assert_eq!(result.downloaded_pieces, 2048);
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回文件失败"),
            data
        );
        let requests = stats.lock().expect("锁").requests.len();
        eprintln!(
            "soak_large_torrent_download: 32 MiB / 2048 piece，请求 {requests} 次，耗时 {:.2}s，{:.1} MiB/s",
            elapsed.as_secs_f64(),
            32.0 / elapsed.as_secs_f64().max(0.001)
        );
    }

    #[tokio::test]
    #[ignore = "压测：手动运行（cargo test -p btd-core --release soak -- --ignored --nocapture --test-threads=1）"]
    async fn soak_many_peers_concurrent_download() {
        // 高并发：16 MiB / 16 KiB piece = 1024 piece，8 个 mock 做种端同时供片。
        let data = sample_data(16 * 1024 * 1024);
        let meta = make_metainfo(16384, &data);
        assert_eq!(meta.piece_count, 1024);
        let shared = Arc::new(data.clone());
        let mut addrs = Vec::new();
        let mut stats = Vec::new();
        for _ in 0..8 {
            let (addr, stat) =
                spawn_mock_seeder(meta.clone(), Arc::clone(&shared), MockBehavior::default()).await;
            addrs.push(addr);
            stats.push(stat);
        }
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let started = Instant::now();
        let engine = TorrentEngine::new(meta, dir.path(), test_config(addrs))
            .await
            .expect("创建引擎失败");
        let result = tokio::time::timeout(
            Duration::from_secs(180),
            engine.run(CancellationToken::new()),
        )
        .await
        .expect("高并发下载超时")
        .expect("高并发下载失败");
        let elapsed = started.elapsed();
        assert_eq!(result.downloaded_pieces, 1024);
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回文件失败"),
            data
        );
        let total_requests: usize = stats
            .iter()
            .map(|stat| stat.lock().expect("锁").requests.len())
            .sum();
        let used_seeders = stats
            .iter()
            .filter(|stat| stat.lock().expect("锁").connections > 0)
            .count();
        assert!(
            total_requests >= 1024,
            "所有块都应被请求过（实际 {total_requests}）"
        );
        assert!(
            used_seeders >= 2,
            "应并发使用多个做种端（实际 {used_seeders} 个）"
        );
        eprintln!(
            "soak_many_peers_concurrent_download: 16 MiB / 1024 piece / 8 peers，使用 {used_seeders} 个做种端，请求 {total_requests} 次，耗时 {:.2}s",
            elapsed.as_secs_f64()
        );
    }

    #[tokio::test]
    #[ignore = "soak：手动运行（cargo test -p btd-core --release soak -- --ignored --nocapture --test-threads=1）"]
    async fn soak_repeated_sessions_bounded_memory() {
        // 长时压测：循环创建/下载/删除小 torrent（每轮 2 个并发会话），周期采样进程 RSS；
        // 断言稳态后无持续增长（末段峰值 ≤ 前段峰值 + 32 MiB）。时长由 BTD_SOAK_SECONDS 控制。
        let seconds: u64 = std::env::var("BTD_SOAK_SECONDS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(30);
        let data = sample_data(1024 * 1024); // 1 MiB / 16 KiB piece = 64 piece
        let meta = make_metainfo(16384, &data);
        assert_eq!(meta.piece_count, 64);
        let shared = Arc::new(data);
        let (addr, stats) =
            spawn_mock_seeder(meta.clone(), Arc::clone(&shared), MockBehavior::default()).await;
        let started = Instant::now();
        let deadline = started + Duration::from_secs(seconds);
        let mut rounds = 0u64;
        let mut rss_samples: Vec<(Duration, u64)> = Vec::new();
        let mut next_rss = Instant::now();
        while Instant::now() < deadline {
            let dir_a = tempfile::tempdir().expect("创建临时目录失败");
            let dir_b = tempfile::tempdir().expect("创建临时目录失败");
            let (result_a, result_b) = tokio::join!(
                run_engine(meta.clone(), dir_a.path(), test_config(vec![addr])),
                run_engine(meta.clone(), dir_b.path(), test_config(vec![addr])),
            );
            result_a.expect("并发会话 A 失败");
            result_b.expect("并发会话 B 失败");
            assert_eq!(
                std::fs::read(dir_a.path().join("file.bin")).expect("读回 A 失败"),
                *shared
            );
            assert_eq!(
                std::fs::read(dir_b.path().join("file.bin")).expect("读回 B 失败"),
                *shared
            );
            // 清空 mock 做种端的请求/have 统计：统计 Vec 会随连接数无限增长，属于测试夹具
            // 自身的累积而非被测引擎（clear 保留容量复用，避免干扰 RSS 观测）。
            {
                let mut guard = stats.lock().expect("锁");
                guard.requests.clear();
                guard.haves.clear();
            }
            rounds += 1;
            if Instant::now() >= next_rss {
                if let Some(rss) = sample_rss_bytes() {
                    rss_samples.push((started.elapsed(), rss));
                }
                next_rss = Instant::now() + Duration::from_secs(2);
            }
        }
        let mib = |bytes: u64| bytes as f64 / (1024.0 * 1024.0);
        eprintln!(
            "soak_repeated_sessions_bounded_memory: 时长 {seconds}s，完成 {rounds} 轮（每轮 2 个并发会话），RSS 采样 {} 次",
            rss_samples.len()
        );
        for (elapsed, rss) in &rss_samples {
            eprintln!("  t={:.1}s RSS={:.1} MiB", elapsed.as_secs_f64(), mib(*rss));
        }
        assert!(rounds > 0, "至少应完成一轮");
        if rss_samples.len() >= 4 {
            // 跳过前 30% 的启动/预热抖动，比较前段峰值与末段峰值。
            let head_end = (rss_samples.len() * 3 / 10).max(1);
            let tail_start = rss_samples.len() * 7 / 10;
            let baseline = rss_samples[..head_end]
                .iter()
                .map(|(_, rss)| *rss)
                .max()
                .unwrap_or(0);
            let tail_max = rss_samples[tail_start..]
                .iter()
                .map(|(_, rss)| *rss)
                .max()
                .unwrap_or(0);
            let allowed = baseline + 32 * 1024 * 1024;
            assert!(
                tail_max <= allowed,
                "稳态后 RSS 持续增长：前段峰值 {:.1} MiB，末段峰值 {:.1} MiB",
                mib(baseline),
                mib(tail_max)
            );
        }
    }

    // ---------- M28：peer 连接统计（peer_snapshots） ----------

    /// 轮询等待满足条件的 peer 快照（最多 5 秒）；超时返回 `None`。
    async fn wait_for_snapshot(
        progress: &Progress,
        mut matches: impl FnMut(&crate::peer::stats::PeerSnapshot) -> bool,
    ) -> Option<crate::peer::stats::PeerSnapshot> {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(snapshot) = progress
                .peer_snapshots()
                .into_iter()
                .find(|snapshot| matches(snapshot))
            {
                return Some(snapshot);
            }
            if Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn peer_snapshots_track_outbound_download_and_clear_on_disconnect() {
        use crate::peer::stats::{PeerDirection, PeerTransport};
        let data = sample_data(40000); // 3 个 piece
        let meta = make_metainfo(16384, &data);
        let (addr, _stats) = spawn_mock_seeder(
            meta.clone(),
            Arc::new(data.clone()),
            MockBehavior {
                response_delay: Duration::from_millis(40),
                ..MockBehavior::default()
            },
        )
        .await;
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let engine = TorrentEngine::new(meta, dir.path(), test_config(vec![addr]))
            .await
            .expect("创建引擎失败");
        let progress = engine.progress();
        let run_task = tokio::spawn(async move { engine.run(CancellationToken::new()).await });

        let snapshot = wait_for_snapshot(&progress, |snapshot| snapshot.down_bytes > 0)
            .await
            .expect("应观察到出站 peer 的下载块计数");
        assert_eq!(snapshot.addr, addr);
        assert_eq!(snapshot.direction, PeerDirection::Outbound);
        assert_eq!(snapshot.transport, PeerTransport::Tcp);
        assert!(!snapshot.encrypted, "明文连接不应标记为加密");
        assert_eq!(snapshot.up_bytes, 0, "出站连接不统计上传块");

        let result = tokio::time::timeout(Duration::from_secs(10), run_task)
            .await
            .expect("下载超时")
            .expect("任务不应 panic")
            .expect("下载应成功");
        assert_eq!(result.downloaded_pieces, 3);
        // 连接断开（任务结束）后句柄 drop 注销：轮询等待快照清空。
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline && !progress.peer_snapshots().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(progress.peer_snapshots().is_empty(), "连接断开后快照应清空");
    }

    #[tokio::test]
    async fn peer_snapshots_track_inbound_seeder_connection_and_up_bytes() {
        use crate::peer::stats::{PeerDirection, PeerTransport};
        let data = sample_data(40000);
        let meta = make_metainfo(16384, &data);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        std::fs::write(dir.path().join("file.bin"), &data).expect("写入预置文件失败");
        let port = pick_free_port();
        let mut config = test_config(Vec::new());
        config.listen_port = Some(port);
        config.seed_after_complete = true;
        let engine = TorrentEngine::new(meta.clone(), dir.path(), config)
            .await
            .expect("创建引擎失败");
        let progress = engine.progress();
        let cancel = CancellationToken::new();
        let run_cancel = cancel.clone();
        let run_task = tokio::spawn(async move { engine.run(run_cancel).await });
        let addr: SocketAddr = ([127, 0, 0, 1], port).into();
        wait_port_ready(addr).await;

        let (close_tx, close_rx) = tokio::sync::oneshot::channel::<()>();
        let leecher_meta = meta.clone();
        let leecher = tokio::spawn(async move {
            let mut stream = TcpStream::connect(addr).await.expect("连接做种端失败");
            let own_peer_id = [0x77u8; 20];
            stream
                .write_all(&Handshake::new(leecher_meta.info_hash, own_peer_id).encode())
                .await
                .expect("发送握手失败");
            stream.flush().await.expect("flush 失败");
            handshake::read_handshake(&mut stream, &leecher_meta.info_hash, &own_peer_id)
                .await
                .expect("读取握手失败");
            message::write_message(&mut stream, &Message::Interested)
                .await
                .expect("发送 interested 失败");
            loop {
                let msg = tokio::time::timeout(
                    Duration::from_secs(3),
                    message::read_message(&mut stream),
                )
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
                let msg = tokio::time::timeout(
                    Duration::from_secs(3),
                    message::read_message(&mut stream),
                )
                .await
                .expect("等待 piece 超时")
                .expect("读取消息失败");
                if let Message::Piece { block, .. } = msg {
                    assert_eq!(block.len(), 16_384);
                    break;
                }
            }
            // 保持连接直到测试通知关闭。
            let _ = close_rx.await;
        });

        let snapshot = wait_for_snapshot(&progress, |snapshot| snapshot.up_bytes >= 16_384)
            .await
            .expect("应观察到入站 peer 的上传块计数");
        assert_eq!(snapshot.direction, PeerDirection::Inbound);
        assert_eq!(snapshot.transport, PeerTransport::Tcp);
        assert!(!snapshot.encrypted);
        assert_eq!(snapshot.down_bytes, 0, "入站做种连接不统计下载块");

        let _ = close_tx.send(());
        leecher.await.expect("leecher 任务不应 panic");
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline && !progress.peer_snapshots().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            progress.peer_snapshots().is_empty(),
            "入站连接关闭后快照应清空"
        );
        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(5), run_task)
            .await
            .expect("做种退出超时")
            .expect("任务不应 panic")
            .expect("做种取消应返回 Ok");
    }

    #[tokio::test]
    async fn peer_snapshots_mark_mse_encrypted_inbound_connection() {
        use crate::peer::stats::{PeerDirection, PeerTransport};
        let data = sample_data(40000);
        let meta = make_metainfo(16384, &data);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        std::fs::write(dir.path().join("file.bin"), &data).expect("写入预置文件失败");
        let port = pick_free_port();
        let mut config = test_config(Vec::new());
        config.listen_port = Some(port);
        config.seed_after_complete = true;
        let engine = TorrentEngine::new(meta.clone(), dir.path(), config)
            .await
            .expect("创建引擎失败");
        let progress = engine.progress();
        let cancel = CancellationToken::new();
        let run_cancel = cancel.clone();
        let run_task = tokio::spawn(async move { engine.run(run_cancel).await });
        let addr: SocketAddr = ([127, 0, 0, 1], port).into();
        wait_port_ready(addr).await;

        let mut stream = TcpStream::connect(addr).await.expect("连接做种端失败");
        let peer_id = [0x55u8; 20];
        let own_bytes = Handshake::new(meta.info_hash, peer_id).encode();
        crate::mse::initiate(
            &mut stream,
            &meta.info_hash,
            &own_bytes,
            &peer_id,
            crate::mse::EncryptionPolicy::Forced,
        )
        .await
        .expect("MSE 握手应成功");

        let snapshot = wait_for_snapshot(&progress, |snapshot| snapshot.encrypted)
            .await
            .expect("应观察到加密的入站 peer");
        assert_eq!(snapshot.direction, PeerDirection::Inbound);
        assert_eq!(snapshot.transport, PeerTransport::Tcp);
        assert!(snapshot.encrypted);

        drop(stream);
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline && !progress.peer_snapshots().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(progress.peer_snapshots().is_empty());
        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(5), run_task)
            .await
            .expect("做种退出超时")
            .expect("任务不应 panic")
            .expect("做种取消应返回 Ok");
    }

    #[tokio::test]
    async fn peer_snapshots_track_utp_outbound_connection() {
        use crate::peer::stats::{PeerDirection, PeerTransport};
        let data = sample_data(1000);
        let meta = make_metainfo(16384, &data);
        let endpoint = crate::utp::UtpEndpoint::bind_with_config(
            SocketAddr::from(([127, 0, 0, 1], 0)),
            utp_test_config(),
        )
        .await
        .expect("绑定 uTP 端点失败");
        let seeder_addr = endpoint.local_addr();
        let seeder_meta = meta.clone();
        let seeder = tokio::spawn(async move {
            let Ok(mut stream) = endpoint.accept().await else {
                return;
            };
            let mut handshake_bytes = [0u8; HANDSHAKE_LEN];
            if stream.read_exact(&mut handshake_bytes).await.is_err() {
                return;
            }
            let own = Handshake::new(seeder_meta.info_hash, [0x66u8; 20]).encode();
            if stream.write_all(&own).await.is_err() {
                return;
            }
            // 空 bitfield：不提供任何 piece，连接保持空闲以便断言快照。
            let bits = vec![0u8; Bitfield::byte_len(seeder_meta.piece_count)];
            if message::write_message(&mut stream, &Message::Bitfield(bits))
                .await
                .is_err()
            {
                return;
            }
            let mut discard = [0u8; 64];
            loop {
                match stream.read(&mut discard).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
        });

        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let mut config = test_config(vec![seeder_addr]);
        config.utp_enabled = true;
        config.utp_config = utp_test_config();
        let engine = TorrentEngine::new(meta, dir.path(), config)
            .await
            .expect("创建引擎失败");
        let progress = engine.progress();
        let cancel = CancellationToken::new();
        let run_cancel = cancel.clone();
        let run_task = tokio::spawn(async move { engine.run(run_cancel).await });

        let snapshot = wait_for_snapshot(&progress, |snapshot| {
            snapshot.transport == PeerTransport::Utp
        })
        .await
        .expect("应观察到 uTP 出站连接");
        assert_eq!(snapshot.addr, seeder_addr);
        assert_eq!(snapshot.direction, PeerDirection::Outbound);
        assert_eq!(snapshot.transport, PeerTransport::Utp);
        assert!(!snapshot.encrypted);

        cancel.cancel();
        let result = tokio::time::timeout(Duration::from_secs(5), run_task)
            .await
            .expect("退出超时")
            .expect("任务不应 panic");
        assert!(
            matches!(result, Err(EngineError::Cancelled)),
            "实际：{result:?}"
        );
        seeder.abort();
    }
}
