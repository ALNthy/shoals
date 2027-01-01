//! 下载引擎 `TorrentEngine`：把 tracker、多 peer 连接、[`PieceManager`] 与 [`Storage`] 组装成一次下载（M5）。
//!
//! 结构（`docs/plan.md` §3.3）：
//! - **主循环**（[`TorrentEngine::run`]）：驱动拨号（[`PeerManager`]）、处理 piece/peer/tracker 事件、
//!   响应取消令牌；
//! - **tracker 任务**：本轮 announce（`event=started`）→ 按 interval 周期 announce → 完成时
//!   `completed` → 结束时 `stopped`；全部 tracker 失败则报告并退出；
//! - **每连接一个 peer 任务**（`peer::conn::run_peer_task`）：握手、interested/unchoke、
//!   流水线（每 peer 在途 ≤ `pipeline_depth`，默认 8）、keepalive、空闲/请求超时、
//!   向 PieceManager 领任务并回传块；
//! - **PieceManager actor**：状态由 `PieceManager` 独占，经 mpsc 收命令；
//!   落盘走 `spawn_blocking`，成功后**落盘 → 标记拥有 → 广播 have**（顺序不可交换，§3.4）。
//!
//! 续传：`TorrentEngine::new` 会准备输出文件并对已有数据做整盘 SHA-1 重校验，重建已拥有位图；
//! 已拥有的 piece 不会再被下载；若全部已拥有，`run` 直接返回成功。
//!
//! 内存上界：同时在组装的 piece ≤ [`crate::piece::MAX_ACTIVE_PIECES`]（4）；
//! 每 peer 在途块 ≤ `pipeline_depth`（默认 8 ≤ 16）；单条消息 ≤ `MAX_MESSAGE_SIZE`（1 MiB）。
//!
//! 日志：core 只发出 `tracing` 事件（`info_hash`/`peer`/`piece` 字段），由 `btd` 初始化 subscriber。

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use sha1::{Digest, Sha1};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::metainfo::Metainfo;
use crate::peer::bitfield::Bitfield;
use crate::peer::manager::{
    INITIAL_BACKOFF, MAX_BACKOFF, MAX_BAD_SCORE, MAX_CONCURRENT_PEERS, MAX_CONNECT_FAILURES,
    PeerManager,
};
use crate::piece::{
    BlockOutcome, BlockRequest, CancelNotice, DEFAULT_LEASE_TIMEOUT, PeerId, PieceManager,
};
use crate::storage::{Storage, StorageError};
use crate::tracker::{self, AnnounceEvent, AnnounceParams};
use crate::{
    CONNECT_TIMEOUT, HANDSHAKE_TIMEOUT, KEEPALIVE_INTERVAL, MESSAGE_IDLE_TIMEOUT, REQUEST_TIMEOUT,
};

/// 单个 peer 的在途块上限（流水线深度；`docs/plan.md` §3.3 要求每 peer 在途块 ≤ 16、流水线 8–16）。
pub const PIPELINE_DEPTH: usize = 8;

/// 连续块请求超时次数上限：达到即断开该 peer（避免对无响应 peer 无限重发请求）。
pub const MAX_CONSECUTIVE_TIMEOUTS: u32 = 5;

/// 引擎配置（默认值来自 `docs/plan.md` §3.3 常量；测试可缩短各类超时）。
#[derive(Debug, Clone)]
pub struct EngineConfig {
    /// 本端 peer_id。
    pub peer_id: [u8; 20],
    /// 额外的候选 peer（CLI `--peer`），与 tracker 返回的候选合并。
    pub extra_peers: Vec<SocketAddr>,
    /// announce 时声称的监听端口（M5 无入站，仅上报）。
    pub listen_port: u16,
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
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            peer_id: [0u8; 20],
            extra_peers: Vec::new(),
            listen_port: tracker::DEFAULT_PORT,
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
        }
    }
}

/// 下载进度的共享原子计数（可被 CLI/UI 并发读取）。
#[derive(Debug, Default)]
pub struct Progress {
    pieces_total: AtomicU32,
    pieces_done: AtomicU32,
    downloaded_bytes: AtomicU64,
    received_bytes: AtomicU64,
    peers_connected: AtomicUsize,
}

impl Progress {
    /// piece 总数。
    pub fn pieces_total(&self) -> u32 {
        self.pieces_total.load(Ordering::Relaxed)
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

    /// 当前已连接的 peer 数。
    pub fn peers_connected(&self) -> usize {
        self.peers_connected.load(Ordering::Relaxed)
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
}

impl TorrentEngine {
    /// 创建引擎：准备输出文件并**重校验已有数据**重建已拥有位图（续传）。
    ///
    /// 重校验在阻塞线程池（`spawn_blocking`）中进行，不阻塞异步运行时。
    ///
    /// # 错误
    /// - 准备输出目录/文件失败：[`EngineError::Storage`]；
    /// - 读取或校验已有数据失败：[`EngineError::Storage`]；
    /// - 阻塞任务异常终止：[`EngineError::Internal`]。
    pub async fn new(
        metainfo: Metainfo,
        out_dir: &Path,
        config: EngineConfig,
    ) -> Result<Self, EngineError> {
        let storage = Arc::new(Storage::prepare(out_dir, &metainfo)?);
        let metainfo = Arc::new(metainfo);
        let storage_for_verify = Arc::clone(&storage);
        let metainfo_for_verify = Arc::clone(&metainfo);
        let initial_owned = tokio::task::spawn_blocking(move || {
            verify_existing(&metainfo_for_verify, &storage_for_verify)
        })
        .await
        .map_err(|err| EngineError::Internal(format!("重校验任务异常终止：{err}")))??;

        let resumed_pieces = initial_owned.count();
        let initial_owned_bytes = owned_bytes(&metainfo, &initial_owned);
        let progress = Arc::new(Progress {
            pieces_total: AtomicU32::new(metainfo.piece_count),
            pieces_done: AtomicU32::new(resumed_pieces),
            downloaded_bytes: AtomicU64::new(initial_owned_bytes),
            received_bytes: AtomicU64::new(0),
            peers_connected: AtomicUsize::new(0),
        });
        Ok(Self {
            metainfo,
            storage,
            config,
            progress,
            initial_owned,
            resumed_pieces,
        })
    }

    /// 共享进度计数（可在 `run` 期间并发读取，用于进度显示/统计）。
    pub fn progress(&self) -> Arc<Progress> {
        Arc::clone(&self.progress)
    }

    /// 运行下载直到完成、出错或被 `cancel` 取消。
    ///
    /// - 启动时如果全部 piece 已拥有（续传完整），直接返回成功，不进行任何网络活动；
    /// - tracker（若有）在开始时 announce `event=started`，按 interval 周期 announce，
    ///   完成时 announce `completed`，结束时 announce `stopped`；
    /// - 全部 tracker 失败且没有可用候选时返回 [`EngineError::NoPeers`]，不会挂起；
    /// - 被取消（或出错）时向所有 peer 发送断开指令并尽力 announce `stopped`，
    ///   已落盘的 piece 保留，下一次 `new` 会重校验并跳过它们（续传）。
    pub async fn run(&self, cancel: CancellationToken) -> Result<DownloadStats, EngineError> {
        if self.initial_owned.count() == self.metainfo.piece_count {
            return Ok(DownloadStats {
                total_bytes: self.metainfo.total_length,
                pieces: self.metainfo.piece_count,
                resumed_pieces: self.resumed_pieces,
                downloaded_pieces: 0,
                peers_used: 0,
            });
        }
        let info_hash_hex = hex::encode(self.metainfo.info_hash);
        tracing::info!(
            info_hash = %info_hash_hex,
            pieces = self.metainfo.piece_count,
            resumed = self.resumed_pieces,
            "开始下载"
        );

        // ---- 通道与任务 ----
        let (piece_cmd_tx, piece_cmd_rx) = mpsc::channel::<PieceCommand>(256);
        let (piece_event_tx, mut piece_event_rx) = mpsc::unbounded_channel::<PieceEvent>();
        let (have_tx, _) = broadcast::channel::<u32>(1024);
        let (peer_event_tx, mut peer_event_rx) = mpsc::unbounded_channel::<PeerEvent>();
        let (tracker_event_tx, mut tracker_event_rx) = mpsc::unbounded_channel::<TrackerEvent>();

        let piece_manager = PieceManager::new(
            &self.metainfo,
            self.initial_owned.clone(),
            self.config.lease_timeout,
        );
        let actor_handle = tokio::spawn(piece_actor(
            piece_manager,
            piece_cmd_rx,
            Arc::clone(&self.storage),
            have_tx.clone(),
            piece_event_tx,
            Arc::clone(&self.progress),
            info_hash_hex.clone(),
            self.config.lease_check_interval,
        ));

        // tracker 任务（有 tracker 时才启动）。
        let trackers = self.metainfo.trackers.clone();
        let mut tracker_alive = !trackers.is_empty();
        let mut tracker_cmd_tx: Option<mpsc::Sender<TrackerCommand>> = None;
        let mut tracker_handle: Option<tokio::task::JoinHandle<()>> = None;
        if tracker_alive {
            let (cmd_tx, cmd_rx) = mpsc::channel::<TrackerCommand>(4);
            let mut params = AnnounceParams::new(
                self.metainfo.info_hash,
                self.config.peer_id,
                self.metainfo
                    .total_length
                    .saturating_sub(self.progress.downloaded_bytes.load(Ordering::Relaxed)),
            );
            params.port = self.config.listen_port;
            params.numwant = self.config.numwant;
            let handle = tokio::spawn(tracker_task(
                trackers,
                params,
                self.config.announce_timeout,
                self.config.announce_interval_override,
                cmd_rx,
                tracker_event_tx,
            ));
            tracker_cmd_tx = Some(cmd_tx);
            tracker_handle = Some(handle);
        }

        // ---- 主循环状态 ----
        let mut manager = PeerManager::with_limits(
            self.config.max_concurrent_peers,
            self.config.max_bad_score,
            self.config.max_connect_failures,
            self.config.initial_backoff,
            self.config.max_backoff,
        );
        manager.add_peers(self.config.extra_peers.iter().copied());
        let mut peers: HashMap<PeerId, PeerRuntime> = HashMap::new();
        let mut next_peer_id: PeerId = 1;
        let mut peers_used: HashSet<SocketAddr> = HashSet::new();
        let mut ticker = tokio::time::interval(self.config.scheduler_tick);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        ticker.tick().await; // 第一次 tick 立即触发，先消费掉

        loop {
            // 有空余名额且候选可用时发起拨号（每个 peer 一个连接任务）。
            while let Some(addr) = manager.next_dial(Instant::now()) {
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
                tokio::spawn(async move {
                    crate::peer::conn::run_peer_task(
                        peer,
                        addr,
                        metainfo,
                        own_peer_id,
                        config,
                        piece_cmd_tx,
                        have_rx,
                        directive_rx,
                        event_tx,
                        cancel,
                    )
                    .await;
                });
            }

            // 没有任何连接、没有可再拨的候选、tracker 也不会再提供候选 → 失败返回，不挂起。
            if manager.active_count() == 0 && !manager.has_future_candidates() && !tracker_alive {
                shutdown_peers(&peers);
                stop_tracker(&mut tracker_cmd_tx, &mut tracker_handle, false).await;
                actor_handle.abort();
                return Err(EngineError::NoPeers);
            }

            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    shutdown_peers(&peers);
                    stop_tracker(&mut tracker_cmd_tx, &mut tracker_handle, false).await;
                    actor_handle.abort();
                    return Err(EngineError::Cancelled);
                }
                event = piece_event_rx.recv() => {
                    let Some(event) = event else {
                        shutdown_peers(&peers);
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
                                shutdown_peers(&peers);
                                stop_tracker(&mut tracker_cmd_tx, &mut tracker_handle, false).await;
                                return Err(EngineError::PieceFailed { index, attempts });
                            }
                        }
                        PieceEvent::Completed => {
                            shutdown_peers(&peers);
                            stop_tracker(&mut tracker_cmd_tx, &mut tracker_handle, true).await;
                            let pieces = self.metainfo.piece_count;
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
                            shutdown_peers(&peers);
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
                    }
                }
                event = tracker_event_rx.recv(), if tracker_alive => {
                    match event {
                        Some(TrackerEvent::Peers(new_peers)) => {
                            if !new_peers.is_empty() {
                                manager.add_peers(new_peers);
                            }
                        }
                        Some(TrackerEvent::AllFailed) | None => {
                            tracker_alive = false;
                        }
                    }
                }
                _ = ticker.tick() => {
                    // 仅用于驱动退避到期的重试拨号（下一轮循环顶部会拨号）。
                }
            }
        }
    }
}

/// 启动重校验：逐 piece 读取已有数据并比对 SHA-1，重建已拥有位图。
fn verify_existing(metainfo: &Metainfo, storage: &Storage) -> Result<Bitfield, EngineError> {
    let mut owned = Bitfield::empty(metainfo.piece_count);
    for index in 0..metainfo.piece_count {
        let data = storage.read_piece(index)?;
        let digest: [u8; 20] = Sha1::digest(&data).into();
        if metainfo.piece_hashes.get(index as usize) == Some(&digest) {
            owned.set(index);
        }
    }
    Ok(owned)
}

/// 已拥有 piece 的字节总数（用于初始化进度计数）。
fn owned_bytes(metainfo: &Metainfo, owned: &Bitfield) -> u64 {
    let mut total = 0u64;
    for index in 0..metainfo.piece_count {
        if owned.has(index) {
            let start = u64::from(index) * u64::from(metainfo.piece_length);
            let end = (start + u64::from(metainfo.piece_length)).min(metainfo.total_length);
            total += end - start;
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

/// PieceManager actor 任务：独占 `PieceManager` 状态，串行处理命令。
#[allow(clippy::too_many_arguments)]
async fn piece_actor(
    mut pm: PieceManager,
    mut cmd_rx: mpsc::Receiver<PieceCommand>,
    storage: Arc<Storage>,
    have_tx: broadcast::Sender<u32>,
    event_tx: mpsc::UnboundedSender<PieceEvent>,
    progress: Arc<Progress>,
    info_hash_hex: String,
    lease_check_interval: Duration,
) {
    let mut lease_tick = tokio::time::interval(lease_check_interval);
    lease_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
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
                                let piece_bytes = data.len() as u64;
                                // 落盘（阻塞 I/O 走 spawn_blocking）→ 标记拥有 → 广播 have（顺序不可交换，plan §3.4）。
                                let storage_handle = Arc::clone(&storage);
                                let write_result = tokio::task::spawn_blocking(move || {
                                    storage_handle.write_piece(index, &data)
                                })
                                .await;
                                match write_result {
                                    Ok(Ok(())) => {}
                                    Ok(Err(err)) => {
                                        let _ = event_tx.send(PieceEvent::Fatal(format!(
                                            "写入 piece {index} 失败：{err}"
                                        )));
                                        return;
                                    }
                                    Err(err) => {
                                        let _ = event_tx.send(PieceEvent::Fatal(format!(
                                            "存储任务异常终止：{err}"
                                        )));
                                        return;
                                    }
                                }
                                pm.mark_owned(index);
                                let _ = have_tx.send(index);
                                progress.pieces_done.fetch_add(1, Ordering::Relaxed);
                                progress.downloaded_bytes.fetch_add(piece_bytes, Ordering::Relaxed);
                                tracing::debug!(info_hash = %info_hash_hex, piece = index, "piece 校验通过并已落盘");
                                let _ = event_tx.send(PieceEvent::PieceVerified { index });
                                if pm.is_complete() {
                                    let _ = event_tx.send(PieceEvent::Completed);
                                    return;
                                }
                            }
                            BlockOutcome::PieceFailed { index, attempts, exhausted, cancels } => {
                                if !cancels.is_empty() {
                                    let _ = event_tx.send(PieceEvent::Cancels(cancels));
                                }
                                tracing::debug!(info_hash = %info_hash_hex, piece = index, peer, attempts, "piece 校验失败，已重置重试");
                                let _ = event_tx.send(PieceEvent::PieceFailed { index, peer, attempts, exhausted });
                                if exhausted {
                                    return;
                                }
                            }
                        }
                    }
                    PieceCommand::BlockTimeout { peer, request } => pm.on_block_timeout(peer, request),
                }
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

/// 对全部 tracker 并发 announce 一轮，返回（去重后的 peers、是否有 tracker 成功、最小 interval）。
async fn announce_round(
    client: &reqwest::Client,
    trackers: &[String],
    params: &AnnounceParams,
    timeout: Duration,
) -> (Vec<SocketAddr>, bool, Option<u64>) {
    let mut set = tokio::task::JoinSet::new();
    for url in trackers {
        let client = client.clone();
        let url = url.clone();
        let params = params.clone();
        set.spawn(async move { tracker::announce(&client, &url, &params, timeout).await });
    }
    let mut peers: Vec<SocketAddr> = Vec::new();
    let mut seen: HashSet<SocketAddr> = HashSet::new();
    let mut any_ok = false;
    let mut min_interval: Option<u64> = None;
    while let Some(joined) = set.join_next().await {
        match joined {
            Ok(Ok(response)) => {
                any_ok = true;
                min_interval = Some(match min_interval {
                    Some(current) => current.min(response.interval),
                    None => response.interval,
                });
                for peer in response.peers {
                    if seen.insert(peer) {
                        peers.push(peer);
                    }
                }
            }
            Ok(Err(err)) => tracing::debug!(error = %err, "tracker announce 失败"),
            Err(err) => tracing::debug!(error = %err, "tracker announce 任务异常终止"),
        }
    }
    (peers, any_ok, min_interval)
}

/// tracker 任务：started → 周期 announce →（可选）completed → stopped。
async fn tracker_task(
    trackers: Vec<String>,
    mut params: AnnounceParams,
    announce_timeout: Duration,
    interval_override: Option<Duration>,
    mut cmd_rx: mpsc::Receiver<TrackerCommand>,
    event_tx: mpsc::UnboundedSender<TrackerEvent>,
) {
    let Ok(client) = tracker::build_http_client(tracker::CONNECT_TIMEOUT) else {
        let _ = event_tx.send(TrackerEvent::AllFailed);
        return;
    };

    // 首轮：event=started。
    params.event = Some(AnnounceEvent::Started);
    let (peers, any_ok, min_interval) =
        announce_round(&client, &trackers, &params, announce_timeout).await;
    let _ = event_tx.send(TrackerEvent::Peers(peers));
    if !any_ok {
        let _ = event_tx.send(TrackerEvent::AllFailed);
        return;
    }
    let interval = interval_override
        .unwrap_or_else(|| Duration::from_secs(min_interval.unwrap_or(tracker::DEFAULT_INTERVAL)));

    // 周期 announce（不带 event），直到收到 Stop。
    let mut completed = false;
    loop {
        let sleep = tokio::time::sleep(interval);
        tokio::pin!(sleep);
        tokio::select! {
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(TrackerCommand::Stop { completed: done }) => {
                        completed = done;
                        break;
                    }
                    None => break,
                }
            }
            _ = &mut sleep => {
                params.event = None;
                let (peers, any_ok, _) =
                    announce_round(&client, &trackers, &params, announce_timeout).await;
                let _ = event_tx.send(TrackerEvent::Peers(peers));
                if !any_ok {
                    let _ = event_tx.send(TrackerEvent::AllFailed);
                    return;
                }
            }
        }
    }

    // 收尾：完成时先 completed，再 stopped（尽力而为，不向主循环报错）。
    if completed {
        params.event = Some(AnnounceEvent::Completed);
        let _ = announce_round(&client, &trackers, &params, announce_timeout).await;
    }
    params.event = Some(AnnounceEvent::Stopped);
    let _ = announce_round(&client, &trackers, &params, announce_timeout).await;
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
    use crate::peer::handshake::{HANDSHAKE_LEN, Handshake};
    use crate::peer::message::{self, Message};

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
            private: false,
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
            private: false,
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
    }

    /// 启动 mock 做种端（127.0.0.1:0；接受多次连接），返回地址与统计。
    async fn spawn_mock_seeder(
        meta: Metainfo,
        data: Arc<Vec<u8>>,
        behavior: MockBehavior,
    ) -> (SocketAddr, Arc<Mutex<MockStats>>) {
        let listener = TcpListener::bind("127.0.0.1:0")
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
        let own = Handshake::new(meta.info_hash, [0x99u8; 20]).encode();
        if stream.write_all(&own).await.is_err() {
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
                                meta.piece_length,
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
                            meta.piece_length,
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
    fn seeder_piece_message(
        data: &[u8],
        piece_length: u32,
        index: u32,
        begin: u32,
        length: u32,
        corrupted_done: &mut bool,
        behavior: &MockBehavior,
    ) -> Message {
        let start = index as usize * piece_length as usize + begin as usize;
        let end = (start + length as usize).min(data.len());
        let mut block = data
            .get(start..end)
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
        assert_eq!(
            std::fs::read(dir.path().join("a.txt")).expect("读回 a.txt 失败"),
            &data[..20000]
        );
        assert_eq!(
            std::fs::read(dir.path().join("sub").join("b.bin")).expect("读回 sub/b.bin 失败"),
            &data[20000..25000]
        );
        assert_eq!(
            std::fs::metadata(dir.path().join("empty.txt"))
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
}
