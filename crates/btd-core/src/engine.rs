//! 下载引擎：把 peer 连接、消息状态机、[`PieceManager`] 与 [`Storage`] 组装成一次下载（M4）。
//!
//! M4 范围：单 peer 下载（先支持单文件 torrent）。M5 将在此之上扩展为多 peer / 多文件 / 续传的
//! `TorrentEngine`。
//!
//! 流程（`docs/plan.md` §3.3）：
//! 连接 → 握手 → 发 interested → 收到 unchoke → 按流水线发 request →
//! 收 piece 块交给 [`PieceManager`] 组装 → SHA-1 通过 → `spawn_blocking` 落盘 →
//! 标记拥有 → 广播 have → 全部 piece 完成后返回。
//!
//! 不变量与边界：
//! - 每 peer 在途块 ≤ [`PIPELINE_DEPTH`]（8，满足 plan §3.3 的 8–16 与「在途块 ≤ 16」）；
//! - 同时在组装的 piece ≤ [`MAX_ACTIVE_PIECES`]（4，由 PieceManager 保证）；
//! - 只有 SHA-1 通过的 piece 才会落盘（写盘 → 标记 → have 的顺序不可交换，plan §3.4）；
//! - 所有网络等待都有超时：连接 [`DownloadParams::connect_timeout`]、握手 [`DownloadParams::handshake_timeout`]、
//!   消息空闲 [`DownloadParams::idle_timeout`]、块请求 [`DownloadParams::request_timeout`]、写消息同受请求超时约束；
//! - 连续 [`MAX_CONSECUTIVE_TIMEOUTS`] 次块请求超时判定对端无响应（`Stalled`），避免对不回应 peer 无限重试；
//! - 读消息在独立的 reader 任务中进行并经 mpsc 转发，主循环的 `select!` 不会取消半读中的读取而损坏流。

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep_until, timeout};

use crate::metainfo::Metainfo;
use crate::peer::bitfield::Bitfield;
use crate::peer::handshake::{self, Handshake, HandshakeError};
use crate::peer::message::{self, Message, MessageError};
use crate::piece::{BlockOutcome, BlockRequest, PieceManager};
use crate::storage::{Storage, StorageError};
use crate::{
    CONNECT_TIMEOUT, HANDSHAKE_TIMEOUT, KEEPALIVE_INTERVAL, MESSAGE_IDLE_TIMEOUT, REQUEST_TIMEOUT,
};

/// 单个 peer 的在途块上限（流水线深度）。
///
/// plan §3.3 要求「每 peer 在途块 ≤ 16」「流水线 8–16」，取 8。
pub const PIPELINE_DEPTH: usize = 8;

/// 连续块请求超时次数上限：达到即判定对端无响应并终止下载。
///
/// 收到任意有效块后计数清零；用于防止对「接受连接但不回应」的 peer 无限重发请求。
pub const MAX_CONSECUTIVE_TIMEOUTS: u32 = 5;

/// 单 peer 下载的参数与超时配置。
#[derive(Debug, Clone)]
pub struct DownloadParams {
    /// 对端地址。
    pub peer_addr: SocketAddr,
    /// 自己的 peer id（握手用）。
    pub peer_id: [u8; 20],
    /// TCP 连接超时。
    pub connect_timeout: Duration,
    /// 握手超时（发自己的握手 + 读对端握手合计）。
    pub handshake_timeout: Duration,
    /// 消息空闲超时：超过该时长未收到任何消息即认为连接失效。
    pub idle_timeout: Duration,
    /// keepalive 发送间隔。
    pub keepalive_interval: Duration,
    /// 单个块请求的超时；也用作发送消息的写超时。
    pub request_timeout: Duration,
}

impl DownloadParams {
    /// 用 `docs/plan.md` §3.3 的标准时间参数构造下载参数。
    pub fn new(peer_addr: SocketAddr, peer_id: [u8; 20]) -> Self {
        Self {
            peer_addr,
            peer_id,
            connect_timeout: CONNECT_TIMEOUT,
            handshake_timeout: HANDSHAKE_TIMEOUT,
            idle_timeout: MESSAGE_IDLE_TIMEOUT,
            keepalive_interval: KEEPALIVE_INTERVAL,
            request_timeout: REQUEST_TIMEOUT,
        }
    }
}

/// 下载完成的摘要。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadSummary {
    /// 实际使用的对端地址。
    pub peer_addr: SocketAddr,
    /// 下载的总字节数。
    pub total_bytes: u64,
    /// 完成的 piece 数量。
    pub pieces: u32,
}

/// 单 peer 下载的错误。
#[derive(Debug, thiserror::Error)]
pub enum DownloadError {
    /// TCP 连接失败。
    #[error("连接 {addr} 失败：{source}")]
    Connect {
        /// 目标地址。
        addr: SocketAddr,
        /// 底层 IO 错误。
        #[source]
        source: std::io::Error,
    },
    /// TCP 连接超时。
    #[error("连接 {addr} 超时")]
    ConnectTimeout {
        /// 目标地址。
        addr: SocketAddr,
    },
    /// 握手超时。
    #[error("握手超时")]
    HandshakeTimeout,
    /// 握手失败（协议错误、info_hash 不匹配、连接到自己、IO 等）。
    #[error("握手失败：{0}")]
    Handshake(#[from] HandshakeError),
    /// 消息层错误（含读取时的 IO 错误与协议错误）。
    #[error("消息错误：{0}")]
    Message(#[from] MessageError),
    /// 对端在消息边界处正常关闭了连接。
    #[error("对端关闭了连接")]
    PeerClosed,
    /// 对端发来的 bitfield 无效。
    #[error("bitfield 无效：{0}")]
    Bitfield(#[from] crate::peer::bitfield::BitfieldError),
    /// 发送消息超时。
    #[error("发送消息超时")]
    WriteTimeout,
    /// 消息空闲超时：超过配置时长未收到任何消息。
    #[error("消息空闲超时")]
    IdleTimeout,
    /// 连续多次块请求超时：对端无响应。
    #[error("对端无响应：连续 {count} 次块请求超时")]
    Stalled {
        /// 触发终止时的连续超时次数。
        count: u32,
    },
    /// 某个 piece 的校验失败次数达到上限。
    #[error("piece {index} 多次校验失败（已重试 {attempts} 次）")]
    PieceFailed {
        /// piece 索引。
        index: u32,
        /// 累计失败次数。
        attempts: u8,
    },
    /// 存储错误（准备或写入失败）。
    #[error("存储错误：{0}")]
    Storage(#[from] StorageError),
    /// 存储任务异常终止（`spawn_blocking` 的 JoinError）。
    #[error("存储任务异常终止：{0}")]
    StorageTask(String),
}

/// 作用域结束时中止 reader 任务，避免遗留后台读取。
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// 发送一条消息并 flush，受 `write_timeout` 保护的写超时。
async fn send_message<W: AsyncWrite + Unpin>(
    writer: &mut W,
    message: &Message,
    write_timeout: Duration,
) -> Result<(), DownloadError> {
    match timeout(write_timeout, message::write_message(writer, message)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(err)) => Err(DownloadError::Message(err)),
        Err(_) => Err(DownloadError::WriteTimeout),
    }
}

/// 从单个 peer 下载整个 torrent（M4：单 peer 实现；完成时所有 piece 已通过 SHA-1 校验并落盘）。
///
/// 状态机：连接 → 握手 → interested → （收到对端 bitfield 时校验并忽略其内容）→
/// 收到 unchoke 后维持最多 [`PIPELINE_DEPTH`] 个在途块 → 收块交给 [`PieceManager`] →
/// 每个 piece 通过 SHA-1 后落盘、标记拥有并广播 have → 全部完成后返回 [`DownloadSummary`]。
///
/// # 错误
/// - 连接/握手失败：`Connect`、`ConnectTimeout`、`HandshakeTimeout`、`Handshake`；
/// - 对端关闭：`PeerClosed`；消息错误：`Message`；bitfield 无效：`Bitfield`；
/// - 超时/无响应：`IdleTimeout`、`Stalled`、`WriteTimeout`；
/// - 坏块重试耗尽：`PieceFailed`；存储失败：`Storage`、`StorageTask`。
///
/// 中断下载：drop 本 future 即可（reader 任务由 [`AbortOnDrop`] 自动中止）。
pub async fn download_from_peer(
    metainfo: &Metainfo,
    storage: Arc<Storage>,
    params: &DownloadParams,
) -> Result<DownloadSummary, DownloadError> {
    // --- 1. 连接 ---
    let stream = match timeout(params.connect_timeout, TcpStream::connect(params.peer_addr)).await {
        Ok(Ok(stream)) => stream,
        Ok(Err(source)) => {
            return Err(DownloadError::Connect {
                addr: params.peer_addr,
                source,
            });
        }
        Err(_) => {
            return Err(DownloadError::ConnectTimeout {
                addr: params.peer_addr,
            });
        }
    };
    let (mut reader, mut writer) = stream.into_split();

    // --- 2. 握手：发自己的（reserved 全 0）并读取校验对端 ---
    let _remote_handshake = timeout(params.handshake_timeout, async {
        let own = Handshake::new(metainfo.info_hash, params.peer_id);
        writer.write_all(&own.encode()).await?;
        writer.flush().await?;
        handshake::read_handshake(&mut reader, &metainfo.info_hash, &params.peer_id).await
    })
    .await
    .map_err(|_| DownloadError::HandshakeTimeout)??;

    // --- 3. 启动 reader 任务：完整消息经 channel 转发，避免 select! 取消半读损坏流 ---
    let (msg_tx, mut msg_rx) = mpsc::channel::<Result<Message, MessageError>>(16);
    let reader_task = tokio::spawn(async move {
        loop {
            let result = message::read_message(&mut reader).await;
            let failed = result.is_err();
            if msg_tx.send(result).await.is_err() {
                break; // 主循环已退出
            }
            if failed {
                break;
            }
        }
    });
    let _reader_guard = AbortOnDrop(reader_task);

    let write_timeout = params.request_timeout;

    // --- 4. 发 interested，进入下载主循环 ---
    send_message(&mut writer, &Message::Interested, write_timeout).await?;

    let mut piece_manager = PieceManager::new(metainfo);
    let mut peer_choking = true;
    // 在途请求 → 发送时间（用于请求超时与匹配到达的 piece 消息）。
    let mut in_flight: HashMap<BlockRequest, Instant> = HashMap::new();
    let mut last_received = Instant::now();
    let mut next_keepalive = last_received + params.keepalive_interval;
    let mut consecutive_timeouts: u32 = 0;

    loop {
        // 未被 choke 且还有流水线槽位时尽量多发请求。
        while !peer_choking && in_flight.len() < PIPELINE_DEPTH {
            let Some(request) = piece_manager.next_request(PIPELINE_DEPTH) else {
                break;
            };
            send_message(
                &mut writer,
                &Message::Request {
                    index: request.index,
                    begin: request.begin,
                    length: request.length,
                },
                write_timeout,
            )
            .await?;
            in_flight.insert(request, Instant::now());
        }

        // 计算下一个需要处理的定时器时刻（keepalive / 最早的请求超时 / 空闲超时）。
        let earliest_request_deadline = in_flight
            .values()
            .min()
            .map(|sent| *sent + params.request_timeout);
        let idle_deadline = last_received + params.idle_timeout;
        let mut wake_at = next_keepalive.min(idle_deadline);
        if let Some(deadline) = earliest_request_deadline {
            wake_at = wake_at.min(deadline);
        }

        tokio::select! {
            biased;
            // 定时器分支放最前：到期就处理，避免被密集消息饿死。
            _ = sleep_until(wake_at) => {
                let now = Instant::now();
                if now >= next_keepalive {
                    send_message(&mut writer, &Message::KeepAlive, write_timeout).await?;
                    next_keepalive = now + params.keepalive_interval;
                }
                let expired: Vec<BlockRequest> = in_flight
                    .iter()
                    .filter(|(_, sent)| now.duration_since(**sent) >= params.request_timeout)
                    .map(|(request, _)| *request)
                    .collect();
                for request in expired {
                    in_flight.remove(&request);
                    piece_manager.on_block_timeout(request);
                    consecutive_timeouts += 1;
                    if consecutive_timeouts >= MAX_CONSECUTIVE_TIMEOUTS {
                        return Err(DownloadError::Stalled { count: consecutive_timeouts });
                    }
                }
                if now.duration_since(last_received) >= params.idle_timeout {
                    return Err(DownloadError::IdleTimeout);
                }
            }
            result = msg_rx.recv() => {
                let Some(result) = result else {
                    // reader 任务意外结束（没有发送结果）：视为对端关闭。
                    return Err(DownloadError::PeerClosed);
                };
                last_received = Instant::now();
                let message = match result {
                    Ok(message) => message,
                    Err(MessageError::Eof) => return Err(DownloadError::PeerClosed),
                    Err(err) => return Err(DownloadError::Message(err)),
                };
                match message {
                    Message::Choke => peer_choking = true,
                    Message::Unchoke => peer_choking = false,
                    // M4 只下载：对端的兴趣状态与 have 不影响本端下载。
                    Message::Interested | Message::NotInterested | Message::Have { .. } => {}
                    Message::Bitfield(bytes) => {
                        // M4 不按对端位图筛选（单 peer 以对端拥有完整数据为前提），仅校验合法性。
                        let _ = Bitfield::from_bytes(&bytes, metainfo.piece_count)?;
                    }
                    Message::Piece { index, begin, block } => {
                        // 只承认在途请求的 (index, begin)；未请求/重复/过期的块直接忽略。
                        let request = in_flight
                            .keys()
                            .find(|request| request.index == index && request.begin == begin)
                            .copied();
                        let Some(request) = request else { continue };
                        in_flight.remove(&request);
                        match piece_manager.on_block_received(request, &block) {
                            BlockOutcome::Accepted => consecutive_timeouts = 0,
                            BlockOutcome::Ignored => {}
                            BlockOutcome::PieceReady { index, data } => {
                                consecutive_timeouts = 0;
                                // 落盘 → 标记拥有 → 广播 have（顺序不可交换，plan §3.4）。
                                // 阻塞定位写走 spawn_blocking，不阻塞异步运行时。
                                let storage_handle = Arc::clone(&storage);
                                let write_result = tokio::task::spawn_blocking(move || {
                                    storage_handle.write_piece(index, &data)
                                })
                                .await
                                .map_err(|err| DownloadError::StorageTask(err.to_string()))?;
                                write_result?;
                                piece_manager.mark_owned(index);
                                send_message(&mut writer, &Message::Have { index }, write_timeout).await?;
                                if piece_manager.is_complete() {
                                    return Ok(DownloadSummary {
                                        peer_addr: params.peer_addr,
                                        total_bytes: metainfo.total_length,
                                        pieces: metainfo.piece_count,
                                    });
                                }
                            }
                            BlockOutcome::PieceFailed { index, attempts, exhausted } => {
                                if exhausted {
                                    return Err(DownloadError::PieceFailed { index, attempts });
                                }
                                // 该 piece 已被重置并将被重新请求；丢弃它残留的在途记录，
                                // 让迟到的旧块被忽略。
                                in_flight.retain(|request, _| request.index != index);
                            }
                        }
                    }
                    // M4 不做种：忽略对端的 request / cancel / port 以及 keepalive、未知消息。
                    Message::Request { .. }
                    | Message::Cancel { .. }
                    | Message::Port { .. }
                    | Message::KeepAlive
                    | Message::Unknown { .. } => {}
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    use sha1::{Digest, Sha1};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use crate::metainfo::FileEntry;
    use crate::peer::handshake::HANDSHAKE_LEN;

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

    /// mock 做种端的行为开关（默认是正常做种：握手 + bitfield + 响应全部请求）。
    #[derive(Debug, Clone, Default)]
    struct MockBehavior {
        /// 读完客户端握手后立即关闭（不回应握手）。
        close_after_handshake: bool,
        /// 收到第 N 个块请求后关闭连接。
        close_after_requests: Option<usize>,
        /// 不回应 interested（让客户端等 unchoke）。
        never_unchoke: bool,
        /// 收到请求但不回应任何块。
        never_respond: bool,
        /// 忽略前 N 个块请求（不回应）。
        ignore_first_n_requests: usize,
        /// 第一次请求 piece 0 的块时返回翻转 1 字节的损坏数据（只损坏一次）。
        corrupt_first_piece: bool,
        /// 首次攒够 N 个请求后按相反顺序批量回应（用于验证流水线深度）；0 表示不批量。
        batch_first_requests: usize,
    }

    /// mock 做种端记录到的客户端行为。
    #[derive(Debug, Default)]
    struct MockStats {
        /// 收到的 (index, begin, length) 请求序列。
        requests: Vec<(u32, u32, u32)>,
        /// 收到的 have 索引。
        haves: Vec<u32>,
        /// 收到的 keepalive 数量。
        keepalives: usize,
        /// 同时在途（已收到请求尚未回应）的块数量峰值。
        max_outstanding: usize,
    }

    /// 从源数据切出一块；`corrupted_done` 保证 piece 0 只损坏一次。
    fn make_block(
        data: &[u8],
        piece_length: u32,
        index: u32,
        begin: u32,
        length: u32,
        corrupted_done: &mut bool,
        corrupt_first_piece: bool,
    ) -> Vec<u8> {
        let start = index as usize * piece_length as usize + begin as usize;
        let mut block = data[start..start + length as usize].to_vec();
        if corrupt_first_piece && index == 0 && !*corrupted_done {
            *corrupted_done = true;
            if let Some(last) = block.last_mut() {
                *last ^= 0xFF;
            }
        }
        block
    }

    /// 在本地启动一个 mock 做种端（127.0.0.1:0），返回地址与共享统计。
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
        let stats_task = Arc::clone(&stats);
        tokio::spawn(async move {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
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
            // 全部 piece 拥有的 bitfield。
            let byte_len = Bitfield::byte_len(meta.piece_count);
            let mut bits = vec![0xFFu8; byte_len];
            if meta.piece_count % 8 != 0 {
                bits[byte_len - 1] = 0xFFu8 << (8 - meta.piece_count % 8);
            }
            if message::write_message(&mut stream, &Message::Bitfield(bits))
                .await
                .is_err()
            {
                return;
            }

            let source = data.as_slice();
            let mut outstanding: usize = 0;
            let mut corrupted_done = false;
            let mut ignored = 0usize;
            let mut batch: Vec<(u32, u32, u32)> = Vec::new();
            let mut batch_sent = false;

            loop {
                let Ok(message) = message::read_message(&mut stream).await else {
                    break;
                };
                match message {
                    Message::Interested => {
                        if !behavior.never_unchoke
                            && message::write_message(&mut stream, &Message::Unchoke)
                                .await
                                .is_err()
                        {
                            return;
                        }
                    }
                    Message::KeepAlive => {
                        stats_task.lock().expect("锁").keepalives += 1;
                    }
                    Message::Have { index } => {
                        stats_task.lock().expect("锁").haves.push(index);
                    }
                    Message::Request {
                        index,
                        begin,
                        length,
                    } => {
                        {
                            let mut stats = stats_task.lock().expect("锁");
                            stats.requests.push((index, begin, length));
                        }
                        if let Some(limit) = behavior.close_after_requests {
                            if stats_task.lock().expect("锁").requests.len() >= limit {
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
                        outstanding += 1;
                        {
                            let mut stats = stats_task.lock().expect("锁");
                            stats.max_outstanding = stats.max_outstanding.max(outstanding);
                        }
                        if !batch_sent && behavior.batch_first_requests > 0 {
                            batch.push((index, begin, length));
                            if batch.len() < behavior.batch_first_requests {
                                continue;
                            }
                            batch_sent = true;
                            let reversed: Vec<(u32, u32, u32)> = batch.drain(..).rev().collect();
                            for (piece_index, piece_begin, block_len) in reversed {
                                let block = make_block(
                                    source,
                                    meta.piece_length,
                                    piece_index,
                                    piece_begin,
                                    block_len,
                                    &mut corrupted_done,
                                    behavior.corrupt_first_piece,
                                );
                                let piece_message = Message::Piece {
                                    index: piece_index,
                                    begin: piece_begin,
                                    block,
                                };
                                if message::write_message(&mut stream, &piece_message)
                                    .await
                                    .is_err()
                                {
                                    return;
                                }
                                outstanding -= 1;
                            }
                        } else {
                            let block = make_block(
                                source,
                                meta.piece_length,
                                index,
                                begin,
                                length,
                                &mut corrupted_done,
                                behavior.corrupt_first_piece,
                            );
                            let piece_message = Message::Piece {
                                index,
                                begin,
                                block,
                            };
                            if message::write_message(&mut stream, &piece_message)
                                .await
                                .is_err()
                            {
                                return;
                            }
                            outstanding -= 1;
                        }
                    }
                    _ => {}
                }
            }
        });
        (addr, stats)
    }

    /// 对 mock 做种端执行一次下载；返回结果与 mock 统计。
    async fn download_against_mock(
        data: &[u8],
        piece_length: u32,
        out_dir: &std::path::Path,
        behavior: MockBehavior,
        tweak: impl FnOnce(&mut DownloadParams),
    ) -> (
        Result<DownloadSummary, DownloadError>,
        Arc<Mutex<MockStats>>,
    ) {
        let meta = make_metainfo(piece_length, data);
        let (addr, stats) =
            spawn_mock_seeder(meta.clone(), Arc::new(data.to_vec()), behavior).await;
        let storage = Arc::new(Storage::prepare(out_dir, &meta).expect("准备存储失败"));
        let mut params = DownloadParams::new(addr, [0x42u8; 20]);
        // 测试里缩短超时，避免默认的 10–180 s 拖慢用例。
        params.connect_timeout = Duration::from_secs(2);
        params.handshake_timeout = Duration::from_secs(2);
        tweak(&mut params);
        let result = download_from_peer(&meta, storage, &params).await;
        (result, stats)
    }

    #[tokio::test]
    async fn downloads_below_exact_and_non_multiple_of_piece_length() {
        // 三种尺寸：< 1 piece（1000）、整 2 piece（32768）、非整倍数（40000 → 3 piece）。
        let cases: [(usize, u32, u32); 3] =
            [(1000, 16384, 1), (32768, 16384, 2), (40000, 16384, 3)];
        for (size, piece_length, expected_pieces) in cases {
            let data = sample_data(size);
            let dir = tempfile::tempdir().expect("创建临时目录失败");
            let (result, stats) = download_against_mock(
                &data,
                piece_length,
                dir.path(),
                MockBehavior::default(),
                |_| {},
            )
            .await;
            let summary = result.expect("下载应成功");
            assert_eq!(summary.total_bytes, size as u64, "size={size}");
            assert_eq!(summary.pieces, expected_pieces, "size={size}");

            let written = std::fs::read(dir.path().join("file.bin")).expect("读回文件失败");
            assert_eq!(written, data, "size={size} 输出应与源文件一致");

            // 客户端应为每个 piece 广播 have。
            // 客户端写完最后一个 have 即返回，mock 端稍后才从 socket 读完，这里轮询等待（最多 2 s）。
            let wait_deadline = Instant::now() + Duration::from_secs(2);
            let mut haves = loop {
                let current = stats.lock().expect("锁").haves.clone();
                if current.len() >= expected_pieces as usize || Instant::now() >= wait_deadline {
                    break current;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            };
            haves.sort_unstable();
            assert_eq!(
                haves,
                (0..expected_pieces).collect::<Vec<u32>>(),
                "size={size} 应广播全部 have"
            );
        }
    }

    #[tokio::test]
    async fn bad_block_is_detected_and_retried() {
        let data = sample_data(40000);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let behavior = MockBehavior {
            corrupt_first_piece: true,
            ..MockBehavior::default()
        };
        let (result, stats) =
            download_against_mock(&data, 16384, dir.path(), behavior, |_| {}).await;
        let summary = result.expect("坏块被检出后应重试成功");
        assert_eq!(summary.pieces, 3);
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回文件失败"),
            data
        );
        // piece 0 的块被请求了两次（第一次返回坏数据，重试后成功）。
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
    async fn peer_closing_before_handshake_response_fails_with_handshake_error() {
        let data = sample_data(1000);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let behavior = MockBehavior {
            close_after_handshake: true,
            ..MockBehavior::default()
        };
        let (result, _stats) =
            download_against_mock(&data, 16384, dir.path(), behavior, |_| {}).await;
        assert!(
            matches!(result, Err(DownloadError::Handshake(_))),
            "实际：{result:?}"
        );
    }

    #[tokio::test]
    async fn peer_closing_mid_download_fails_without_panic() {
        let data = sample_data(40000);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let behavior = MockBehavior {
            close_after_requests: Some(1),
            ..MockBehavior::default()
        };
        let (result, _stats) =
            download_against_mock(&data, 16384, dir.path(), behavior, |_| {}).await;
        // 对端关闭在 Windows 上可能表现为连接重置（Message(Io)），两种都视为断线错误而非 panic。
        assert!(
            matches!(
                result,
                Err(DownloadError::PeerClosed) | Err(DownloadError::Message(_))
            ),
            "实际：{result:?}"
        );
    }

    #[tokio::test]
    async fn pipelines_up_to_depth_and_assembles_reversed_responses() {
        // piece_length 131072：piece 0 有 8 块（= PIPELINE_DEPTH），piece 1 有 5 块。
        let data = sample_data(200_000);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let behavior = MockBehavior {
            batch_first_requests: PIPELINE_DEPTH,
            ..MockBehavior::default()
        };
        let (result, stats) = timeout(
            Duration::from_secs(5),
            download_against_mock(&data, 131_072, dir.path(), behavior, |_| {}),
        )
        .await
        .expect("测试超时：流水线可能没有发出足够的请求");
        result.expect("下载应成功");
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回文件失败"),
            data
        );
        let stats = stats.lock().expect("锁");
        assert!(
            (8..=16).contains(&stats.max_outstanding),
            "每 peer 在途块应满足 8–16，实际峰值：{}",
            stats.max_outstanding
        );
        assert_eq!(stats.requests.len(), 8 + 5, "两块数据应共请求 13 个块");
    }

    #[tokio::test]
    async fn timed_out_request_is_retried() {
        let data = sample_data(1000);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let behavior = MockBehavior {
            ignore_first_n_requests: 1,
            ..MockBehavior::default()
        };
        let (result, stats) = download_against_mock(&data, 16384, dir.path(), behavior, |params| {
            params.request_timeout = Duration::from_millis(120);
        })
        .await;
        result.expect("超时后应重发请求并成功");
        assert_eq!(
            std::fs::read(dir.path().join("file.bin")).expect("读回文件失败"),
            data
        );
        let requests = stats.lock().expect("锁").requests.clone();
        assert_eq!(requests.len(), 2, "同一块应被请求两次：{requests:?}");
        assert_eq!(requests[0], requests[1]);
    }

    #[tokio::test]
    async fn unresponsive_peer_fails_as_stalled() {
        let data = sample_data(40000);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let behavior = MockBehavior {
            never_respond: true,
            ..MockBehavior::default()
        };
        let (result, _stats) = timeout(
            Duration::from_secs(5),
            download_against_mock(&data, 16384, dir.path(), behavior, |params| {
                params.request_timeout = Duration::from_millis(40);
            }),
        )
        .await
        .expect("测试超时：应在连续超时后判定 Stalled");
        assert!(
            matches!(result, Err(DownloadError::Stalled { .. })),
            "实际：{result:?}"
        );
    }

    #[tokio::test]
    async fn idle_connection_times_out() {
        let data = sample_data(1000);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let behavior = MockBehavior {
            never_unchoke: true,
            ..MockBehavior::default()
        };
        let (result, _stats) = timeout(
            Duration::from_secs(5),
            download_against_mock(&data, 16384, dir.path(), behavior, |params| {
                params.idle_timeout = Duration::from_millis(150);
            }),
        )
        .await
        .expect("测试超时：应触发空闲超时");
        assert!(
            matches!(result, Err(DownloadError::IdleTimeout)),
            "实际：{result:?}"
        );
    }

    #[tokio::test]
    async fn keepalive_is_sent_while_waiting() {
        let data = sample_data(1000);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let behavior = MockBehavior {
            never_unchoke: true,
            ..MockBehavior::default()
        };
        let (result, stats) = timeout(
            Duration::from_secs(5),
            download_against_mock(&data, 16384, dir.path(), behavior, |params| {
                params.idle_timeout = Duration::from_millis(300);
                params.keepalive_interval = Duration::from_millis(40);
            }),
        )
        .await
        .expect("测试超时：应触发空闲超时");
        assert!(
            matches!(result, Err(DownloadError::IdleTimeout)),
            "实际：{result:?}"
        );
        assert!(
            stats.lock().expect("锁").keepalives >= 1,
            "等待期间应至少发出一次 keepalive"
        );
    }
}
