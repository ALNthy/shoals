//! peer 连接逻辑：
//! - [`probe`] 单连接探测（M3）：连接 → 握手 → 收集 bitfield/have；
//! - `run_peer_task` 下载用的每连接任务（M4/M5）：握手 → interested → unchoke → 流水线请求 →
//!   收块交给 PieceManager → 广播 have；处理 keepalive、请求超时与空闲超时；
//!   自 M10 起还支持 BEP 10 扩展握手与 BEP 11 PEX（`ut_pex`）收发；
//!   自 M24 起出站按 `EngineConfig::encryption` 执行 MSE/PE 握手与 RC4 流加密（失败回退明文），
//!   入站同时接受明文与 MSE 加密连接。

use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::time::{Instant, timeout};
use tokio_util::sync::CancellationToken;

use crate::BLOCK_SIZE;
use crate::engine::{
    EngineConfig, InboundConnection, InboundDirective, InboundEvent, MAX_CONSECUTIVE_TIMEOUTS,
    PeerCloseKind, PeerDirective, PeerEvent, PieceCommand, Progress,
};
use crate::metainfo::Metainfo;
use crate::mse::{self, EncryptionPolicy, MseError, Negotiated, Rc4Reader, Rc4Writer};
use crate::peer::bitfield::{Bitfield, BitfieldError};
use crate::peer::handshake::{self, Handshake, HandshakeError};
use crate::peer::message::{self, Message, MessageError};
use crate::peer::stats::{PeerDirection, PeerRegistry, PeerTransport};
use crate::piece::{BlockRequest, PeerId};
use crate::storage::Storage;
use crate::utp::UtpEndpoint;

/// probe 参数。
#[derive(Debug, Clone)]
pub struct ProbeOptions {
    /// 对端地址。
    pub addr: SocketAddr,
    /// 期望的 info hash（来自 metainfo）。
    pub info_hash: [u8; 20],
    /// 自己的 peer id（发握手用；也用于拒绝「对端 peer_id == 自己」的握手）。
    pub peer_id: [u8; 20],
    /// piece 数量（用于校验对端 bitfield 的长度与尾位）。
    pub piece_count: u32,
    /// 连接超时、握手超时与等待单条消息的空闲超时（CLI `--timeout`）。
    pub timeout: Duration,
    /// 握手成功后收集消息的总时长上限（CLI `--wait`）。
    pub wait: Duration,
}

/// probe 结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeResult {
    /// 连接的对端地址。
    pub addr: SocketAddr,
    /// 对端握手（含 reserved 与 peer_id）。
    pub handshake: Handshake,
    /// 对端发来的 bitfield；未收到时为 `None`。
    pub bitfield: Option<Bitfield>,
    /// 收集到的 have 索引（升序去重；只包含收到 bitfield 之前或未收到 bitfield 时的）。
    pub have: Vec<u32>,
}

/// probe 错误。
#[derive(Debug, thiserror::Error)]
pub enum ProbeError {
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
    /// 发送或等待对端握手超时。
    #[error("握手超时")]
    HandshakeTimeout,
    /// 握手失败（协议错误、info_hash 不匹配、连接到自己、IO 等）。
    #[error("握手失败：{0}")]
    Handshake(#[from] HandshakeError),
    /// 收到无效的 bitfield（长度不符或尾位非 0）。
    #[error("bitfield 无效：{0}")]
    Bitfield(#[from] BitfieldError),
    /// 消息层协议错误（长度超限、结构长度不符、读 IO 错误等）。
    #[error("协议错误：{0}")]
    Protocol(#[from] MessageError),
}

/// peer 连接的底层传输流（M25：TCP 与 uTP 并存）。
///
/// 对上层握手、MSE 与消息编解码只暴露统一的 `AsyncRead + AsyncWrite`：TCP 走现有字节流，
/// uTP 走 `utp::UtpStream`（UDP 上的可靠有序流）。
pub enum PeerIo {
    /// TCP 连接（直连或 SOCKS5 代理隧道）。
    Tcp(TcpStream),
    /// uTP 连接（UDP，BEP 29）。
    Utp(crate::utp::UtpStream),
}

impl From<TcpStream> for PeerIo {
    fn from(stream: TcpStream) -> Self {
        Self::Tcp(stream)
    }
}

impl From<crate::utp::UtpStream> for PeerIo {
    fn from(stream: crate::utp::UtpStream) -> Self {
        Self::Utp(stream)
    }
}

impl PeerIo {
    /// 是否为 uTP 传输（M28：供 peer 统计的 `transport` 字段使用）。
    pub(crate) fn is_utp(&self) -> bool {
        matches!(self, Self::Utp(_))
    }
}

impl AsyncRead for PeerIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_read(cx, buf),
            Self::Utp(stream) => Pin::new(stream).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for PeerIo {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_write(cx, data),
            Self::Utp(stream) => Pin::new(stream).poll_write(cx, data),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_flush(cx),
            Self::Utp(stream) => Pin::new(stream).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::Utp(stream) => Pin::new(stream).poll_shutdown(cx),
        }
    }
}

/// 单连接探测：连接 → 发握手 → 读握手 → 收集消息。
///
/// 行为细节：
/// - 连接与握手各自受 `timeout` 限制；握手阶段（写自己的握手 + 读对端握手）整体也在一个 `timeout` 内。
/// - 握手成功后最多等待 `wait`；每次等待下一条消息的超时取 `min(剩余 wait, timeout)`（空闲超时）。
/// - 记录 have（最后升序去重）；忽略 keepalive 等其它消息。
/// - 收到 bitfield 时校验位图（长度与尾位），随后立即结束收集，不再读取后续消息。
/// - 对端在消息边界处正常关闭（[`MessageError::Eof`]）视为收集结束。
/// - `wait` 到期或空闲超时都正常返回已收集的结果（哪怕没收到 bitfield）。
///
/// # 错误
/// - 连接失败/超时：[`ProbeError::Connect`]、[`ProbeError::ConnectTimeout`]；
/// - 握手超时或失败：[`ProbeError::HandshakeTimeout`]、[`ProbeError::Handshake`]；
/// - 消息层协议错误：[`ProbeError::Protocol`]；
/// - bitfield 无效：[`ProbeError::Bitfield`]。
///
/// 只要握手成功且之后没有协议错误，就返回 `Ok`。
pub async fn probe(options: &ProbeOptions) -> Result<ProbeResult, ProbeError> {
    let stream = match timeout(options.timeout, TcpStream::connect(options.addr)).await {
        Ok(Ok(stream)) => stream,
        Ok(Err(source)) => {
            return Err(ProbeError::Connect {
                addr: options.addr,
                source,
            });
        }
        Err(_) => {
            return Err(ProbeError::ConnectTimeout { addr: options.addr });
        }
    };
    let (mut reader, mut writer) = stream.into_split();

    // 发送自己的握手（reserved 全 0）并读取校验对端握手；整个过程受同一个握手超时约束。
    let handshake = timeout(options.timeout, async {
        let own = Handshake::new(options.info_hash, options.peer_id);
        writer.write_all(&own.encode()).await?;
        writer.flush().await?;
        handshake::read_handshake(&mut reader, &options.info_hash, &options.peer_id).await
    })
    .await
    .map_err(|_| ProbeError::HandshakeTimeout)??;

    let deadline = Instant::now() + options.wait;
    let mut bitfield = None;
    let mut have: Vec<u32> = Vec::new();
    loop {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        // 既不超过 --wait 的剩余时间，也不超过单条消息的空闲超时。
        let step_timeout = (deadline - now).min(options.timeout);
        match timeout(step_timeout, message::read_message(&mut reader)).await {
            // wait 到期或空闲超时：结束收集。
            Err(_) => break,
            Ok(Ok(Message::Have { index })) => have.push(index),
            Ok(Ok(Message::Bitfield(bytes))) => {
                bitfield = Some(Bitfield::from_bytes(&bytes, options.piece_count)?);
                break;
            }
            // 忽略其它消息（keepalive、choke、unchoke 等）。
            Ok(Ok(_)) => {}
            // 对端在消息边界处正常关闭：结束收集。
            Ok(Err(MessageError::Eof)) => break,
            Ok(Err(err)) => return Err(ProbeError::Protocol(err)),
        }
    }
    have.sort_unstable();
    have.dedup();

    Ok(ProbeResult {
        addr: options.addr,
        handshake,
        bitfield,
        have,
    })
}

/// 作用域结束时中止 reader 任务，避免遗留后台读取。
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// 发送一条消息并 flush（带写超时）；任何失败都按连接错误处理（返回值仅表示成功/失败）。
///
/// 写入器可以是明文 `OwnedWriteHalf`，也可以是带 RC4 的 [`Rc4Writer`]（M24）。
async fn send_peer_message<W: AsyncWrite + Unpin>(
    writer: &mut W,
    message: &Message,
    write_timeout: Duration,
) -> Result<(), ()> {
    match timeout(write_timeout, message::write_message(writer, message)).await {
        Ok(Ok(())) => Ok(()),
        _ => Err(()),
    }
}

/// 建立出站 peer 传输流：M25 启用 uTP 且未使用 SOCKS5 时优先 uTP，失败/超时回退 TCP；
/// SOCKS5（TCP 代理）路径直接走 TCP。
async fn connect_peer_transport(
    addr: SocketAddr,
    config: &EngineConfig,
    utp: Option<&UtpEndpoint>,
) -> Result<PeerIo, String> {
    if config.socks5.is_none() && !addr.is_ipv6() {
        if let Some(endpoint) = utp {
            match timeout(config.connect_timeout, endpoint.connect(addr)).await {
                Ok(Ok(stream)) => {
                    return Ok(PeerIo::Utp(stream));
                }
                Ok(Err(err)) => {
                    tracing::debug!(peer = %addr, error = %err, "uTP 连接失败，回退 TCP");
                }
                Err(_) => {
                    tracing::debug!(peer = %addr, "uTP 连接超时，回退 TCP");
                }
            }
        }
    }
    let connect_result = timeout(config.connect_timeout, async {
        match &config.socks5 {
            Some(proxy) => crate::socks5::connect(proxy, addr, config.connect_timeout)
                .await
                .map_err(|err| err.to_string()),
            None => TcpStream::connect(addr)
                .await
                .map_err(|err| err.to_string()),
        }
    })
    .await;
    match connect_result {
        Ok(Ok(stream)) => Ok(PeerIo::Tcp(stream)),
        Ok(Err(err)) => Err(err),
        Err(_) => Err("连接超时".to_string()),
    }
}

/// 下载用的每连接任务入口（M5 多 peer）。
///
/// 负责连接、握手、消息状态机与流水线，通过通道与 PieceManager actor 和引擎主循环协作；
/// 结束时总是向 `event_tx` 发送一条 [`PeerEvent::Closed`]（握手成功后还会先发送 [`PeerEvent::Connected`]）。
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_peer_task(
    peer: PeerId,
    addr: SocketAddr,
    metainfo: Arc<Metainfo>,
    own_peer_id: [u8; 20],
    config: EngineConfig,
    utp: Option<UtpEndpoint>,
    piece_cmd_tx: mpsc::Sender<PieceCommand>,
    have_rx: broadcast::Receiver<u32>,
    directive_rx: mpsc::UnboundedReceiver<PeerDirective>,
    event_tx: mpsc::UnboundedSender<PeerEvent>,
    peer_registry: PeerRegistry,
    cancel: CancellationToken,
) {
    let kind = run_peer_session(
        peer,
        addr,
        &metainfo,
        own_peer_id,
        &config,
        utp.as_ref(),
        &piece_cmd_tx,
        have_rx,
        directive_rx,
        &event_tx,
        &peer_registry,
        &cancel,
    )
    .await;
    let _ = event_tx.send(PeerEvent::Closed { peer, addr, kind });
}

/// 单条连接会话：返回结束原因（连接/握手失败返回 `DialFailed`）。
#[allow(clippy::too_many_arguments)]
async fn run_peer_session(
    peer: PeerId,
    addr: SocketAddr,
    metainfo: &Metainfo,
    own_peer_id: [u8; 20],
    config: &EngineConfig,
    utp: Option<&UtpEndpoint>,
    piece_cmd_tx: &mpsc::Sender<PieceCommand>,
    mut have_rx: broadcast::Receiver<u32>,
    mut directive_rx: mpsc::UnboundedReceiver<PeerDirective>,
    event_tx: &mpsc::UnboundedSender<PeerEvent>,
    peer_registry: &PeerRegistry,
    cancel: &CancellationToken,
) -> PeerCloseKind {
    // 1. 连接与握手（失败计入连接退避，不发 Connected 事件）。
    // 取消（暂停/移除/关闭）时立即中断连接与握手并关闭套接字：否则沉默的对端会一直占着
    // 连接直到 connect/handshake 超时，暂停后仍有残留连接与流量。
    // M22：配置了 SOCKS5 时 TCP 连接经代理（CONNECT），否则直连。
    // M24：按 config.encryption 执行明文或 MSE 握手；enabled 在 MSE 失败/超时后重连回退明文。
    let mut own_handshake = Handshake::new(metainfo.info_hash, own_peer_id);
    // M19：置 fast 扩展位（BEP 6，reserved[7] |= 0x04）。
    own_handshake.reserved[7] |= 0x04;
    if config.pex_enabled {
        // BEP 10：置扩展协议位（reserved[5] |= 0x10），随后发送扩展握手声明 ut_pex。
        own_handshake.reserved[5] |= 0x10;
    }
    let own_bytes = own_handshake.encode();
    let policy = config.encryption;

    let (stream, negotiated) = match tokio::select! {
        biased;
        _ = cancel.cancelled() => return PeerCloseKind::DialFailed,
        result = async {
            let mut use_mse = policy != EncryptionPolicy::Disabled;
            loop {
                let mut stream = match connect_peer_transport(addr, config, utp).await {
                    Ok(stream) => stream,
                    Err(err) => {
                        tracing::debug!(peer = %addr, error = %err, "连接 peer 失败");
                        return Err(());
                    }
                };
                let attempt = timeout(config.handshake_timeout, async {
                    if use_mse {
                        mse::initiate(
                            &mut stream,
                            &metainfo.info_hash,
                            &own_bytes,
                            &own_peer_id,
                            policy,
                        )
                        .await
                    } else {
                        stream.write_all(&own_bytes).await?;
                        stream.flush().await?;
                        let remote = handshake::read_handshake(
                            &mut stream,
                            &metainfo.info_hash,
                            &own_peer_id,
                        )
                        .await?;
                        Ok::<Negotiated, MseError>(Negotiated::plaintext(remote))
                    }
                })
                .await;
                match attempt {
                    Ok(Ok(negotiated)) => {
                        if use_mse {
                            tracing::debug!(peer = %addr, ?negotiated.mode, "MSE 握手完成");
                        }
                        break Ok((stream, negotiated));
                    }
                    Ok(Err(err)) => {
                        if policy == EncryptionPolicy::Enabled && use_mse {
                            tracing::debug!(peer = %addr, error = %err, "MSE 握手失败，回退明文重连");
                            use_mse = false;
                            continue;
                        }
                        tracing::debug!(peer = %addr, error = %err, "握手失败");
                        return Err(());
                    }
                    Err(_) => {
                        if policy == EncryptionPolicy::Enabled && use_mse {
                            tracing::debug!(peer = %addr, "MSE 握手超时，回退明文重连");
                            use_mse = false;
                            continue;
                        }
                        return Err(());
                    }
                }
            }
        } => result,
    } {
        Ok(value) => value,
        Err(()) => return PeerCloseKind::DialFailed,
    };
    let Negotiated {
        remote_handshake,
        send,
        recv,
        leftover,
        ..
    } = negotiated;
    let remote_fast = remote_handshake.supports_fast();
    // M28：记录 peer 连接统计（方向/传输/加密/块字节）；任务结束或取消时句柄 drop 自动注销。
    let encrypted = negotiated.mode == crate::mse::CryptoMode::Rc4;
    let transport = if stream.is_utp() {
        PeerTransport::Utp
    } else {
        PeerTransport::Tcp
    };
    let (read_half, write_half) = tokio::io::split(stream);
    let peer_stats = peer_registry.register(addr, PeerDirection::Outbound, transport, encrypted);
    let reader = Rc4Reader::new(read_half, recv, leftover);
    let mut writer = Rc4Writer::new(write_half, send);

    // 2. 已连接：通知引擎，并向 PieceManager 注册（初始可用位图为空）。
    let _ = event_tx.send(PeerEvent::Connected { peer, addr });
    if piece_cmd_tx
        .send(PieceCommand::RegisterPeer { peer })
        .await
        .is_err()
    {
        return PeerCloseKind::Disconnected;
    }

    // M19：对端支持 fast 扩展且本端尚无 piece 时，用 have_none 代替空 bitfield。
    if remote_fast
        && send_peer_message(&mut writer, &Message::HaveNone, config.request_timeout)
            .await
            .is_err()
    {
        let _ = piece_cmd_tx
            .send(PieceCommand::UnregisterPeer { peer })
            .await;
        return PeerCloseKind::Disconnected;
    }

    // 3. 读消息放进独立 reader 任务经 channel 转发，避免 select! 取消半读而损坏流。
    // M26：使用持久 MessageReader（每连接一个读缓冲，跨消息复用、减少底层 read 调用）。
    let (msg_tx, mut msg_rx) = mpsc::channel::<Result<Message, MessageError>>(16);
    let download_limits = config.rate_limits.clone();
    let reader_cancel = cancel.clone();
    let reader_task = tokio::spawn(async move {
        let mut messages = message::MessageReader::new(reader);
        loop {
            let result = messages.read_message().await;
            // M14 下载限速：读到数据块后、转交主循环前按块字节数申请配额（暂停继续读
            // socket 形成反压）；被取消时不转发消息并退出。
            if let Ok(Message::Piece { block, .. }) = &result {
                if !download_limits
                    .acquire_download(block.len() as u64, &reader_cancel)
                    .await
                {
                    break;
                }
            }
            let failed = result.is_err();
            if msg_tx.send(result).await.is_err() {
                break;
            }
            if failed {
                break;
            }
        }
    });
    let _reader_guard = AbortOnDrop(reader_task);

    // 4. 发 interested，进入下载循环。
    let write_timeout = config.request_timeout;
    if send_peer_message(&mut writer, &Message::Interested, write_timeout)
        .await
        .is_err()
    {
        let _ = piece_cmd_tx
            .send(PieceCommand::UnregisterPeer { peer })
            .await;
        return PeerCloseKind::Disconnected;
    }
    // 扩展握手（BEP 10，id 0）：声明本端接收 ut_pex 的扩展 id。
    if config.pex_enabled
        && send_peer_message(
            &mut writer,
            &Message::Extended {
                id: 0,
                payload: crate::pex::build_extension_handshake(),
            },
            write_timeout,
        )
        .await
        .is_err()
    {
        let _ = piece_cmd_tx
            .send(PieceCommand::UnregisterPeer { peer })
            .await;
        return PeerCloseKind::Disconnected;
    }
    // 对端声明接收 ut_pex 时使用的扩展消息 id（来自对端扩展握手）。
    let mut remote_ut_pex_id: Option<u8> = None;
    let mut peer_choking = true;
    let mut in_flight: HashMap<BlockRequest, Instant> = HashMap::new();
    let mut last_received = Instant::now();
    let mut next_keepalive = last_received + config.keepalive_interval;
    let mut consecutive_timeouts: u32 = 0;
    let pipeline_depth = config.pipeline_depth.max(1);

    let close_kind = 'outer: loop {
        // 未被 choke 且还有流水线槽位时向 PieceManager 领任务并发出请求。
        while !peer_choking && in_flight.len() < pipeline_depth {
            let (reply_tx, reply_rx) = oneshot::channel();
            if piece_cmd_tx
                .send(PieceCommand::RequestWork {
                    peer,
                    reply: reply_tx,
                })
                .await
                .is_err()
            {
                break 'outer PeerCloseKind::Disconnected;
            }
            let work = match reply_rx.await {
                Ok(work) => work,
                Err(_) => break 'outer PeerCloseKind::Disconnected,
            };
            // 暂时没有可分配的块（等待其它 peer 完成/租约到期）：稍后由 work_poll_interval 再试。
            let Some(request) = work else {
                break;
            };
            let message = Message::Request {
                index: request.index,
                begin: request.begin,
                length: request.length,
            };
            if send_peer_message(&mut writer, &message, write_timeout)
                .await
                .is_err()
            {
                break 'outer PeerCloseKind::Disconnected;
            }
            in_flight.insert(request, Instant::now());
        }

        // 计算下一个需要处理的定时器时刻（keepalive / 最早的请求超时 / 空闲超时 / 工作轮询）。
        let now = Instant::now();
        let earliest_request = in_flight
            .values()
            .min()
            .map(|sent| *sent + config.request_timeout);
        let idle_deadline = last_received + config.idle_timeout;
        let poll_deadline = now + config.work_poll_interval;
        let mut wake_at = next_keepalive.min(idle_deadline).min(poll_deadline);
        if let Some(deadline) = earliest_request {
            wake_at = wake_at.min(deadline);
        }

        tokio::select! {
            biased;
            _ = cancel.cancelled() => break 'outer PeerCloseKind::Disconnected,
            directive = directive_rx.recv() => {
                match directive {
                    Some(PeerDirective::Shutdown) | None => break 'outer PeerCloseKind::Disconnected,
                    Some(PeerDirective::Cancel(request)) => {
                        if in_flight.remove(&request).is_some() {
                            let message = Message::Cancel {
                                index: request.index,
                                begin: request.begin,
                                length: request.length,
                            };
                            if send_peer_message(&mut writer, &message, write_timeout).await.is_err() {
                                break 'outer PeerCloseKind::Disconnected;
                            }
                        }
                    }
                    Some(PeerDirective::SendPex { added }) => {
                        // 仅当对端声明了 ut_pex 时才发送；发送给对端声明的扩展 id。
                        if let Some(remote_id) = remote_ut_pex_id {
                            let message = Message::Extended {
                                id: remote_id,
                                payload: crate::pex::encode_pex(&added),
                            };
                            if send_peer_message(&mut writer, &message, write_timeout).await.is_err() {
                                break 'outer PeerCloseKind::Disconnected;
                            }
                        }
                    }
                }
            }
            _ = tokio::time::sleep_until(wake_at) => {
                let now = Instant::now();
                if now >= next_keepalive {
                    if send_peer_message(&mut writer, &Message::KeepAlive, write_timeout).await.is_err() {
                        break 'outer PeerCloseKind::Disconnected;
                    }
                    next_keepalive = now + config.keepalive_interval;
                }
                let expired: Vec<BlockRequest> = in_flight
                    .iter()
                    .filter(|(_, sent)| now.duration_since(**sent) >= config.request_timeout)
                    .map(|(request, _)| *request)
                    .collect();
                for request in expired {
                    in_flight.remove(&request);
                    if piece_cmd_tx.send(PieceCommand::BlockTimeout { peer, request }).await.is_err() {
                        break 'outer PeerCloseKind::Disconnected;
                    }
                    consecutive_timeouts += 1;
                    if consecutive_timeouts >= MAX_CONSECUTIVE_TIMEOUTS {
                        break 'outer PeerCloseKind::Disconnected;
                    }
                }
                if now.duration_since(last_received) >= config.idle_timeout {
                    break 'outer PeerCloseKind::Disconnected;
                }
            }
            have = have_rx.recv() => {
                match have {
                    Ok(index) => {
                        if send_peer_message(&mut writer, &Message::Have { index }, write_timeout).await.is_err() {
                            break 'outer PeerCloseKind::Disconnected;
                        }
                    }
                    // 广播落后（Lagged）或通道关闭：不影响本连接继续下载。
                    Err(broadcast::error::RecvError::Lagged(_)) | Err(broadcast::error::RecvError::Closed) => {}
                }
            }
            message = msg_rx.recv() => {
                let Some(message) = message else {
                    break 'outer PeerCloseKind::Disconnected;
                };
                last_received = Instant::now();
                let message = match message {
                    Ok(message) => message,
                    Err(MessageError::Eof) | Err(MessageError::Io(_)) => break 'outer PeerCloseKind::Disconnected,
                    Err(_) => break 'outer PeerCloseKind::Bad,
                };
                match message {
                    Message::Choke => peer_choking = true,
                    Message::Unchoke => peer_choking = false,
                    // 下载端不关心对端的兴趣状态。
                    Message::Interested | Message::NotInterested => {}
                    Message::Have { index } => {
                        // 对端新增拥有一个 piece：更新 PieceManager 中的可用性（供 rarest-first）。
                        if piece_cmd_tx.send(PieceCommand::PeerHave { peer, index }).await.is_err() {
                            break 'outer PeerCloseKind::Disconnected;
                        }
                    }
                    Message::Bitfield(bytes) => {
                        match Bitfield::from_bytes(&bytes, metainfo.piece_count) {
                            Ok(bitfield) => {
                                if piece_cmd_tx.send(PieceCommand::PeerBitfield { peer, bitfield }).await.is_err() {
                                    break 'outer PeerCloseKind::Disconnected;
                                }
                            }
                            Err(_) => break 'outer PeerCloseKind::Bad,
                        }
                    }
                    Message::HaveAll => {
                        let mut bitfield = Bitfield::empty(metainfo.piece_count);
                        for index in 0..metainfo.piece_count {
                            bitfield.set(index);
                        }
                        if piece_cmd_tx
                            .send(PieceCommand::PeerBitfield { peer, bitfield })
                            .await
                            .is_err()
                        {
                            break 'outer PeerCloseKind::Disconnected;
                        }
                    }
                    Message::HaveNone => {
                        let bitfield = Bitfield::empty(metainfo.piece_count);
                        if piece_cmd_tx
                            .send(PieceCommand::PeerBitfield { peer, bitfield })
                            .await
                            .is_err()
                        {
                            break 'outer PeerCloseKind::Disconnected;
                        }
                    }
                    Message::SuggestPiece { .. } | Message::AllowedFast { .. } => {}
                    Message::RejectRequest { index, begin, length } => {
                        let request = BlockRequest { index, begin, length };
                        if in_flight.remove(&request).is_some()
                            && piece_cmd_tx
                                .send(PieceCommand::BlockRejected { peer, request })
                                .await
                                .is_err()
                        {
                            break 'outer PeerCloseKind::Disconnected;
                        }
                    }
                    Message::Piece { index, begin, block } => {
                        // 只承认在途请求的 (index, begin)；未请求/重复/过期/越界的块直接忽略。
                        let request = in_flight
                            .keys()
                            .find(|request| request.index == index && request.begin == begin)
                            .copied();
                        if let Some(request) = request {
                            in_flight.remove(&request);
                            consecutive_timeouts = 0;
                            // M28：被接受的下载块字节计入该 peer 统计。
                            peer_stats.add_down(block.len() as u64);
                            if piece_cmd_tx
                                .send(PieceCommand::BlockReceived { peer, request, data: block })
                                .await
                                .is_err()
                            {
                                break 'outer PeerCloseKind::Disconnected;
                            }
                        }
                    }
                    Message::Extended { id: 0, payload } => {
                        // 对端扩展握手（BEP 10）：记录对端接收 ut_pex 的扩展 id。
                        if let Ok(parsed) = crate::magnet::parse_extension_handshake(&payload) {
                            remote_ut_pex_id = parsed.ut_pex_id;
                        }
                    }
                    Message::Extended { id, payload }
                        if config.pex_enabled && id == crate::pex::OUR_UT_PEX_ID =>
                    {
                        // 对端发来的 PEX（BEP 11）：解析新增 peer，上报引擎加入候选并拨号。
                        if let Ok(parsed) = crate::pex::parse_pex(&payload) {
                            if !parsed.added.is_empty() {
                                let _ = event_tx.send(PeerEvent::PeersDiscovered {
                                    peer,
                                    peers: parsed.added,
                                });
                            }
                        }
                    }
                    Message::Extended { .. } => {}
                    Message::Request { .. }
                    | Message::Cancel { .. }
                    | Message::Port { .. }
                    | Message::KeepAlive
                    | Message::HashRequest { .. }
                    | Message::Hashes { .. }
                    | Message::HashReject { .. }
                    | Message::Unknown { .. } => {}
                }
            }
        }
    };
    // 结束前尽量把尚未发出的 have 广播发完（例如最后几个 piece 完成时引擎立即要求断开，
    // 而广播消息已排队在通道中）。发送失败忽略，不阻塞退出。
    while let Ok(index) = have_rx.try_recv() {
        if send_peer_message(&mut writer, &Message::Have { index }, write_timeout)
            .await
            .is_err()
        {
            break;
        }
    }
    let _ = piece_cmd_tx
        .send(PieceCommand::UnregisterPeer { peer })
        .await;
    close_kind
}

/// 入站（做种）连接任务：由引擎的监听任务接受的 TCP 连接。
///
/// 流程：发送自己的握手并校验对端握手 → 向 PieceManager 查询当前拥有位图并发送 bitfield →
/// 收到 `Interested` 上报引擎（由 unchoke 调度下发 `Unchoke`/`Choke` 指令）→
/// 处于 unchoked 时响应对端 `Request`：读取已拥有且已通过 SHA-1 校验的 piece 数据，
/// 以 16 KiB 块切分返回 `Piece`；`have` 广播同步给对端。
///
/// 请求校验严格遵循 `docs/plan.md` §3.4：`index < piece_count`、`begin < piece_len`、
/// `begin + len ≤ piece_len`、`0 < len ≤ BLOCK_SIZE`；不合法、未拥有或当前被 choke 的请求一律忽略。
/// 读取 piece 经 `spawn_blocking`，连接内缓存最近 1 个 piece。
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_inbound_task(
    peer: PeerId,
    conn: InboundConnection,
    metainfo: Arc<Metainfo>,
    own_peer_id: [u8; 20],
    config: EngineConfig,
    piece_cmd_tx: mpsc::Sender<PieceCommand>,
    storage: Arc<Storage>,
    mut have_rx: broadcast::Receiver<u32>,
    mut directive_rx: mpsc::UnboundedReceiver<InboundDirective>,
    event_tx: mpsc::UnboundedSender<InboundEvent>,
    progress: Arc<Progress>,
    cancel: CancellationToken,
) {
    let info_hash_hex = hex::encode(metainfo.info_hash);
    let InboundConnection {
        mut stream,
        addr,
        mse: routed_mse,
    } = conn;
    let mut own = Handshake::new(metainfo.info_hash, own_peer_id);
    // M19：置 fast 扩展位（BEP 6）。
    own.reserved[7] |= 0x04;
    let own_bytes = own.encode();

    // 1. 握手：入站同时接受明文与 MSE（M24）；共享监听已完成 MSE 路由阶段时直接续完握手。
    //    明文对端由 BEP 3 发起方先发 68 字节握手；加密对端首字节不是协议头，按 MSE 响应方处理。
    // 取消（暂停/移除/关闭）时立即中断握手并关闭套接字，避免被沉默对端占用到握手超时。
    let handshake_result = tokio::select! {
        biased;
        _ = cancel.cancelled() => None,
        result = timeout(config.handshake_timeout, async {
            if let Some(routed) = routed_mse {
                if routed.info_hash != metainfo.info_hash {
                    return Err(MseError::InfoHashMismatch);
                }
                routed
                    .responder
                    .finish(&mut stream, &metainfo.info_hash, &own_bytes, &own_peer_id)
                    .await
            } else {
                let mut first = [0u8; 20];
                stream.read_exact(&mut first).await?;
                if mse::is_plaintext_handshake_prefix(&first) {
                    // 明文：收到对端握手头后回送本端完整握手，再读剩余 48 字节。
                    stream.write_all(&own_bytes).await?;
                    stream.flush().await?;
                    let mut rest = [0u8; handshake::HANDSHAKE_LEN - 20];
                    stream.read_exact(&mut rest).await?;
                    let mut full = [0u8; handshake::HANDSHAKE_LEN];
                    full[..20].copy_from_slice(&first);
                    full[20..].copy_from_slice(&rest);
                    let remote = handshake::parse(&full, &metainfo.info_hash, &own_peer_id)?;
                    Ok(Negotiated::plaintext(remote))
                } else if first.iter().all(|&byte| byte == 0) {
                    // 全零前缀既不是合法 MSE 公钥也不是 BT 协议头（例如全零非法握手）。
                    Err(MseError::Protocol("非法握手头"))
                } else {
                    // MSE：first 是对端 96 字节 DH 公钥的前 20 字节。
                    mse::accept(
                        &mut stream,
                        &metainfo.info_hash,
                        &own_bytes,
                        &own_peer_id,
                        &first,
                    )
                    .await
                }
            }
        }) => Some(result),
    };
    let negotiated = match handshake_result {
        Some(Ok(Ok(negotiated))) => negotiated,
        _ => {
            tracing::debug!(info_hash = %info_hash_hex, peer = %addr, "入站握手失败或已取消");
            let _ = event_tx.send(InboundEvent::Closed { peer });
            return;
        }
    };
    let Negotiated {
        remote_handshake,
        send,
        recv,
        leftover,
        ..
    } = negotiated;
    let remote_fast = remote_handshake.supports_fast();
    // M28：记录入站 peer 连接统计（握手已完成；任务结束或取消时句柄 drop 自动注销）。
    let encrypted = negotiated.mode == crate::mse::CryptoMode::Rc4;
    let transport = if stream.is_utp() {
        PeerTransport::Utp
    } else {
        PeerTransport::Tcp
    };
    let (read_half, write_half) = tokio::io::split(stream);
    let peer_stats =
        progress
            .peer_registry()
            .register(addr, PeerDirection::Inbound, transport, encrypted);
    let reader = Rc4Reader::new(read_half, recv, leftover);
    let mut writer = Rc4Writer::new(write_half, send);

    progress.peer_connected();
    tracing::info!(info_hash = %info_hash_hex, peer = %addr, "入站 peer 已连接");
    let write_timeout = config.request_timeout;

    // 读消息放进独立 reader 任务，避免 select! 取消半读损坏流。
    // M26：使用持久 MessageReader（每连接一个读缓冲，跨消息复用）。
    let (msg_tx, mut msg_rx) = mpsc::channel::<Result<Message, MessageError>>(16);
    let reader_task = tokio::spawn(async move {
        let mut messages = message::MessageReader::new(reader);
        loop {
            let result = messages.read_message().await;
            let failed = result.is_err();
            if msg_tx.send(result).await.is_err() {
                break;
            }
            if failed {
                break;
            }
        }
    });
    let _reader_guard = AbortOnDrop(reader_task);

    'session: {
        // 2. 查询当前拥有的位图并发送 bitfield（此后通过 have 广播保持同步）。
        let (owned_tx, owned_rx) = oneshot::channel();
        if piece_cmd_tx
            .send(PieceCommand::GetOwned { reply: owned_tx })
            .await
            .is_err()
        {
            break 'session;
        }
        let Ok(mut owned) = owned_rx.await else {
            break 'session;
        };
        // M19：对端支持 fast 扩展时，全拥有用 have_all、全无用 have_none。
        let report = if remote_fast && owned.count() == metainfo.piece_count {
            Message::HaveAll
        } else if remote_fast && owned.count() == 0 {
            Message::HaveNone
        } else {
            Message::Bitfield(owned.as_bytes().to_vec())
        };
        if send_peer_message(&mut writer, &report, write_timeout)
            .await
            .is_err()
        {
            break 'session;
        }

        // 先 choke 对方，收到 Unchoke 指令后才允许请求。
        let mut peer_choking = true;
        // 本连接最近读取的 piece（M26：由 Storage 共享读缓存返回的 Arc；命中共享缓存不读盘）。
        let mut cached_piece: Option<(u32, Arc<Vec<u8>>)> = None;
        let mut last_received = Instant::now();
        let mut next_keepalive = last_received + config.keepalive_interval;

        loop {
            let wake_at = next_keepalive.min(last_received + config.idle_timeout);
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                directive = directive_rx.recv() => {
                    match directive {
                        Some(InboundDirective::Shutdown) | None => break,
                        Some(InboundDirective::Unchoke) => {
                            peer_choking = false;
                            if send_peer_message(&mut writer, &Message::Unchoke, write_timeout).await.is_err() {
                                break;
                            }
                        }
                        Some(InboundDirective::Choke) => {
                            peer_choking = true;
                            if send_peer_message(&mut writer, &Message::Choke, write_timeout).await.is_err() {
                                break;
                            }
                        }
                    }
                }
                _ = tokio::time::sleep_until(wake_at) => {
                    let now = Instant::now();
                    if now >= next_keepalive {
                        if send_peer_message(&mut writer, &Message::KeepAlive, write_timeout).await.is_err() {
                            break;
                        }
                        next_keepalive = now + config.keepalive_interval;
                    }
                    if now.duration_since(last_received) >= config.idle_timeout {
                        break;
                    }
                }
                have = have_rx.recv() => {
                    match have {
                        Ok(index) => {
                            // 新完成的 piece：更新本地位图并通知对端。
                            owned.set(index);
                            if send_peer_message(&mut writer, &Message::Have { index }, write_timeout).await.is_err() {
                                break;
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(_))
                        | Err(broadcast::error::RecvError::Closed) => {}
                    }
                }
                message = msg_rx.recv() => {
                    let Some(message) = message else { break; };
                    last_received = Instant::now();
                    let message = match message {
                        Ok(message) => message,
                        Err(_) => break,
                    };
                    match message {
                        Message::Interested => {
                            if event_tx.send(InboundEvent::Interested { peer }).is_err() {
                                break;
                            }
                        }
                        Message::Request { index, begin, length } => {
                            // 校验请求（§3.4 不变量）；被 choke、不合法或未拥有的一律忽略。
                            if peer_choking
                                || validate_inbound_request(&metainfo, index, begin, length).is_none()
                                || !owned.has(index)
                            {
                                continue;
                            }
                            let need_read = cached_piece
                                .as_ref()
                                .is_none_or(|(cached, _)| *cached != index);
                            if need_read {
                                let storage_handle = Arc::clone(&storage);
                                let read = tokio::task::spawn_blocking(move || {
                                    storage_handle.read_piece_cached(index)
                                })
                                .await;
                                match read {
                                    Ok(Ok(data)) => cached_piece = Some((index, data)),
                                    Ok(Err(err)) => {
                                        tracing::warn!(info_hash = %info_hash_hex, peer = %addr, piece = index, error = %err, "做种读取 piece 失败");
                                        break;
                                    }
                                    Err(_) => break,
                                }
                            }
                            let Some((_, data)) = &cached_piece else { continue; };
                            let start = begin as usize;
                            let end = start + length as usize;
                            let Some(slice) = data.get(start..end) else { continue; };
                            let block = slice.to_vec();
                            // M14 上传限速：按块字节数申请上传配额（每 torrent + 全局桶）；
                            // 被取消时结束连接。
                            if !config
                                .rate_limits
                                .acquire_upload(block.len() as u64, &cancel)
                                .await
                            {
                                break;
                            }
                            progress.add_uploaded_bytes(block.len() as u64);
                            // M28：发出的上传块字节计入该入站 peer 统计。
                            peer_stats.add_up(block.len() as u64);
                            let piece_message = Message::Piece { index, begin, block };
                            if send_peer_message(&mut writer, &piece_message, write_timeout).await.is_err() {
                                break;
                            }
                        }
                        Message::HashRequest {
                            pieces_root,
                            base_layer,
                            index,
                            length,
                            proof_layers,
                        } => {
                            // BEP 52 v2/v2-hybrid：按需响应 piece 层哈希请求；不支持的参数回 hash reject。
                            let response = match metainfo.v2_hash_response(
                                &pieces_root,
                                base_layer,
                                index,
                                length,
                                proof_layers,
                            ) {
                                Some(hashes) => Message::Hashes {
                                    pieces_root,
                                    base_layer,
                                    index,
                                    length,
                                    proof_layers,
                                    hashes,
                                },
                                None => Message::HashReject {
                                    pieces_root,
                                    base_layer,
                                    index,
                                    length,
                                    proof_layers,
                                },
                            };
                            if send_peer_message(&mut writer, &response, write_timeout)
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                        // 做种侧忽略对端的 choke/unchoke/bitfield/have/cancel/port/keepalive 等消息。
                        Message::Choke
                        | Message::Unchoke
                        | Message::NotInterested
                        | Message::Have { .. }
                        | Message::Bitfield(_)
                        | Message::Cancel { .. }
                        | Message::Piece { .. }
                        | Message::Port { .. }
                        | Message::Extended { .. }
                        | Message::KeepAlive
                        | Message::SuggestPiece { .. }
                        | Message::HaveAll
                        | Message::HaveNone
                        | Message::RejectRequest { .. }
                        | Message::AllowedFast { .. }
                        | Message::Hashes { .. }
                        | Message::HashReject { .. }
                        | Message::Unknown { .. } => {}
                    }
                }
            }
        }
    }

    progress.peer_disconnected();
    let _ = event_tx.send(InboundEvent::Closed { peer });
    tracing::debug!(info_hash = %info_hash_hex, peer = %addr, "入站 peer 连接结束");
}

/// 校验入站 request 是否满足 `docs/plan.md` §3.4 的块规则；合法时返回该 piece 的期望长度。
///
/// 规则：`index < piece_count`、`begin < piece_len`、`begin + len ≤ piece_len`、`0 < len ≤ BLOCK_SIZE`。
fn validate_inbound_request(
    metainfo: &Metainfo,
    index: u32,
    begin: u32,
    length: u32,
) -> Option<u32> {
    if index >= metainfo.piece_count {
        return None;
    }
    let piece_len = metainfo.piece_len(index);
    if begin >= piece_len || length == 0 || length > BLOCK_SIZE {
        return None;
    }
    let end = begin.checked_add(length)?;
    if end > piece_len {
        return None;
    }
    Some(piece_len)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use crate::MAX_MESSAGE_SIZE;
    use crate::peer::handshake::HANDSHAKE_LEN;

    const INFO_HASH: [u8; 20] = [0x11; 20];
    const OWN_PEER_ID: [u8; 20] = [0x22; 20];
    const REMOTE_PEER_ID: [u8; 20] = [0x33; 20];

    /// dummy peer 记录到的客户端握手字节。
    type RecordedHandshake = Arc<Mutex<Option<[u8; HANDSHAKE_LEN]>>>;

    /// 基础测试参数：piece_count 2，timeout 2 s，wait 500 ms。
    fn test_options(addr: SocketAddr) -> ProbeOptions {
        ProbeOptions {
            addr,
            info_hash: INFO_HASH,
            peer_id: OWN_PEER_ID,
            piece_count: 2,
            timeout: Duration::from_secs(2),
            wait: Duration::from_millis(500),
        }
    }

    /// 对端握手字节（info_hash 正确、peer_id 为远端）。
    fn remote_handshake() -> [u8; HANDSHAKE_LEN] {
        Handshake::new(INFO_HASH, REMOTE_PEER_ID).encode()
    }

    /// 拼一条原始消息帧：4 字节大端长度（含 id）+ id + 负载。
    fn frame(id: u8, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(5 + payload.len());
        out.extend_from_slice(&((payload.len() + 1) as u32).to_be_bytes());
        out.push(id);
        out.extend_from_slice(payload);
        out
    }

    /// 启动 dummy peer：接受一个连接、读取 68 字节客户端握手，然后把 `script` 返回的字节写回并关闭连接。
    async fn spawn_dummy_peer<F>(script: F) -> (SocketAddr, RecordedHandshake)
    where
        F: FnOnce(&[u8; HANDSHAKE_LEN]) -> Vec<u8> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("绑定 dummy peer 失败");
        let addr = listener.local_addr().expect("获取 dummy peer 地址失败");
        let recorded: RecordedHandshake = Arc::new(Mutex::new(None));
        let recorded_for_task = recorded.clone();
        tokio::spawn(async move {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let mut client_handshake = [0u8; HANDSHAKE_LEN];
            if stream.read_exact(&mut client_handshake).await.is_err() {
                return;
            }
            if let Ok(mut guard) = recorded_for_task.lock() {
                *guard = Some(client_handshake);
            }
            let response = script(&client_handshake);
            let _ = stream.write_all(&response).await;
            let _ = stream.flush().await;
        });
        (addr, recorded)
    }

    #[tokio::test]
    async fn probe_collects_have_and_stops_at_bitfield() {
        let (addr, recorded) = spawn_dummy_peer(|_| {
            let mut response = remote_handshake().to_vec();
            response.extend_from_slice(&frame(4, &0u32.to_be_bytes())); // have 0
            response.extend_from_slice(&frame(4, &1u32.to_be_bytes())); // have 1
            response.extend_from_slice(&frame(5, &[0xC0])); // bitfield: piece 0、1
            // bitfield 之后的消息不应再被读取。
            response.extend_from_slice(&frame(4, &0u32.to_be_bytes()));
            response
        })
        .await;

        let result = probe(&test_options(addr)).await.expect("probe 应成功");
        assert_eq!(result.addr, addr);
        assert_eq!(result.handshake.peer_id, REMOTE_PEER_ID);
        assert_eq!(result.handshake.reserved, [0u8; 8]);
        let bitfield = result.bitfield.expect("应收到 bitfield");
        assert_eq!(bitfield.piece_count(), 2);
        assert_eq!(bitfield.count(), 2);
        assert_eq!(bitfield.ranges(), vec![(0, 1)]);
        assert_eq!(result.have, vec![0, 1]);

        // dummy 收到的客户端握手应是 probe 提供的 own peer_id + reserved 全 0。
        let recorded = recorded.lock().expect("锁").expect("应记录客户端握手");
        assert_eq!(recorded, Handshake::new(INFO_HASH, OWN_PEER_ID).encode());
    }

    #[tokio::test]
    async fn probe_without_bitfield_succeeds_after_peer_closes() {
        let (addr, _recorded) = spawn_dummy_peer(|_| remote_handshake().to_vec()).await;
        let result = probe(&test_options(addr))
            .await
            .expect("握手成功后应成功返回");
        assert!(result.bitfield.is_none());
        assert!(result.have.is_empty());
    }

    #[tokio::test]
    async fn probe_records_have_and_ignores_other_messages() {
        let (addr, _recorded) = spawn_dummy_peer(|_| {
            let mut response = remote_handshake().to_vec();
            response.extend_from_slice(&[0, 0, 0, 0]); // keepalive
            response.extend_from_slice(&frame(1, &[])); // unchoke
            response.extend_from_slice(&frame(4, &1u32.to_be_bytes())); // have 1
            response.extend_from_slice(&frame(4, &0u32.to_be_bytes())); // have 0
            response.extend_from_slice(&frame(4, &1u32.to_be_bytes())); // have 1（重复）
            response
        })
        .await;

        let result = probe(&test_options(addr)).await.expect("应成功返回");
        assert!(result.bitfield.is_none());
        assert_eq!(result.have, vec![0, 1], "have 应升序去重");
    }

    #[tokio::test]
    async fn probe_rejects_garbage_after_handshake() {
        let (addr, _recorded) = spawn_dummy_peer(|_| {
            let mut response = remote_handshake().to_vec();
            response.extend_from_slice(&[0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x01]);
            response
        })
        .await;

        let err = probe(&test_options(addr))
            .await
            .expect_err("乱码应报协议错误");
        assert!(
            matches!(err, ProbeError::Protocol(MessageError::TooLarge { .. })),
            "实际：{err:?}"
        );
    }

    #[tokio::test]
    async fn probe_rejects_oversized_message() {
        let (addr, _recorded) = spawn_dummy_peer(|_| {
            let mut response = remote_handshake().to_vec();
            response.extend_from_slice(&((MAX_MESSAGE_SIZE as u32) + 1).to_be_bytes());
            response
        })
        .await;

        let err = probe(&test_options(addr))
            .await
            .expect_err("超长消息应报协议错误");
        assert!(
            matches!(err, ProbeError::Protocol(MessageError::TooLarge { .. })),
            "实际：{err:?}"
        );
    }

    #[tokio::test]
    async fn probe_rejects_handshake_with_wrong_info_hash() {
        let (addr, _recorded) =
            spawn_dummy_peer(|_| Handshake::new([0x99; 20], REMOTE_PEER_ID).encode().to_vec())
                .await;

        let err = probe(&test_options(addr))
            .await
            .expect_err("info_hash 不匹配应失败");
        assert!(
            matches!(err, ProbeError::Handshake(HandshakeError::InfoHashMismatch)),
            "实际：{err:?}"
        );
    }

    #[tokio::test]
    async fn probe_rejects_self_connection() {
        let (addr, _recorded) =
            spawn_dummy_peer(|_| Handshake::new(INFO_HASH, OWN_PEER_ID).encode().to_vec()).await;

        let err = probe(&test_options(addr))
            .await
            .expect_err("对端 peer_id 等于自己应失败");
        assert!(
            matches!(err, ProbeError::Handshake(HandshakeError::SelfConnection)),
            "实际：{err:?}"
        );
    }

    #[tokio::test]
    async fn probe_rejects_invalid_bitfield() {
        let (addr, _recorded) = spawn_dummy_peer(|_| {
            let mut response = remote_handshake().to_vec();
            // piece_count = 2，末字节只有高 2 位有效；0x01 落在填充位上。
            response.extend_from_slice(&frame(5, &[0x01]));
            response
        })
        .await;

        let err = probe(&test_options(addr))
            .await
            .expect_err("非法 bitfield 应报错");
        assert!(
            matches!(err, ProbeError::Bitfield(BitfieldError::TailBits)),
            "实际：{err:?}"
        );
    }

    #[tokio::test]
    async fn probe_reports_connection_failure() {
        // 绑定后立即释放端口，得到一个本地未监听端口。
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("绑定失败");
        let addr = listener.local_addr().expect("获取地址失败");
        drop(listener);

        let err = probe(&test_options(addr))
            .await
            .expect_err("连接被拒应失败");
        // Windows 对本地未监听端口的连接会重试到超时，其它平台通常立刻被拒：
        // 两种情况都应报告为连接失败。
        assert!(
            matches!(
                err,
                ProbeError::Connect { .. } | ProbeError::ConnectTimeout { .. }
            ),
            "实际：{err:?}"
        );
    }

    /// 启动一个只完成握手、之后保持连接但不发任何消息的 dummy peer。
    async fn spawn_silent_peer() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("绑定失败");
        let addr = listener.local_addr().expect("获取地址失败");
        tokio::spawn(async move {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let mut buf = [0u8; HANDSHAKE_LEN];
            if stream.read_exact(&mut buf).await.is_err() {
                return;
            }
            if stream.write_all(&remote_handshake()).await.is_err() {
                return;
            }
            let _ = stream.flush().await;
            // 保持连接打开、不发送任何消息，直到测试结束（运行时关闭）。
            tokio::time::sleep(Duration::from_secs(10)).await;
        });
        addr
    }

    #[tokio::test]
    async fn probe_returns_when_wait_expires_without_messages() {
        let addr = spawn_silent_peer().await;
        let options = ProbeOptions {
            wait: Duration::from_millis(150),
            timeout: Duration::from_secs(2),
            ..test_options(addr)
        };
        let start = Instant::now();
        let result = probe(&options).await.expect("wait 到期应正常返回");
        assert!(result.bitfield.is_none());
        assert!(result.have.is_empty());
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "wait 到期后应尽快返回，实际耗时 {:?}",
            start.elapsed()
        );
    }

    #[tokio::test]
    async fn probe_idle_timeout_ends_collection_early() {
        let addr = spawn_silent_peer().await;
        let options = ProbeOptions {
            wait: Duration::from_secs(5),
            timeout: Duration::from_millis(300),
            ..test_options(addr)
        };
        let start = Instant::now();
        let result = probe(&options).await.expect("空闲超时应正常返回");
        assert!(result.bitfield.is_none());
        assert!(result.have.is_empty());
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "空闲超时后应提前返回，实际耗时 {:?}",
            start.elapsed()
        );
    }

    #[tokio::test]
    async fn probe_times_out_waiting_for_handshake() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("绑定失败");
        let addr = listener.local_addr().expect("获取地址失败");
        tokio::spawn(async move {
            // 接受连接但从不回应握手；保持连接打开。
            let Ok((_stream, _)) = listener.accept().await else {
                return;
            };
            tokio::time::sleep(Duration::from_secs(10)).await;
        });

        let options = ProbeOptions {
            timeout: Duration::from_millis(200),
            ..test_options(addr)
        };
        let err = probe(&options).await.expect_err("等待握手超时应失败");
        assert!(matches!(err, ProbeError::HandshakeTimeout), "实际：{err:?}");
    }
}
