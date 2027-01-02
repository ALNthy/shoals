//! uTP（uTorrent Transport Protocol，BEP 29，M25，见 `docs/plan.md` §6 M25）。
//!
//! 自实现 UDP 之上的可靠有序字节流，供 BitTorrent peer 连接作为 TCP 的并存传输：
//! - 20 字节 v1 头部编码/解码、扩展头跳过与 Selective ACK（BEP 29 扩展 1）；
//! - 连接状态机：ST_SYN → ST_STATE（SYN-ACK）→ ST_DATA/ST_STATE 双向传输 → ST_FIN 优雅关闭 /
//!   ST_RESET 强制关闭；连接 ID 遵循 BEP 29：发起方以随机 `base` 作为接收 ID 并发送 SYN
//!   （`conn_id = base`），后续发送使用 `base + 1`；响应方发送 `conn_id = base`、接收 `base + 1`；
//! - 序列号按包（非字节）计数并处理 u16 回绕；接收端重排乱序包、丢弃重复/越界包、维护接收窗口；
//! - 重传与超时：基于 RTT/RTTVAR 的 RTO（`max(srtt + 4*rttvar, 500ms)`、初始 `initial_rto`、
//!   连续超时指数退避）、3 次重复 ACK 或 SACK 确认 ≥3 个后续包触发的快速重传；连续超时过多断开；
//! - LEDBAT 拥塞控制：以对端回传的单向延迟样本减去最近两分钟滑动最小基准得到排队延迟，
//!   按 BEP 29 公式调整拥塞窗口（目标延迟 100ms），丢包时窗口减半，超时后降到最小包长重新慢启动；
//! - 发送缓冲（写端异步接口 + 拥塞窗口/对端通告窗口约束）与接收缓冲（1 MiB，超限由通告窗口反压）。
//!
//! 裁剪（任务单记录）：不实现自动 MTU 探测（固定最大负载 1200 字节，超时后降为 150；不恢复）、
//! SACK 仅保留最近 512 个包位的位图；不实现加密/混淆（MSE 在 peer 层对字节流透明处理）；
//! `UtpEndpoint` 的端口复用策略为独立 UDP 端口（默认与 TCP 监听端口同号），不与 DHT/LSD 共享 UDP 套接字。

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::UdpSocket;
use tokio::sync::{Notify, oneshot};

/// uTP 版本号（BEP 29 当前版本为 1）。
pub const UTP_VERSION: u8 = 1;
/// 固定 uTP 头长度（不含扩展）。
pub const UTP_HEADER_LEN: usize = 20;
/// 单个 ST_DATA 包默认最大负载（留出 IP/UDP/uTP 头以避免常见 1500 MTU 分片）。
pub const UTP_MAX_PAYLOAD: usize = 1200;
/// 超时后的最小包负载（BEP 29：最小包 150 字节）。
pub const UTP_MIN_PAYLOAD: usize = 150;
/// 每连接接收缓冲上限（同时也是初始通告的接收窗口）。
pub const UTP_RX_CAPACITY: usize = 1024 * 1024;
/// 每连接待发送用户数据缓冲上限（写入端背压阈值）。
pub const UTP_TX_CAPACITY: usize = 1024 * 1024;
/// LEDBAT 目标排队延迟（100 ms，BEP 29）。
const CCONTROL_TARGET_US: f64 = 100_000.0;
/// LEDBAT 基准延迟滑动窗口（2 分钟）。
const BASE_DELAY_WINDOW: Duration = Duration::from_secs(120);
/// 基准延迟样本数量上限（防止长连接上无界增长）。
const MAX_DELAY_SAMPLES: usize = 4096;
/// 拥塞窗口上限（字节）。
const MAX_CWND: f64 = 1024.0 * 1024.0;
/// 默认初始拥塞窗口（16 个最大包）。
const INITIAL_CWND: f64 = 16.0 * UTP_MAX_PAYLOAD as f64;
/// 最大重排窗口（包数）；超出的乱序包丢弃。
const MAX_REORDER_PACKETS: u16 = 1024;
/// SACK 位图最大字节数（512 个包位）。
const SACK_MAX_BYTES: usize = 64;
/// 连续超时上限（达到后断开连接）。
const MAX_TIMEOUTS: u32 = 8;
/// SYN / SYN-ACK 最大重传次数。
const MAX_SYN_RETRIES: u32 = 4;
/// 连接关闭后（用户已丢弃流）保留连接状态等待 FIN 收尾的最长时间。
const DROP_LINGER: Duration = Duration::from_secs(2);
/// 驱动循环 ticker 周期（驱动重传、延迟 ACK 与超时检查）。
const DRIVER_TICK: Duration = Duration::from_millis(5);

/// uTP 端点配置（超时与包长；测试可缩短时间参数）。
#[derive(Debug, Clone)]
pub struct UtpConfig {
    /// 初始 RTO（BEP 29 建议 1000ms）。
    pub initial_rto: Duration,
    /// 最小 RTO（BEP 29：500ms）。
    pub min_rto: Duration,
    /// 最大 RTO。
    pub max_rto: Duration,
    /// SYN 握手总超时（connect 失败并返回错误；同时也约束 SYN 最大重试）。
    pub connect_timeout: Duration,
    /// 初始最大包负载。
    pub max_payload: usize,
    /// 初始拥塞窗口（字节）。
    pub initial_cwnd: usize,
}

impl Default for UtpConfig {
    fn default() -> Self {
        Self {
            initial_rto: Duration::from_millis(1000),
            min_rto: Duration::from_millis(500),
            max_rto: Duration::from_secs(60),
            connect_timeout: Duration::from_secs(3),
            max_payload: UTP_MAX_PAYLOAD,
            initial_cwnd: INITIAL_CWND as usize,
        }
    }
}

impl UtpConfig {
    fn normalized(&self) -> Self {
        let mut config = self.clone();
        config.max_payload = config.max_payload.clamp(UTP_MIN_PAYLOAD, UTP_MAX_PAYLOAD);
        config.initial_cwnd = config.initial_cwnd.max(config.max_payload);
        config.initial_rto = config.initial_rto.max(Duration::from_millis(1));
        config.min_rto = config.min_rto.min(config.max_rto);
        config
    }
}

/// uTP 包类型（BEP 29）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PacketType {
    /// 数据包（携带负载，消耗一个序列号）。
    Data = 0,
    /// 结束包（FIN，无负载，消耗一个序列号）。
    Fin = 1,
    /// 状态/ACK 包（无负载，不消耗序列号）。
    State = 2,
    /// 重置包（强制关闭）。
    Reset = 3,
    /// 连接同步包（SYN）。
    Syn = 4,
}

impl PacketType {
    fn from_nibble(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::Data),
            1 => Some(Self::Fin),
            2 => Some(Self::State),
            3 => Some(Self::Reset),
            4 => Some(Self::Syn),
            _ => None,
        }
    }
}

/// uTP v1 头（含可选的 Selective ACK 扩展位图）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UtpHeader {
    /// 包类型。
    pub packet_type: PacketType,
    /// 连接 ID（发送给对端的接收连接 ID）。
    pub connection_id: u16,
    /// 发送时刻的微秒时间戳（u32 回绕，仅用于相对延迟测量）。
    pub timestamp_microseconds: u32,
    /// 本端最近一次测得的「对端→本端」单向延迟（微秒）；初始无样本时为 0。
    pub timestamp_difference_microseconds: u32,
    /// 通告的接收窗口（字节）。
    pub wnd_size: u32,
    /// 包序列号（ST_DATA/ST_FIN 消耗；ST_STATE 不消耗）。
    pub seq_nr: u16,
    /// 本端最后按序收到的对端序列号。
    pub ack_nr: u16,
    /// Selective ACK 扩展位图负载（LSB-first；位 0 表示 `ack_nr + 2`）。
    pub selective_ack: Option<Vec<u8>>,
}

impl UtpHeader {
    /// 编码为 UDP 负载（20 字节头 + 可选 SACK 扩展）。`payload` 追加在头/扩展之后。
    pub fn encode(&self, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(UTP_HEADER_LEN + 2 + SACK_MAX_BYTES + payload.len());
        out.push(((self.packet_type as u8) << 4) | UTP_VERSION);
        out.push(if self.selective_ack.is_some() { 1 } else { 0 });
        out.extend_from_slice(&self.connection_id.to_be_bytes());
        out.extend_from_slice(&self.timestamp_microseconds.to_be_bytes());
        out.extend_from_slice(&self.timestamp_difference_microseconds.to_be_bytes());
        out.extend_from_slice(&self.wnd_size.to_be_bytes());
        out.extend_from_slice(&self.seq_nr.to_be_bytes());
        out.extend_from_slice(&self.ack_nr.to_be_bytes());
        if let Some(sack) = &self.selective_ack {
            // 扩展链：偏移 20 处是「下一个扩展类型」（0 结束）+ 本扩展长度 + 负载。
            out.push(0);
            out.push(sack.len().min(u8::MAX as usize) as u8);
            out.extend_from_slice(&sack[..sack.len().min(255)]);
        }
        out.extend_from_slice(payload);
        out
    }

    /// 解析一个 UDP 数据报；返回头部与负载切片。非法版本/类型/长度返回 `None`。
    pub fn parse(datagram: &[u8]) -> Option<(Self, &[u8])> {
        if datagram.len() < UTP_HEADER_LEN {
            return None;
        }
        let version = datagram[0] & 0x0f;
        if version != UTP_VERSION {
            return None;
        }
        let packet_type = PacketType::from_nibble(datagram[0] >> 4)?;
        let mut next_ext = datagram[1];
        let connection_id = u16::from_be_bytes([datagram[2], datagram[3]]);
        let timestamp_microseconds =
            u32::from_be_bytes([datagram[4], datagram[5], datagram[6], datagram[7]]);
        let timestamp_difference_microseconds =
            u32::from_be_bytes([datagram[8], datagram[9], datagram[10], datagram[11]]);
        let wnd_size = u32::from_be_bytes([datagram[12], datagram[13], datagram[14], datagram[15]]);
        let seq_nr = u16::from_be_bytes([datagram[16], datagram[17]]);
        let ack_nr = u16::from_be_bytes([datagram[18], datagram[19]]);
        let mut offset = UTP_HEADER_LEN;
        let mut selective_ack = None;
        while next_ext != 0 {
            if offset + 2 > datagram.len() {
                return None;
            }
            let ext_type = next_ext;
            let ext_len = datagram[offset + 1] as usize;
            let payload_start = offset + 2;
            let payload_end = payload_start.checked_add(ext_len)?;
            if payload_end > datagram.len() {
                return None;
            }
            if ext_type == 1 {
                selective_ack = Some(datagram[payload_start..payload_end].to_vec());
            }
            next_ext = datagram[offset];
            offset = payload_end;
        }
        let payload = &datagram[offset..];
        Some((
            Self {
                packet_type,
                connection_id,
                timestamp_microseconds,
                timestamp_difference_microseconds,
                wnd_size,
                seq_nr,
                ack_nr,
                selective_ack,
            },
            payload,
        ))
    }
}

// ---------------------------------------------------------------------------
// 序列号回绕比较
// ---------------------------------------------------------------------------

fn seq_lt(a: u16, b: u16) -> bool {
    (a.wrapping_sub(b) as i16) < 0
}

fn seq_le(a: u16, b: u16) -> bool {
    a == b || seq_lt(a, b)
}

fn seq_gt(a: u16, b: u16) -> bool {
    seq_lt(b, a)
}

// ---------------------------------------------------------------------------
// RTT/RTO 估计与 LEDBAT
// ---------------------------------------------------------------------------

/// RTT/RTO 估计器（BEP 29 公式：`timeout = max(rtt + rtt_var * 4, 500ms)`）。
#[derive(Debug, Clone)]
struct RttEstimator {
    srtt_us: Option<f64>,
    rttvar_us: f64,
    rto: Duration,
    min_rto: Duration,
    max_rto: Duration,
}

impl RttEstimator {
    fn new(config: &UtpConfig) -> Self {
        Self {
            srtt_us: None,
            rttvar_us: 0.0,
            rto: config.initial_rto.min(config.max_rto),
            min_rto: config.min_rto,
            max_rto: config.max_rto,
        }
    }

    fn rto(&self) -> Duration {
        self.rto
    }

    fn on_sample(&mut self, sample: Duration) {
        let sample_us = sample.as_secs_f64() * 1_000_000.0;
        if let Some(srtt) = self.srtt_us {
            let delta = (srtt - sample_us).abs();
            self.rttvar_us += (delta - self.rttvar_us) / 4.0;
            self.srtt_us = Some(srtt + (sample_us - srtt) / 8.0);
        } else {
            self.srtt_us = Some(sample_us);
            self.rttvar_us = sample_us / 2.0;
        }
        let srtt = self.srtt_us.unwrap_or(sample_us);
        let timeout_us = (srtt + 4.0 * self.rttvar_us).max(0.0);
        let timeout = Duration::from_secs_f64((timeout_us / 1_000_000.0).max(0.0));
        self.rto = timeout.clamp(self.min_rto, self.max_rto);
    }

    fn on_timeout(&mut self) {
        self.rto = (self.rto * 2).min(self.max_rto);
    }
}

/// LEDBAT 拥塞控制状态（BEP 29：延迟驱动的窗口控制 + 丢包减半）。
#[derive(Debug)]
struct Ledbat {
    cwnd: f64,
    min_cwnd: f64,
    target_delay_us: f64,
    samples: VecDeque<(Instant, u32)>,
    last_our_delay_us: Option<u32>,
}

impl Ledbat {
    fn new(initial_cwnd: f64) -> Self {
        Self {
            cwnd: initial_cwnd.max(UTP_MIN_PAYLOAD as f64),
            min_cwnd: UTP_MIN_PAYLOAD as f64,
            target_delay_us: CCONTROL_TARGET_US,
            samples: VecDeque::new(),
            last_our_delay_us: None,
        }
    }

    /// 记录一个对端回传的单向延迟样本（微秒），维护最近 2 分钟滑动最小基准。
    fn record_delay(&mut self, sample_us: u32, now: Instant) {
        // 0 表示对端尚无样本；i32::MAX 是某些客户端未初始化时的哨兵值。
        if sample_us == 0 || sample_us == i32::MAX as u32 {
            return;
        }
        let cutoff = now.checked_sub(BASE_DELAY_WINDOW);
        while let Some((timestamp, _)) = self.samples.front() {
            if cutoff.is_some_and(|cutoff| *timestamp < cutoff) {
                self.samples.pop_front();
            } else {
                break;
            }
        }
        self.samples.push_back((now, sample_us));
        while self.samples.len() > MAX_DELAY_SAMPLES {
            self.samples.pop_front();
        }
        let base = self
            .samples
            .iter()
            .map(|(_, sample)| *sample)
            .min()
            .unwrap_or(sample_us);
        self.last_our_delay_us = Some(sample_us.saturating_sub(base));
    }

    /// 收到 ACK 后按 BEP 29 公式调整窗口：`off_target = target - our_delay`，
    /// `scaled_gain = MAX_INCREASE_PER_RTT * delay_factor * window_factor`。
    fn on_ack(&mut self, acked_bytes: usize, in_flight_before: usize, max_payload: usize) {
        if acked_bytes == 0 || in_flight_before == 0 {
            return;
        }
        let our_delay = self.last_our_delay_us.unwrap_or(0) as f64;
        let delay_factor = (self.target_delay_us - our_delay) / self.target_delay_us;
        let window_factor = (acked_bytes as f64 / in_flight_before as f64).min(1.0);
        let scaled_gain = max_payload as f64 * delay_factor * window_factor;
        self.cwnd = (self.cwnd + scaled_gain).clamp(self.min_cwnd, MAX_CWND);
    }

    /// 检测到丢包：窗口减半（下限为一包）。
    fn on_loss(&mut self) {
        self.cwnd = (self.cwnd * 0.5).max(self.min_cwnd);
    }

    /// 超时：按 BEP 29 把窗口降到最小包长以便重新发送一个探测包。
    fn on_timeout(&mut self, min_payload: usize) {
        self.cwnd = (min_payload as f64).max(self.min_cwnd);
    }

    fn window(&self) -> f64 {
        self.cwnd
    }
}

// ---------------------------------------------------------------------------
// 连接状态与端点
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConnState {
    SynSent,
    SynRecv,
    Connected,
    Closed,
    Failed,
}

#[derive(Debug)]
struct SentPacket {
    seq: u16,
    data: Vec<u8>,
    sent_at: Instant,
    retransmits: u32,
    is_fin: bool,
    fast_retransmitted: bool,
}

#[derive(Debug)]
struct ConnInner {
    remote: SocketAddr,
    send_id: u16,
    recv_id: u16,
    state: ConnState,
    error: Option<(io::ErrorKind, &'static str)>,

    // 发送序列与缓冲
    next_seq: u16,
    outstanding: VecDeque<SentPacket>,
    unsent: VecDeque<u8>,
    write_closed: bool,
    fin_sent: bool,
    local_fin_acked: bool,
    user_dropped: bool,
    drop_deadline: Option<Instant>,

    // 接收序列与重排
    recv_ack_nr: u16,
    recv_buf: VecDeque<u8>,
    out_of_order: BTreeMap<u16, Vec<u8>>,
    out_of_order_bytes: usize,
    remote_fin: Option<u16>,
    eof: bool,

    // 握手/定时器/拥塞
    syn_seq: u16,
    syn_sent_at: Option<Instant>,
    syn_retries: u32,
    synack_sent_at: Option<Instant>,
    synack_retries: u32,
    connect_tx: Option<oneshot::Sender<io::Result<()>>>,
    last_event: Instant,
    rtt: RttEstimator,
    timeouts: u32,
    ledbat: Ledbat,
    max_payload: usize,
    remote_window: u32,
    acked_seq_nr: u16,
    duplicate_acks: u32,
    recent_acked: VecDeque<u16>,

    // 时间戳与 ACK
    reply_micro: u32,
    need_ack: bool,
    wake_read: bool,
    wake_write: bool,
    read_waker: Option<Waker>,
    write_waker: Option<Waker>,
}

impl ConnInner {
    fn new_outgoing(
        remote: SocketAddr,
        base_id: u16,
        syn_seq: u16,
        config: &UtpConfig,
        now: Instant,
        connect_tx: oneshot::Sender<io::Result<()>>,
    ) -> Self {
        Self {
            remote,
            send_id: base_id.wrapping_add(1),
            recv_id: base_id,
            state: ConnState::SynSent,
            error: None,
            next_seq: syn_seq.wrapping_add(1),
            outstanding: VecDeque::new(),
            unsent: VecDeque::new(),
            write_closed: false,
            fin_sent: false,
            local_fin_acked: false,
            user_dropped: false,
            drop_deadline: None,
            recv_ack_nr: 0,
            recv_buf: VecDeque::new(),
            out_of_order: BTreeMap::new(),
            out_of_order_bytes: 0,
            remote_fin: None,
            eof: false,
            syn_seq,
            syn_sent_at: None,
            syn_retries: 0,
            synack_sent_at: None,
            synack_retries: 0,
            connect_tx: Some(connect_tx),
            last_event: now,
            rtt: RttEstimator::new(config),
            timeouts: 0,
            ledbat: Ledbat::new(config.initial_cwnd as f64),
            max_payload: config.max_payload,
            remote_window: 0,
            acked_seq_nr: syn_seq.wrapping_sub(1),
            duplicate_acks: 0,
            recent_acked: VecDeque::new(),
            reply_micro: 0,
            need_ack: false,
            wake_read: false,
            wake_write: false,
            read_waker: None,
            write_waker: None,
        }
    }

    fn new_incoming(remote: SocketAddr, syn: &UtpHeader, config: &UtpConfig, now: Instant) -> Self {
        let base = syn.connection_id;
        let local_seq: u16 = rand::random();
        Self {
            remote,
            send_id: base,
            recv_id: base.wrapping_add(1),
            state: ConnState::SynRecv,
            error: None,
            next_seq: local_seq,
            outstanding: VecDeque::new(),
            unsent: VecDeque::new(),
            write_closed: false,
            fin_sent: false,
            local_fin_acked: false,
            user_dropped: false,
            drop_deadline: None,
            recv_ack_nr: syn.seq_nr,
            recv_buf: VecDeque::new(),
            out_of_order: BTreeMap::new(),
            out_of_order_bytes: 0,
            remote_fin: None,
            eof: false,
            syn_seq: syn.seq_nr,
            syn_sent_at: None,
            syn_retries: 0,
            synack_sent_at: None,
            synack_retries: 0,
            connect_tx: None,
            last_event: now,
            rtt: RttEstimator::new(config),
            timeouts: 0,
            ledbat: Ledbat::new(config.initial_cwnd as f64),
            max_payload: config.max_payload,
            remote_window: syn.wnd_size,
            acked_seq_nr: local_seq.wrapping_sub(1),
            duplicate_acks: 0,
            recent_acked: VecDeque::new(),
            reply_micro: 0,
            need_ack: true,
            wake_read: false,
            wake_write: false,
            read_waker: None,
            write_waker: None,
        }
    }

    fn rx_window(&self) -> u32 {
        let used = self.recv_buf.len() + self.out_of_order_bytes;
        UTP_RX_CAPACITY.saturating_sub(used).min(u32::MAX as usize) as u32
    }

    fn in_flight_bytes(&self) -> usize {
        self.outstanding
            .iter()
            .map(|packet| packet.data.len())
            .sum()
    }

    fn sack_mask(&self) -> Option<Vec<u8>> {
        if self.out_of_order.is_empty() {
            return None;
        }
        let base = self.recv_ack_nr.wrapping_add(2);
        let mut bytes = vec![0u8; SACK_MAX_BYTES];
        let limit = (SACK_MAX_BYTES * 8) as u16;
        let mut any = false;
        for &seq in self.out_of_order.keys() {
            let offset = seq.wrapping_sub(base);
            if offset < limit {
                bytes[(offset / 8) as usize] |= 1u8 << (offset % 8);
                any = true;
            }
        }
        if !any {
            return None;
        }
        let last_used = bytes.iter().rposition(|&byte| byte != 0).unwrap_or(0);
        let len = ((last_used / 4) + 1) * 4;
        bytes.truncate(len.min(SACK_MAX_BYTES));
        Some(bytes)
    }

    #[allow(clippy::too_many_arguments)]
    fn build_packet(
        &self,
        start: Instant,
        now: Instant,
        packet_type: PacketType,
        seq_nr: u16,
        payload: &[u8],
        include_sack: bool,
    ) -> Vec<u8> {
        let timestamp = (now.saturating_duration_since(start).as_micros() & 0xffff_ffff) as u32;
        let header = UtpHeader {
            packet_type,
            // BEP 29：ST_SYN 使用发起方期望接收 SYN-ACK 的连接 ID（recv_id）；
            // 其余所有包使用 send_id（发起方为 base+1，响应方为 base）。
            connection_id: if packet_type == PacketType::Syn {
                self.recv_id
            } else {
                self.send_id
            },
            timestamp_microseconds: timestamp,
            timestamp_difference_microseconds: self.reply_micro,
            wnd_size: self.rx_window(),
            seq_nr,
            ack_nr: self.recv_ack_nr,
            selective_ack: if include_sack { self.sack_mask() } else { None },
        };
        header.encode(payload)
    }

    fn take_wakers(&mut self) -> Vec<Waker> {
        let mut wakers = Vec::new();
        if self.wake_read {
            if let Some(waker) = self.read_waker.take() {
                wakers.push(waker);
            }
            self.wake_read = false;
        }
        if self.wake_write {
            if let Some(waker) = self.write_waker.take() {
                wakers.push(waker);
            }
            self.wake_write = false;
        }
        wakers
    }

    fn fail(&mut self, kind: io::ErrorKind, message: &'static str) {
        if self.state == ConnState::Failed {
            return;
        }
        self.state = ConnState::Failed;
        self.error = Some((kind, message));
        self.wake_read = true;
        self.wake_write = true;
        if let Some(tx) = self.connect_tx.take() {
            let _ = tx.send(Err(io::Error::new(kind, message)));
        }
    }

    fn set_connected(&mut self, now: Instant) {
        self.state = ConnState::Connected;
        self.synack_sent_at = None;
        self.last_event = now;
        if let Some(sent_at) = self.syn_sent_at {
            self.rtt.on_sample(now.saturating_duration_since(sent_at));
        }
        if let Some(tx) = self.connect_tx.take() {
            let _ = tx.send(Ok(()));
        }
    }

    fn on_received_data(&mut self, seq: u16, data: &[u8]) {
        let expected = self.recv_ack_nr.wrapping_add(1);
        let mut delivered = false;
        if seq == expected {
            self.recv_buf.extend(data.iter().copied());
            self.recv_ack_nr = seq;
            delivered = true;
            self.drain_reorder();
        } else if seq_gt(seq, expected) {
            let offset = seq.wrapping_sub(expected);
            if offset <= MAX_REORDER_PACKETS
                && !self.out_of_order.contains_key(&seq)
                && self.out_of_order_bytes + data.len() <= UTP_RX_CAPACITY
            {
                self.out_of_order.insert(seq, data.to_vec());
                self.out_of_order_bytes += data.len();
            }
        }
        // 重复/过旧 DATA 也回 ACK，让对端推进窗口。
        self.need_ack = true;
        if delivered || self.eof {
            self.wake_read = true;
        }
    }

    fn on_received_fin(&mut self, seq: u16) {
        let expected = self.recv_ack_nr.wrapping_add(1);
        if self.remote_fin.is_none() {
            if seq == expected {
                self.remote_fin = Some(seq);
                self.recv_ack_nr = seq;
                self.drain_reorder();
            } else if seq_gt(seq, expected) {
                let offset = seq.wrapping_sub(expected);
                if offset <= MAX_REORDER_PACKETS {
                    self.remote_fin = Some(seq);
                }
            } else {
                self.remote_fin = Some(seq);
            }
        }
        if self.remote_fin == Some(self.recv_ack_nr) {
            self.eof = true;
            self.wake_read = true;
        }
        self.need_ack = true;
    }

    fn drain_reorder(&mut self) {
        loop {
            let next = self.recv_ack_nr.wrapping_add(1);
            if let Some(data) = self.out_of_order.remove(&next) {
                self.out_of_order_bytes = self.out_of_order_bytes.saturating_sub(data.len());
                self.recv_buf.extend(data);
                self.recv_ack_nr = next;
                continue;
            }
            if self.remote_fin == Some(next) {
                self.recv_ack_nr = next;
                self.eof = true;
                self.wake_read = true;
                break;
            }
            break;
        }
        if self.remote_fin == Some(self.recv_ack_nr) {
            self.eof = true;
            self.wake_read = true;
        }
    }

    /// 处理入站包（含握手、ACK/SACK、数据/FIN/重置与时间戳）。
    fn handle_packet(
        &mut self,
        start: Instant,
        config: &UtpConfig,
        header: &UtpHeader,
        payload: &[u8],
        now: Instant,
        packets: &mut Vec<Vec<u8>>,
    ) {
        if self.state == ConnState::Failed || self.state == ConnState::Closed {
            return;
        }
        self.last_event = now;
        if header.timestamp_microseconds != 0 {
            let now_us = (now.saturating_duration_since(start).as_micros() & 0xffff_ffff) as u32;
            self.reply_micro = now_us.wrapping_sub(header.timestamp_microseconds);
        }
        self.ledbat
            .record_delay(header.timestamp_difference_microseconds, now);
        self.remote_window = header.wnd_size;

        match self.state {
            ConnState::SynSent => {
                if header.packet_type == PacketType::Reset {
                    self.fail(io::ErrorKind::ConnectionReset, "uTP 对端重置连接");
                    return;
                }
                if !matches!(header.packet_type, PacketType::State | PacketType::Data) {
                    return;
                }
                if header.ack_nr != self.syn_seq {
                    return;
                }
                // SYN-ACK：ST_STATE 时其 seq 是响应方下一条 DATA 的序号；ST_DATA 时 seq 是首条数据。
                self.acked_seq_nr = self.syn_seq;
                self.recv_ack_nr = header.seq_nr.wrapping_sub(1);
                self.rtt
                    .on_sample(now.saturating_duration_since(self.syn_sent_at.unwrap_or(now)));
                self.set_connected(now);
                if header.packet_type == PacketType::Data {
                    self.on_received_data(header.seq_nr, payload);
                }
            }
            ConnState::SynRecv => {
                if header.packet_type == PacketType::Reset {
                    self.fail(io::ErrorKind::ConnectionReset, "uTP 对端重置连接");
                    return;
                }
                if !matches!(header.packet_type, PacketType::State | PacketType::Data) {
                    return;
                }
                self.set_connected(now);
                self.process_payload_after_ack(start, config, header, payload, now, packets);
            }
            ConnState::Connected => {
                if header.packet_type == PacketType::Reset {
                    self.fail(io::ErrorKind::ConnectionReset, "uTP 对端重置连接");
                    return;
                }
                if header.packet_type == PacketType::Syn {
                    return;
                }
                self.process_payload_after_ack(start, config, header, payload, now, packets);
            }
            ConnState::Closed | ConnState::Failed => {}
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn process_payload_after_ack(
        &mut self,
        start: Instant,
        config: &UtpConfig,
        header: &UtpHeader,
        payload: &[u8],
        now: Instant,
        packets: &mut Vec<Vec<u8>>,
    ) {
        // 只接受不超过「下一条待发序列号 - 1」的 ACK（防止确认尚未发送的包）。
        let max_valid_ack = self.next_seq.wrapping_sub(1);
        if seq_le(header.ack_nr, max_valid_ack) {
            self.process_ack(start, config, header, now, packets);
        }
        match header.packet_type {
            PacketType::Data => {
                self.on_received_data(header.seq_nr, payload);
            }
            PacketType::Fin => {
                self.on_received_fin(header.seq_nr);
            }
            PacketType::State | PacketType::Syn | PacketType::Reset => {}
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn process_ack(
        &mut self,
        start: Instant,
        config: &UtpConfig,
        header: &UtpHeader,
        now: Instant,
        packets: &mut Vec<Vec<u8>>,
    ) {
        let ack_nr = header.ack_nr;
        let previous_acked = self.acked_seq_nr;
        let ack_advanced = seq_gt(ack_nr, previous_acked);
        if ack_advanced {
            self.acked_seq_nr = ack_nr;
        }
        let in_flight_before = self.in_flight_bytes();
        let mut acked_bytes = 0usize;
        let mut acked_seqs: Vec<u16> = Vec::new();

        // 累积 ACK：移除所有 seq <= acked_seq_nr 的未确认包。
        while let Some(front) = self.outstanding.front() {
            if !seq_le(front.seq, self.acked_seq_nr) {
                break;
            }
            let packet = self.outstanding.pop_front().expect("front 存在");
            acked_bytes += packet.data.len();
            acked_seqs.push(packet.seq);
            if packet.is_fin {
                self.local_fin_acked = true;
            }
            if packet.retransmits == 0 {
                self.rtt
                    .on_sample(now.saturating_duration_since(packet.sent_at));
            }
        }

        // SACK：位 i 表示 ack_nr + 2 + i 已被对端收到。
        if let Some(mask) = &header.selective_ack {
            for (byte_index, &byte) in mask.iter().enumerate() {
                for bit in 0..8u8 {
                    if byte & (1 << bit) == 0 {
                        continue;
                    }
                    let offset = (byte_index * 8 + bit as usize) as u16;
                    let seq = ack_nr.wrapping_add(2).wrapping_add(offset);
                    if let Some(position) = self.outstanding.iter().position(|p| p.seq == seq) {
                        let packet = self.outstanding.remove(position).expect("position 存在");
                        acked_bytes += packet.data.len();
                        acked_seqs.push(packet.seq);
                        if packet.retransmits == 0 {
                            self.rtt
                                .on_sample(now.saturating_duration_since(packet.sent_at));
                        }
                    }
                }
            }
        }

        for seq in acked_seqs {
            self.recent_acked.push_back(seq);
            while self.recent_acked.len() > 64 {
                self.recent_acked.pop_front();
            }
        }

        if acked_bytes > 0 {
            self.timeouts = 0;
            self.duplicate_acks = 0;
            let delay_sample_present = self.ledbat.last_our_delay_us.is_some();
            if delay_sample_present {
                self.ledbat
                    .on_ack(acked_bytes, in_flight_before, self.max_payload);
            } else {
                // 尚无延迟样本时按低延迟处理（initial cwnd 安全增长有上限）。
                self.ledbat
                    .on_ack(acked_bytes, in_flight_before, self.max_payload);
            }
            // 发送缓冲腾出空间：唤醒等待写入的任务。
            self.wake_write = true;
        } else if header.packet_type == PacketType::State
            && ack_nr == previous_acked
            && !self.outstanding.is_empty()
        {
            self.duplicate_acks += 1;
            if self.duplicate_acks >= 3 {
                self.duplicate_acks = 0;
                if let Some(position) = self
                    .outstanding
                    .iter()
                    .position(|packet| !packet.fast_retransmitted)
                {
                    self.ledbat.on_loss();
                    self.retransmit_packet(start, now, position, packets, false);
                }
            }
        }

        // 基于 SACK/累积确认的快速重传：若某个未确认包之后已有 >=3 个包被确认，重发它。
        if !self.outstanding.is_empty() && self.recent_acked.len() >= 3 {
            let mut loss_seen = false;
            let positions: Vec<usize> = self
                .outstanding
                .iter()
                .enumerate()
                .filter(|(_, packet)| {
                    !packet.fast_retransmitted
                        && self
                            .recent_acked
                            .iter()
                            .filter(|&&acked| seq_gt(acked, packet.seq))
                            .count()
                            >= 3
                })
                .map(|(index, _)| index)
                .collect();
            for position in positions {
                if position >= self.outstanding.len() {
                    continue;
                }
                if !loss_seen {
                    self.ledbat.on_loss();
                    loss_seen = true;
                }
                self.retransmit_packet(start, now, position, packets, true);
            }
        }
        let _ = config;
    }

    fn retransmit_packet(
        &mut self,
        start: Instant,
        now: Instant,
        position: usize,
        packets: &mut Vec<Vec<u8>>,
        fast: bool,
    ) {
        let Some(packet) = self.outstanding.get(position) else {
            return;
        };
        let packet_type = if packet.is_fin {
            PacketType::Fin
        } else {
            PacketType::Data
        };
        let seq = packet.seq;
        let data = packet.data.clone();
        let bytes = self.build_packet(start, now, packet_type, seq, &data, true);
        packets.push(bytes);
        self.need_ack = false;
        if let Some(packet) = self.outstanding.get_mut(position) {
            packet.retransmits += 1;
            packet.sent_at = now;
            let _ = fast;
            packet.fast_retransmitted = true;
        }
        self.last_event = now;
    }

    /// 驱动发送：首次/重传 SYN、SYN-ACK，发送窗口允许的数据与 FIN，以及待发 ACK。
    fn drive(&mut self, start: Instant, config: &UtpConfig, now: Instant) -> Vec<Vec<u8>> {
        let mut packets = Vec::new();
        match self.state {
            ConnState::SynSent => {
                let first = self.syn_sent_at.is_none();
                let due = self
                    .syn_sent_at
                    .is_none_or(|_| now >= self.last_event + self.rtt.rto());
                if first || due {
                    if !first {
                        self.syn_retries += 1;
                        let elapsed =
                            now.saturating_duration_since(self.syn_sent_at.unwrap_or(now));
                        if self.syn_retries > MAX_SYN_RETRIES || elapsed >= config.connect_timeout {
                            self.fail(io::ErrorKind::TimedOut, "uTP 连接超时");
                            return packets;
                        }
                        self.rtt.on_timeout();
                    }
                    self.syn_sent_at = Some(now);
                    self.last_event = now;
                    let packet =
                        self.build_packet(start, now, PacketType::Syn, self.syn_seq, &[], false);
                    packets.push(packet);
                }
            }
            ConnState::SynRecv => {
                let first = self.synack_sent_at.is_none();
                let due = self
                    .synack_sent_at
                    .is_none_or(|_| now >= self.last_event + self.rtt.rto());
                if first || due {
                    if !first {
                        self.synack_retries += 1;
                        if self.synack_retries > MAX_SYN_RETRIES {
                            self.fail(io::ErrorKind::TimedOut, "uTP SYN-ACK 超时");
                            return packets;
                        }
                        self.rtt.on_timeout();
                    }
                    self.synack_sent_at = Some(now);
                    self.last_event = now;
                    self.need_ack = false;
                    let packet =
                        self.build_packet(start, now, PacketType::State, self.next_seq, &[], false);
                    packets.push(packet);
                }
            }
            ConnState::Connected => {
                // 未确认包超时：重传全部未确认包并把窗口降到最小包长（BEP 29）。
                if !self.outstanding.is_empty() && now >= self.last_event + self.rtt.rto() {
                    self.timeouts += 1;
                    if self.timeouts > MAX_TIMEOUTS {
                        self.fail(io::ErrorKind::TimedOut, "uTP 重传超时");
                        return packets;
                    }
                    self.rtt.on_timeout();
                    self.max_payload = self.max_payload.min(UTP_MIN_PAYLOAD);
                    self.ledbat.on_timeout(self.max_payload);
                    self.last_event = now;
                    let positions: Vec<usize> = (0..self.outstanding.len()).collect();
                    for position in positions {
                        self.retransmit_packet(start, now, position, &mut packets, false);
                    }
                }

                // 发送新数据（受拥塞窗口与对端通告窗口约束）。
                let mut in_flight = self.in_flight_bytes();
                while !self.unsent.is_empty() {
                    let effective_window = self.ledbat.window().min(self.remote_window as f64);
                    let available = effective_window - in_flight as f64;
                    if available < 1.0 {
                        break;
                    }
                    let len = self
                        .unsent
                        .len()
                        .min(self.max_payload)
                        .min(available.floor() as usize);
                    if len == 0 {
                        break;
                    }
                    let payload: Vec<u8> = self.unsent.drain(..len).collect();
                    let seq = self.next_seq;
                    self.next_seq = self.next_seq.wrapping_add(1);
                    self.need_ack = false;
                    let packet =
                        self.build_packet(start, now, PacketType::Data, seq, &payload, true);
                    packets.push(packet);
                    self.outstanding.push_back(SentPacket {
                        seq,
                        data: payload,
                        sent_at: now,
                        retransmits: 0,
                        is_fin: false,
                        fast_retransmitted: false,
                    });
                    in_flight += len;
                    self.last_event = now;
                    self.wake_write = true;
                }

                // 用户关闭写端且待发数据已全部发出：发送 FIN（消耗一个序列号，无负载）。
                if self.write_closed && self.unsent.is_empty() && !self.fin_sent {
                    let seq = self.next_seq;
                    self.next_seq = self.next_seq.wrapping_add(1);
                    self.fin_sent = true;
                    self.need_ack = false;
                    let packet = self.build_packet(start, now, PacketType::Fin, seq, &[], true);
                    packets.push(packet);
                    self.outstanding.push_back(SentPacket {
                        seq,
                        data: Vec::new(),
                        sent_at: now,
                        retransmits: 0,
                        is_fin: true,
                        fast_retransmitted: false,
                    });
                    self.last_event = now;
                }

                // 仅有 ACK 需要发送（数据/FIN 已携带最新 ack_nr 与 SACK）。
                if self.need_ack {
                    let seq = self.next_seq;
                    let packet = self.build_packet(start, now, PacketType::State, seq, &[], true);
                    packets.push(packet);
                    self.need_ack = false;
                    self.last_event = now;
                }
            }
            ConnState::Closed | ConnState::Failed => {}
        }
        packets
    }

    fn should_remove(&mut self, now: Instant) -> bool {
        if self.state == ConnState::Failed {
            return true;
        }
        if !self.user_dropped {
            return false;
        }
        if let Some(deadline) = self.drop_deadline {
            if now >= deadline {
                self.state = ConnState::Closed;
                return true;
            }
        }
        self.local_fin_acked && self.state == ConnState::Connected
    }
}

/// 内部连接对象：流端与端点驱动共享同一 `ConnInner`。
struct Conn {
    remote: SocketAddr,
    inner: Mutex<ConnInner>,
}

/// 端点内部共享状态。
struct EndpointInner {
    start: Instant,
    config: UtpConfig,
    local_addr: SocketAddr,
    state: Mutex<EndpointState>,
    wake: Arc<Notify>,
    accept_notify: Notify,
}

struct EndpointState {
    conns: HashMap<(SocketAddr, u16), Arc<Conn>>,
    accept_queue: VecDeque<Arc<Conn>>,
    next_id: u16,
}

/// uTP 端点：UDP 套接字上的连接复用器（可同时进行多个出站/入站连接）。
#[derive(Clone)]
pub struct UtpEndpoint {
    inner: Arc<EndpointInner>,
}

impl UtpEndpoint {
    /// 绑定到 `addr` 并启动后台驱动任务（默认配置）。
    pub async fn bind(addr: SocketAddr) -> io::Result<Self> {
        Self::bind_with_config(addr, UtpConfig::default()).await
    }

    /// 绑定到 `addr` 并启动后台驱动任务（自定义超时/包长，测试用）。
    pub async fn bind_with_config(addr: SocketAddr, config: UtpConfig) -> io::Result<Self> {
        let config = config.normalized();
        let udp = UdpSocket::bind(addr).await?;
        let local_addr = udp.local_addr()?;
        let inner = Arc::new(EndpointInner {
            start: Instant::now(),
            config,
            local_addr,
            state: Mutex::new(EndpointState {
                conns: HashMap::new(),
                accept_queue: VecDeque::new(),
                next_id: rand::random::<u16>() & !1,
            }),
            wake: Arc::new(Notify::new()),
            accept_notify: Notify::new(),
        });
        let weak = Arc::downgrade(&inner);
        let wake = Arc::clone(&inner.wake);
        tokio::spawn(run_driver(weak, udp, wake));
        Ok(Self { inner })
    }

    /// 本端 UDP 地址。
    pub fn local_addr(&self) -> SocketAddr {
        self.inner.local_addr
    }

    /// 发起 uTP 连接（发送 ST_SYN，等待 SYN-ACK；失败返回 IO 错误）。
    pub async fn connect(&self, remote: SocketAddr) -> io::Result<UtpStream> {
        let now = Instant::now();
        let (tx, rx) = oneshot::channel();
        let conn = {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let mut base = state.next_id;
            state.next_id = state.next_id.wrapping_add(2);
            while state.conns.contains_key(&(remote, base))
                || state.conns.contains_key(&(remote, base.wrapping_add(1)))
            {
                base = state.next_id;
                state.next_id = state.next_id.wrapping_add(2);
            }
            let syn_seq: u16 = rand::random();
            let conn = Arc::new(Conn {
                remote,
                inner: Mutex::new(ConnInner::new_outgoing(
                    remote,
                    base,
                    syn_seq,
                    &self.inner.config,
                    now,
                    tx,
                )),
            });
            state.conns.insert((remote, base), Arc::clone(&conn));
            conn
        };
        self.inner.wake.notify_one();
        match rx.await {
            Ok(Ok(())) => Ok(UtpStream {
                conn,
                endpoint: Arc::clone(&self.inner),
            }),
            Ok(Err(err)) => Err(err),
            Err(_) => Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "uTP 端点已关闭",
            )),
        }
    }

    /// 接受一条入站 uTP 连接（ST_SYN 到达后即可返回，流上的读取会等待对端数据）。
    pub async fn accept(&self) -> io::Result<UtpStream> {
        loop {
            {
                let mut state = self
                    .inner
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if let Some(conn) = state.accept_queue.pop_front() {
                    return Ok(UtpStream {
                        conn,
                        endpoint: Arc::clone(&self.inner),
                    });
                }
            }
            self.inner.accept_notify.notified().await;
        }
    }
}

/// 驱动任务：接收 UDP 数据报、分发到连接、驱动所有连接发送与超时检查。
async fn run_driver(weak: Weak<EndpointInner>, udp: UdpSocket, wake: Arc<Notify>) {
    let mut buffer = [0u8; 2048];
    loop {
        let result = tokio::select! {
            biased;
            received = udp.recv_from(&mut buffer) => Some(received),
            _ = wake.notified() => None,
            _ = tokio::time::sleep(DRIVER_TICK) => None,
        };
        let Some(inner) = weak.upgrade() else {
            break;
        };
        if let Some(received) = result {
            match received {
                Ok((len, src)) => {
                    let now = Instant::now();
                    let extra = handle_datagram(&inner, &buffer[..len], src, now);
                    for packet in extra {
                        if let Err(err) = udp.send_to(&packet, src).await {
                            tracing::debug!(error = %err, "uTP UDP 发送失败");
                        }
                    }
                }
                Err(err) => {
                    // Windows 上向未监听端口发 UDP 可能触发 ConnectionReset；忽略并继续。
                    tracing::debug!(error = %err, "uTP UDP 接收错误（忽略）");
                }
            }
        }
        drive_all(&inner, &udp, Instant::now()).await;
    }
}

/// 处理一个入站 UDP 数据报；返回需要立即发送的响应包（如快速重传包）。
fn handle_datagram(
    inner: &Arc<EndpointInner>,
    datagram: &[u8],
    src: SocketAddr,
    now: Instant,
) -> Vec<Vec<u8>> {
    let Some((header, payload)) = UtpHeader::parse(datagram) else {
        return Vec::new();
    };
    let key = (src, header.connection_id);
    let existing = {
        let state = inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.conns.get(&key).cloned()
    };
    if let Some(conn) = existing {
        if header.packet_type == PacketType::Syn {
            // 重传的 SYN 命中已有连接（通常不会：响应方以 base+1 为键）；
            // 若键恰好碰撞则按「已有连接收到意外 SYN」忽略。
            return Vec::new();
        }
        let mut extra = Vec::new();
        let wakers = {
            let mut inner_conn = conn
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            inner_conn.handle_packet(
                inner.start,
                &inner.config,
                &header,
                payload,
                now,
                &mut extra,
            );
            inner_conn.take_wakers()
        };
        for waker in wakers {
            waker.wake();
        }
        return extra;
    }
    if header.packet_type == PacketType::Syn {
        let syn_key = (src, header.connection_id);
        let recv_key = (src, header.connection_id.wrapping_add(1));
        let mut state = inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(existing) = state.conns.get(&recv_key).cloned() {
            // 重复 SYN（SYN-ACK 可能丢失）：让已有连接立即重发 SYN-ACK。
            drop(state);
            {
                let mut existing_conn = existing
                    .inner
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                existing_conn.synack_sent_at = None;
            }
            inner.wake.notify_one();
            return Vec::new();
        }
        if state.conns.contains_key(&syn_key) {
            return Vec::new();
        }
        let conn = Arc::new(Conn {
            remote: src,
            inner: Mutex::new(ConnInner::new_incoming(src, &header, &inner.config, now)),
        });
        state.conns.insert(recv_key, Arc::clone(&conn));
        state.accept_queue.push_back(conn);
        drop(state);
        inner.accept_notify.notify_one();
        inner.wake.notify_one();
    }
    Vec::new()
}

/// 驱动所有连接：收集并发送待发包，唤醒等待者，清理已结束连接。
async fn drive_all(inner: &Arc<EndpointInner>, udp: &UdpSocket, now: Instant) {
    let conns: Vec<Arc<Conn>> = {
        let state = inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.conns.values().cloned().collect()
    };
    for conn in conns {
        let (packets, wakers, remove) = {
            let mut inner_conn = conn
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let packets = inner_conn.drive(inner.start, &inner.config, now);
            let wakers = inner_conn.take_wakers();
            let remove = inner_conn.should_remove(now);
            (packets, wakers, remove)
        };
        for packet in packets {
            if let Err(err) = udp
                .send_to(
                    &packet,
                    conn.inner
                        .lock()
                        .map(|c| c.remote)
                        .unwrap_or(inner.local_addr),
                )
                .await
            {
                tracing::debug!(error = %err, "uTP UDP 发送失败");
            }
        }
        for waker in wakers {
            waker.wake();
        }
        if remove {
            let mut state = inner
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.conns.retain(|_, value| !Arc::ptr_eq(value, &conn));
        }
    }
}

// ---------------------------------------------------------------------------
// 异步字节流
// ---------------------------------------------------------------------------

/// uTP 双向字节流；实现 `AsyncRead + AsyncWrite`，可直接交给 peer 握手、MSE 与消息编解码复用。
pub struct UtpStream {
    conn: Arc<Conn>,
    endpoint: Arc<EndpointInner>,
}

impl UtpStream {
    /// 对端 UDP 地址。
    pub fn remote_addr(&self) -> SocketAddr {
        self.conn.remote
    }

    /// 本端 UDP 地址。
    pub fn local_addr(&self) -> SocketAddr {
        self.endpoint.local_addr
    }

    fn clone_error(&self) -> Option<io::Error> {
        let inner = self
            .conn
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        inner
            .error
            .map(|(kind, message)| io::Error::new(kind, message))
    }
}

impl AsyncRead for UtpStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let wake = Arc::clone(&this.endpoint.wake);
        let mut inner = this
            .conn
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some((kind, message)) = inner.error {
            return Poll::Ready(Err(io::Error::new(kind, message)));
        }
        if !inner.recv_buf.is_empty() {
            let take = inner.recv_buf.len().min(buf.remaining());
            if take == 0 {
                return Poll::Ready(Ok(()));
            }
            let mut scratch = vec![0u8; take];
            for slot in &mut scratch {
                *slot = inner.recv_buf.pop_front().unwrap_or(0);
            }
            buf.put_slice(&scratch);
            inner.need_ack = true;
            drop(inner);
            wake.notify_one();
            return Poll::Ready(Ok(()));
        }
        if inner.eof {
            return Poll::Ready(Ok(()));
        }
        inner.read_waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl AsyncWrite for UtpStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let mut inner = this
            .conn
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some((kind, message)) = inner.error {
            return Poll::Ready(Err(io::Error::new(kind, message)));
        }
        if inner.write_closed || inner.user_dropped {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "uTP 写端已关闭",
            )));
        }
        if data.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let available = UTP_TX_CAPACITY.saturating_sub(inner.unsent.len());
        if available == 0 {
            inner.write_waker = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let take = available.min(data.len());
        inner.unsent.extend(data[..take].iter().copied());
        drop(inner);
        this.endpoint.wake.notify_one();
        Poll::Ready(Ok(take))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let Some(err) = self.get_mut().clone_error() {
            return Poll::Ready(Err(err));
        }
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        {
            let mut inner = this
                .conn
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some((kind, message)) = inner.error {
                return Poll::Ready(Err(io::Error::new(kind, message)));
            }
            inner.write_closed = true;
        }
        this.endpoint.wake.notify_one();
        Poll::Ready(Ok(()))
    }
}

impl Drop for UtpStream {
    fn drop(&mut self) {
        let now = Instant::now();
        {
            let mut inner = self
                .conn
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if !inner.user_dropped {
                inner.user_dropped = true;
                inner.write_closed = true;
                inner.drop_deadline = Some(now + DROP_LINGER);
            }
        }
        self.endpoint.wake.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn header_roundtrip_and_sack_extension() {
        let header = UtpHeader {
            packet_type: PacketType::Data,
            connection_id: 0x1234,
            timestamp_microseconds: 0xDEAD_BEEF,
            timestamp_difference_microseconds: 42,
            wnd_size: 65536,
            seq_nr: 7,
            ack_nr: 5,
            selective_ack: Some(vec![0b0000_0010, 0, 0, 0]),
        };
        let bytes = header.encode(b"hello");
        let (parsed, payload) = UtpHeader::parse(&bytes).expect("应能解析");
        assert_eq!(parsed, header);
        assert_eq!(payload, b"hello");
        assert_eq!(bytes[0], (PacketType::Data as u8) << 4 | 1);
    }

    #[test]
    fn header_rejects_invalid_version_type_and_truncated_extension() {
        let mut header = UtpHeader {
            packet_type: PacketType::State,
            connection_id: 1,
            timestamp_microseconds: 0,
            timestamp_difference_microseconds: 0,
            wnd_size: 0,
            seq_nr: 0,
            ack_nr: 0,
            selective_ack: None,
        }
        .encode(&[]);
        header[0] = 0x22; // 版本 2
        assert!(UtpHeader::parse(&header).is_none());
        header[0] = 0x52; // 非法类型 5
        assert!(UtpHeader::parse(&header).is_none());
        let mut bad_ext = UtpHeader {
            packet_type: PacketType::State,
            connection_id: 1,
            timestamp_microseconds: 0,
            timestamp_difference_microseconds: 0,
            wnd_size: 0,
            seq_nr: 0,
            ack_nr: 0,
            selective_ack: None,
        }
        .encode(&[]);
        bad_ext[1] = 1; // 声明有扩展但后面没有扩展数据
        assert!(UtpHeader::parse(&bad_ext).is_none());
    }

    #[test]
    fn header_skips_unknown_extensions() {
        let mut bytes = UtpHeader {
            packet_type: PacketType::Fin,
            connection_id: 9,
            timestamp_microseconds: 1,
            timestamp_difference_microseconds: 2,
            wnd_size: 3,
            seq_nr: 4,
            ack_nr: 5,
            selective_ack: None,
        }
        .encode(&[]);
        // 在头后添加未知扩展：类型 7，长度 3，负载 [1,2,3]，随后结束。
        bytes[1] = 7;
        bytes.extend_from_slice(&[0, 3, 1, 2, 3]);
        let (parsed, payload) = UtpHeader::parse(&bytes).expect("未知扩展应跳过");
        assert_eq!(parsed.packet_type, PacketType::Fin);
        assert!(parsed.selective_ack.is_none());
        assert!(payload.is_empty());
    }

    #[test]
    fn seq_wraparound_comparisons() {
        assert!(seq_lt(0xFFFE, 0x0001));
        assert!(seq_lt(0xFFFF, 0x0000));
        assert!(seq_le(0xFFFF, 0xFFFF));
        assert!(seq_gt(0x0002, 0xFFFF));
        assert!(!seq_gt(0xFFFF, 0x0001));
    }

    #[test]
    fn ledbat_grows_when_delay_below_target_and_shrinks_above_target() {
        let now = Instant::now();
        let mut ledbat = Ledbat::new(4800.0);
        ledbat.record_delay(10_000, now); // 基准 = 10ms，our_delay = 0
        let before = ledbat.window();
        ledbat.on_ack(1200, 1200, 1200);
        assert!(ledbat.window() > before, "低延迟应增长窗口");

        // 记录一次远高于基准的延迟（210ms - 10ms = 200ms > 100ms 目标）→ 窗口下降。
        ledbat.record_delay(210_000, now);
        let before = ledbat.window();
        ledbat.on_ack(1200, 1200, 1200);
        assert!(ledbat.window() < before, "高排队延迟应缩小窗口");
    }

    #[test]
    fn ledbat_base_delay_is_sliding_minimum_over_two_minutes() {
        let now = Instant::now();
        let mut ledbat = Ledbat::new(4800.0);
        ledbat.record_delay(50_000, now); // 基准 50ms
        ledbat.record_delay(150_000, now);
        assert_eq!(ledbat.last_our_delay_us, Some(100_000));
        // 超过 2 分钟后旧样本被移出，新基准变成 150ms，our_delay 归零。
        ledbat.record_delay(150_000, now + Duration::from_secs(121));
        assert_eq!(ledbat.last_our_delay_us, Some(0));
        // 0 和 i32::MAX 哨兵值不参与采样。
        ledbat.record_delay(0, now + Duration::from_secs(122));
        ledbat.record_delay(i32::MAX as u32, now + Duration::from_secs(122));
        assert_eq!(ledbat.last_our_delay_us, Some(0));
    }

    #[test]
    fn ledbat_loss_halves_and_timeout_collapses_window() {
        let mut ledbat = Ledbat::new(4800.0);
        ledbat.on_loss();
        assert_eq!(ledbat.window(), 2400.0);
        ledbat.on_timeout(UTP_MIN_PAYLOAD);
        assert_eq!(ledbat.window(), UTP_MIN_PAYLOAD as f64);
        ledbat.on_loss();
        assert_eq!(ledbat.window(), UTP_MIN_PAYLOAD as f64);
    }

    #[test]
    fn rtt_estimator_follows_bep29_formula() {
        let config = UtpConfig::default();
        let mut rtt = RttEstimator::new(&config);
        assert_eq!(rtt.rto(), Duration::from_millis(1000));
        rtt.on_sample(Duration::from_millis(100));
        // 首个样本：rtt=100ms, rttvar=50ms → rto = 100 + 200 = 300ms，但最小值 500ms。
        assert_eq!(rtt.rto(), Duration::from_millis(500));
        rtt.on_timeout();
        assert_eq!(rtt.rto(), Duration::from_millis(1000));
    }

    #[test]
    fn conn_handshake_ids_follow_bep29() {
        let config = UtpConfig::default();
        let now = Instant::now();
        let (tx, _rx) = oneshot::channel();
        let outgoing = ConnInner::new_outgoing(
            "127.0.0.1:6881".parse().unwrap(),
            0x2000,
            1,
            &config,
            now,
            tx,
        );
        assert_eq!(outgoing.send_id, 0x2001);
        assert_eq!(outgoing.recv_id, 0x2000);
        let syn = UtpHeader {
            packet_type: PacketType::Syn,
            connection_id: 0x3000,
            timestamp_microseconds: 0,
            timestamp_difference_microseconds: 0,
            wnd_size: 0,
            seq_nr: 1,
            ack_nr: 0,
            selective_ack: None,
        };
        let incoming =
            ConnInner::new_incoming("127.0.0.1:6882".parse().unwrap(), &syn, &config, now);
        assert_eq!(incoming.send_id, 0x3000);
        assert_eq!(incoming.recv_id, 0x3001);
        assert_eq!(incoming.recv_ack_nr, 1);
    }

    fn test_config() -> UtpConfig {
        UtpConfig {
            initial_rto: Duration::from_millis(40),
            min_rto: Duration::from_millis(15),
            max_rto: Duration::from_millis(500),
            connect_timeout: Duration::from_millis(800),
            max_payload: 1000,
            initial_cwnd: 4000,
        }
    }

    fn sample_bytes(len: usize) -> Vec<u8> {
        (0..len)
            .map(|index| ((index as u64 * 31 + 7) % 256) as u8)
            .collect()
    }

    #[tokio::test]
    async fn loopback_connect_transfer_and_fin() {
        let server = UtpEndpoint::bind_with_config("127.0.0.1:0".parse().unwrap(), test_config())
            .await
            .expect("绑定服务端失败");
        let client = UtpEndpoint::bind_with_config("127.0.0.1:0".parse().unwrap(), test_config())
            .await
            .expect("绑定客户端失败");
        let server_addr = server.local_addr();
        let accept_task = tokio::spawn(async move { server.accept().await });
        let mut client_stream =
            tokio::time::timeout(Duration::from_secs(3), client.connect(server_addr))
                .await
                .expect("uTP 连接超时")
                .expect("uTP 连接应成功");
        let mut server_stream = tokio::time::timeout(Duration::from_secs(3), accept_task)
            .await
            .expect("accept 超时")
            .expect("accept 任务不应 panic")
            .expect("accept 应成功");
        assert_eq!(client_stream.remote_addr(), server_addr);
        assert_eq!(server_stream.remote_addr(), client.local_addr());

        let data = sample_bytes(40_000);
        let expected = data.clone();
        let writer = tokio::spawn(async move {
            client_stream.write_all(&data).await.expect("写入失败");
            client_stream.shutdown().await.expect("shutdown 失败");
            // 保持流存活，直到对端读完（Drop 也会触发 FIN）。
            tokio::time::sleep(Duration::from_millis(500)).await;
        });
        let mut received = Vec::new();
        tokio::time::timeout(
            Duration::from_secs(5),
            server_stream.read_to_end(&mut received),
        )
        .await
        .expect("读取 uTP 数据超时")
        .expect("读取 uTP 数据失败");
        assert_eq!(received, expected);
        writer.await.expect("写任务不应 panic");
    }

    /// 测试用 UDP 代理：可在客户端→服务端方向按 DATA 包下标丢包、重排与重复。
    #[derive(Debug, Clone, Default)]
    struct ProxyPlan {
        drop_data: Vec<usize>,
        duplicate_data: Vec<usize>,
        reorder_data: Option<(usize, usize)>,
    }

    async fn spawn_udp_proxy(
        server_addr: SocketAddr,
        plan: ProxyPlan,
    ) -> (SocketAddr, Arc<Notify>) {
        let socket = UdpSocket::bind("127.0.0.1:0").await.expect("绑定代理失败");
        let proxy_addr = socket.local_addr().expect("代理地址");
        let stop = Arc::new(Notify::new());
        let stop_task = Arc::clone(&stop);
        tokio::spawn(async move {
            let mut client_addr: Option<SocketAddr> = None;
            let mut data_index = 0usize;
            let mut reorder_hold: Option<Vec<u8>> = None;
            let mut buffer = [0u8; 2048];
            loop {
                tokio::select! {
                    _ = stop_task.notified() => break,
                    received = socket.recv_from(&mut buffer) => {
                        let Ok((len, src)) = received else { continue; };
                        if src == server_addr {
                            if let Some(client) = client_addr {
                                let _ = socket.send_to(&buffer[..len], client).await;
                            }
                            continue;
                        }
                        client_addr = Some(src);
                        let packet = &buffer[..len];
                        let mut forward: Vec<Vec<u8>> = Vec::new();
                        if let Some((header, _)) = UtpHeader::parse(packet) {
                            if header.packet_type == PacketType::Data {
                                let index = data_index;
                                data_index += 1;
                                if plan.drop_data.contains(&index) {
                                    continue;
                                }
                                if plan.reorder_data == Some((index, index.wrapping_add(1))) {
                                    reorder_hold = Some(packet.to_vec());
                                    continue;
                                }
                                if let Some((first, _)) = plan.reorder_data {
                                    if index == first + 1 {
                                        if let Some(held) = reorder_hold.take() {
                                            forward.push(held);
                                        }
                                    }
                                }
                                if plan.duplicate_data.contains(&index) {
                                    forward.push(packet.to_vec());
                                }
                            }
                        }
                        forward.push(packet.to_vec());
                        for out in forward {
                            let _ = socket.send_to(&out, server_addr).await;
                        }
                    }
                }
            }
        });
        (proxy_addr, stop)
    }

    #[tokio::test]
    async fn loss_reorder_and_duplicate_packets_still_deliver_data() {
        let server = UtpEndpoint::bind_with_config("127.0.0.1:0".parse().unwrap(), test_config())
            .await
            .expect("绑定服务端失败");
        let server_addr = server.local_addr();
        let client = UtpEndpoint::bind_with_config("127.0.0.1:0".parse().unwrap(), test_config())
            .await
            .expect("绑定客户端失败");
        let plan = ProxyPlan {
            drop_data: vec![1],
            duplicate_data: vec![2],
            reorder_data: Some((4, 5)),
        };
        let (proxy_addr, stop) = spawn_udp_proxy(server_addr, plan).await;
        let accept_task = tokio::spawn(async move { server.accept().await });
        let mut client_stream =
            tokio::time::timeout(Duration::from_secs(3), client.connect(proxy_addr))
                .await
                .expect("经代理连接超时")
                .expect("经代理连接应成功");
        let mut server_stream = tokio::time::timeout(Duration::from_secs(3), accept_task)
            .await
            .expect("accept 超时")
            .expect("accept 任务不应 panic")
            .expect("accept 应成功");

        let data = sample_bytes(20_000);
        let expected = data.clone();
        let writer = tokio::spawn(async move {
            client_stream.write_all(&data).await.expect("写入失败");
            client_stream.shutdown().await.expect("shutdown 失败");
            tokio::time::sleep(Duration::from_millis(500)).await;
        });
        let mut received = Vec::new();
        tokio::time::timeout(
            Duration::from_secs(8),
            server_stream.read_to_end(&mut received),
        )
        .await
        .expect("丢包/乱序后读取超时")
        .expect("读取失败");
        assert_eq!(received, expected);
        writer.await.expect("写任务不应 panic");
        stop.notify_one();
    }

    #[tokio::test]
    async fn connect_times_out_when_peer_does_not_respond() {
        let client = UtpEndpoint::bind_with_config("127.0.0.1:0".parse().unwrap(), test_config())
            .await
            .expect("绑定客户端失败");
        // 绑定一个不使用（未监听）的 UDP 地址：SYN 无人应答。
        let silent = UdpSocket::bind("127.0.0.1:0").await.expect("绑定地址失败");
        let silent_addr = silent.local_addr().expect("地址");
        let result = tokio::time::timeout(Duration::from_secs(3), client.connect(silent_addr))
            .await
            .expect("connect 不应挂起");
        assert!(result.is_err(), "无响应对端应超时失败");
    }

    #[tokio::test]
    async fn lost_data_eventually_times_out_and_errors_stream() {
        let server = UtpEndpoint::bind_with_config("127.0.0.1:0".parse().unwrap(), test_config())
            .await
            .expect("绑定服务端失败");
        let server_addr = server.local_addr();
        let client = UtpEndpoint::bind_with_config("127.0.0.1:0".parse().unwrap(), test_config())
            .await
            .expect("绑定客户端失败");
        let plan = ProxyPlan {
            drop_data: (0..10_000).collect(),
            ..ProxyPlan::default()
        };
        let (proxy_addr, stop) = spawn_udp_proxy(server_addr, plan).await;
        let accept_task = tokio::spawn(async move { server.accept().await });
        let mut client_stream =
            tokio::time::timeout(Duration::from_secs(3), client.connect(proxy_addr))
                .await
                .expect("连接超时")
                .expect("SYN/SYN-ACK 应经代理完成");
        let _server_stream = tokio::time::timeout(Duration::from_secs(3), accept_task)
            .await
            .expect("accept 超时")
            .expect("accept 任务不应 panic")
            .expect("accept 应成功");
        client_stream
            .write_all(b"all these packets are dropped")
            .await
            .expect("写入本地缓冲应成功");
        let mut buf = [0u8; 16];
        let read_result =
            tokio::time::timeout(Duration::from_secs(5), client_stream.read(&mut buf))
                .await
                .expect("连续超时后应尽快返回错误而不是挂起");
        assert!(read_result.is_err(), "全部数据丢失应触发连接超时错误");
        stop.notify_one();
    }
}
