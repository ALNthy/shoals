//! HTTP(S) tracker 交互（M2，见 `docs/plan.md` §6 M2）。
//!
//! 范围：BEP 3 + compact（BEP 23）的 HTTP(S) announce 与响应解析。
//! 不做：UDP tracker、周期刷新、`event` 参数（M4 起再用）、tracker 层级策略
//! （`announce-list` 已由 [`crate::metainfo`] 展平）。
//!
//! 关键约定：
//! - 只支持 `http://` 与 `https://` 两种 scheme，其它 scheme 判定为不支持；
//! - 构造 announce URL 时原样保留 tracker 原始 query 的字节，不重新编码；
//! - 响应中的 peer 按 `SocketAddr` 去重并保留首次出现顺序；
//! - 错误统一用 [`TrackerError`]。

use std::collections::HashSet;
use std::fmt::Write as _;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::time::Duration;

use rand::Rng;

use crate::bencode::{self, Node, Value};

/// 默认向 tracker 声称的监听端口。
pub const DEFAULT_PORT: u16 = 6881;

/// 默认向 tracker 请求的 peer 数量（`numwant`）。
pub const DEFAULT_NUMWANT: u32 = 50;

/// 连接超时（10 s，见 `docs/plan.md` §3.3）；定义在 crate 根，供各模块共用。
pub use crate::CONNECT_TIMEOUT;

/// announce 的默认总超时（20 s，CLI `--timeout` 的默认值）。
pub const DEFAULT_ANNOUNCE_TIMEOUT: Duration = Duration::from_secs(20);

/// tracker 未返回 `interval` 时使用的默认值（秒）。
pub const DEFAULT_INTERVAL: u64 = 1800;

/// `interval` 下限（秒）：小于该值夹到 60。
pub const MIN_INTERVAL: u64 = 60;

/// `interval` 上限（秒）：大于该值夹到 6 小时。
pub const MAX_INTERVAL: u64 = 6 * 60 * 60;

/// 单次 GET 允许的最大重定向次数。
pub const MAX_REDIRECTS: usize = 10;

/// `peer_id` 的 8 字节前缀（`-BT0001-`）。
pub const PEER_ID_PREFIX: &[u8; 8] = b"-BT0001-";

/// announce 的生命周期事件（`event` 参数，BEP 3）。
///
/// M2 不发送 event（[`AnnounceParams::event`] 为 `None`）；M4 起按需要携带 started/completed/stopped。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnnounceEvent {
    /// 开始下载（`started`）。
    Started,
    /// 下载完成（`completed`）。
    Completed,
    /// 停止（`stopped`）。
    Stopped,
}

impl AnnounceEvent {
    /// 查询串中使用的文本形式。
    pub fn as_str(self) -> &'static str {
        match self {
            AnnounceEvent::Started => "started",
            AnnounceEvent::Completed => "completed",
            AnnounceEvent::Stopped => "stopped",
        }
    }
}

/// 一次 announce 请求所需的参数。
///
/// `peer_id` 由调用方提供：[`generate_peer_id`] 生成随机值，测试可注入固定值。
/// `event` 为 `None` 时不发送 `event` 参数（M2 行为）；M5 起使用 [`AnnounceEvent`]。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnnounceParams {
    /// 20 字节 info hash（来自 `Metainfo::info_hash`）。
    pub info_hash: [u8; 20],
    /// 20 字节 peer id。
    pub peer_id: [u8; 20],
    /// 向 tracker 声称的监听端口。
    pub port: u16,
    /// 已上传字节数（M2 固定为 0）。
    pub uploaded: u64,
    /// 已下载字节数（M2 固定为 0）。
    pub downloaded: u64,
    /// 还需下载的字节数（M2 传 `total_length`）。
    pub left: u64,
    /// 向 tracker 请求的 peer 数量。
    pub numwant: u32,
    /// 生命周期事件；`None` 表示不发送 `event` 参数。
    pub event: Option<AnnounceEvent>,
    /// 向 tracker 通告的本端 IP（M18；`None` 不发送 `ip` 参数，由 tracker 按来源地址识别）。
    pub ip: Option<std::net::IpAddr>,
}

impl AnnounceParams {
    /// 以默认值构造：`port` 为 [`DEFAULT_PORT`]，`uploaded`/`downloaded` 为 0，`numwant` 为 [`DEFAULT_NUMWANT`]，
    /// `event` 为 `None`。
    pub fn new(info_hash: [u8; 20], peer_id: [u8; 20], left: u64) -> Self {
        Self {
            info_hash,
            peer_id,
            port: DEFAULT_PORT,
            uploaded: 0,
            downloaded: 0,
            left,
            numwant: DEFAULT_NUMWANT,
            event: None,
            ip: None,
        }
    }
}

/// tracker 响应的解析结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnnounceResponse {
    /// 建议的再次 announce 间隔（秒，已夹到 [`MIN_INTERVAL`]..=[`MAX_INTERVAL`]）。
    pub interval: u64,
    /// 去重后的 peer 地址列表（保留首次出现顺序）。
    pub peers: Vec<SocketAddr>,
}

/// tracker 交互与响应解析的错误。
#[derive(Debug, thiserror::Error)]
pub enum TrackerError {
    /// tracker URL 使用了不支持的 scheme（不是 http/https）。
    #[error("不支持的 tracker 协议：{scheme}")]
    UnsupportedScheme {
        /// 实际的 scheme 文本。
        scheme: String,
    },
    /// tracker URL 无效（无 scheme、为空或拼接后无法解析）。
    #[error("无效的 tracker URL：{url}")]
    InvalidUrl {
        /// 原始 tracker URL。
        url: String,
    },
    /// tracker 返回了非 2xx 的 HTTP 状态码。
    #[error("tracker 返回 HTTP 状态码 {status}")]
    HttpStatus {
        /// HTTP 状态码。
        status: u16,
    },
    /// 网络请求失败（DNS、连接、超时、TLS、读取响应体等）。
    ///
    /// `message` 取错误链最底层的描述，不含 URL（避免把 `info_hash`、`peer_id`、
    /// tracker 原 query 中的 passkey 等打进输出）；`source` 保留底层 `reqwest::Error`
    /// 供调用方判断超时等原因。
    #[error("HTTP 请求失败：{message}")]
    Http {
        /// 错误链最底层的描述。
        message: String,
        /// 底层 reqwest 错误。
        #[source]
        source: reqwest::Error,
    },
    /// 响应体不是合法 bencode。
    #[error("tracker 响应不是合法 bencode：{source}")]
    Bencode {
        /// 底层 bencode 解析错误（带偏移）。
        #[from]
        source: bencode::Error,
    },
    /// 响应体是合法 bencode 但顶层不是字典。
    #[error("tracker 响应顶层必须是字典")]
    ResponseNotDict,
    /// tracker 在响应中返回了 `failure reason`。
    #[error("tracker 返回错误：{reason}")]
    FailureReason {
        /// tracker 给出的原始原因文本。
        reason: String,
    },
    /// `peers` / `peers6` 字段结构无效。
    #[error("tracker 响应的 peers 无效：{reason}")]
    InvalidPeers {
        /// 具体原因。
        reason: &'static str,
    },
    /// 无效的 UDP tracker URL（scheme 或 host:port 解析失败）。
    #[error("无效的 UDP tracker URL：{url}")]
    InvalidUdpUrl {
        /// 原始 URL。
        url: String,
    },
    /// 网络请求 IO 错误（UDP 路径使用）。
    #[error("网络请求失败：{0}")]
    Io(#[from] std::io::Error),
    /// UDP tracker 请求超时（重试后仍无响应）。
    #[error("UDP tracker 请求超时")]
    UdpTimeout,
    /// UDP tracker 返回 `action=3` 错误包。
    #[error("UDP tracker 返回错误：{message}")]
    UdpTrackerError {
        /// tracker 给出的错误文本。
        message: String,
    },
    /// UDP tracker 响应格式无效。
    #[error("UDP tracker 响应无效：{reason}")]
    UdpResponse {
        /// 具体原因。
        reason: &'static str,
    },
}

impl TrackerError {
    /// 把 `reqwest::Error` 包装为 [`TrackerError::Http`]，`message` 取错误链最底层的描述。
    fn http(source: reqwest::Error) -> Self {
        let mut current: &(dyn std::error::Error + 'static) = &source;
        while let Some(next) = current.source() {
            current = next;
        }
        Self::Http {
            message: current.to_string(),
            source,
        }
    }
}

/// 判断 tracker URL 是否使用受支持的 scheme（`http`/`https`，大小写不敏感）。
///
/// 空字符串、没有 `://` 或 scheme 为空的 URL 返回 `false`。
pub fn is_supported_scheme(url: &str) -> bool {
    match split_scheme(url) {
        Some((scheme, _)) => {
            scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")
        }
        None => false,
    }
}

/// 在第一个 `://` 处切分 URL 的 scheme 与剩余部分；没有 scheme 或 scheme 为空时返回 `None`。
fn split_scheme(url: &str) -> Option<(&str, &str)> {
    let (scheme, rest) = url.split_once("://")?;
    if scheme.is_empty() {
        None
    } else {
        Some((scheme, rest))
    }
}

/// 构造 announce 请求 URL。
///
/// 规则（`docs/plan.md` §6 M2）：
/// - 仅接受 `http://`、`https://`，其它 scheme 返回 [`TrackerError::UnsupportedScheme`]；
/// - 先去掉原 URL 的 fragment 与 query，再按 `<base>?<原 query 原样>&<参数>` 拼接；
///   原 query 的字节不得重新编码（例如 `passkey=ab%2Fcd` 保持不变）；无原 query 时直接 `?<参数>`；
/// - 参数顺序固定为：`info_hash`、`peer_id`、`port`、`uploaded`、`downloaded`、`left`、
///   `compact=1`、`numwant`；M2 不发送 `event`；
/// - `info_hash` 与 `peer_id` 的每个字节编码为大写 `%XX`（各 60 字符）。
///
/// # 错误
/// - 没有 scheme（含空字符串）：[`TrackerError::InvalidUrl`]；
/// - 非 http/https scheme：[`TrackerError::UnsupportedScheme`]；
/// - 拼接结果无法被解析为合法 URL：[`TrackerError::InvalidUrl`]。
pub fn build_announce_url(
    tracker_url: &str,
    params: &AnnounceParams,
) -> Result<String, TrackerError> {
    let Some((scheme, _)) = split_scheme(tracker_url) else {
        return Err(TrackerError::InvalidUrl {
            url: tracker_url.to_string(),
        });
    };
    if !(scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")) {
        return Err(TrackerError::UnsupportedScheme {
            scheme: scheme.to_string(),
        });
    }

    // 先去 fragment（第一个 '#' 起），再分离原 query（第一个 '?' 之后）。
    let without_fragment = tracker_url.split('#').next().unwrap_or("");
    let (base, original_query) = match without_fragment.split_once('?') {
        Some((base, query)) => (base, Some(query)),
        None => (without_fragment, None),
    };

    let mut url = String::with_capacity(tracker_url.len() + 200);
    url.push_str(base);
    url.push('?');
    if let Some(query) = original_query {
        if !query.is_empty() {
            url.push_str(query);
            url.push('&');
        }
    }
    url.push_str("info_hash=");
    url.push_str(&percent_encode_all(&params.info_hash));
    url.push_str("&peer_id=");
    url.push_str(&percent_encode_all(&params.peer_id));
    let _ = write!(
        url,
        "&port={}&uploaded={}&downloaded={}&left={}&compact=1&numwant={}",
        params.port, params.uploaded, params.downloaded, params.left, params.numwant
    );
    // M18：显式通告 IP（`--announce-ip`）；未给出时不发送，保持旧行为。
    if let Some(ip) = params.ip {
        let _ = write!(url, "&ip={ip}");
    }
    // event 只在显式设置时附加在参数末尾；None 时保持 M2 行为（不发送 event）。
    if let Some(event) = params.event {
        url.push_str("&event=");
        url.push_str(event.as_str());
    }

    // 用 url crate 校验最终 URL 合法；它不参与 query 的重新组装，因此不会改写原 query 字节。
    if url::Url::parse(&url).is_err() {
        return Err(TrackerError::InvalidUrl {
            url: tracker_url.to_string(),
        });
    }
    Ok(url)
}

/// RFC 3986 percent-encoding：unreserved（`A-Z a-z 0-9 - . _ ~`）原样输出，
/// 其余字节编码为大写 `%XX`（空格是 `%20`，不是 `+`）。
pub fn percent_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 3);
    for &byte in bytes {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(byte));
        } else {
            push_percent_encoded(&mut out, byte);
        }
    }
    out
}

/// 每个字节都编码为大写 `%XX`（用于 `info_hash`、`peer_id`：20 字节 → 60 字符）。
pub fn percent_encode_all(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 3);
    for &byte in bytes {
        push_percent_encoded(&mut out, byte);
    }
    out
}

/// 把单个字节按大写 `%XX` 追加到 `out`。
fn push_percent_encoded(out: &mut String, byte: u8) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    out.push('%');
    out.push(char::from(HEX[usize::from(byte >> 4)]));
    out.push(char::from(HEX[usize::from(byte & 0x0f)]));
}

/// 生成随机 `peer_id`：`-BT0001-` + 12 个随机字母数字（`A-Za-z0-9`），共 20 字节。
///
/// 每次调用重新生成、不持久化（`docs/plan.md` §6 M2）。
pub fn generate_peer_id() -> [u8; 20] {
    const ALPHABET: &[u8; 62] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    let mut id = [0u8; 20];
    id[..PEER_ID_PREFIX.len()].copy_from_slice(PEER_ID_PREFIX);
    let mut rng = rand::thread_rng();
    for slot in &mut id[PEER_ID_PREFIX.len()..] {
        *slot = ALPHABET[rng.gen_range(0..ALPHABET.len())];
    }
    id
}

/// 构建 HTTP 客户端：UA 为 `btd/<版本>`、连接超时由参数给定、最多重定向 [`MAX_REDIRECTS`] 次。
///
/// 多个 announce 可复用同一个客户端；单次请求的总超时在 [`announce`] 中按 `--timeout` 设置。
pub fn build_http_client(connect_timeout: Duration) -> Result<reqwest::Client, TrackerError> {
    build_http_client_with_proxy(connect_timeout, None)
}

/// 构造 HTTP 客户端（M22）：可选经 SOCKS5 代理（`socks5h://`，DNS 由代理解析）。
///
/// 未给出代理时与 [`build_http_client`] 完全等价。
pub fn build_http_client_with_proxy(
    connect_timeout: Duration,
    proxy: Option<&crate::socks5::Socks5Proxy>,
) -> Result<reqwest::Client, TrackerError> {
    let mut builder = reqwest::Client::builder()
        .user_agent(concat!("btd/", env!("CARGO_PKG_VERSION")))
        .connect_timeout(connect_timeout)
        .redirect(reqwest::redirect::Policy::limited(MAX_REDIRECTS));
    if let Some(proxy) = proxy {
        builder = builder.proxy(reqwest::Proxy::all(proxy.url()).map_err(TrackerError::http)?);
    }
    builder.build().map_err(TrackerError::http)
}

/// 向单个 http(s) tracker 发起一次 announce（HTTP GET）并解析响应。
///
/// `timeout` 为本次请求的总超时（覆盖连接、等待响应与读取响应体）。
///
/// # 错误
/// - URL 不支持或非法：[`TrackerError::UnsupportedScheme`]、[`TrackerError::InvalidUrl`]；
/// - 网络、DNS、超时、TLS 失败：[`TrackerError::Http`]；
/// - 非 2xx 状态码：[`TrackerError::HttpStatus`]（含状态码）；
/// - 响应体问题：[`TrackerError::Bencode`]、[`TrackerError::ResponseNotDict`]、
///   [`TrackerError::FailureReason`]、[`TrackerError::InvalidPeers`]。
pub async fn announce(
    client: &reqwest::Client,
    tracker_url: &str,
    params: &AnnounceParams,
    timeout: Duration,
) -> Result<AnnounceResponse, TrackerError> {
    let url = build_announce_url(tracker_url, params)?;
    let response = client
        .get(url)
        .timeout(timeout)
        .send()
        .await
        .map_err(TrackerError::http)?;
    let status = response.status();
    if !status.is_success() {
        return Err(TrackerError::HttpStatus {
            status: status.as_u16(),
        });
    }
    let body = response.bytes().await.map_err(TrackerError::http)?;
    parse_announce_response(&body)
}

/// 解析 tracker 的 announce 响应体（bencode）。
///
/// 规则（`docs/plan.md` §6 M2）：
/// - 响应体必须是 bencode 字典；
/// - 出现 `failure reason` 时返回 [`TrackerError::FailureReason`]，消息包含原文；
/// - `interval` 缺失或不是整数时取 1800；小于 60 夹到 60，大于 6 小时夹到 21600；
/// - `peers` 为字节串时按 compact（每 6 字节：IPv4 4 字节 + 端口 2 字节大端）解析，
///   长度不是 6 的倍数报错；为列表时逐项读取 `ip`、`port`，单条畸形跳过；
///   其它类型报错；字段缺失视为空；
/// - `peers6`（可选）为 compact（每 18 字节：IPv6 16 字节 + 端口 2 字节大端）；
/// - 所有 peer 按 `SocketAddr` 去重并保留首次出现顺序；忽略未知字段。
///
/// # 错误
/// 见 [`TrackerError`] 的 `Bencode`、`ResponseNotDict`、`FailureReason`、`InvalidPeers`。
pub fn parse_announce_response(body: &[u8]) -> Result<AnnounceResponse, TrackerError> {
    let root = bencode::parse(body)?;
    if root.as_dict().is_none() {
        return Err(TrackerError::ResponseNotDict);
    }
    if let Some(failure) = root.get(b"failure reason") {
        let reason = failure
            .as_bytes()
            .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
            .unwrap_or_else(|| "<非字节串>".to_string());
        return Err(TrackerError::FailureReason { reason });
    }

    let interval_raw = root
        .get(b"interval")
        .and_then(Node::as_integer)
        .unwrap_or(DEFAULT_INTERVAL as i64);
    let interval = interval_raw.clamp(MIN_INTERVAL as i64, MAX_INTERVAL as i64) as u64;

    let mut peers: Vec<SocketAddr> = Vec::new();
    let mut seen: HashSet<SocketAddr> = HashSet::new();

    if let Some(peers_node) = root.get(b"peers") {
        match &peers_node.value {
            Value::Bytes(bytes) => {
                extend_unique(&mut peers, &mut seen, parse_compact_v4(bytes)?);
            }
            Value::List(items) => {
                extend_unique(&mut peers, &mut seen, parse_peer_list(items));
            }
            _ => {
                return Err(TrackerError::InvalidPeers {
                    reason: "peers 既不是字节串也不是列表",
                });
            }
        }
    }

    if let Some(peers6_node) = root.get(b"peers6") {
        let bytes = peers6_node.as_bytes().ok_or(TrackerError::InvalidPeers {
            reason: "peers6 不是字节串",
        })?;
        extend_unique(&mut peers, &mut seen, parse_compact_v6(bytes)?);
    }

    Ok(AnnounceResponse { interval, peers })
}

/// 解析 compact IPv4 peers：每 6 字节 = IPv4 4 字节 + 端口 2 字节大端。
fn parse_compact_v4(bytes: &[u8]) -> Result<Vec<SocketAddr>, TrackerError> {
    if bytes.len() % 6 != 0 {
        return Err(TrackerError::InvalidPeers {
            reason: "compact peers 长度不是 6 的倍数",
        });
    }
    Ok(bytes
        .chunks_exact(6)
        .map(|chunk| {
            let ip = Ipv4Addr::new(chunk[0], chunk[1], chunk[2], chunk[3]);
            let port = u16::from_be_bytes([chunk[4], chunk[5]]);
            SocketAddr::V4(SocketAddrV4::new(ip, port))
        })
        .collect())
}

/// 解析 compact IPv6 peers：每 18 字节 = IPv6 16 字节 + 端口 2 字节大端。
fn parse_compact_v6(bytes: &[u8]) -> Result<Vec<SocketAddr>, TrackerError> {
    if bytes.len() % 18 != 0 {
        return Err(TrackerError::InvalidPeers {
            reason: "peers6 长度不是 18 的倍数",
        });
    }
    Ok(bytes
        .chunks_exact(18)
        .map(|chunk| {
            let mut octets = [0u8; 16];
            octets.copy_from_slice(&chunk[..16]);
            let ip = Ipv6Addr::from(octets);
            let port = u16::from_be_bytes([chunk[16], chunk[17]]);
            SocketAddr::V6(SocketAddrV6::new(ip, port, 0, 0))
        })
        .collect())
}

/// 解析列表式 peers：逐项读取 `ip`（字符串）与 `port`（整数），单条畸形跳过。
fn parse_peer_list(items: &[Node]) -> Vec<SocketAddr> {
    let mut peers = Vec::new();
    for item in items {
        let Some(ip) = item
            .get(b"ip")
            .and_then(Node::as_bytes)
            .and_then(parse_ip_bytes)
        else {
            continue;
        };
        let Some(port) = item
            .get(b"port")
            .and_then(Node::as_integer)
            .and_then(|value| u16::try_from(value).ok())
        else {
            continue;
        };
        peers.push(SocketAddr::new(ip, port));
    }
    peers
}

/// 把 `ip` 字段的字节解析为 [`IpAddr`]（非 UTF-8 或格式错误返回 `None`）。
fn parse_ip_bytes(bytes: &[u8]) -> Option<IpAddr> {
    std::str::from_utf8(bytes).ok()?.parse::<IpAddr>().ok()
}

/// 把 `new_peers` 中尚未出现过的地址按顺序追加到 `peers`（保留首次出现顺序）。
fn extend_unique(
    peers: &mut Vec<SocketAddr>,
    seen: &mut HashSet<SocketAddr>,
    new_peers: Vec<SocketAddr>,
) {
    for peer in new_peers {
        if seen.insert(peer) {
            peers.push(peer);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    /// `info_hash = 0x00..=0x13` 全部字节编码后的 60 字符形式。
    const INFO_HASH_ENCODED: &str = "%00%01%02%03%04%05%06%07%08%09%0A%0B%0C%0D%0E%0F%10%11%12%13";
    /// `peer_id = "-BT0001-ABCDEF123456"` 全部字节编码后的 60 字符形式。
    const PEER_ID_ENCODED: &str = "%2D%42%54%30%30%30%31%2D%41%42%43%44%45%46%31%32%33%34%35%36";

    /// 构造固定参数：info_hash 为 0x00..=0x13，peer_id 为 `-BT0001-ABCDEF123456`，left = 32768。
    fn sample_params() -> AnnounceParams {
        let mut info_hash = [0u8; 20];
        for (index, byte) in info_hash.iter_mut().enumerate() {
            *byte = index as u8;
        }
        let mut peer_id = [0u8; 20];
        peer_id.copy_from_slice(b"-BT0001-ABCDEF123456");
        AnnounceParams {
            info_hash,
            peer_id,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 32768,
            numwant: 50,
            event: None,
            ip: None,
        }
    }

    // ---------- URL 构造 ----------

    #[test]
    fn build_url_without_query() {
        let url = build_announce_url("http://tracker.example/announce", &sample_params())
            .expect("应成功构造");
        let expected = format!(
            "http://tracker.example/announce?info_hash={INFO_HASH_ENCODED}&peer_id={PEER_ID_ENCODED}&port=6881&uploaded=0&downloaded=0&left=32768&compact=1&numwant=50"
        );
        assert_eq!(url, expected);
    }

    #[test]
    fn build_url_preserves_original_query_bytes() {
        let url = build_announce_url(
            "http://tracker.example/announce?passkey=ab%2Fcd&x=1",
            &sample_params(),
        )
        .expect("应成功构造");
        let expected_prefix = format!(
            "http://tracker.example/announce?passkey=ab%2Fcd&x=1&info_hash={INFO_HASH_ENCODED}&"
        );
        assert!(
            url.starts_with(&expected_prefix),
            "原 query 应原样保留：{url}"
        );
        assert!(!url.contains("event="), "M2 不应发送 event 参数：{url}");
    }

    #[test]
    fn build_url_strips_fragment() {
        let url = build_announce_url("http://tracker.example/announce?x=1#frag", &sample_params())
            .expect("应成功构造");
        assert!(!url.contains('#'), "fragment 应被去掉：{url}");
        assert!(url.starts_with("http://tracker.example/announce?x=1&info_hash="));

        let url = build_announce_url("https://tracker.example/announce#frag", &sample_params())
            .expect("应成功构造");
        assert_eq!(
            url.split('?').next(),
            Some("https://tracker.example/announce")
        );
        assert!(url.contains("?info_hash="));
    }

    #[test]
    fn build_url_with_empty_query() {
        let url = build_announce_url("http://tracker.example/announce?", &sample_params())
            .expect("应成功构造");
        assert!(
            url.starts_with("http://tracker.example/announce?info_hash="),
            "空 query 不应产生 `?&`：{url}"
        );
        assert!(!url.contains("?&"));
    }

    #[test]
    fn scheme_detection() {
        assert!(is_supported_scheme("http://tracker.example/announce"));
        assert!(is_supported_scheme("https://tracker.example/announce"));
        assert!(is_supported_scheme("HTTP://tracker.example/announce"));
        assert!(is_supported_scheme("Https://tracker.example/announce"));
        assert!(!is_supported_scheme("udp://tracker.example:6969/announce"));
        assert!(!is_supported_scheme("ftp://tracker.example/announce"));
        assert!(!is_supported_scheme(""));
        assert!(!is_supported_scheme("tracker.example/announce"));
        assert!(!is_supported_scheme("://tracker.example/announce"));
    }

    #[test]
    fn build_url_scheme_and_url_errors() {
        match build_announce_url("udp://tracker.example:6969/announce", &sample_params()) {
            Err(TrackerError::UnsupportedScheme { scheme }) => assert_eq!(scheme, "udp"),
            other => panic!("期望 UnsupportedScheme，实际：{other:?}"),
        }
        assert!(matches!(
            build_announce_url("ftp://tracker.example/announce", &sample_params()),
            Err(TrackerError::UnsupportedScheme { .. })
        ));
        for bad in [
            "",
            "tracker.example/announce",
            "://tracker.example/announce",
            "http://",
        ] {
            assert!(
                matches!(
                    build_announce_url(bad, &sample_params()),
                    Err(TrackerError::InvalidUrl { .. })
                ),
                "URL {bad:?} 应为 InvalidUrl"
            );
        }
    }

    #[test]
    fn event_parameter_is_only_sent_when_set() {
        let mut params = sample_params();
        assert!(
            !build_announce_url("http://tracker.example/announce", &params)
                .expect("应成功构造")
                .contains("event="),
            "event 为 None 时不应发送 event"
        );
        params.event = Some(AnnounceEvent::Started);
        let url =
            build_announce_url("http://tracker.example/announce", &params).expect("应成功构造");
        assert!(url.ends_with("&event=started"), "URL：{url}");
        params.event = Some(AnnounceEvent::Completed);
        let url =
            build_announce_url("http://tracker.example/announce", &params).expect("应成功构造");
        assert!(url.ends_with("&event=completed"), "URL：{url}");
        params.event = Some(AnnounceEvent::Stopped);
        let url =
            build_announce_url("http://tracker.example/announce", &params).expect("应成功构造");
        assert!(url.ends_with("&event=stopped"), "URL：{url}");
    }

    #[test]
    fn build_url_encodes_all_params() {
        let params = AnnounceParams {
            info_hash: [0u8; 20],
            peer_id: [0xAB; 20],
            port: 1234,
            uploaded: 5,
            downloaded: 6,
            left: 7,
            numwant: 9,
            event: None,
            ip: None,
        };
        let url =
            build_announce_url("https://tracker.example/announce", &params).expect("应成功构造");
        assert!(url.starts_with("https://tracker.example/announce?"));
        let query = url.split_once('?').expect("应有 query").1;
        let pairs: Vec<(&str, &str)> = query
            .split('&')
            .filter_map(|pair| pair.split_once('='))
            .collect();
        assert_eq!(
            pairs,
            vec![
                (
                    "info_hash",
                    "%00%00%00%00%00%00%00%00%00%00%00%00%00%00%00%00%00%00%00%00"
                ),
                (
                    "peer_id",
                    "%AB%AB%AB%AB%AB%AB%AB%AB%AB%AB%AB%AB%AB%AB%AB%AB%AB%AB%AB%AB"
                ),
                ("port", "1234"),
                ("uploaded", "5"),
                ("downloaded", "6"),
                ("left", "7"),
                ("compact", "1"),
                ("numwant", "9"),
            ]
        );
    }

    // ---------- percent-encode ----------

    #[test]
    fn percent_encode_vectors() {
        let bytes: Vec<u8> = (0x00u8..=0x13).collect();
        assert_eq!(
            percent_encode(&bytes),
            "%00%01%02%03%04%05%06%07%08%09%0A%0B%0C%0D%0E%0F%10%11%12%13"
        );
        assert_eq!(percent_encode(b"AZaz09-._~"), "AZaz09-._~");
        assert_eq!(percent_encode(b"/"), "%2F");
        assert_eq!(percent_encode(b" "), "%20");
        assert_eq!(percent_encode(&[0x80, 0xFF]), "%80%FF");
        assert_eq!(percent_encode(b""), "");
    }

    #[test]
    fn percent_encode_all_encodes_even_unreserved() {
        assert_eq!(percent_encode_all(b"A"), "%41");
        assert_eq!(percent_encode_all(b"-._~"), "%2D%2E%5F%7E");
        assert_eq!(percent_encode_all(&[0u8; 20]), "%00".repeat(20));
        assert_eq!(percent_encode_all(&[0u8; 20]).len(), 60);
    }

    // ---------- peer_id ----------

    #[test]
    fn peer_id_generation_shape_and_randomness() {
        let id = generate_peer_id();
        assert_eq!(id.len(), 20);
        assert_eq!(&id[..8], b"-BT0001-");
        assert!(
            id[8..].iter().all(u8::is_ascii_alphanumeric),
            "peer_id 后缀应为字母数字"
        );
        // 62^12 的空间里连续两次相同几乎不可能，同时这也是随机性的冒烟检查。
        assert_ne!(generate_peer_id(), generate_peer_id());
    }

    #[test]
    fn fixed_peer_id_is_injected_into_url() {
        let params = sample_params();
        let url =
            build_announce_url("http://tracker.example/announce", &params).expect("应成功构造");
        assert!(url.contains(&format!("peer_id={PEER_ID_ENCODED}")));
    }

    // ---------- 响应解析：peers ----------

    /// 构造只含 `interval` 与 `peers` 的响应体。
    fn response_with_peers(interval: i64, peers: Node) -> Vec<u8> {
        Node::dict(vec![
            ("interval", Node::integer(interval)),
            ("peers", peers),
        ])
        .encode()
    }

    #[test]
    fn compact_v4_parsing() {
        let body = response_with_peers(
            1800,
            Node::bytes(vec![1, 2, 3, 4, 0x1F, 0x90, 5, 6, 7, 8, 0x01, 0xBB]),
        );
        let response = parse_announce_response(&body).expect("应解析成功");
        assert_eq!(response.interval, 1800);
        assert_eq!(
            response.peers,
            vec![
                "1.2.3.4:8080".parse::<SocketAddr>().expect("地址应合法"),
                "5.6.7.8:443".parse::<SocketAddr>().expect("地址应合法"),
            ]
        );
    }

    #[test]
    fn compact_empty_bytes_means_zero_peers() {
        let body = response_with_peers(1800, Node::bytes(Vec::new()));
        let response = parse_announce_response(&body).expect("应解析成功");
        assert_eq!(response.interval, 1800);
        assert!(response.peers.is_empty());
    }

    #[test]
    fn compact_bad_length_is_rejected() {
        let body = response_with_peers(1800, Node::bytes(vec![1, 2, 3, 4, 5]));
        assert!(matches!(
            parse_announce_response(&body),
            Err(TrackerError::InvalidPeers { .. })
        ));
    }

    #[test]
    fn peers6_compact_parsing() {
        let mut compact = [0u8; 18];
        // 2001:db8::1
        compact[..16]
            .copy_from_slice(&[0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
        compact[16..].copy_from_slice(&[0x1F, 0x90]);
        let body = Node::dict(vec![
            ("interval", Node::integer(1800)),
            ("peers", Node::bytes(Vec::new())),
            ("peers6", Node::bytes(compact.to_vec())),
        ])
        .encode();
        let response = parse_announce_response(&body).expect("应解析成功");
        assert_eq!(
            response.peers,
            vec![
                "[2001:db8::1]:8080"
                    .parse::<SocketAddr>()
                    .expect("地址应合法")
            ]
        );
    }

    #[test]
    fn peers6_bad_length_or_type_is_rejected() {
        let bad_length = Node::dict(vec![("peers6", Node::bytes(vec![0u8; 17]))]).encode();
        assert!(matches!(
            parse_announce_response(&bad_length),
            Err(TrackerError::InvalidPeers { .. })
        ));
        let bad_type = Node::dict(vec![("peers6", Node::integer(1))]).encode();
        assert!(matches!(
            parse_announce_response(&bad_type),
            Err(TrackerError::InvalidPeers { .. })
        ));
    }

    /// 构造列表式 peers 中的一项：`ip` 为给定节点（None 表示缺字段），`port` 同理。
    fn peer_entry(ip: Option<Node>, port: Option<Node>) -> Node {
        let mut entries = Vec::new();
        if let Some(ip) = ip {
            entries.push(("ip", ip));
        }
        if let Some(port) = port {
            entries.push(("port", port));
        }
        Node::dict(entries)
    }

    #[test]
    fn list_peers_parsing_and_skip_malformed() {
        let list = Node::list(vec![
            peer_entry(Some(Node::bytes("1.2.3.4")), Some(Node::integer(6881))),
            peer_entry(Some(Node::bytes("2001:db8::1")), Some(Node::integer(8080))),
            // 缺 port / 缺 ip
            peer_entry(Some(Node::bytes("9.9.9.9")), None),
            peer_entry(None, Some(Node::integer(6881))),
            // 非法 ip / 非 UTF-8 ip
            peer_entry(Some(Node::bytes("not-an-ip")), Some(Node::integer(6881))),
            peer_entry(Some(Node::bytes(vec![0xff])), Some(Node::integer(6881))),
            // 坏端口：负数、超过 u16、非整数
            peer_entry(Some(Node::bytes("8.8.8.8")), Some(Node::integer(-1))),
            peer_entry(Some(Node::bytes("8.8.8.8")), Some(Node::integer(70_000))),
            peer_entry(Some(Node::bytes("8.8.8.8")), Some(Node::bytes("6881"))),
            // 项不是字典
            Node::integer(1),
        ]);
        let body = response_with_peers(1800, list);
        let response = parse_announce_response(&body).expect("应解析成功");
        assert_eq!(
            response.peers,
            vec![
                "1.2.3.4:6881".parse::<SocketAddr>().expect("地址应合法"),
                "[2001:db8::1]:8080"
                    .parse::<SocketAddr>()
                    .expect("地址应合法"),
            ]
        );
    }

    #[test]
    fn peers_wrong_type_is_rejected() {
        let body = response_with_peers(1800, Node::integer(1));
        assert!(matches!(
            parse_announce_response(&body),
            Err(TrackerError::InvalidPeers { .. })
        ));
        let body = response_with_peers(1800, Node::dict(vec![("ip", Node::bytes("1.2.3.4"))]));
        assert!(matches!(
            parse_announce_response(&body),
            Err(TrackerError::InvalidPeers { .. })
        ));
    }

    #[test]
    fn peers_are_deduplicated_keeping_first_occurrence() {
        // compact 中重复：结果只保留一次。
        let body = response_with_peers(
            1800,
            Node::bytes(vec![1, 2, 3, 4, 0x1F, 0x90, 1, 2, 3, 4, 0x1F, 0x90]),
        );
        let response = parse_announce_response(&body).expect("应解析成功");
        assert_eq!(response.peers.len(), 1);
        assert_eq!(
            response.peers[0],
            "1.2.3.4:8080".parse::<SocketAddr>().expect("地址应合法")
        );

        // 列表式去重并保留首次出现顺序（A、B、A → A、B）。
        let list = Node::list(vec![
            peer_entry(Some(Node::bytes("1.2.3.4")), Some(Node::integer(6881))),
            peer_entry(Some(Node::bytes("5.6.7.8")), Some(Node::integer(6881))),
            peer_entry(Some(Node::bytes("1.2.3.4")), Some(Node::integer(6881))),
        ]);
        let body = response_with_peers(1800, list);
        let response = parse_announce_response(&body).expect("应解析成功");
        assert_eq!(
            response.peers,
            vec![
                "1.2.3.4:6881".parse::<SocketAddr>().expect("地址应合法"),
                "5.6.7.8:6881".parse::<SocketAddr>().expect("地址应合法"),
            ]
        );
    }

    // ---------- 响应解析：错误与 interval ----------

    #[test]
    fn failure_reason_is_returned_with_original_text() {
        let body = Node::dict(vec![(
            "failure reason",
            Node::bytes("torrent not registered"),
        )])
        .encode();
        match parse_announce_response(&body) {
            Err(TrackerError::FailureReason { reason }) => {
                assert!(reason.contains("torrent not registered"), "原因：{reason}");
            }
            other => panic!("期望 FailureReason，实际：{other:?}"),
        }
    }

    #[test]
    fn non_dict_and_non_bencode_responses_are_rejected() {
        assert!(matches!(
            parse_announce_response(b"i1e"),
            Err(TrackerError::ResponseNotDict)
        ));
        assert!(matches!(
            parse_announce_response(b"le"),
            Err(TrackerError::ResponseNotDict)
        ));
        // HTML 响应体导致 bencode 解析错误。
        assert!(matches!(
            parse_announce_response(b"<html>bad gateway</html>"),
            Err(TrackerError::Bencode { .. })
        ));
    }

    /// 构造带可选 `interval` 的响应体（peers 为空字节串）。
    fn response_with_optional_interval(interval: Option<Node>) -> Vec<u8> {
        let mut entries = vec![("peers", Node::bytes(Vec::new()))];
        if let Some(interval) = interval {
            entries.push(("interval", interval));
        }
        Node::dict(entries).encode()
    }

    #[test]
    fn interval_defaults_and_clamping() {
        let cases: Vec<(Option<Node>, u64)> = vec![
            (None, 1800),
            (Some(Node::integer(30)), 60),
            (Some(Node::integer(59)), 60),
            (Some(Node::integer(60)), 60),
            (Some(Node::integer(1800)), 1800),
            (Some(Node::integer(21_600)), 21_600),
            (Some(Node::integer(21_601)), 21_600),
            (Some(Node::integer(999_999)), 21_600),
            (Some(Node::integer(-5)), 60),
            // 非整数按缺失处理。
            (Some(Node::bytes("1800")), 1800),
        ];
        for (interval, expected) in cases {
            let body = response_with_optional_interval(interval.clone());
            let response = parse_announce_response(&body).expect("应解析成功");
            assert_eq!(response.interval, expected, "interval 输入：{interval:?}");
        }
    }

    #[test]
    fn unknown_fields_are_ignored() {
        let body = Node::dict(vec![
            ("interval", Node::integer(900)),
            ("min interval", Node::integer(300)),
            ("tracker id", Node::bytes("abc")),
            ("complete", Node::integer(10)),
            ("incomplete", Node::integer(3)),
            ("peers", Node::bytes(Vec::new())),
            ("warning message", Node::bytes("slow down")),
        ])
        .encode();
        let response = parse_announce_response(&body).expect("应解析成功");
        assert_eq!(response.interval, 900);
        assert!(response.peers.is_empty());
    }

    // ---------- mock tracker（axum，127.0.0.1:0） ----------

    /// 启动返回固定状态码与响应体的 mock tracker，并记录每次请求的原始 query。
    async fn spawn_mock_tracker(
        status: u16,
        body: Vec<u8>,
    ) -> (SocketAddr, Arc<Mutex<Vec<String>>>) {
        let recorded: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let handler_recorded = recorded.clone();
        let app = axum::Router::new().route(
            "/announce",
            axum::routing::get(move |uri: axum::http::Uri| {
                let recorded = handler_recorded.clone();
                let body = body.clone();
                async move {
                    if let Ok(mut guard) = recorded.lock() {
                        guard.push(uri.query().unwrap_or("").to_string());
                    }
                    let status = axum::http::StatusCode::from_u16(status)
                        .unwrap_or(axum::http::StatusCode::INTERNAL_SERVER_ERROR);
                    (status, body)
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
        (addr, recorded)
    }

    #[tokio::test]
    async fn mock_tracker_announce_roundtrip_and_raw_query() {
        let body = Node::dict(vec![
            ("interval", Node::integer(1800)),
            ("peers", Node::bytes(vec![1, 2, 3, 4, 0x1F, 0x90])),
        ])
        .encode();
        let (addr, recorded) = spawn_mock_tracker(200, body).await;
        let tracker_url = format!("http://{addr}/announce?passkey=ab%2Fcd");
        let client = build_http_client(CONNECT_TIMEOUT).expect("构建客户端失败");
        let response = announce(
            &client,
            &tracker_url,
            &sample_params(),
            Duration::from_secs(5),
        )
        .await
        .expect("announce 应成功");
        assert_eq!(response.interval, 1800);
        assert_eq!(
            response.peers,
            vec!["1.2.3.4:8080".parse::<SocketAddr>().expect("地址应合法")]
        );

        let queries = recorded.lock().expect("锁").clone();
        assert_eq!(queries.len(), 1, "应只收到一次请求");
        let query = &queries[0];
        assert!(
            query.starts_with("passkey=ab%2Fcd&"),
            "原 query 应原样保留：{query}"
        );
        assert!(
            query.contains(&format!("info_hash={INFO_HASH_ENCODED}")),
            "info_hash 应为 60 字符的 %XX 编码：{query}"
        );
        assert!(
            query.contains(&format!("peer_id={PEER_ID_ENCODED}")),
            "peer_id 应为 60 字符的 %XX 编码：{query}"
        );
        assert!(query.contains("&port=6881&"), "query：{query}");
        assert!(query.contains("&uploaded=0&"), "query：{query}");
        assert!(query.contains("&downloaded=0&"), "query：{query}");
        assert!(query.contains("&left=32768&"), "query：{query}");
        assert!(query.contains("&compact=1&"), "query：{query}");
        assert!(query.contains("&numwant=50"), "query：{query}");
        assert!(!query.contains("event="), "M2 不应发送 event：{query}");
    }

    #[tokio::test]
    async fn mock_tracker_non_2xx_returns_status_error() {
        let (addr, _recorded) = spawn_mock_tracker(500, b"oops".to_vec()).await;
        let client = build_http_client(CONNECT_TIMEOUT).expect("构建客户端失败");
        let result = announce(
            &client,
            &format!("http://{addr}/announce"),
            &sample_params(),
            Duration::from_secs(5),
        )
        .await;
        match result {
            Err(TrackerError::HttpStatus { status }) => assert_eq!(status, 500),
            other => panic!("期望 HttpStatus，实际：{other:?}"),
        }
    }

    #[tokio::test]
    async fn mock_tracker_failure_reason_is_propagated() {
        let body = Node::dict(vec![(
            "failure reason",
            Node::bytes("torrent not registered"),
        )])
        .encode();
        let (addr, _recorded) = spawn_mock_tracker(200, body).await;
        let client = build_http_client(CONNECT_TIMEOUT).expect("构建客户端失败");
        let result = announce(
            &client,
            &format!("http://{addr}/announce"),
            &sample_params(),
            Duration::from_secs(5),
        )
        .await;
        match result {
            Err(TrackerError::FailureReason { reason }) => {
                assert!(reason.contains("torrent not registered"), "原因：{reason}");
            }
            other => panic!("期望 FailureReason，实际：{other:?}"),
        }
    }

    #[tokio::test]
    async fn announce_times_out_when_tracker_never_responds() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("绑定监听失败");
        let addr = listener.local_addr().expect("获取地址失败");
        // 接受连接但从不发送响应；连接保存在任务里直到测试结束。
        let _held = tokio::spawn(async move {
            let mut connections = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                connections.push(stream);
            }
        });
        let client = build_http_client(CONNECT_TIMEOUT).expect("构建客户端失败");
        let result = announce(
            &client,
            &format!("http://{addr}/announce"),
            &sample_params(),
            Duration::from_millis(200),
        )
        .await;
        match result {
            Err(TrackerError::Http { message, source }) => {
                assert!(source.is_timeout(), "应为超时错误：{source}");
                // 人类可读的错误信息不应带请求 URL（其中含 info_hash、peer_id 等参数）。
                assert!(
                    !message.contains("info_hash"),
                    "错误信息不应包含 URL 参数：{message}"
                );
            }
            other => panic!("期望超时错误，实际：{other:?}"),
        }
    }
}
