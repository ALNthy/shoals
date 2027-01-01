//! magnet 链接解析与 BEP 9/10 元数据获取（M9，见 `docs/plan.md` §6 M9）。
//!
//! - [`parse_magnet`]：解析 magnet URI（`xt=urn:btih:` 的 40 位 hex 或 32 位 base32、
//!   可选的 `dn` 显示名、可重复的 `tr` tracker；百分号解码，`+` 按字面保留）；
//! - BEP 10 扩展协议：标准握手 `reserved[5] & 0x10` 声明支持，扩展握手（扩展消息 id 0，
//!   负载为 bencode 字典 `{"m": {"ut_metadata": id}, "metadata_size": n, ...}`）；
//! - BEP 9 `ut_metadata`：`request`/`data`/`reject` 消息（data 消息为「bencode 字典 + 原始字节」），
//!   16 KiB 分块拉取 info 原始字节并拼接，**SHA-1 必须等于 magnet 的 info_hash，否则拒绝**；
//! - [`resolve_metadata`]：候选 peer = 额外 peer（`--peer`）+ tracker announce（尽力而为），
//!   依次尝试每个 peer；成功后用 [`metainfo::from_info_bytes`] 构造 `Metainfo` 与可保存的 `.torrent` 字节。

use std::collections::HashSet;
use std::net::SocketAddr;
use std::time::Duration;

use sha1::{Digest, Sha1};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

use crate::bencode::{self, Node};
use crate::metainfo::{self, Metainfo};
use crate::peer::handshake::{self, Handshake};
use crate::peer::message::{self, Message};
use crate::tracker::{self, AnnounceParams};
use crate::{CONNECT_TIMEOUT, HANDSHAKE_TIMEOUT, MAX_TORRENT_SIZE, REQUEST_TIMEOUT};

/// ut_metadata 的 metadata 分片大小（BEP 9：16 KiB）。
pub const METADATA_PIECE_SIZE: usize = 16 * 1024;

/// 本端在扩展握手中声明的 `ut_metadata` 扩展消息 id（对端发给我们时使用该 id）。
pub const OUR_UT_METADATA_ID: u8 = 1;

/// BEP 10 扩展握手的扩展消息 id（保留为 0）。
pub const EXTENSION_HANDSHAKE_ID: u8 = 0;

/// ut_metadata 的 `msg_type`：request。
pub const UT_METADATA_REQUEST: i64 = 0;
/// ut_metadata 的 `msg_type`：data。
pub const UT_METADATA_DATA: i64 = 1;
/// ut_metadata 的 `msg_type`：reject。
pub const UT_METADATA_REJECT: i64 = 2;

/// magnet 解析与元数据获取错误。
#[derive(Debug, thiserror::Error)]
pub enum MagnetError {
    /// 不是合法的 magnet 链接。
    #[error("不是合法的 magnet 链接：{reason}")]
    InvalidMagnet {
        /// 具体原因。
        reason: &'static str,
    },
    /// 缺少可用的 `xt=urn:btih:`。
    #[error("magnet 链接缺少 btih info_hash")]
    MissingInfoHash,
    /// `btih` 的 hex/base32 内容非法。
    #[error("info_hash 无效：{reason}")]
    InvalidInfoHash {
        /// 具体原因。
        reason: &'static str,
    },
    /// 没有任何可用 peer 来获取 metadata。
    #[error("没有可用的 peer 来获取 metadata")]
    NoPeers,
    /// 从某个 peer 获取 metadata 失败。
    #[error("从 peer {peer} 获取 metadata 失败：{reason}")]
    FetchFailed {
        /// 出错的 peer。
        peer: SocketAddr,
        /// 具体原因。
        reason: String,
    },
    /// metadata 的 SHA-1 与 magnet 的 info_hash 不一致（错误 metadata 被拒绝）。
    #[error("metadata 的 SHA-1 与 info_hash 不一致，已拒绝")]
    HashMismatch,
    /// metadata 内容无效（无法构造合法的 .torrent 元数据）。
    #[error("metadata 无效：{0}")]
    InvalidMetadata(String),
}

/// 解析后的 magnet 链接。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MagnetLink {
    /// 20 字节 info_hash（`btih`）。
    pub info_hash: [u8; 20],
    /// 显示名（`dn` 参数，可选；仅用于展示，真实名称取自 info 字典）。
    pub display_name: Option<String>,
    /// tracker URL 列表（`tr` 参数，去重保序）。
    pub trackers: Vec<String>,
}

/// 解析 magnet 链接。
///
/// 规则：
/// - scheme 为 `magnet`（大小写不敏感）；`?` 可省略；
/// - `xt=urn:btih:<hex40|base32-32>`：hex 大小写均可；base32 为 RFC 4648、大小写不敏感；
///   其它 `xt`（如 v2 的 `urn:btmh:`）忽略；没有任何 `btih` → [`MagnetError::MissingInfoHash`]；
/// - `dn`、`tr` 的值做百分号解码（`%XX`）；`+` 按字面保留（URI 语义，不当作空格）；
/// - `tr` 可重复，去重并保留首次出现顺序，空值忽略；
/// - 未识别的参数忽略。
pub fn parse_magnet(input: &str) -> Result<MagnetLink, MagnetError> {
    let trimmed = input.trim();
    let Some((scheme, rest)) = trimmed.split_once(':') else {
        return Err(MagnetError::InvalidMagnet {
            reason: "缺少 scheme（应以 magnet: 开头）",
        });
    };
    if !scheme.eq_ignore_ascii_case("magnet") {
        return Err(MagnetError::InvalidMagnet {
            reason: "scheme 不是 magnet",
        });
    }
    let query = rest.strip_prefix('?').unwrap_or(rest);

    let mut info_hash: Option<[u8; 20]> = None;
    let mut display_name: Option<String> = None;
    let mut trackers: Vec<String> = Vec::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        match key {
            "xt" => {
                let decoded = percent_decode(value)?;
                // 只识别 btih（v1）；其它 xt 类型（如 v2 的 btmh）忽略。
                if let Some(btih) = decoded.strip_prefix("urn:btih:") {
                    if info_hash.is_none() {
                        info_hash = Some(parse_btih(btih)?);
                    }
                }
            }
            "dn" => {
                if display_name.is_none() {
                    let decoded = percent_decode(value)?;
                    if !decoded.is_empty() {
                        display_name = Some(decoded);
                    }
                }
            }
            "tr" => {
                let decoded = percent_decode(value)?;
                if !decoded.is_empty() && !trackers.contains(&decoded) {
                    trackers.push(decoded);
                }
            }
            _ => {}
        }
    }
    let info_hash = info_hash.ok_or(MagnetError::MissingInfoHash)?;
    Ok(MagnetLink {
        info_hash,
        display_name,
        trackers,
    })
}

/// 解析 `btih` 的内容：40 位 hex 或 32 位 base32 → 20 字节。
fn parse_btih(value: &str) -> Result<[u8; 20], MagnetError> {
    if value.len() == 40 {
        decode_hex(value).ok_or(MagnetError::InvalidInfoHash {
            reason: "hex 含非法字符",
        })
    } else if value.len() == 32 {
        decode_base32(value).ok_or(MagnetError::InvalidInfoHash {
            reason: "base32 含非法字符",
        })
    } else {
        Err(MagnetError::InvalidInfoHash {
            reason: "长度应为 40 位 hex 或 32 位 base32",
        })
    }
}

/// 十六进制数字 → 数值（大小写均可）。
fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// 40 位 hex → 20 字节。
fn decode_hex(value: &str) -> Option<[u8; 20]> {
    let bytes = value.as_bytes();
    if bytes.len() != 40 {
        return None;
    }
    let mut out = [0u8; 20];
    for (index, slot) in out.iter_mut().enumerate() {
        let high = hex_value(bytes[index * 2])?;
        let low = hex_value(bytes[index * 2 + 1])?;
        *slot = (high << 4) | low;
    }
    Some(out)
}

/// RFC 4648 base32（无填充，32 字符 = 160 bit）→ 20 字节；大小写不敏感。
fn decode_base32(value: &str) -> Option<[u8; 20]> {
    let bytes = value.as_bytes();
    if bytes.len() != 32 {
        return None;
    }
    let mut out = [0u8; 20];
    let mut buffer: u32 = 0;
    let mut bits: u32 = 0;
    let mut written = 0usize;
    for &byte in bytes {
        let val = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a',
            b'2'..=b'7' => byte - b'2' + 26,
            _ => return None,
        };
        buffer = (buffer << 5) | u32::from(val);
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            if written >= out.len() {
                return None;
            }
            out[written] = ((buffer >> bits) & 0xFF) as u8;
            written += 1;
        }
    }
    if written == out.len() {
        Some(out)
    } else {
        None
    }
}

/// 百分号解码 `%XX`（`+` 按字面保留）；解码结果必须是合法 UTF-8。
fn percent_decode(value: &str) -> Result<String, MagnetError> {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if index + 2 >= bytes.len() {
                return Err(MagnetError::InvalidMagnet {
                    reason: "百分号编码不完整",
                });
            }
            let high = hex_value(bytes[index + 1]).ok_or(MagnetError::InvalidMagnet {
                reason: "百分号编码非法",
            })?;
            let low = hex_value(bytes[index + 2]).ok_or(MagnetError::InvalidMagnet {
                reason: "百分号编码非法",
            })?;
            out.push((high << 4) | low);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(out).map_err(|_| MagnetError::InvalidMagnet {
        reason: "参数不是合法 UTF-8",
    })
}

// ---------------------------------------------------------------------------
// BEP 10 扩展握手
// ---------------------------------------------------------------------------

/// 对端扩展握手（BEP 10）中我们关心的字段。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtensionHandshake {
    /// 对端在 `m` 中为 `ut_metadata` 分配的扩展消息 id（我们发给对端时使用）；
    /// 对端未声明 `ut_metadata` 时为 `None`。
    pub ut_metadata_id: Option<u8>,
    /// 对端在 `m` 中为 `ut_pex` 分配的扩展消息 id（M10 PEX，我们发给对端时使用）；
    /// 对端未声明 `ut_pex` 时为 `None`。
    pub ut_pex_id: Option<u8>,
    /// 对端拥有的 metadata（info 字典）总字节数。
    pub metadata_size: Option<usize>,
}

/// 构造本端扩展握手负载（BEP 10 扩展消息 id 0 的 bencode 字典）。
///
/// 声明本端接收 `ut_metadata` 的扩展消息 id 为 [`OUR_UT_METADATA_ID`]，并附带 `v` 版本字段；
/// `metadata_size` 仅在已知时填写（作为接收方时未知，传 `None`）。
pub fn build_extension_handshake(metadata_size: Option<usize>) -> Vec<u8> {
    let mut entries: Vec<(&str, Node)> = vec![
        (
            "m",
            Node::dict(vec![(
                "ut_metadata",
                Node::integer(i64::from(OUR_UT_METADATA_ID)),
            )]),
        ),
        (
            "v",
            Node::bytes(format!("btd/{}", env!("CARGO_PKG_VERSION"))),
        ),
    ];
    if let Some(size) = metadata_size {
        entries.push(("metadata_size", Node::integer(size as i64)));
    }
    Node::dict(entries).encode()
}

/// 解析对端扩展握手负载。
///
/// 必须是 bencode 字典；`m.ut_metadata` 与 `m.ut_pex` 若存在则必须是 1..=255 的整数
/// （0 保留给扩展握手本身）；`metadata_size` 若存在则必须在 `1..=MAX_TORRENT_SIZE` 内；
/// 未知字段忽略。
pub fn parse_extension_handshake(payload: &[u8]) -> Result<ExtensionHandshake, String> {
    let root = bencode::parse(payload).map_err(|err| format!("扩展握手不是合法 bencode：{err}"))?;
    if root.as_dict().is_none() {
        return Err("扩展握手必须是字典".to_string());
    }
    let mut ut_metadata_id = None;
    let mut ut_pex_id = None;
    if let Some(m) = root.get(b"m") {
        if m.as_dict().is_none() {
            return Err("扩展握手的 m 必须是字典".to_string());
        }
        if let Some(node) = m.get(b"ut_metadata") {
            let id = node
                .as_integer()
                .ok_or_else(|| "m.ut_metadata 必须是整数".to_string())?;
            if !(1..=255).contains(&id) {
                return Err("m.ut_metadata 的 id 应为 1..=255".to_string());
            }
            ut_metadata_id = Some(id as u8);
        }
        if let Some(node) = m.get(b"ut_pex") {
            let id = node
                .as_integer()
                .ok_or_else(|| "m.ut_pex 必须是整数".to_string())?;
            if !(1..=255).contains(&id) {
                return Err("m.ut_pex 的 id 应为 1..=255".to_string());
            }
            ut_pex_id = Some(id as u8);
        }
    }
    let metadata_size = match root.get(b"metadata_size") {
        Some(node) => {
            let size = node
                .as_integer()
                .ok_or_else(|| "metadata_size 必须是整数".to_string())?;
            if size <= 0 || size as u64 > MAX_TORRENT_SIZE as u64 {
                return Err("metadata_size 超出范围".to_string());
            }
            Some(size as usize)
        }
        None => None,
    };
    Ok(ExtensionHandshake {
        ut_metadata_id,
        ut_pex_id,
        metadata_size,
    })
}

// ---------------------------------------------------------------------------
// BEP 9 ut_metadata
// ---------------------------------------------------------------------------

/// ut_metadata 消息。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UtMetadataMessage {
    /// 请求第 `piece` 块 metadata。
    Request {
        /// 分片索引。
        piece: u32,
    },
    /// 返回第 `piece` 块 metadata 数据。
    Data {
        /// 分片索引。
        piece: u32,
        /// metadata 总字节数。
        total_size: usize,
        /// 该分片的数据。
        data: Vec<u8>,
    },
    /// 拒绝提供第 `piece` 块。
    Reject {
        /// 分片索引。
        piece: u32,
    },
}

/// 构造 ut_metadata `request` 消息负载。
pub fn encode_ut_metadata_request(piece: u32) -> Vec<u8> {
    Node::dict(vec![
        ("msg_type", Node::integer(UT_METADATA_REQUEST)),
        ("piece", Node::integer(i64::from(piece))),
    ])
    .encode()
}

/// 构造 ut_metadata `reject` 消息负载。
pub fn encode_ut_metadata_reject(piece: u32) -> Vec<u8> {
    Node::dict(vec![
        ("msg_type", Node::integer(UT_METADATA_REJECT)),
        ("piece", Node::integer(i64::from(piece))),
    ])
    .encode()
}

/// 构造 ut_metadata `data` 消息负载：bencoded 字典后紧跟原始分片字节。
pub fn encode_ut_metadata_data(piece: u32, total_size: usize, data: &[u8]) -> Vec<u8> {
    let mut out = Node::dict(vec![
        ("msg_type", Node::integer(UT_METADATA_DATA)),
        ("piece", Node::integer(i64::from(piece))),
        ("total_size", Node::integer(total_size as i64)),
    ])
    .encode();
    out.extend_from_slice(data);
    out
}

/// 解析 ut_metadata 消息负载（bencoded 字典，`data` 时字典后为原始分片字节）。
///
/// 校验：`msg_type` 只能是 0/1/2；`piece` 为非负 u32；`data` 的 `total_size` 在
/// `1..=MAX_TORRENT_SIZE`、索引合法且分片数据长度必须等于期望长度（16 KiB，最后一块按余数）。
pub fn parse_ut_metadata(payload: &[u8]) -> Result<UtMetadataMessage, String> {
    let (root, consumed) = bencode::parse_prefix(payload)
        .map_err(|err| format!("ut_metadata 消息不是合法 bencode：{err}"))?;
    if root.as_dict().is_none() {
        return Err("ut_metadata 消息必须是字典".to_string());
    }
    let rest = &payload[consumed..];
    let msg_type = root
        .get(b"msg_type")
        .and_then(Node::as_integer)
        .ok_or_else(|| "ut_metadata 消息缺少 msg_type".to_string())?;
    let piece_raw = root
        .get(b"piece")
        .and_then(Node::as_integer)
        .ok_or_else(|| "ut_metadata 消息缺少 piece".to_string())?;
    let piece = u32::try_from(piece_raw).map_err(|_| "piece 超出范围".to_string())?;
    match msg_type {
        UT_METADATA_REQUEST => Ok(UtMetadataMessage::Request { piece }),
        UT_METADATA_REJECT => Ok(UtMetadataMessage::Reject { piece }),
        UT_METADATA_DATA => {
            let size_raw = root
                .get(b"total_size")
                .and_then(Node::as_integer)
                .ok_or_else(|| "data 消息缺少 total_size".to_string())?;
            let total_size =
                usize::try_from(size_raw).map_err(|_| "total_size 超出范围".to_string())?;
            if total_size == 0 || total_size > MAX_TORRENT_SIZE {
                return Err("total_size 超出范围".to_string());
            }
            let expected = expected_metadata_piece_len(total_size, piece)?;
            if rest.len() != expected {
                return Err(format!(
                    "metadata 分片长度不符：期望 {expected}，实际 {}",
                    rest.len()
                ));
            }
            Ok(UtMetadataMessage::Data {
                piece,
                total_size,
                data: rest.to_vec(),
            })
        }
        _ => Err("未知的 ut_metadata msg_type".to_string()),
    }
}

/// metadata 的分片数量：`ceil(total_size / 16 KiB)`。
fn metadata_piece_count(total_size: usize) -> usize {
    total_size.div_ceil(METADATA_PIECE_SIZE)
}

/// 第 `piece` 块 metadata 的期望长度；索引越界返回错误。
fn expected_metadata_piece_len(total_size: usize, piece: u32) -> Result<usize, String> {
    let count = metadata_piece_count(total_size);
    let index = piece as usize;
    if index >= count {
        return Err("metadata 分片索引越界".to_string());
    }
    let start = index * METADATA_PIECE_SIZE;
    Ok((total_size - start).min(METADATA_PIECE_SIZE))
}

/// 按 16 KiB 分片组装 metadata，并在完成后做 SHA-1 == info_hash 校验。
#[derive(Debug)]
pub struct MetadataAssembler {
    info_hash: [u8; 20],
    total_size: usize,
    pieces: Vec<Option<Vec<u8>>>,
    received: usize,
}

impl MetadataAssembler {
    /// 新建组装器；`total_size` 必须在 `1..=MAX_TORRENT_SIZE` 内。
    pub fn new(info_hash: [u8; 20], total_size: usize) -> Result<Self, String> {
        if total_size == 0 || total_size > MAX_TORRENT_SIZE {
            return Err("metadata_size 超出范围".to_string());
        }
        let count = metadata_piece_count(total_size);
        Ok(Self {
            info_hash,
            total_size,
            pieces: vec![None; count],
            received: 0,
        })
    }

    /// metadata 总字节数。
    pub fn total_size(&self) -> usize {
        self.total_size
    }

    /// 分片总数。
    pub fn piece_count(&self) -> usize {
        self.pieces.len()
    }

    /// 是否已收齐全部分片。
    pub fn is_complete(&self) -> bool {
        self.received == self.pieces.len()
    }

    /// 接收一个分片：校验 `total_size` 一致、索引与长度合法；重复分片忽略。
    pub fn add_piece(&mut self, piece: u32, total_size: usize, data: &[u8]) -> Result<(), String> {
        if total_size != self.total_size {
            return Err("metadata total_size 与扩展握手不一致".to_string());
        }
        let expected = expected_metadata_piece_len(self.total_size, piece)?;
        if data.len() != expected {
            return Err("metadata 分片长度不符".to_string());
        }
        let Some(slot) = self.pieces.get_mut(piece as usize) else {
            return Err("metadata 分片索引越界".to_string());
        };
        if slot.is_none() {
            *slot = Some(data.to_vec());
            self.received += 1;
        }
        Ok(())
    }

    /// 收齐后拼接并校验 SHA-1：与 info_hash 不一致返回 [`MagnetError::HashMismatch`]。
    pub fn finish(&self) -> Result<Vec<u8>, MagnetError> {
        if !self.is_complete() {
            return Err(MagnetError::InvalidMetadata(
                "metadata 分片不完整".to_string(),
            ));
        }
        let mut out = Vec::with_capacity(self.total_size);
        for data in self.pieces.iter().flatten() {
            out.extend_from_slice(data);
        }
        if out.len() != self.total_size {
            return Err(MagnetError::InvalidMetadata(
                "metadata 总长度不符".to_string(),
            ));
        }
        let digest: [u8; 20] = Sha1::digest(&out).into();
        if digest != self.info_hash {
            return Err(MagnetError::HashMismatch);
        }
        Ok(out)
    }
}

// ---------------------------------------------------------------------------
// 元数据获取
// ---------------------------------------------------------------------------

/// 通过 magnet 获取元数据的选项。
#[derive(Debug, Clone)]
pub struct MagnetOptions {
    /// 本端 peer_id。
    pub peer_id: [u8; 20],
    /// announce 时声称的监听端口。
    pub port: u16,
    /// 额外的候选 peer（CLI `--peer`），优先于 tracker 返回的 peer 尝试。
    pub extra_peers: Vec<SocketAddr>,
    /// TCP 连接超时。
    pub connect_timeout: Duration,
    /// 标准握手超时。
    pub handshake_timeout: Duration,
    /// 单次读取/写入消息的超时。
    pub request_timeout: Duration,
    /// 单次 tracker announce 的超时。
    pub announce_timeout: Duration,
}

impl MagnetOptions {
    /// 用 `docs/plan.md` §3.3 的标准超时构造选项。
    pub fn new(peer_id: [u8; 20]) -> Self {
        Self {
            peer_id,
            port: tracker::DEFAULT_PORT,
            extra_peers: Vec::new(),
            connect_timeout: CONNECT_TIMEOUT,
            handshake_timeout: HANDSHAKE_TIMEOUT,
            request_timeout: REQUEST_TIMEOUT,
            announce_timeout: tracker::DEFAULT_ANNOUNCE_TIMEOUT,
        }
    }
}

/// 元数据解析结果。
#[derive(Debug, Clone)]
pub struct ResolvedMetadata {
    /// 校验通过的完整元数据。
    pub metainfo: Metainfo,
    /// 重建出的完整 `.torrent` 字节（可保存到磁盘）。
    pub torrent_bytes: Vec<u8>,
}

/// 从 magnet 链接获取元数据并构造 [`Metainfo`]。
///
/// 候选 peer 顺序：`options.extra_peers` 在前，随后是 magnet 的 `tr` tracker announce 结果
/// （尽力而为、忽略失败）。依次尝试每个 peer 拉取 `info` 原始字节；
/// 拼接后的 SHA-1 必须等于 magnet 的 info_hash，否则该 peer 的 metadata 被拒绝并尝试下一个。
///
/// # 错误
/// - 没有任何候选 peer：[`MagnetError::NoPeers`]；
/// - 单个 peer 失败记入 [`MagnetError::FetchFailed`]；metadata 哈希不匹配为 [`MagnetError::HashMismatch`]；
///   全部 peer 失败时返回最后一个错误；
/// - metadata 不是合法 info 字典：[`MagnetError::InvalidMetadata`]。
pub async fn resolve_metadata(
    link: &MagnetLink,
    options: &MagnetOptions,
) -> Result<ResolvedMetadata, MagnetError> {
    let mut candidates: Vec<SocketAddr> = Vec::new();
    let mut seen: HashSet<SocketAddr> = HashSet::new();
    for &addr in &options.extra_peers {
        if seen.insert(addr) {
            candidates.push(addr);
        }
    }
    if !link.trackers.is_empty() {
        for addr in discover_peers(link, options).await {
            if seen.insert(addr) {
                candidates.push(addr);
            }
        }
    }
    if candidates.is_empty() {
        return Err(MagnetError::NoPeers);
    }

    let mut last_error: Option<MagnetError> = None;
    for addr in candidates {
        match fetch_from_peer(addr, link, options).await {
            Ok(metadata_bytes) => return build_resolved(&metadata_bytes, link),
            Err(err) => {
                tracing::debug!(peer = %addr, error = %err, "从 peer 获取 metadata 失败");
                last_error = Some(err);
            }
        }
    }
    Err(last_error.unwrap_or(MagnetError::NoPeers))
}

/// 构造 Metainfo 与 `.torrent` 字节（info 原始字节已通过 SHA-1 校验）。
fn build_resolved(
    metadata_bytes: &[u8],
    link: &MagnetLink,
) -> Result<ResolvedMetadata, MagnetError> {
    let metainfo = metainfo::from_info_bytes(metadata_bytes, &link.trackers)
        .map_err(|err| MagnetError::InvalidMetadata(err.to_string()))?;
    if metainfo.info_hash != link.info_hash {
        return Err(MagnetError::HashMismatch);
    }
    let torrent_bytes = metainfo::wrap_torrent_bytes(metadata_bytes, &link.trackers);
    Ok(ResolvedMetadata {
        metainfo,
        torrent_bytes,
    })
}

/// 通过 magnet 的 `tr` tracker 发现候选 peer（尽力而为；忽略不支持的 scheme 与失败）。
async fn discover_peers(link: &MagnetLink, options: &MagnetOptions) -> Vec<SocketAddr> {
    let Ok(client) = tracker::build_http_client(tracker::CONNECT_TIMEOUT) else {
        return Vec::new();
    };
    let mut params = AnnounceParams::new(link.info_hash, options.peer_id, 0);
    params.port = options.port;
    params.numwant = tracker::DEFAULT_NUMWANT;
    let announce_timeout = options.announce_timeout;
    let mut set = tokio::task::JoinSet::new();
    for url in &link.trackers {
        if !tracker::is_supported_scheme(url) {
            continue;
        }
        let client = client.clone();
        let url = url.clone();
        let params = params.clone();
        set.spawn(async move { tracker::announce(&client, &url, &params, announce_timeout).await });
    }
    let mut peers = Vec::new();
    while let Some(joined) = set.join_next().await {
        if let Ok(Ok(response)) = joined {
            peers.extend(response.peers);
        }
    }
    peers
}

/// 从单个 peer 拉取 metadata：握手（声明扩展支持）→ 扩展握手 → 逐块 ut_metadata 请求 → 校验哈希。
async fn fetch_from_peer(
    addr: SocketAddr,
    link: &MagnetLink,
    options: &MagnetOptions,
) -> Result<Vec<u8>, MagnetError> {
    let failed = |reason: String| MagnetError::FetchFailed { peer: addr, reason };

    // 1. 连接与标准握手：reserved[5] |= 0x10 声明扩展协议支持。
    let stream = match timeout(options.connect_timeout, TcpStream::connect(addr)).await {
        Ok(Ok(stream)) => stream,
        Ok(Err(err)) => return Err(failed(format!("连接失败：{err}"))),
        Err(_) => return Err(failed("连接超时".to_string())),
    };
    let (mut reader, mut writer) = stream.into_split();
    let mut own_handshake = Handshake::new(link.info_hash, options.peer_id);
    own_handshake.reserved[5] |= 0x10;
    let handshake_result = timeout(options.handshake_timeout, async {
        writer.write_all(&own_handshake.encode()).await?;
        writer.flush().await?;
        handshake::read_handshake(&mut reader, &link.info_hash, &options.peer_id).await
    })
    .await;
    let remote_handshake = match handshake_result {
        Ok(Ok(remote)) => remote,
        Ok(Err(err)) => return Err(failed(format!("握手失败：{err}"))),
        Err(_) => return Err(failed("握手超时".to_string())),
    };
    if !remote_handshake.supports_extended() {
        return Err(failed("对端不支持扩展协议（BEP 10）".to_string()));
    }

    // 2. 发送本端扩展握手，等待对端扩展握手（忽略 bitfield/have/keepalive 等其它消息）。
    write_message_timeout(
        &mut writer,
        &Message::Extended {
            id: EXTENSION_HANDSHAKE_ID,
            payload: build_extension_handshake(None),
        },
        options.request_timeout,
        addr,
    )
    .await?;
    let peer_handshake = loop {
        match read_message_timeout(&mut reader, options.request_timeout, addr).await? {
            Message::Extended {
                id: EXTENSION_HANDSHAKE_ID,
                payload,
            } => {
                break parse_extension_handshake(&payload).map_err(failed)?;
            }
            _ => continue,
        }
    };
    let Some(peer_meta_id) = peer_handshake.ut_metadata_id else {
        return Err(failed("对端不支持 ut_metadata".to_string()));
    };
    let Some(total_size) = peer_handshake.metadata_size else {
        return Err(failed("对端扩展握手缺少 metadata_size".to_string()));
    };
    let mut assembler = MetadataAssembler::new(link.info_hash, total_size).map_err(failed)?;
    let piece_count = assembler.piece_count() as u32;

    // 3. 逐块请求 metadata（每块 16 KiB）。
    'pieces: for piece in 0..piece_count {
        write_message_timeout(
            &mut writer,
            &Message::Extended {
                id: peer_meta_id,
                payload: encode_ut_metadata_request(piece),
            },
            options.request_timeout,
            addr,
        )
        .await?;
        loop {
            match read_message_timeout(&mut reader, options.request_timeout, addr).await? {
                Message::Extended { id, payload } if id == OUR_UT_METADATA_ID => {
                    let parsed = parse_ut_metadata(&payload).map_err(failed)?;
                    match parsed {
                        UtMetadataMessage::Data {
                            piece: data_piece,
                            total_size: data_size,
                            data,
                        } => {
                            assembler
                                .add_piece(data_piece, data_size, &data)
                                .map_err(failed)?;
                            if assembler.is_complete() {
                                break 'pieces;
                            }
                            if data_piece == piece {
                                break;
                            }
                        }
                        UtMetadataMessage::Reject { piece: rejected } => {
                            return Err(failed(format!("对端拒绝提供 metadata 分片 {rejected}")));
                        }
                        // 对端反过来向我们请求 metadata：忽略。
                        UtMetadataMessage::Request { .. } => {}
                    }
                }
                // 忽略其它消息（keepalive、bitfield、非 ut_metadata 扩展等）。
                _ => {}
            }
        }
    }

    assembler.finish()
}

/// 带超时读取一条消息；错误包装为 [`MagnetError::FetchFailed`]。
async fn read_message_timeout<R: AsyncRead + Unpin>(
    reader: &mut R,
    limit: Duration,
    addr: SocketAddr,
) -> Result<Message, MagnetError> {
    match timeout(limit, message::read_message(reader)).await {
        Ok(Ok(message)) => Ok(message),
        Ok(Err(err)) => Err(MagnetError::FetchFailed {
            peer: addr,
            reason: format!("读取消息失败：{err}"),
        }),
        Err(_) => Err(MagnetError::FetchFailed {
            peer: addr,
            reason: "等待消息超时".to_string(),
        }),
    }
}

/// 带超时发送一条消息；错误包装为 [`MagnetError::FetchFailed`]。
async fn write_message_timeout<W: AsyncWrite + Unpin>(
    writer: &mut W,
    message: &Message,
    limit: Duration,
    addr: SocketAddr,
) -> Result<(), MagnetError> {
    match timeout(limit, message::write_message(writer, message)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(err)) => Err(MagnetError::FetchFailed {
            peer: addr,
            reason: format!("发送消息失败：{err}"),
        }),
        Err(_) => Err(MagnetError::FetchFailed {
            peer: addr,
            reason: "发送消息超时".to_string(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    use crate::peer::handshake::HANDSHAKE_LEN;

    const HASH_BYTES: [u8; 20] = [
        0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e,
        0x0f, 0x10, 0x11, 0x12, 0x13,
    ];
    const HASH_HEX: &str = "000102030405060708090a0b0c0d0e0f10111213";
    const HASH_BASE32: &str = "AAAQEAYEAUDAOCAJBIFQYDIOB4IBCEQT";

    // ---------- magnet 解析 ----------

    #[test]
    fn parse_hex_btih_case_insensitive() {
        let lower = parse_magnet(&format!("magnet:?xt=urn:btih:{HASH_HEX}")).expect("应解析成功");
        assert_eq!(lower.info_hash, HASH_BYTES);
        assert!(lower.display_name.is_none());
        assert!(lower.trackers.is_empty());

        let upper = parse_magnet(&format!(
            "magnet:?xt=urn:btih:{}",
            HASH_HEX.to_ascii_uppercase()
        ))
        .expect("大写 hex 应解析成功");
        assert_eq!(upper.info_hash, HASH_BYTES);

        // 混合大小写。
        let mixed = parse_magnet("MAGNET:?xt=urn:btih:000102030405060708090A0B0C0D0E0F10111213")
            .expect("scheme 大小写不敏感");
        assert_eq!(mixed.info_hash, HASH_BYTES);
    }

    #[test]
    fn parse_base32_btih() {
        let upper =
            parse_magnet(&format!("magnet:?xt=urn:btih:{HASH_BASE32}")).expect("base32 应解析成功");
        assert_eq!(upper.info_hash, HASH_BYTES);
        let lower = parse_magnet(&format!(
            "magnet:?xt=urn:btih:{}",
            HASH_BASE32.to_ascii_lowercase()
        ))
        .expect("小写 base32 应解析成功");
        assert_eq!(lower.info_hash, HASH_BYTES);
    }

    #[test]
    fn parse_trackers_display_name_and_percent_decoding() {
        let link = parse_magnet(
            "magnet:?xt=urn:btih:000102030405060708090a0b0c0d0e0f10111213&dn=hello%20world%2Bplus&tr=http%3A%2F%2Fa.invalid%2Fannounce&tr=udp%3A%2F%2Fb.invalid%3A6969&tr=http%3A%2F%2Fa.invalid%2Fannounce&tr=&unknown=1",
        )
        .expect("应解析成功");
        assert_eq!(link.info_hash, HASH_BYTES);
        // `%20` 解码为空格；`%2B` 解码为 `+`；字面 `+` 保持为 `+`。
        assert_eq!(link.display_name.as_deref(), Some("hello world+plus"));
        // tr 去重并保留首次出现顺序；空 tr 忽略。
        assert_eq!(
            link.trackers,
            vec![
                "http://a.invalid/announce".to_string(),
                "udp://b.invalid:6969".to_string(),
            ]
        );

        // 字面 `+` 不当作空格。
        let link =
            parse_magnet(&format!("magnet:?xt=urn:btih:{HASH_HEX}&dn=a+b")).expect("应解析成功");
        assert_eq!(link.display_name.as_deref(), Some("a+b"));
    }

    #[test]
    fn parse_rejects_invalid_magnets() {
        // 非 magnet scheme / 非字符串。
        for bad in [
            "http://example.com/",
            "",
            "magnet",
            "magnetx:?xt=urn:btih:abc",
        ] {
            assert!(
                matches!(parse_magnet(bad), Err(MagnetError::InvalidMagnet { .. })),
                "输入 {bad:?} 应判为非法 magnet"
            );
        }
        // 缺少 btih（仅 v2 btmh 或其它 xt 均忽略）。
        for bad in [
            "magnet:?dn=only-name",
            "magnet:?xt=urn:btmh:1220deadbeef",
            "magnet:?xt=urn:sha1:000102030405060708090a0b0c0d0e0f10111213",
        ] {
            assert!(
                matches!(parse_magnet(bad), Err(MagnetError::MissingInfoHash)),
                "输入 {bad:?} 应缺少 info_hash"
            );
        }
        // info_hash 长度/字符非法。
        let short = "magnet:?xt=urn:btih:00112233";
        assert!(matches!(
            parse_magnet(short),
            Err(MagnetError::InvalidInfoHash { .. })
        ));
        let bad_hex = format!("magnet:?xt=urn:btih:{}", "z".repeat(40));
        assert!(matches!(
            parse_magnet(&bad_hex),
            Err(MagnetError::InvalidInfoHash { .. })
        ));
        let bad_base32 = format!("magnet:?xt=urn:btih:{}", "1".repeat(32));
        assert!(matches!(
            parse_magnet(&bad_base32),
            Err(MagnetError::InvalidInfoHash { .. })
        ));
        // 百分号编码非法/不完整。
        for bad in [
            "magnet:?xt=urn%ZZbtih:x",
            &format!("magnet:?xt=urn:btih:{HASH_HEX}&dn=%2"),
        ] {
            assert!(
                matches!(parse_magnet(bad), Err(MagnetError::InvalidMagnet { .. })),
                "输入 {bad:?} 应判为非法百分号编码"
            );
        }
        // 参数解码后不是 UTF-8。
        let bad_utf8 = format!("magnet:?xt=urn:btih:{HASH_HEX}&dn=%FF%FE");
        assert!(matches!(
            parse_magnet(&bad_utf8),
            Err(MagnetError::InvalidMagnet { .. })
        ));
    }

    // ---------- BEP 10 扩展握手 ----------

    #[test]
    fn extension_handshake_build_and_parse() {
        // 构造的负载可被自己解析回同样的信息。
        let payload = build_extension_handshake(Some(12345));
        let parsed = parse_extension_handshake(&payload).expect("应解析成功");
        assert_eq!(parsed.ut_metadata_id, Some(OUR_UT_METADATA_ID));
        assert_eq!(parsed.metadata_size, Some(12345));

        let payload = build_extension_handshake(None);
        let parsed = parse_extension_handshake(&payload).expect("应解析成功");
        assert_eq!(parsed.ut_metadata_id, Some(OUR_UT_METADATA_ID));
        assert_eq!(parsed.metadata_size, None);

        // 解析任意合法字典：未知字段忽略；m 缺失 → None。
        let raw = Node::dict(vec![
            ("m", Node::dict(vec![("ut_metadata", Node::integer(3))])),
            ("metadata_size", Node::integer(1000)),
            ("v", Node::bytes("test/1.0")),
            ("reqq", Node::integer(250)),
        ])
        .encode();
        let parsed = parse_extension_handshake(&raw).expect("应解析成功");
        assert_eq!(parsed.ut_metadata_id, Some(3));
        assert_eq!(parsed.metadata_size, Some(1000));

        let no_m = Node::dict(vec![("metadata_size", Node::integer(500))]).encode();
        let parsed = parse_extension_handshake(&no_m).expect("应解析成功");
        assert_eq!(parsed.ut_metadata_id, None);
        assert_eq!(parsed.metadata_size, Some(500));
    }

    #[test]
    fn extension_handshake_rejects_invalid_payloads() {
        assert!(parse_extension_handshake(b"i1e").is_err(), "非字典");
        assert!(parse_extension_handshake(b"not bencode").is_err());
        // m.ut_metadata 为 0（保留给扩展握手）或超范围。
        for id in [0i64, 256, -1] {
            let raw = Node::dict(vec![(
                "m",
                Node::dict(vec![("ut_metadata", Node::integer(id))]),
            )])
            .encode();
            assert!(parse_extension_handshake(&raw).is_err(), "id={id} 应被拒绝");
        }
        // m 不是字典。
        let raw = Node::dict(vec![("m", Node::integer(1))]).encode();
        assert!(parse_extension_handshake(&raw).is_err());
        // metadata_size 越界（0 或超过 MAX_TORRENT_SIZE）。
        for size in [0i64, MAX_TORRENT_SIZE as i64 + 1, -5] {
            let raw = Node::dict(vec![("metadata_size", Node::integer(size))]).encode();
            assert!(
                parse_extension_handshake(&raw).is_err(),
                "size={size} 应被拒绝"
            );
        }
    }

    // ---------- ut_metadata 消息 ----------

    #[test]
    fn ut_metadata_request_and_reject_roundtrip() {
        let request = encode_ut_metadata_request(5);
        assert_eq!(
            parse_ut_metadata(&request),
            Ok(UtMetadataMessage::Request { piece: 5 })
        );
        // 规范编码字节：键按字节序 msg_type < piece。
        assert_eq!(request, b"d8:msg_typei0e5:piecei5ee");

        let reject = encode_ut_metadata_reject(2);
        assert_eq!(
            parse_ut_metadata(&reject),
            Ok(UtMetadataMessage::Reject { piece: 2 })
        );
    }

    #[test]
    fn ut_metadata_data_message_carries_raw_bytes_after_dict() {
        let metadata = vec![0xABu8; METADATA_PIECE_SIZE + 100]; // 2 块
        // 第 0 块：完整 16 KiB。
        let msg0 = encode_ut_metadata_data(0, metadata.len(), &metadata[..METADATA_PIECE_SIZE]);
        match parse_ut_metadata(&msg0).expect("应解析成功") {
            UtMetadataMessage::Data {
                piece,
                total_size,
                data,
            } => {
                assert_eq!(piece, 0);
                assert_eq!(total_size, metadata.len());
                assert_eq!(data.len(), METADATA_PIECE_SIZE);
                assert!(data.iter().all(|b| *b == 0xAB));
            }
            other => panic!("期望 Data，实际：{other:?}"),
        }
        // 第 1 块：剩余 100 字节。
        let msg1 = encode_ut_metadata_data(1, metadata.len(), &metadata[METADATA_PIECE_SIZE..]);
        match parse_ut_metadata(&msg1).expect("应解析成功") {
            UtMetadataMessage::Data {
                piece,
                total_size,
                data,
            } => {
                assert_eq!(piece, 1);
                assert_eq!(total_size, metadata.len());
                assert_eq!(data.len(), 100);
            }
            other => panic!("期望 Data，实际：{other:?}"),
        }
    }

    #[test]
    fn ut_metadata_rejects_invalid_messages() {
        // 未知 msg_type。
        let raw = Node::dict(vec![
            ("msg_type", Node::integer(9)),
            ("piece", Node::integer(0)),
        ])
        .encode();
        assert!(parse_ut_metadata(&raw).is_err());
        // 缺少 msg_type / piece / total_size。
        assert!(parse_ut_metadata(b"de").is_err());
        let no_size = Node::dict(vec![
            ("msg_type", Node::integer(1)),
            ("piece", Node::integer(0)),
        ])
        .encode();
        assert!(parse_ut_metadata(&no_size).is_err());
        // 分片长度与期望不符（total_size=100 给 99 字节）。
        let mut short = Node::dict(vec![
            ("msg_type", Node::integer(1)),
            ("piece", Node::integer(0)),
            ("total_size", Node::integer(100)),
        ])
        .encode();
        short.extend_from_slice(&[0u8; 99]);
        assert!(parse_ut_metadata(&short).is_err());
        // 分片索引越界（total_size=10 只有 1 块，piece=1）。
        let oob = encode_ut_metadata_data(1, 10, &[]);
        assert!(parse_ut_metadata(&oob).is_err());
        // total_size 为 0 或超过 MAX_TORRENT_SIZE。
        let zero = encode_ut_metadata_data(0, 0, &[]);
        assert!(parse_ut_metadata(&zero).is_err());
        let huge = encode_ut_metadata_data(0, MAX_TORRENT_SIZE + 1, &[]);
        assert!(parse_ut_metadata(&huge).is_err());
        // 非字典 / 非 bencode。
        assert!(parse_ut_metadata(b"i1e").is_err());
        assert!(parse_ut_metadata(b"garbage").is_err());
    }

    // ---------- metadata 组装与校验 ----------

    fn sample_metadata(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i % 251) as u8).collect()
    }

    #[test]
    fn assembler_assembles_pieces_in_any_order_and_verifies_hash() {
        let metadata = sample_metadata(20_000); // 2 块：16384 + 3616
        let info_hash: [u8; 20] = Sha1::digest(&metadata).into();
        let mut assembler = MetadataAssembler::new(info_hash, metadata.len()).expect("应创建成功");
        assert_eq!(assembler.piece_count(), 2);
        assert!(!assembler.is_complete());

        // 先收第 1 块（尾块），再收第 0 块；重复块忽略。
        assembler
            .add_piece(1, metadata.len(), &metadata[METADATA_PIECE_SIZE..])
            .expect("第 1 块应合法");
        assembler
            .add_piece(1, metadata.len(), &metadata[METADATA_PIECE_SIZE..])
            .expect("重复块应被忽略");
        assert!(!assembler.is_complete());
        assembler
            .add_piece(0, metadata.len(), &metadata[..METADATA_PIECE_SIZE])
            .expect("第 0 块应合法");
        assert!(assembler.is_complete());
        let finished = assembler.finish().expect("应校验通过");
        assert_eq!(finished, metadata);
    }

    #[test]
    fn assembler_rejects_wrong_hash_and_inconsistent_pieces() {
        let metadata = sample_metadata(1000);
        let wrong_hash = [0xEEu8; 20];
        // 哈希不匹配 → 拒绝错误 metadata。
        let mut assembler = MetadataAssembler::new(wrong_hash, metadata.len()).expect("应创建成功");
        assembler
            .add_piece(0, metadata.len(), &metadata)
            .expect("应接受");
        assert!(matches!(assembler.finish(), Err(MagnetError::HashMismatch)));

        // 未收齐 finish → InvalidMetadata。
        let info_hash: [u8; 20] = Sha1::digest(&metadata).into();
        let assembler = MetadataAssembler::new(info_hash, 20_000).expect("应创建成功");
        assert!(matches!(
            assembler.finish(),
            Err(MagnetError::InvalidMetadata(_))
        ));

        // total_size 与创建时不一致 → 拒绝。
        let mut assembler = MetadataAssembler::new(info_hash, metadata.len()).expect("应创建成功");
        assert!(
            assembler
                .add_piece(0, metadata.len() + 1, &metadata)
                .is_err()
        );
        // 分片长度不符 → 拒绝。
        assert!(
            assembler
                .add_piece(0, metadata.len(), &metadata[..999])
                .is_err()
        );
        // total_size 非法。
        assert!(MetadataAssembler::new(info_hash, 0).is_err());
        assert!(MetadataAssembler::new(info_hash, MAX_TORRENT_SIZE + 1).is_err());
    }

    // ---------- resolve_metadata（mock peer） ----------

    /// mock peer 的行为。
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum PeerMode {
        /// 正常提供 metadata。
        Normal,
        /// 提供的 metadata 被翻转 1 字节（错误 metadata）。
        Corrupt,
        /// 对分片请求回复 reject。
        Reject,
    }

    /// 构造一个合法的单文件 info 字典原始字节（真实 piece 哈希）。
    fn build_info_bytes(name: &str, data: &[u8]) -> Vec<u8> {
        let pieces: Vec<u8> = data
            .chunks(16384)
            .flat_map(|chunk| <[u8; 20]>::from(Sha1::digest(chunk)))
            .collect();
        Node::dict(vec![
            ("length", Node::integer(data.len() as i64)),
            ("name", Node::bytes(name)),
            ("piece length", Node::integer(16384)),
            ("pieces", Node::bytes(pieces)),
        ])
        .encode()
    }

    /// 启动 mock peer：完成 BEP 10 扩展握手并响应 ut_metadata 请求。
    /// 返回地址与记录到的客户端握手字节。
    async fn spawn_metadata_peer(
        info_hash: [u8; 20],
        metadata: Vec<u8>,
        mode: PeerMode,
    ) -> (SocketAddr, Arc<Mutex<Option<[u8; HANDSHAKE_LEN]>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("绑定失败");
        let addr = listener.local_addr().expect("获取地址失败");
        let recorded: Arc<Mutex<Option<[u8; HANDSHAKE_LEN]>>> = Arc::new(Mutex::new(None));
        let recorded_task = Arc::clone(&recorded);
        tokio::spawn(async move {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let mut client_handshake = [0u8; HANDSHAKE_LEN];
            if stream.read_exact(&mut client_handshake).await.is_err() {
                return;
            }
            if let Ok(mut guard) = recorded_task.lock() {
                *guard = Some(client_handshake);
            }
            // 回应握手（声明扩展支持）。
            let mut own = Handshake::new(info_hash, [0x99u8; 20]);
            own.reserved[5] |= 0x10;
            if stream.write_all(&own.encode()).await.is_err() {
                return;
            }
            // 扩展握手（声明 ut_metadata id 与 metadata_size）。
            let ext = build_extension_handshake(Some(metadata.len()));
            if message::write_message(
                &mut stream,
                &Message::Extended {
                    id: 0,
                    payload: ext,
                },
            )
            .await
            .is_err()
            {
                return;
            }
            let total_size = metadata.len();
            loop {
                let Ok(msg) = message::read_message(&mut stream).await else {
                    break;
                };
                if let Message::Extended { id, payload } = msg {
                    if id == 0 {
                        // 客户端的扩展握手：忽略。
                        continue;
                    }
                    let Ok(UtMetadataMessage::Request { piece }) = parse_ut_metadata(&payload)
                    else {
                        continue;
                    };
                    let response_payload = match mode {
                        PeerMode::Reject => encode_ut_metadata_reject(piece),
                        _ => {
                            let start = piece as usize * METADATA_PIECE_SIZE;
                            if start >= total_size {
                                encode_ut_metadata_reject(piece)
                            } else {
                                let end = (start + METADATA_PIECE_SIZE).min(total_size);
                                let mut chunk = metadata[start..end].to_vec();
                                if mode == PeerMode::Corrupt {
                                    chunk[0] ^= 0xFF;
                                }
                                encode_ut_metadata_data(piece, total_size, &chunk)
                            }
                        }
                    };
                    if message::write_message(
                        &mut stream,
                        &Message::Extended {
                            id: OUR_UT_METADATA_ID,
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
        });
        (addr, recorded)
    }

    /// 构造只含额外 peer 的选项。
    fn options_for(addr: SocketAddr) -> MagnetOptions {
        let mut options = MagnetOptions::new([0x44u8; 20]);
        options.connect_timeout = Duration::from_secs(2);
        options.handshake_timeout = Duration::from_secs(2);
        options.request_timeout = Duration::from_millis(800);
        options.announce_timeout = Duration::from_millis(500);
        options.extra_peers = vec![addr];
        options
    }

    #[tokio::test]
    async fn resolve_single_piece_metadata_from_peer() {
        let data = sample_metadata(1000);
        let info_bytes = build_info_bytes("magnet.bin", &data);
        let info_hash: [u8; 20] = Sha1::digest(&info_bytes).into();
        let (addr, recorded) =
            spawn_metadata_peer(info_hash, info_bytes.clone(), PeerMode::Normal).await;
        let link = MagnetLink {
            info_hash,
            display_name: None,
            trackers: Vec::new(),
        };
        let resolved = timeout(
            Duration::from_secs(5),
            resolve_metadata(&link, &options_for(addr)),
        )
        .await
        .expect("解析超时")
        .expect("应解析成功");
        assert_eq!(resolved.metainfo.name, "magnet.bin");
        assert_eq!(resolved.metainfo.total_length, 1000);
        assert_eq!(resolved.metainfo.piece_count, 1);
        assert_eq!(resolved.metainfo.info_hash, info_hash);
        // 重建的 .torrent 字节可被正常解析且 info_hash 一致。
        let parsed = metainfo::from_bytes(&resolved.torrent_bytes).expect("torrent 应合法");
        assert_eq!(parsed.name, "magnet.bin");
        assert_eq!(parsed.info_hash, info_hash);

        // 客户端握手必须已设置扩展协议支持位 reserved[5] & 0x10（偏移 25）。
        let handshake = recorded.lock().expect("锁").expect("应记录到握手");
        assert_eq!(handshake[25] & 0x10, 0x10, "客户端握手应声明扩展协议支持");
    }

    #[tokio::test]
    async fn resolve_multi_piece_metadata_from_peer() {
        // 构造 info 字典 > 16 KiB（1000 个 piece 哈希 → pieces 字段 20000 字节）→ metadata 2 块。
        let data = sample_metadata(1000);
        let pieces: Vec<u8> = (0..1000u32)
            .flat_map(|i| <[u8; 20]>::from(Sha1::digest(i.to_le_bytes())))
            .collect();
        let info_bytes = Node::dict(vec![
            ("length", Node::integer(1000 * 16384)),
            ("name", Node::bytes("big.bin")),
            ("piece length", Node::integer(16384)),
            ("pieces", Node::bytes(pieces)),
        ])
        .encode();
        assert!(info_bytes.len() > METADATA_PIECE_SIZE, "metadata 应跨多块");
        let info_hash: [u8; 20] = Sha1::digest(&info_bytes).into();
        let (addr, _recorded) = spawn_metadata_peer(info_hash, info_bytes, PeerMode::Normal).await;
        let link = MagnetLink {
            info_hash,
            display_name: None,
            trackers: Vec::new(),
        };
        let resolved = timeout(
            Duration::from_secs(5),
            resolve_metadata(&link, &options_for(addr)),
        )
        .await
        .expect("解析超时")
        .expect("多块 metadata 应解析成功");
        assert_eq!(resolved.metainfo.name, "big.bin");
        assert_eq!(resolved.metainfo.piece_count, 1000);
        assert_eq!(resolved.metainfo.info_hash, info_hash);
        drop(data);
    }

    #[tokio::test]
    async fn resolve_rejects_metadata_with_wrong_hash() {
        let data = sample_metadata(1000);
        let info_bytes = build_info_bytes("evil.bin", &data);
        let info_hash: [u8; 20] = Sha1::digest(&info_bytes).into();
        // 对端提供的 metadata 被篡改（SHA-1 不再等于 btih）→ 必须拒绝。
        let (addr, _recorded) = spawn_metadata_peer(info_hash, info_bytes, PeerMode::Corrupt).await;
        let link = MagnetLink {
            info_hash,
            display_name: None,
            trackers: Vec::new(),
        };
        let result = timeout(
            Duration::from_secs(5),
            resolve_metadata(&link, &options_for(addr)),
        )
        .await
        .expect("解析超时");
        assert!(
            matches!(result, Err(MagnetError::HashMismatch)),
            "错误 metadata 应以 HashMismatch 拒绝，实际：{result:?}"
        );
    }

    #[tokio::test]
    async fn resolve_reports_reject_and_no_peers() {
        let data = sample_metadata(1000);
        let info_bytes = build_info_bytes("reject.bin", &data);
        let info_hash: [u8; 20] = Sha1::digest(&info_bytes).into();
        let (addr, _recorded) = spawn_metadata_peer(info_hash, info_bytes, PeerMode::Reject).await;
        let link = MagnetLink {
            info_hash,
            display_name: None,
            trackers: Vec::new(),
        };
        let result = timeout(
            Duration::from_secs(5),
            resolve_metadata(&link, &options_for(addr)),
        )
        .await
        .expect("解析超时");
        match result {
            Err(MagnetError::FetchFailed { reason, .. }) => {
                assert!(reason.contains("拒绝"), "原因应说明被拒绝：{reason}");
            }
            other => panic!("期望 FetchFailed，实际：{other:?}"),
        }

        // 没有任何候选 peer。
        let empty = MagnetOptions::new([0x44u8; 20]);
        let result = resolve_metadata(&link, &empty).await;
        assert!(matches!(result, Err(MagnetError::NoPeers)));
    }
}
