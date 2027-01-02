//! magnet 链接解析与 BEP 9/10 元数据获取（M9，见 `docs/plan.md` §6 M9）。
//!
//! - [`parse_magnet`]：解析 magnet URI（`xt=urn:btih:` 的 40 位 hex 或 32 位 base32、
//!   v2 `xt=urn:btmh:1220<64 位 hex>`、可选的 `dn` 显示名、可重复的 `tr` tracker；
//!   百分号解码，`+` 按字面保留）；
//! - BEP 10 扩展协议：标准握手 `reserved[5] & 0x10` 声明支持，扩展握手（扩展消息 id 0，
//!   负载为 bencode 字典 `{"m": {"ut_metadata": id}, "metadata_size": n, ...}`）；
//! - BEP 9 `ut_metadata`：`request`/`data`/`reject` 消息（data 消息为「bencode 字典 + 原始字节」），
//!   16 KiB 分块拉取 info 原始字节并拼接，**v1 用 SHA-1、v2 用 SHA-256 校验 metadata，否则拒绝**；
//! - v2/hybrid（M23，BEP 52）：metadata 不含顶层 `piece layers`，多 piece 文件通过 BEP 52
//!   `hash request` 向对端拉取完整 piece 层（校验 merkle root 后只保留覆盖数据的哈希），
//!   重建包含 `piece layers` 的可保存 `.torrent`；
//! - [`resolve_metadata`]：候选 peer = 额外 peer（`--peer`）+ tracker announce（尽力而为），
//!   依次尝试每个 peer；成功后用 [`metainfo::from_info_bytes`]（v2/hybrid 附带拉取的
//!   `piece layers` 时用 [`metainfo::from_info_bytes_with_layers`]）构造 `Metainfo` 与可保存的 `.torrent` 字节。

use std::collections::HashSet;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use sha1::{Digest, Sha1};
use sha2::Sha256;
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
    /// metadata 的哈希（v1 SHA-1 / v2 SHA-256）与 magnet 的 info_hash 不一致（已拒绝）。
    #[error("metadata 的哈希与 info_hash 不一致，已拒绝")]
    HashMismatch,
    /// metadata 内容无效（无法构造合法的 .torrent 元数据）。
    #[error("metadata 无效：{0}")]
    InvalidMetadata(String),
}

/// 解析后的 magnet 链接。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MagnetLink {
    /// 用于 peer 握手、tracker 与 DHT 的 20 字节网络 info_hash：
    /// 有 `btih` 时为其值；只有 `btmh` 时为 v2 info hash 的前 20 字节（截断 SHA-256）。
    pub info_hash: [u8; 20],
    /// v2 完整 info hash（`xt=urn:btmh:1220<64 位 hex>`）；仅 v1 magnet 为 `None`。
    pub info_hash_v2: Option<[u8; 32]>,
    /// 是否只含 v2 hash（没有 `btih`）：metadata 用 SHA-256 校验并按纯 v2 构造 `Metainfo`。
    pub v2_only: bool,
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
/// - `xt=urn:btmh:1220<hex64>`（BEP 52 v2）：multihash 前缀必须是 `1220`（sha2-256），
///   后接 64 位 hex；同时给出 `btih` 与 `btmh` 时按 v1/hybrid 处理（`v2_only = false`，
///   握手用 `btih`），只给 `btmh` 时 `v2_only = true`（握手/announce 用截断 SHA-256）；
/// - 其它 `xt` 忽略；既无 `btih` 也无 `btmh` → [`MagnetError::MissingInfoHash`]；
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

    let mut v1_hash: Option<[u8; 20]> = None;
    let mut v2_hash: Option<[u8; 32]> = None;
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
                if let Some(btih) = decoded.strip_prefix("urn:btih:") {
                    if v1_hash.is_none() {
                        v1_hash = Some(parse_btih(btih)?);
                    }
                } else if let Some(btmh) = decoded.strip_prefix("urn:btmh:") {
                    if v2_hash.is_none() {
                        v2_hash = Some(parse_btmh(btmh)?);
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
    let (info_hash, v2_only) = match (v1_hash, v2_hash) {
        (Some(v1), _) => (v1, false),
        (None, Some(v2)) => {
            let mut truncated = [0u8; 20];
            truncated.copy_from_slice(&v2[..20]);
            (truncated, true)
        }
        (None, None) => return Err(MagnetError::MissingInfoHash),
    };
    Ok(MagnetLink {
        info_hash,
        info_hash_v2: v2_hash,
        v2_only,
        display_name,
        trackers,
    })
}

/// 解析 `btmh` 的内容：仅支持 multihash `1220`（sha2-256）+ 64 位 hex → 32 字节。
fn parse_btmh(value: &str) -> Result<[u8; 32], MagnetError> {
    let Some(hex_part) = value.strip_prefix("1220") else {
        return Err(MagnetError::InvalidInfoHash {
            reason: "btmh 仅支持 multihash 1220（sha2-256）",
        });
    };
    if hex_part.len() != 64 {
        return Err(MagnetError::InvalidInfoHash {
            reason: "btmh 长度应为 64 位 hex",
        });
    }
    let bytes = hex_part.as_bytes();
    let mut out = [0u8; 32];
    for (index, slot) in out.iter_mut().enumerate() {
        let high = hex_value(bytes[index * 2]).ok_or(MagnetError::InvalidInfoHash {
            reason: "btmh hex 含非法字符",
        })?;
        let low = hex_value(bytes[index * 2 + 1]).ok_or(MagnetError::InvalidInfoHash {
            reason: "btmh hex 含非法字符",
        })?;
        *slot = (high << 4) | low;
    }
    Ok(out)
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

/// 按 16 KiB 分片组装 metadata，并在完成后校验哈希（v1 SHA-1 或 v2 SHA-256）。
#[derive(Debug)]
pub struct MetadataAssembler {
    info_hash: [u8; 20],
    info_hash_v2: Option<[u8; 32]>,
    total_size: usize,
    pieces: Vec<Option<Vec<u8>>>,
    received: usize,
}

impl MetadataAssembler {
    /// 新建 v1 组装器（完成后校验 SHA-1 == `info_hash`）；`total_size` 必须在 `1..=MAX_TORRENT_SIZE` 内。
    pub fn new(info_hash: [u8; 20], total_size: usize) -> Result<Self, String> {
        if total_size == 0 || total_size > MAX_TORRENT_SIZE {
            return Err("metadata_size 超出范围".to_string());
        }
        let count = metadata_piece_count(total_size);
        Ok(Self {
            info_hash,
            info_hash_v2: None,
            total_size,
            pieces: vec![None; count],
            received: 0,
        })
    }

    /// 新建 v2 组装器（完成后校验 SHA-256 == `info_hash_v2`，M23）。
    pub fn new_v2(info_hash_v2: [u8; 32], total_size: usize) -> Result<Self, String> {
        let mut assembler = Self::new([0u8; 20], total_size)?;
        assembler.info_hash_v2 = Some(info_hash_v2);
        Ok(assembler)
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

    /// 收齐后拼接并校验哈希（v1 SHA-1 或 v2 SHA-256）：不一致返回 [`MagnetError::HashMismatch`]。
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
        let matches = if let Some(expected_v2) = self.info_hash_v2 {
            let digest: [u8; 32] = Sha256::digest(&out).into();
            digest == expected_v2
        } else {
            let digest: [u8; 20] = Sha1::digest(&out).into();
            digest == self.info_hash
        };
        if !matches {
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
    /// 出站 MSE/PE 加密策略（M24）：默认 `Disabled`（明文）；`Enabled` 失败回退明文；`Forced` 仅加密。
    pub encryption: crate::mse::EncryptionPolicy,
    /// 可选 DHT 配置（M28 适配：无 tracker 的 v1/`btih` 磁力链接在额外/tracker 候选都不可用时
    /// 经 DHT `get_peers` 发现候选 peer；v2-only 磁力链接无 `btih`，不使用 DHT）。
    pub dht: Option<crate::dht::DhtConfig>,
    /// 通过 DHT 查找候选 peer 的最长等待时间（`dht` 为 `Some` 时生效）。
    pub dht_timeout: Duration,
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
            encryption: crate::mse::EncryptionPolicy::Disabled,
            dht: None,
            dht_timeout: DHT_TIMEOUT,
        }
    }
}

/// 通过 DHT 查找候选 peer 的默认最长等待时间（M28 适配）。
const DHT_TIMEOUT: Duration = Duration::from_secs(20);

/// 元数据解析结果。
#[derive(Debug, Clone)]
pub struct ResolvedMetadata {
    /// 校验通过的完整元数据。
    pub metainfo: Metainfo,
    /// 重建出的完整 `.torrent` 字节（可保存到磁盘）。
    pub torrent_bytes: Vec<u8>,
}

/// 同时尝试的候选 peer 数（M28 适配：公网磁力候选可达性参差，并发拉取 metadata 避免被
/// 不可达 peer 的连接超时逐个拖满整体预算）。
const FETCH_CONCURRENCY: usize = 16;

/// 从 magnet 链接获取元数据并构造 [`Metainfo`]。
///
/// 候选 peer 来自两阶段（M28 适配）：
/// 1. `options.extra_peers` 与 magnet 的 `tr` tracker announce 结果（http(s) 与 udp:// 均支持；
///    尽力而为、忽略失败）合并为一组，**并发**尝试（每组最多 [`FETCH_CONCURRENCY`] 个同时）；
/// 2. 若阶段 1 没有候选或全部拉取失败，且 `options.dht` 为 `Some` 且磁力链接含 `btih`
///    （非 v2-only），执行一次 DHT `get_peers`（最长 `options.dht_timeout`，发现首批 peer 后
///    提前返回）并对新发现的 peer 再进行一轮并发尝试。
///
/// 每个 peer 拉取 `info` 原始字节；拼接后的 SHA-1 必须等于 magnet 的 info_hash，否则该
/// peer 的 metadata 被拒绝；任一 peer 成功即返回并取消其余尝试。
///
/// # 错误
/// - 没有任何候选 peer（含未启用 DHT 或 DHT 也未发现 peer）：[`MagnetError::NoPeers`]；
/// - 单个 peer 失败记入 [`MagnetError::FetchFailed`]；metadata 哈希不匹配为 [`MagnetError::HashMismatch`]；
///   全部 peer 失败时返回最近一次失败错误；
/// - metadata 不是合法 info 字典：[`MagnetError::InvalidMetadata`]。
pub async fn resolve_metadata(
    link: &MagnetLink,
    options: &MagnetOptions,
) -> Result<ResolvedMetadata, MagnetError> {
    let mut first: Vec<SocketAddr> = Vec::new();
    let mut seen: HashSet<SocketAddr> = HashSet::new();
    for &addr in &options.extra_peers {
        if seen.insert(addr) {
            first.push(addr);
        }
    }
    if !link.trackers.is_empty() {
        for addr in discover_peers(link, options).await {
            if seen.insert(addr) {
                first.push(addr);
            }
        }
    }
    match fetch_any_candidate(first, link, options).await {
        Ok(fetched) => build_resolved(&fetched, link),
        Err(mut last_error) => {
            // M28 适配：额外/tracker 候选不可用或全部失败时，经 DHT 再找一轮候选 peer（仅
            // v1/btih；v2-only 磁力链接没有 btih，DHT get_peers 无法按 info_hash 查询，跳过）。
            if let Some(dht) = &options.dht {
                if !link.v2_only {
                    let announce_peer = SocketAddr::from((Ipv4Addr::LOCALHOST, options.port));
                    let discovered = crate::dht::lookup_peers(
                        dht,
                        link.info_hash,
                        announce_peer,
                        options.dht_timeout,
                    )
                    .await;
                    tracing::debug!(
                        peers = discovered.len(),
                        trackers = link.trackers.len(),
                        "magnet 经 DHT 查找到候选 peer"
                    );
                    let more: Vec<SocketAddr> = discovered
                        .into_iter()
                        .filter(|addr| seen.insert(*addr))
                        .collect();
                    match fetch_any_candidate(more, link, options).await {
                        Ok(fetched) => return build_resolved(&fetched, link),
                        Err(err) => {
                            if err.is_some() {
                                last_error = err;
                            }
                        }
                    }
                }
            }
            Err(last_error.unwrap_or(MagnetError::NoPeers))
        }
    }
}

/// 并发尝试一组候选 peer 拉取 metadata（M28 适配）：同时最多 [`FETCH_CONCURRENCY`] 个
/// 任务，任一成功立即取消其余并返回；全部失败时返回最近一次失败错误（无候选返回 `Err(None)`）。
async fn fetch_any_candidate(
    candidates: Vec<SocketAddr>,
    link: &MagnetLink,
    options: &MagnetOptions,
) -> Result<FetchedMetadata, Option<MagnetError>> {
    if candidates.is_empty() {
        return Err(None);
    }
    let link = std::sync::Arc::new(link.clone());
    let options = std::sync::Arc::new(options.clone());
    let mut pending = candidates.into_iter();
    let mut set = tokio::task::JoinSet::new();
    let mut last_error: Option<MagnetError> = None;
    loop {
        while set.len() < FETCH_CONCURRENCY {
            let Some(addr) = pending.next() else {
                break;
            };
            let link = std::sync::Arc::clone(&link);
            let options = std::sync::Arc::clone(&options);
            set.spawn(async move {
                let result = fetch_from_peer(addr, &link, &options).await;
                (addr, result)
            });
        }
        let Some(joined) = set.join_next().await else {
            break;
        };
        match joined {
            Ok((_addr, Ok(fetched))) => {
                // 任一 peer 成功即取消其余并发尝试。
                set.abort_all();
                return Ok(fetched);
            }
            Ok((addr, Err(err))) => {
                tracing::debug!(peer = %addr, error = %err, "从 peer 获取 metadata 失败");
                last_error = Some(err);
            }
            Err(join_err) => {
                tracing::debug!(error = %join_err, "metadata 拉取任务异常退出");
            }
        }
    }
    Err(last_error)
}

/// 从单个 peer 取回的 metadata（info 原始字节 + v2 piece layers）。
struct FetchedMetadata {
    info_bytes: Vec<u8>,
    /// v2/hybrid info 时为 `Some`（可能为空 `Vec`：所有文件都不超过 piece_length）；
    /// v1 info 时为 `None`。
    piece_layers: Option<Vec<([u8; 32], Vec<u8>)>>,
}

/// 构造 Metainfo 与 `.torrent` 字节（info 原始字节已通过哈希校验）。
fn build_resolved(
    fetched: &FetchedMetadata,
    link: &MagnetLink,
) -> Result<ResolvedMetadata, MagnetError> {
    let metadata_bytes = fetched.info_bytes.as_slice();
    if let Some(layers) = &fetched.piece_layers {
        let metainfo =
            metainfo::from_info_bytes_with_layers(metadata_bytes, &link.trackers, layers)
                .map_err(|err| MagnetError::InvalidMetadata(err.to_string()))?;
        match metainfo.version {
            metainfo::TorrentVersion::V2 => {
                let Some(expected_v2) = link.info_hash_v2 else {
                    return Err(MagnetError::InvalidMetadata(
                        "v2 metadata 但 magnet 缺少 btmh".to_string(),
                    ));
                };
                if metainfo.v2.as_ref().map(|v2| v2.info_hash) != Some(expected_v2)
                    || metainfo.info_hash != link.info_hash
                {
                    return Err(MagnetError::HashMismatch);
                }
            }
            metainfo::TorrentVersion::Hybrid => {
                if link.v2_only {
                    return Err(MagnetError::InvalidMetadata(
                        "hybrid magnet 仅提供 btmh 时无法加入 v1 swarm，请同时提供 btih"
                            .to_string(),
                    ));
                }
                if metainfo.info_hash != link.info_hash {
                    return Err(MagnetError::HashMismatch);
                }
                if let Some(expected_v2) = link.info_hash_v2 {
                    if metainfo.v2.as_ref().map(|v2| v2.info_hash) != Some(expected_v2) {
                        return Err(MagnetError::HashMismatch);
                    }
                }
            }
            metainfo::TorrentVersion::V1 => {
                // 只有 meta version = 2 才会进入 piece layers 路径；防御性拒绝。
                return Err(MagnetError::InvalidMetadata(
                    "v1 metadata 不应包含 v2 piece layers".to_string(),
                ));
            }
        }
        let torrent_bytes =
            metainfo::wrap_torrent_bytes_with_layers(metadata_bytes, &link.trackers, Some(layers));
        Ok(ResolvedMetadata {
            metainfo,
            torrent_bytes,
        })
    } else {
        if link.v2_only {
            return Err(MagnetError::InvalidMetadata(
                "v2 magnet 的 metadata 不是 v2/hybrid".to_string(),
            ));
        }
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
}

/// 通过 magnet 的 `tr` tracker 发现候选 peer（尽力而为；http(s) 与 udp:// 均支持，
/// 忽略不支持的 scheme 与失败；M28 适配补充 udp:// tracker）。
async fn discover_peers(link: &MagnetLink, options: &MagnetOptions) -> Vec<SocketAddr> {
    let http_client = tracker::build_http_client(tracker::CONNECT_TIMEOUT).ok();
    let mut params = AnnounceParams::new(link.info_hash, options.peer_id, 0);
    params.port = options.port;
    params.numwant = tracker::DEFAULT_NUMWANT;
    let announce_timeout = options.announce_timeout;
    let mut set = tokio::task::JoinSet::new();
    for url in &link.trackers {
        if tracker::is_supported_scheme(url) {
            let Some(client) = http_client.clone() else {
                continue;
            };
            let url = url.clone();
            let params = params.clone();
            set.spawn(
                async move { tracker::announce(&client, &url, &params, announce_timeout).await },
            );
        } else if crate::udp_tracker::is_udp_scheme(url) {
            let url = url.clone();
            let params = params.clone();
            set.spawn(async move {
                crate::udp_tracker::announce(&url, &params, announce_timeout).await
            });
        }
    }
    let mut peers = Vec::new();
    while let Some(joined) = set.join_next().await {
        if let Ok(Ok(response)) = joined {
            peers.extend(response.peers);
        }
    }
    peers
}

/// 从单个 peer 拉取 metadata：握手（声明扩展支持）→ 扩展握手 → 逐块 ut_metadata 请求 →
/// 校验哈希 →（v2/hybrid）用 BEP 52 `hash request` 拉取各多 piece 文件的 piece 层并校验根。
async fn fetch_from_peer(
    addr: SocketAddr,
    link: &MagnetLink,
    options: &MagnetOptions,
) -> Result<FetchedMetadata, MagnetError> {
    let failed = |reason: String| MagnetError::FetchFailed { peer: addr, reason };

    // 1. 连接与标准握手：reserved[5] |= 0x10 声明扩展协议支持。
    //    M24：按 options.encryption 执行明文或 MSE 握手；enabled 在 MSE 失败/超时后重连回退明文。
    let mut own_handshake = Handshake::new(link.info_hash, options.peer_id);
    own_handshake.reserved[5] |= 0x10;
    let own_bytes = own_handshake.encode();
    let policy = options.encryption;
    let mut use_mse = policy != crate::mse::EncryptionPolicy::Disabled;
    let (reader, mut writer) = loop {
        let mut stream = match timeout(options.connect_timeout, TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => stream,
            Ok(Err(err)) => return Err(failed(format!("连接失败：{err}"))),
            Err(_) => return Err(failed("连接超时".to_string())),
        };
        let attempt = if use_mse {
            timeout(
                options.handshake_timeout,
                crate::mse::initiate(
                    &mut stream,
                    &link.info_hash,
                    &own_bytes,
                    &options.peer_id,
                    policy,
                ),
            )
            .await
            .map(|result| result.map_err(|err| err.to_string()))
        } else {
            timeout(options.handshake_timeout, async {
                stream
                    .write_all(&own_bytes)
                    .await
                    .map_err(|err| err.to_string())?;
                stream.flush().await.map_err(|err| err.to_string())?;
                let remote =
                    handshake::read_handshake(&mut stream, &link.info_hash, &options.peer_id)
                        .await
                        .map_err(|err| err.to_string())?;
                Ok::<_, String>(crate::mse::Negotiated::plaintext(remote))
            })
            .await
        };
        match attempt {
            Ok(Ok(negotiated)) => {
                if !negotiated.remote_handshake.supports_extended() {
                    return Err(failed("对端不支持扩展协议（BEP 10）".to_string()));
                }
                let (read_half, write_half) = stream.into_split();
                break (
                    crate::mse::Rc4Reader::new(read_half, negotiated.recv, negotiated.leftover),
                    crate::mse::Rc4Writer::new(write_half, negotiated.send),
                );
            }
            Ok(Err(reason)) => {
                if policy == crate::mse::EncryptionPolicy::Enabled && use_mse {
                    use_mse = false;
                    continue;
                }
                return Err(failed(format!("握手失败：{reason}")));
            }
            Err(_) => {
                if policy == crate::mse::EncryptionPolicy::Enabled && use_mse {
                    use_mse = false;
                    continue;
                }
                return Err(failed("握手超时".to_string()));
            }
        }
    };

    // M26：元数据/hash 层读取循环使用持久 MessageReader（缓冲跨消息复用，减少底层 read 调用）。
    let mut reader = message::MessageReader::new(reader);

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
    let mut assembler = if link.v2_only {
        let Some(v2_hash) = link.info_hash_v2 else {
            return Err(failed("v2 magnet 缺少 btmh".to_string()));
        };
        MetadataAssembler::new_v2(v2_hash, total_size).map_err(failed)?
    } else {
        MetadataAssembler::new(link.info_hash, total_size).map_err(failed)?
    };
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

    let info_bytes = assembler.finish()?;
    let Some(requests) = metainfo::v2_layer_requests(&info_bytes)
        .map_err(|err| failed(format!("解析 v2 info 失败：{err}")))?
    else {
        return Ok(FetchedMetadata {
            info_bytes,
            piece_layers: None,
        });
    };
    let mut layers: Vec<([u8; 32], Vec<u8>)> = Vec::new();
    let mut fetched_roots: HashSet<[u8; 32]> = HashSet::new();
    for request in requests {
        if !fetched_roots.insert(request.pieces_root) {
            continue;
        }
        let layer = fetch_piece_layer(
            &mut reader,
            &mut writer,
            &request,
            options.request_timeout,
            addr,
        )
        .await?;
        layers.push((request.pieces_root, layer));
    }
    Ok(FetchedMetadata {
        info_bytes,
        piece_layers: Some(layers),
    })
}

/// 通过 BEP 52 `hash request` 拉取一个文件的完整 piece 层（含被省略的纯填充节点）。
///
/// 请求按 `min(num_nodes, 512)` 分块（`length` 为 2 的幂且 ≥ 2，`index` 为其倍数，
/// `proof layers = 0`）；用返回的完整层重建 merkle root 并与 `pieces root` 比较，
/// 校验通过后截取前 `num_pieces` 个哈希（即 `piece layers` 中应存的覆盖数据部分）。
async fn fetch_piece_layer<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    reader: &mut message::MessageReader<R>,
    writer: &mut W,
    request: &metainfo::V2LayerRequest,
    limit: Duration,
    addr: SocketAddr,
) -> Result<Vec<u8>, MagnetError> {
    let failed = |reason: String| MagnetError::FetchFailed { peer: addr, reason };
    let chunk_size = request.num_nodes.clamp(2, 512);
    let mut nodes: Vec<[u8; 32]> = Vec::with_capacity(request.num_nodes as usize);
    let mut index = 0u32;
    while index < request.num_nodes {
        let length = chunk_size.min(request.num_nodes - index);
        let request_message = Message::HashRequest {
            pieces_root: request.pieces_root,
            base_layer: request.height,
            index,
            length,
            proof_layers: 0,
        };
        write_message_timeout(writer, &request_message, limit, addr).await?;
        loop {
            match read_message_timeout(reader, limit, addr).await? {
                Message::Hashes {
                    pieces_root,
                    base_layer,
                    index: reply_index,
                    length: reply_length,
                    proof_layers,
                    hashes,
                } => {
                    if pieces_root != request.pieces_root
                        || base_layer != request.height
                        || reply_index != index
                        || reply_length != length
                        || proof_layers != 0
                    {
                        return Err(failed("hashes 响应字段与 hash request 不匹配".to_string()));
                    }
                    if hashes.len() != length as usize * 32 {
                        return Err(failed(format!(
                            "hashes 长度不符：期望 {} 字节，实际 {} 字节",
                            length as usize * 32,
                            hashes.len()
                        )));
                    }
                    for chunk in hashes.chunks_exact(32) {
                        let mut hash = [0u8; 32];
                        hash.copy_from_slice(chunk);
                        nodes.push(hash);
                    }
                    break;
                }
                Message::HashReject { .. } => {
                    return Err(failed("对端拒绝 hash request".to_string()));
                }
                // 忽略 keepalive/bitfield/have 等无关消息。
                _ => {}
            }
        }
        index += length;
    }
    let root = crate::v2::root_from_full_layer(&nodes)
        .ok_or_else(|| failed("hash 响应节点数不是 2 的幂".to_string()))?;
    if root != request.pieces_root {
        return Err(failed(
            "拉取的 piece layer merkle root 与 pieces root 不一致".to_string(),
        ));
    }
    let stored = request.num_pieces as usize;
    let mut out = Vec::with_capacity(stored * 32);
    for hash in nodes.iter().take(stored) {
        out.extend_from_slice(hash);
    }
    Ok(out)
}

/// 带超时读取一条消息（M26：从持久 [`message::MessageReader`] 读取）；错误包装为
/// [`MagnetError::FetchFailed`]。
async fn read_message_timeout<R: AsyncRead + Unpin>(
    reader: &mut message::MessageReader<R>,
    limit: Duration,
    addr: SocketAddr,
) -> Result<Message, MagnetError> {
    match timeout(limit, reader.read_message()).await {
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

    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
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
    fn parse_btmh_v2_and_hybrid_magnets() {
        let v2_bytes: [u8; 32] = std::array::from_fn(|index| index as u8);
        let v2_hex: String = v2_bytes.iter().map(|byte| format!("{byte:02x}")).collect();
        // 仅 btmh：info_hash 为前 20 字节截断值，v2_only = true。
        let link = parse_magnet(&format!("magnet:?xt=urn:btmh:1220{v2_hex}")).expect("btmh 应解析");
        assert_eq!(link.info_hash_v2, Some(v2_bytes));
        assert_eq!(link.info_hash, v2_bytes[..20]);
        assert!(link.v2_only);
        // hex 大小写不敏感。
        let upper = parse_magnet(&format!(
            "magnet:?xt=urn:btmh:1220{}",
            v2_hex.to_ascii_uppercase()
        ))
        .expect("大写 btmh 应解析");
        assert_eq!(upper.info_hash_v2, Some(v2_bytes));
        // 同时给出 btih 与 btmh（hybrid）：btih 优先作为网络 hash，v2_only = false。
        for order in [
            format!("magnet:?xt=urn:btih:{HASH_HEX}&xt=urn:btmh:1220{v2_hex}"),
            format!("magnet:?xt=urn:btmh:1220{v2_hex}&xt=urn:btih:{HASH_HEX}"),
        ] {
            let link = parse_magnet(&order).expect("hybrid magnet 应解析");
            assert_eq!(link.info_hash, HASH_BYTES);
            assert_eq!(link.info_hash_v2, Some(v2_bytes));
            assert!(!link.v2_only);
        }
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
        // 缺少 btih/btmh（其它 xt 忽略）。
        for bad in [
            "magnet:?dn=only-name",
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
        // btmh：不支持的前缀 / 长度不符 / 非法 hex。
        for bad in [
            "magnet:?xt=urn:btmh:1220deadbeef".to_string(),
            format!("magnet:?xt=urn:btmh:1220{}", "a".repeat(63)),
            format!("magnet:?xt=urn:btmh:9999{}", "a".repeat(64)),
            format!("magnet:?xt=urn:btmh:1220{}", "z".repeat(64)),
        ] {
            assert!(
                matches!(parse_magnet(&bad), Err(MagnetError::InvalidInfoHash { .. })),
                "输入 {bad:?} 应判为 InvalidInfoHash"
            );
        }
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

    #[test]
    fn metadata_assembler_v2_checks_sha256() {
        let metadata = sample_metadata(1000);
        let v2_hash: [u8; 32] = Sha256::digest(&metadata).into();
        let mut assembler = MetadataAssembler::new_v2(v2_hash, metadata.len()).expect("创建成功");
        assembler
            .add_piece(0, metadata.len(), &metadata)
            .expect("分片应接受");
        assert_eq!(assembler.finish().expect("校验通过"), metadata);
        // 错误的 v2 hash 必须返回 HashMismatch。
        let mut wrong = v2_hash;
        wrong[0] ^= 0xFF;
        let mut assembler = MetadataAssembler::new_v2(wrong, metadata.len()).expect("创建成功");
        assembler
            .add_piece(0, metadata.len(), &metadata)
            .expect("分片应接受");
        assert!(matches!(assembler.finish(), Err(MagnetError::HashMismatch)));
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

    /// mock peer 提供的一个完整 piece 层（含纯填充节点）：`(root, height, full_layer)`。
    type MockLayer = ([u8; 32], u32, Vec<[u8; 32]>);

    /// 启动 mock peer：完成 BEP 10 扩展握手并响应 ut_metadata 请求。
    /// 返回地址与记录到的客户端握手字节。
    async fn spawn_metadata_peer(
        info_hash: [u8; 20],
        metadata: Vec<u8>,
        mode: PeerMode,
    ) -> (SocketAddr, Arc<Mutex<Option<[u8; HANDSHAKE_LEN]>>>) {
        spawn_metadata_peer_with_layers(info_hash, metadata, mode, Vec::new()).await
    }

    /// 同 [`spawn_metadata_peer`]，并响应 BEP 52 hash request（按 `layers` 中的完整层切片）。
    async fn spawn_metadata_peer_with_layers(
        info_hash: [u8; 20],
        metadata: Vec<u8>,
        mode: PeerMode,
        layers: Vec<MockLayer>,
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
                match msg {
                    Message::Extended { id, payload } => {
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
                    Message::HashRequest {
                        pieces_root,
                        base_layer,
                        index,
                        length,
                        proof_layers,
                    } => {
                        let response = match layers.iter().find(|(root, _, _)| *root == pieces_root)
                        {
                            Some((_, height, full))
                                if *height == base_layer
                                    && proof_layers == 0
                                    && length >= 2
                                    && length.is_power_of_two()
                                    && index % length == 0 =>
                            {
                                let start = index as usize;
                                let end = start + length as usize;
                                if end <= full.len() {
                                    let mut hashes = Vec::with_capacity(length as usize * 32);
                                    for hash in &full[start..end] {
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
                    _ => {}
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
            info_hash_v2: None,
            v2_only: false,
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
            info_hash_v2: None,
            v2_only: false,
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
            info_hash_v2: None,
            v2_only: false,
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
            info_hash_v2: None,
            v2_only: false,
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

    // ---------- M23：v2 / hybrid magnet ----------

    /// 构造单文件 v2 info 字节，返回 `(info_bytes, pieces_root, 存储的 piece 层哈希)`。
    fn build_v2_info(
        name: &str,
        data: &[u8],
        piece_length: u32,
    ) -> (Vec<u8>, [u8; 32], Vec<[u8; 32]>) {
        let root = crate::v2::file_root(data).expect("root");
        let layer = if data.len() as u64 > u64::from(piece_length) {
            crate::v2::piece_layer(data, piece_length)
        } else {
            Vec::new()
        };
        let leaf = Node::dict(vec![(
            "",
            Node::dict(vec![
                ("length", Node::integer(data.len() as i64)),
                ("pieces root", Node::bytes(root.to_vec())),
            ]),
        )]);
        let info = Node::dict(vec![
            ("file tree", Node::dict(vec![(name.to_string(), leaf)])),
            ("meta version", Node::integer(2)),
            ("name", Node::bytes(name)),
            ("piece length", Node::integer(i64::from(piece_length))),
        ])
        .encode();
        (info, root, layer)
    }

    /// 把存储的 piece 层补齐为完整层（右侧补该高度的全零子树哈希）。
    fn pad_full_layer(stored: &[[u8; 32]], height: u32) -> Vec<[u8; 32]> {
        let mut full = stored.to_vec();
        let padded = full.len().next_power_of_two();
        full.resize(padded, crate::v2::zero_hash_at_height(height));
        full
    }

    #[tokio::test]
    async fn resolve_v2_single_piece_metadata_from_peer() {
        let data = sample_metadata(1000);
        let (info_bytes, root, layer) = build_v2_info("v2.bin", &data, 16384);
        assert!(layer.is_empty());
        let v2_hash: [u8; 32] = Sha256::digest(&info_bytes).into();
        let mut hash20 = [0u8; 20];
        hash20.copy_from_slice(&v2_hash[..20]);
        let (addr, recorded) = spawn_metadata_peer_with_layers(
            hash20,
            info_bytes.clone(),
            PeerMode::Normal,
            Vec::new(),
        )
        .await;
        let link = MagnetLink {
            info_hash: hash20,
            info_hash_v2: Some(v2_hash),
            v2_only: true,
            display_name: None,
            trackers: Vec::new(),
        };
        let resolved = timeout(
            Duration::from_secs(5),
            resolve_metadata(&link, &options_for(addr)),
        )
        .await
        .expect("解析超时")
        .expect("v2 单 piece metadata 应解析成功");
        assert_eq!(resolved.metainfo.version, metainfo::TorrentVersion::V2);
        assert_eq!(resolved.metainfo.info_hash, hash20);
        assert_eq!(
            resolved.metainfo.v2.as_ref().map(|v2| v2.info_hash),
            Some(v2_hash)
        );
        assert_eq!(resolved.metainfo.piece_count, 1);
        assert_eq!(
            resolved.metainfo.v2.as_ref().expect("v2").file_roots,
            vec![Some(root)]
        );
        assert!(resolved.metainfo.verify_piece(0, &data));
        let parsed = metainfo::from_bytes(&resolved.torrent_bytes).expect("保存的 torrent 应合法");
        assert_eq!(parsed.version, metainfo::TorrentVersion::V2);
        assert_eq!(parsed.info_hash, hash20);
        let handshake = recorded.lock().expect("锁").expect("应记录握手");
        assert_eq!(&handshake[28..48], &hash20, "v2 握手使用截断 info hash");
    }

    #[tokio::test]
    async fn resolve_v2_multi_piece_metadata_fetches_piece_layer() {
        let piece_length = 32768u32;
        let data = sample_metadata(5 * 16384); // 3 pieces，height = 1
        let (info_bytes, root, layer) = build_v2_info("v2big.bin", &data, piece_length);
        assert_eq!(layer.len(), 3);
        let full = pad_full_layer(&layer, 1);
        assert_eq!(full.len(), 4);
        let v2_hash: [u8; 32] = Sha256::digest(&info_bytes).into();
        let mut hash20 = [0u8; 20];
        hash20.copy_from_slice(&v2_hash[..20]);
        let (addr, _recorded) = spawn_metadata_peer_with_layers(
            hash20,
            info_bytes.clone(),
            PeerMode::Normal,
            vec![(root, 1, full.clone())],
        )
        .await;
        let link = MagnetLink {
            info_hash: hash20,
            info_hash_v2: Some(v2_hash),
            v2_only: true,
            display_name: None,
            trackers: Vec::new(),
        };
        let resolved = timeout(
            Duration::from_secs(5),
            resolve_metadata(&link, &options_for(addr)),
        )
        .await
        .expect("解析超时")
        .expect("v2 多 piece metadata 应解析成功");
        assert_eq!(resolved.metainfo.version, metainfo::TorrentVersion::V2);
        assert_eq!(resolved.metainfo.piece_count, 3);
        assert_eq!(
            resolved.metainfo.v2.as_ref().expect("v2").piece_hashes,
            layer
        );
        assert!(resolved.metainfo.verify_piece(0, &data[..32768]));
        assert!(resolved.metainfo.verify_piece(1, &data[32768..65536]));
        assert!(resolved.metainfo.verify_piece(2, &data[65536..]));
        let parsed = metainfo::from_bytes(&resolved.torrent_bytes).expect("保存的 torrent 应合法");
        assert_eq!(parsed.version, metainfo::TorrentVersion::V2);
        assert_eq!(parsed.v2.as_ref().expect("v2").piece_hashes, layer);

        // 对端返回错误的 piece 层（篡改一个哈希）→ 必须拒绝。
        let mut bad_full = full.clone();
        bad_full[0][0] ^= 0xFF;
        let (bad_addr, _) = spawn_metadata_peer_with_layers(
            hash20,
            info_bytes,
            PeerMode::Normal,
            vec![(root, 1, bad_full)],
        )
        .await;
        let bad_result = timeout(
            Duration::from_secs(5),
            resolve_metadata(&link, &options_for(bad_addr)),
        )
        .await
        .expect("解析超时");
        match bad_result {
            Err(MagnetError::FetchFailed { reason, .. }) => {
                assert!(
                    reason.contains("merkle root"),
                    "原因应说明根不匹配：{reason}"
                );
            }
            other => panic!("错误 piece 层应被拒绝，实际：{other:?}"),
        }
    }

    #[tokio::test]
    async fn resolve_hybrid_magnet_via_btih_fetches_v2_piece_layer() {
        let piece_length = 16384u32;
        let data = sample_metadata(40000);
        let v1_pieces: Vec<u8> = data
            .chunks(piece_length as usize)
            .flat_map(|chunk| <[u8; 20]>::from(Sha1::digest(chunk)))
            .collect();
        let root = crate::v2::file_root(&data).expect("root");
        let layer = crate::v2::piece_layer(&data, piece_length);
        assert_eq!(layer.len(), 3);
        let full = pad_full_layer(&layer, 0);
        let leaf = Node::dict(vec![(
            "",
            Node::dict(vec![
                ("length", Node::integer(data.len() as i64)),
                ("pieces root", Node::bytes(root.to_vec())),
            ]),
        )]);
        let info_bytes = Node::dict(vec![
            ("file tree", Node::dict(vec![("hyb.bin".to_string(), leaf)])),
            ("length", Node::integer(data.len() as i64)),
            ("meta version", Node::integer(2)),
            ("name", Node::bytes("hyb.bin")),
            ("piece length", Node::integer(i64::from(piece_length))),
            ("pieces", Node::bytes(v1_pieces)),
        ])
        .encode();
        let v1_hash: [u8; 20] = Sha1::digest(&info_bytes).into();
        let v2_hash: [u8; 32] = Sha256::digest(&info_bytes).into();
        let (addr, _recorded) = spawn_metadata_peer_with_layers(
            v1_hash,
            info_bytes.clone(),
            PeerMode::Normal,
            vec![(root, 0, full)],
        )
        .await;
        let link = MagnetLink {
            info_hash: v1_hash,
            info_hash_v2: None,
            v2_only: false,
            display_name: None,
            trackers: Vec::new(),
        };
        let resolved = timeout(
            Duration::from_secs(5),
            resolve_metadata(&link, &options_for(addr)),
        )
        .await
        .expect("解析超时")
        .expect("hybrid magnet 应解析成功");
        assert_eq!(resolved.metainfo.version, metainfo::TorrentVersion::Hybrid);
        assert_eq!(resolved.metainfo.info_hash, v1_hash);
        assert_eq!(
            resolved.metainfo.v2.as_ref().map(|v2| v2.info_hash),
            Some(v2_hash)
        );
        assert_eq!(resolved.metainfo.piece_count, 3);
        assert!(resolved.metainfo.verify_piece(0, &data[..16384]));
        let parsed = metainfo::from_bytes(&resolved.torrent_bytes).expect("保存的 torrent 应合法");
        assert_eq!(parsed.version, metainfo::TorrentVersion::Hybrid);
    }

    // ---------- M24：magnet 元数据获取经 MSE ----------

    /// 供测试用：在已建立的（明文或加密）连接上提供 ut_metadata 响应。
    async fn serve_metadata_only<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
        reader: &mut R,
        writer: &mut W,
        metadata: &[u8],
    ) {
        let ext = build_extension_handshake(Some(metadata.len()));
        if message::write_message(
            writer,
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
            let Ok(msg) = message::read_message(reader).await else {
                break;
            };
            if let Message::Extended { id, payload } = msg {
                if id == 0 {
                    continue;
                }
                let Ok(UtMetadataMessage::Request { piece }) = parse_ut_metadata(&payload) else {
                    continue;
                };
                let start = piece as usize * METADATA_PIECE_SIZE;
                let response_payload = if start >= total_size {
                    encode_ut_metadata_reject(piece)
                } else {
                    let end = (start + METADATA_PIECE_SIZE).min(total_size);
                    encode_ut_metadata_data(piece, total_size, &metadata[start..end])
                };
                if message::write_message(
                    writer,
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
    }

    /// 启动支持多次连接的 mock peer：`mse == true` 要求 MSE（RC4）握手，否则明文握手。
    async fn spawn_metadata_peer_loop(
        info_hash: [u8; 20],
        metadata: Vec<u8>,
        mse: bool,
    ) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("绑定失败");
        let addr = listener.local_addr().expect("获取地址失败");
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let metadata = metadata.clone();
                tokio::spawn(async move {
                    let peer_id = [0x99u8; 20];
                    let mut own = Handshake::new(info_hash, peer_id);
                    own.reserved[5] |= 0x10;
                    let own_bytes = own.encode();
                    let negotiated = if mse {
                        match crate::mse::accept(&mut stream, &info_hash, &own_bytes, &peer_id, &[])
                            .await
                        {
                            Ok(negotiated) => negotiated,
                            Err(_) => return,
                        }
                    } else {
                        let mut client_handshake = [0u8; HANDSHAKE_LEN];
                        if stream.read_exact(&mut client_handshake).await.is_err() {
                            return;
                        }
                        if stream.write_all(&own_bytes).await.is_err() {
                            return;
                        }
                        crate::mse::Negotiated::plaintext(Handshake::new(info_hash, peer_id))
                    };
                    let (read_half, write_half) = stream.into_split();
                    let mut reader =
                        crate::mse::Rc4Reader::new(read_half, negotiated.recv, negotiated.leftover);
                    let mut writer = crate::mse::Rc4Writer::new(write_half, negotiated.send);
                    serve_metadata_only(&mut reader, &mut writer, &metadata).await;
                });
            }
        });
        addr
    }

    #[tokio::test]
    async fn resolve_metadata_via_mse_peer_with_forced_and_enabled() {
        let data = sample_metadata(1000);
        let info_bytes = build_info_bytes("mse.bin", &data);
        let info_hash: [u8; 20] = Sha1::digest(&info_bytes).into();
        let addr = spawn_metadata_peer_loop(info_hash, info_bytes, true).await;
        for policy in [
            crate::mse::EncryptionPolicy::Forced,
            crate::mse::EncryptionPolicy::Enabled,
        ] {
            let mut options = options_for(addr);
            options.encryption = policy;
            let link = MagnetLink {
                info_hash,
                info_hash_v2: None,
                v2_only: false,
                display_name: None,
                trackers: Vec::new(),
            };
            let resolved = timeout(Duration::from_secs(5), resolve_metadata(&link, &options))
                .await
                .expect("解析超时")
                .unwrap_or_else(|err| panic!("policy={policy:?} 应成功：{err:?}"));
            assert_eq!(resolved.metainfo.name, "mse.bin");
            assert_eq!(resolved.metainfo.info_hash, info_hash);
            let parsed =
                metainfo::from_bytes(&resolved.torrent_bytes).expect("保存的 torrent 应合法");
            assert_eq!(parsed.info_hash, info_hash);
        }
    }

    #[tokio::test]
    async fn resolve_metadata_enabled_falls_back_to_plaintext_peer() {
        let data = sample_metadata(1000);
        let info_bytes = build_info_bytes("fallback.bin", &data);
        let info_hash: [u8; 20] = Sha1::digest(&info_bytes).into();
        let addr = spawn_metadata_peer_loop(info_hash, info_bytes, false).await;
        let mut options = options_for(addr);
        options.encryption = crate::mse::EncryptionPolicy::Enabled;
        let link = MagnetLink {
            info_hash,
            info_hash_v2: None,
            v2_only: false,
            display_name: None,
            trackers: Vec::new(),
        };
        let resolved = timeout(Duration::from_secs(5), resolve_metadata(&link, &options))
            .await
            .expect("解析超时")
            .expect("enabled 策略应回退明文获取 metadata");
        assert_eq!(resolved.metainfo.name, "fallback.bin");
    }

    #[tokio::test]
    async fn resolve_metadata_forced_rejects_plaintext_peer() {
        let data = sample_metadata(1000);
        let info_bytes = build_info_bytes("reject.bin", &data);
        let info_hash: [u8; 20] = Sha1::digest(&info_bytes).into();
        let addr = spawn_metadata_peer_loop(info_hash, info_bytes, false).await;
        let mut options = options_for(addr);
        options.encryption = crate::mse::EncryptionPolicy::Forced;
        let link = MagnetLink {
            info_hash,
            info_hash_v2: None,
            v2_only: false,
            display_name: None,
            trackers: Vec::new(),
        };
        let result = timeout(Duration::from_secs(5), resolve_metadata(&link, &options))
            .await
            .expect("解析超时");
        assert!(
            matches!(result, Err(MagnetError::FetchFailed { .. })),
            "forced 策略不应接受明文对端：{result:?}"
        );
    }

    /// 极简 UDP tracker（BEP 15）：应答 connect 与 announce，announce 返回给定 compact peer。
    async fn spawn_udp_tracker(peer: SocketAddr) -> String {
        let socket = tokio::net::UdpSocket::bind("127.0.0.1:0")
            .await
            .expect("绑定 UDP tracker 失败");
        let addr = socket.local_addr().expect("获取地址失败");
        tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            loop {
                let Ok((n, src)) = socket.recv_from(&mut buf).await else {
                    break;
                };
                if n < 16 {
                    continue;
                }
                let action = u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]]);
                let tid = &buf[12..16];
                if action == 0 {
                    let mut resp = Vec::with_capacity(16);
                    resp.extend_from_slice(&0u32.to_be_bytes());
                    resp.extend_from_slice(tid);
                    resp.extend_from_slice(&0x1234_5678_9abc_def0u64.to_be_bytes());
                    let _ = socket.send_to(&resp, src).await;
                } else if action == 1 && n >= 98 {
                    let mut resp = Vec::new();
                    resp.extend_from_slice(&1u32.to_be_bytes());
                    resp.extend_from_slice(tid);
                    resp.extend_from_slice(&60u32.to_be_bytes());
                    resp.extend_from_slice(&0u32.to_be_bytes());
                    resp.extend_from_slice(&1u32.to_be_bytes());
                    if let SocketAddr::V4(v4) = peer {
                        resp.extend_from_slice(&v4.ip().octets());
                        resp.extend_from_slice(&v4.port().to_be_bytes());
                    }
                    let _ = socket.send_to(&resp, src).await;
                }
            }
        });
        format!("udp://{addr}/announce")
    }

    /// 只配置超时、无额外 peer 的选项（magnet 的 tracker/DHT 发现用）。
    fn timing_options() -> MagnetOptions {
        let mut options = MagnetOptions::new([0x44u8; 20]);
        options.connect_timeout = Duration::from_secs(2);
        options.handshake_timeout = Duration::from_secs(2);
        options.request_timeout = Duration::from_millis(800);
        options.announce_timeout = Duration::from_millis(500);
        options
    }

    #[tokio::test]
    async fn resolve_metadata_via_udp_tracker() {
        let data = sample_metadata(1000);
        let info_bytes = build_info_bytes("magnet.bin", &data);
        let info_hash: [u8; 20] = Sha1::digest(&info_bytes).into();
        let (peer_addr, _recorded) =
            spawn_metadata_peer(info_hash, info_bytes.clone(), PeerMode::Normal).await;
        let tracker_url = spawn_udp_tracker(peer_addr).await;
        let link = MagnetLink {
            info_hash,
            info_hash_v2: None,
            v2_only: false,
            display_name: None,
            trackers: vec![tracker_url],
        };
        let options = timing_options();
        let resolved = resolve_metadata(&link, &options)
            .await
            .expect("应经 udp:// tracker 获取 metadata");
        assert_eq!(resolved.metainfo.info_hash, info_hash);
    }

    #[tokio::test]
    async fn resolve_metadata_via_dht_without_trackers() {
        let data = sample_metadata(1000);
        let info_bytes = build_info_bytes("magnet.bin", &data);
        let info_hash: [u8; 20] = Sha1::digest(&info_bytes).into();
        let (peer_addr, _recorded) =
            spawn_metadata_peer(info_hash, info_bytes.clone(), PeerMode::Normal).await;
        // 本地 DHT 节点：把 mock metadata peer 登记为该 info_hash 的 peer。
        let (peers_tx, _peers_rx) = tokio::sync::mpsc::unbounded_channel();
        let dht_cancel = tokio_util::sync::CancellationToken::new();
        let handle = crate::dht::spawn_dht(
            crate::dht::DhtConfig::new(0),
            info_hash,
            peer_addr,
            peers_tx,
            dht_cancel.clone(),
        )
        .await
        .expect("启动本地 DHT 节点失败");
        tokio::time::sleep(Duration::from_millis(50)).await;

        let link = MagnetLink {
            info_hash,
            info_hash_v2: None,
            v2_only: false,
            display_name: None,
            trackers: Vec::new(),
        };
        let mut options = timing_options();
        let mut dht_config = crate::dht::DhtConfig::new(0);
        dht_config.bootstrap = vec![SocketAddr::from(([127, 0, 0, 1], handle.local_addr.port()))];
        dht_config.request_timeout = Duration::from_millis(500);
        dht_config.lookup_interval = Duration::from_millis(200);
        options.dht = Some(dht_config);
        options.dht_timeout = Duration::from_secs(2);
        let resolved = resolve_metadata(&link, &options)
            .await
            .expect("应经 DHT 发现 peer 并获取 metadata");
        assert_eq!(resolved.metainfo.info_hash, info_hash);

        dht_cancel.cancel();
        let _ = handle.server.await;
        let _ = handle.client.await;
    }
}
