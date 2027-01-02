//! BitTorrent 对等协议消息编解码（BEP 3，M3，见 `docs/plan.md` §6 M3）。
//!
//! 帧格式：4 字节大端长度 L（不含自身）；L = 0 → keepalive；L ≥ 1 → 1 字节 id + (L−1) 字节负载。
//! 所有整数均为大端。
//!
//! - 长度上限 [`MAX_MESSAGE_SIZE`]（1 MiB）：读取时在读取/分配负载之前检查；
//! - 未知 id：丢弃负载并返回 [`Message::Unknown`]（丢弃过程使用固定大小的栈缓冲，不分配负载缓冲）；
//! - 已知消息的负载长度与结构不符时返回 [`MessageError::InvalidLength`]。

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::MAX_MESSAGE_SIZE;

/// choke 的消息 id。
const ID_CHOKE: u8 = 0;
/// unchoke 的消息 id。
const ID_UNCHOKE: u8 = 1;
/// interested 的消息 id。
const ID_INTERESTED: u8 = 2;
/// not interested 的消息 id。
const ID_NOT_INTERESTED: u8 = 3;
/// have 的消息 id。
const ID_HAVE: u8 = 4;
/// bitfield 的消息 id。
const ID_BITFIELD: u8 = 5;
/// request 的消息 id。
const ID_REQUEST: u8 = 6;
/// piece 的消息 id。
const ID_PIECE: u8 = 7;
/// cancel 的消息 id。
const ID_CANCEL: u8 = 8;
/// port（DHT）的消息 id。
const ID_PORT: u8 = 9;
/// suggest piece（BEP 6 fast 扩展）的消息 id。
const ID_SUGGEST_PIECE: u8 = 13;
/// have all（BEP 6）的消息 id。
const ID_HAVE_ALL: u8 = 14;
/// have none（BEP 6）的消息 id。
const ID_HAVE_NONE: u8 = 15;
/// reject request（BEP 6）的消息 id。
const ID_REJECT_REQUEST: u8 = 16;
/// allowed fast（BEP 6）的消息 id。
const ID_ALLOWED_FAST: u8 = 17;
/// 扩展协议消息的 id（BEP 10）。
const ID_EXTENDED: u8 = 20;
/// hash request（BEP 52 v2）的消息 id。
const ID_HASH_REQUEST: u8 = 21;
/// hashes（BEP 52 v2）的消息 id。
const ID_HASHES: u8 = 22;
/// hash reject（BEP 52 v2）的消息 id。
const ID_HASH_REJECT: u8 = 23;

/// 丢弃未知消息负载时使用的栈缓冲大小（字节）。
const DISCARD_BUFFER_SIZE: usize = 1024;

/// BitTorrent 对等协议消息。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    /// keepalive（L = 0，无 id、无负载）。
    KeepAlive,
    /// choke（id 0，无负载）。
    Choke,
    /// unchoke（id 1，无负载）。
    Unchoke,
    /// interested（id 2，无负载）。
    Interested,
    /// not interested（id 3，无负载）。
    NotInterested,
    /// have（id 4）：u32 index。
    Have {
        /// 新拥有的 piece 索引。
        index: u32,
    },
    /// bitfield（id 5）：原始位图字节（语义校验由 [`crate::peer::bitfield`] 负责）。
    Bitfield(Vec<u8>),
    /// request（id 6）：u32 index、u32 begin、u32 length。
    Request {
        /// piece 索引。
        index: u32,
        /// piece 内的起始偏移。
        begin: u32,
        /// 请求的字节数。
        length: u32,
    },
    /// piece（id 7）：u32 index、u32 begin、块数据（至少 8 字节）。
    Piece {
        /// piece 索引。
        index: u32,
        /// piece 内的起始偏移。
        begin: u32,
        /// 块数据（至少 8 字节）。
        block: Vec<u8>,
    },
    /// cancel（id 8）：u32 index、u32 begin、u32 length。
    Cancel {
        /// piece 索引。
        index: u32,
        /// piece 内的起始偏移。
        begin: u32,
        /// 取消的字节数。
        length: u32,
    },
    /// port（id 9）：u16 port（DHT 用）。
    Port {
        /// 监听的 DHT 端口。
        port: u16,
    },
    /// fast 扩展（BEP 6，id 13）：建议优先请求该 piece（仅作提示）。
    SuggestPiece {
        /// piece 索引。
        index: u32,
    },
    /// fast 扩展（BEP 6，id 14）：对端拥有全部 piece（无负载）。
    HaveAll,
    /// fast 扩展（BEP 6，id 15）：对端不拥有任何 piece（无负载）。
    HaveNone,
    /// fast 扩展（BEP 6，id 16）：拒绝对端先前的 request（负载同 request）。
    RejectRequest {
        /// piece 索引。
        index: u32,
        /// piece 内起始偏移。
        begin: u32,
        /// 请求字节数。
        length: u32,
    },
    /// fast 扩展（BEP 6，id 17）：允许在 choke 状态下请求该 piece（仅作提示）。
    AllowedFast {
        /// piece 索引。
        index: u32,
    },
    /// 扩展协议消息（BEP 10，id 20）：1 字节扩展消息 id + 扩展负载。
    Extended {
        /// 扩展消息 id（0 为扩展握手，其余由扩展握手协商）。
        id: u8,
        /// 扩展消息负载（不含扩展消息 id 字节）。
        payload: Vec<u8>,
    },
    /// v2 hash request（BEP 52，id 21）：请求某个文件 merkle 树中一段哈希。
    ///
    /// 负载是 bencode 字典：`pieces root`(32 字节)、`base layer`(int)、`index`(int)、
    /// `length`(int)、`proof layers`(int)。M23 仅用于 magnet 拉取 piece 层。
    HashRequest {
        /// 文件 `pieces root`。
        pieces_root: [u8; 32],
        /// 起始层相对叶子层的高度（0 = 叶子层；piece 层为 `log2(piece_length/16KiB)`）。
        base_layer: u32,
        /// 该层中第一个请求哈希的下标。
        index: u32,
        /// 请求的哈希个数（≥ 2 且为 2 的幂）。
        length: u32,
        /// 需要附带的祖先证明层数。
        proof_layers: u32,
    },
    /// v2 hashes（BEP 52，id 22）：对 hash request 的响应。
    Hashes {
        /// 文件 `pieces root`。
        pieces_root: [u8; 32],
        /// 起始层。
        base_layer: u32,
        /// 首个哈希下标。
        index: u32,
        /// 请求的哈希个数。
        length: u32,
        /// 证明层数（与请求一致）。
        proof_layers: u32,
        /// 请求的哈希 + 证明哈希拼接（32 字节每个；本实现仅产生/消费 `proof_layers=0` 的情况）。
        hashes: Vec<u8>,
    },
    /// v2 hash reject（BEP 52，id 23）：拒绝 hash request（负载字段同请求）。
    HashReject {
        /// 文件 `pieces root`。
        pieces_root: [u8; 32],
        /// 起始层。
        base_layer: u32,
        /// 首个哈希下标。
        index: u32,
        /// 请求的哈希个数。
        length: u32,
        /// 证明层数。
        proof_layers: u32,
    },
    /// 未知 id 的消息：负载已被丢弃。
    Unknown {
        /// 原始消息 id。
        id: u8,
    },
}

/// 消息编解码错误。
#[derive(Debug, thiserror::Error)]
pub enum MessageError {
    /// 读取时对端在消息边界处正常关闭（尚未读到长度字段的任何字节）。
    #[error("对端已关闭连接")]
    Eof,
    /// 读写 IO 错误（含消息读到一半时对端关闭导致的 `UnexpectedEof`）。
    #[error("消息 IO 失败：{0}")]
    Io(#[from] std::io::Error),
    /// 帧长度 L 超过 [`MAX_MESSAGE_SIZE`]（在读取/分配负载之前报错）。
    #[error("消息长度 {length} 超过上限 {max} 字节")]
    TooLarge {
        /// 帧声明的长度 L。
        length: usize,
        /// 允许的最大长度。
        max: usize,
    },
    /// 已知 id 的负载长度不符合结构要求。
    #[error("消息 {name} 负载长度无效：期望 {expected}，实际 {actual} 字节")]
    InvalidLength {
        /// 消息名（如 `have`、`request`）。
        name: &'static str,
        /// 期望的长度描述。
        expected: &'static str,
        /// 实际的负载字节数（L − 1）。
        actual: usize,
    },
    /// 已知 id 的负载结构无效（如 BEP 52 hash 消息的 bencode 字段错误）。
    #[error("消息 {name} 负载无效：{reason}")]
    InvalidPayload {
        /// 消息名。
        name: &'static str,
        /// 具体原因。
        reason: String,
    },
}

/// 校验帧长度 L（含 id 字节）不超过 [`MAX_MESSAGE_SIZE`]。
fn check_length(length: usize) -> Result<(), MessageError> {
    if length > MAX_MESSAGE_SIZE {
        Err(MessageError::TooLarge {
            length,
            max: MAX_MESSAGE_SIZE,
        })
    } else {
        Ok(())
    }
}

/// 校验无负载消息的负载长度为 0。
fn expect_empty(actual: usize, name: &'static str) -> Result<(), MessageError> {
    if actual == 0 {
        Ok(())
    } else {
        Err(MessageError::InvalidLength {
            name,
            expected: "0",
            actual,
        })
    }
}

/// 校验定长消息的负载长度。
fn expect_len(
    actual: usize,
    expected: usize,
    name: &'static str,
    expected_text: &'static str,
) -> Result<(), MessageError> {
    if actual == expected {
        Ok(())
    } else {
        Err(MessageError::InvalidLength {
            name,
            expected: expected_text,
            actual,
        })
    }
}

/// 丢弃 `length` 字节的未知消息负载。
///
/// 用固定大小的栈缓冲循环读取，不分配与负载等长的堆内存。
async fn discard_payload<R: AsyncRead + Unpin>(
    reader: &mut R,
    mut length: usize,
) -> Result<(), MessageError> {
    let mut buffer = [0u8; DISCARD_BUFFER_SIZE];
    while length > 0 {
        let chunk = length.min(buffer.len());
        reader.read_exact(&mut buffer[..chunk]).await?;
        length -= chunk;
    }
    Ok(())
}

/// 解析 BEP 52 hash 消息共有的 bencode 字段：`pieces root` 与四个 u32 字段。
fn parse_hash_payload(
    payload: &[u8],
    name: &'static str,
) -> Result<([u8; 32], u32, u32, u32, u32), MessageError> {
    let invalid = |reason: String| MessageError::InvalidPayload { name, reason };
    let node =
        crate::bencode::parse(payload).map_err(|err| invalid(format!("bencode 错误：{err}")))?;
    if node.as_dict().is_none() {
        return Err(invalid("负载不是 bencode 字典".to_string()));
    }
    let root_bytes = node
        .get(b"pieces root")
        .and_then(|value| value.as_bytes())
        .ok_or_else(|| invalid("缺少 pieces root 或不是字节串".to_string()))?;
    let pieces_root: [u8; 32] = root_bytes
        .try_into()
        .map_err(|_| invalid("pieces root 长度必须为 32 字节".to_string()))?;
    let read_u32 = |key: &[u8]| -> Result<u32, MessageError> {
        let value = node
            .get(key)
            .and_then(|value| value.as_integer())
            .ok_or_else(|| invalid(format!("缺少 {} 或不是整数", String::from_utf8_lossy(key))))?;
        u32::try_from(value)
            .map_err(|_| invalid(format!("{} 超出 u32 范围", String::from_utf8_lossy(key))))
    };
    let base_layer = read_u32(b"base layer")?;
    let index = read_u32(b"index")?;
    let length = read_u32(b"length")?;
    let proof_layers = read_u32(b"proof layers")?;
    Ok((pieces_root, base_layer, index, length, proof_layers))
}

/// 把 hash 消息字段编码为 bencode 字典负载。
fn encode_hash_payload(
    pieces_root: &[u8; 32],
    base_layer: u32,
    index: u32,
    length: u32,
    proof_layers: u32,
    hashes: Option<&[u8]>,
) -> Vec<u8> {
    let mut entries: Vec<(&str, crate::bencode::Node)> = vec![
        (
            "proof layers",
            crate::bencode::Node::integer(i64::from(proof_layers)),
        ),
        (
            "pieces root",
            crate::bencode::Node::bytes(pieces_root.to_vec()),
        ),
        ("length", crate::bencode::Node::integer(i64::from(length))),
        ("index", crate::bencode::Node::integer(i64::from(index))),
        (
            "base layer",
            crate::bencode::Node::integer(i64::from(base_layer)),
        ),
    ];
    if let Some(hashes) = hashes {
        entries.push(("hashes", crate::bencode::Node::bytes(hashes.to_vec())));
    }
    crate::bencode::Node::dict(entries).encode()
}

/// 读取一条消息。
///
/// 帧格式：4 字节大端长度 L；L = 0 → keepalive；L ≥ 1 → 1 字节 id + (L−1) 字节负载。
///
/// # 错误
/// - 在消息边界处对端正常关闭：[`MessageError::Eof`]；
/// - 读到了一半被截断或其它 IO 失败：[`MessageError::Io`]；
/// - L 超过 [`MAX_MESSAGE_SIZE`]：[`MessageError::TooLarge`]（此时不读取 id 与负载）；
/// - 已知 id 的负载长度不符合结构要求：[`MessageError::InvalidLength`]；
/// - 未知 id：丢弃负载（不分配负载缓冲）并返回 [`Message::Unknown`]，下一条消息仍可正常读取。
pub async fn read_message<R: AsyncRead + Unpin>(reader: &mut R) -> Result<Message, MessageError> {
    // 先读 1 字节：区分「消息边界处正常关闭」（读到 0 字节）与「长度字段被截断」。
    let mut len_bytes = [0u8; 4];
    if reader.read(&mut len_bytes[..1]).await? == 0 {
        return Err(MessageError::Eof);
    }
    reader.read_exact(&mut len_bytes[1..]).await?;
    let length = u32::from_be_bytes(len_bytes) as usize;

    if length == 0 {
        return Ok(Message::KeepAlive);
    }
    // 在任何分配或继续读取负载之前检查上限。
    check_length(length)?;

    let id = reader.read_u8().await?;
    let payload_len = length - 1;
    match id {
        ID_CHOKE => {
            expect_empty(payload_len, "choke")?;
            Ok(Message::Choke)
        }
        ID_UNCHOKE => {
            expect_empty(payload_len, "unchoke")?;
            Ok(Message::Unchoke)
        }
        ID_INTERESTED => {
            expect_empty(payload_len, "interested")?;
            Ok(Message::Interested)
        }
        ID_NOT_INTERESTED => {
            expect_empty(payload_len, "not interested")?;
            Ok(Message::NotInterested)
        }
        ID_HAVE => {
            expect_len(payload_len, 4, "have", "4")?;
            Ok(Message::Have {
                index: reader.read_u32().await?,
            })
        }
        ID_BITFIELD => {
            let mut bytes = vec![0u8; payload_len];
            reader.read_exact(&mut bytes).await?;
            Ok(Message::Bitfield(bytes))
        }
        ID_REQUEST => {
            expect_len(payload_len, 12, "request", "12")?;
            Ok(Message::Request {
                index: reader.read_u32().await?,
                begin: reader.read_u32().await?,
                length: reader.read_u32().await?,
            })
        }
        ID_PIECE => {
            // 负载 = index(4) + begin(4) + 块数据（≥ 8 字节），合计至少 16 字节。
            if payload_len < 16 {
                return Err(MessageError::InvalidLength {
                    name: "piece",
                    expected: ">= 16",
                    actual: payload_len,
                });
            }
            let index = reader.read_u32().await?;
            let begin = reader.read_u32().await?;
            let mut block = vec![0u8; payload_len - 8];
            reader.read_exact(&mut block).await?;
            Ok(Message::Piece {
                index,
                begin,
                block,
            })
        }
        ID_CANCEL => {
            expect_len(payload_len, 12, "cancel", "12")?;
            Ok(Message::Cancel {
                index: reader.read_u32().await?,
                begin: reader.read_u32().await?,
                length: reader.read_u32().await?,
            })
        }
        ID_PORT => {
            expect_len(payload_len, 2, "port", "2")?;
            Ok(Message::Port {
                port: reader.read_u16().await?,
            })
        }
        ID_EXTENDED => {
            // 扩展消息负载 = 1 字节扩展 id + 数据；至少 1 字节。
            if payload_len == 0 {
                return Err(MessageError::InvalidLength {
                    name: "extended",
                    expected: ">= 1",
                    actual: 0,
                });
            }
            let ext_id = reader.read_u8().await?;
            let mut payload = vec![0u8; payload_len - 1];
            reader.read_exact(&mut payload).await?;
            Ok(Message::Extended {
                id: ext_id,
                payload,
            })
        }
        ID_SUGGEST_PIECE => {
            expect_len(payload_len, 4, "suggest piece", "4")?;
            Ok(Message::SuggestPiece {
                index: reader.read_u32().await?,
            })
        }
        ID_HAVE_ALL => {
            expect_len(payload_len, 0, "have all", "0")?;
            Ok(Message::HaveAll)
        }
        ID_HAVE_NONE => {
            expect_len(payload_len, 0, "have none", "0")?;
            Ok(Message::HaveNone)
        }
        ID_REJECT_REQUEST => {
            expect_len(payload_len, 12, "reject request", "12")?;
            Ok(Message::RejectRequest {
                index: reader.read_u32().await?,
                begin: reader.read_u32().await?,
                length: reader.read_u32().await?,
            })
        }
        ID_ALLOWED_FAST => {
            expect_len(payload_len, 4, "allowed fast", "4")?;
            Ok(Message::AllowedFast {
                index: reader.read_u32().await?,
            })
        }
        ID_HASH_REQUEST => {
            let mut payload = vec![0u8; payload_len];
            reader.read_exact(&mut payload).await?;
            let (pieces_root, base_layer, index, length, proof_layers) =
                parse_hash_payload(&payload, "hash request")?;
            Ok(Message::HashRequest {
                pieces_root,
                base_layer,
                index,
                length,
                proof_layers,
            })
        }
        ID_HASHES => {
            let mut payload = vec![0u8; payload_len];
            reader.read_exact(&mut payload).await?;
            let (pieces_root, base_layer, index, length, proof_layers) =
                parse_hash_payload(&payload, "hashes")?;
            let node =
                crate::bencode::parse(&payload).map_err(|err| MessageError::InvalidPayload {
                    name: "hashes",
                    reason: format!("bencode 错误：{err}"),
                })?;
            let hashes = node
                .get(b"hashes")
                .and_then(|value| value.as_bytes())
                .ok_or_else(|| MessageError::InvalidPayload {
                    name: "hashes",
                    reason: "缺少 hashes 或不是字节串".to_string(),
                })?
                .to_vec();
            Ok(Message::Hashes {
                pieces_root,
                base_layer,
                index,
                length,
                proof_layers,
                hashes,
            })
        }
        ID_HASH_REJECT => {
            let mut payload = vec![0u8; payload_len];
            reader.read_exact(&mut payload).await?;
            let (pieces_root, base_layer, index, length, proof_layers) =
                parse_hash_payload(&payload, "hash reject")?;
            Ok(Message::HashReject {
                pieces_root,
                base_layer,
                index,
                length,
                proof_layers,
            })
        }
        other => {
            discard_payload(reader, payload_len).await?;
            Ok(Message::Unknown { id: other })
        }
    }
}

/// 把消息编码为完整帧（含 4 字节长度前缀）。
///
/// [`Message::Unknown`] 编码为 1 字节 id 的帧（id 不是已知的 0..=9 时读回仍是 `Unknown`）。
/// 帧长度（含 id 字节）超过 [`MAX_MESSAGE_SIZE`] 或 piece 块数据不足 8 字节时返回错误。
fn encode_message(message: &Message) -> Result<Vec<u8>, MessageError> {
    // 先编码 id + 负载，再在最前面补 4 字节长度。
    let mut body: Vec<u8> = Vec::new();
    match message {
        Message::KeepAlive => return Ok(vec![0, 0, 0, 0]),
        Message::Choke => body.push(ID_CHOKE),
        Message::Unchoke => body.push(ID_UNCHOKE),
        Message::Interested => body.push(ID_INTERESTED),
        Message::NotInterested => body.push(ID_NOT_INTERESTED),
        Message::Have { index } => {
            body.push(ID_HAVE);
            body.extend_from_slice(&index.to_be_bytes());
        }
        Message::Bitfield(bytes) => {
            // 先检查上限，避免为大负载做无谓的拷贝。
            check_length(bytes.len() + 1)?;
            body.push(ID_BITFIELD);
            body.extend_from_slice(bytes);
        }
        Message::Request {
            index,
            begin,
            length,
        } => {
            body.push(ID_REQUEST);
            body.extend_from_slice(&index.to_be_bytes());
            body.extend_from_slice(&begin.to_be_bytes());
            body.extend_from_slice(&length.to_be_bytes());
        }
        Message::Piece {
            index,
            begin,
            block,
        } => {
            // 负载 = 8 字节头 + 块数据；块数据至少 8 字节，所以负载至少 16 字节。
            if block.len() < 8 {
                return Err(MessageError::InvalidLength {
                    name: "piece",
                    expected: "块数据 >= 8 字节（负载 >= 16）",
                    actual: 8 + block.len(),
                });
            }
            check_length(block.len() + 9)?;
            body.push(ID_PIECE);
            body.extend_from_slice(&index.to_be_bytes());
            body.extend_from_slice(&begin.to_be_bytes());
            body.extend_from_slice(block);
        }
        Message::Cancel {
            index,
            begin,
            length,
        } => {
            body.push(ID_CANCEL);
            body.extend_from_slice(&index.to_be_bytes());
            body.extend_from_slice(&begin.to_be_bytes());
            body.extend_from_slice(&length.to_be_bytes());
        }
        Message::Port { port } => {
            body.push(ID_PORT);
            body.extend_from_slice(&port.to_be_bytes());
        }
        Message::SuggestPiece { index } => {
            body.push(ID_SUGGEST_PIECE);
            body.extend_from_slice(&index.to_be_bytes());
        }
        Message::HaveAll => body.push(ID_HAVE_ALL),
        Message::HaveNone => body.push(ID_HAVE_NONE),
        Message::RejectRequest {
            index,
            begin,
            length,
        } => {
            body.push(ID_REJECT_REQUEST);
            body.extend_from_slice(&index.to_be_bytes());
            body.extend_from_slice(&begin.to_be_bytes());
            body.extend_from_slice(&length.to_be_bytes());
        }
        Message::AllowedFast { index } => {
            body.push(ID_ALLOWED_FAST);
            body.extend_from_slice(&index.to_be_bytes());
        }
        Message::Extended { id, payload } => {
            // 帧长度 L = 1（id 20）+ 1（扩展 id）+ payload。
            check_length(payload.len() + 2)?;
            body.push(ID_EXTENDED);
            body.push(*id);
            body.extend_from_slice(payload);
        }
        Message::HashRequest {
            pieces_root,
            base_layer,
            index,
            length,
            proof_layers,
        } => {
            let payload = encode_hash_payload(
                pieces_root,
                *base_layer,
                *index,
                *length,
                *proof_layers,
                None,
            );
            check_length(payload.len() + 1)?;
            body.push(ID_HASH_REQUEST);
            body.extend_from_slice(&payload);
        }
        Message::Hashes {
            pieces_root,
            base_layer,
            index,
            length,
            proof_layers,
            hashes,
        } => {
            let payload = encode_hash_payload(
                pieces_root,
                *base_layer,
                *index,
                *length,
                *proof_layers,
                Some(hashes),
            );
            check_length(payload.len() + 1)?;
            body.push(ID_HASHES);
            body.extend_from_slice(&payload);
        }
        Message::HashReject {
            pieces_root,
            base_layer,
            index,
            length,
            proof_layers,
        } => {
            let payload = encode_hash_payload(
                pieces_root,
                *base_layer,
                *index,
                *length,
                *proof_layers,
                None,
            );
            check_length(payload.len() + 1)?;
            body.push(ID_HASH_REJECT);
            body.extend_from_slice(&payload);
        }
        Message::Unknown { id } => body.push(*id),
    }

    let length = body.len();
    check_length(length)?;
    let mut frame = Vec::with_capacity(4 + length);
    frame.extend_from_slice(&(length as u32).to_be_bytes());
    frame.extend_from_slice(&body);
    Ok(frame)
}

/// 把一条消息写入异步写入器并 flush。
///
/// 编码规则与限制同 [`encode_message`]（帧长度 ≤ [`MAX_MESSAGE_SIZE`]；
/// piece 块数据至少 8 字节；[`Message::Unknown`] 写成 1 字节 id 的帧）。
///
/// # 错误
/// - 长度超限：[`MessageError::TooLarge`]；
/// - piece 块数据不足 8 字节：[`MessageError::InvalidLength`]；
/// - 写入失败：[`MessageError::Io`]。
pub async fn write_message<W: AsyncWrite + Unpin>(
    writer: &mut W,
    message: &Message,
) -> Result<(), MessageError> {
    let frame = encode_message(message)?;
    writer.write_all(&frame).await?;
    writer.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::duplex;

    /// 把若干条消息编码后拼接为一段字节流（用于喂给 `read_message`）。
    fn frames(messages: &[Message]) -> Vec<u8> {
        let mut out = Vec::new();
        for message in messages {
            out.extend_from_slice(&encode_message(message).expect("编码应成功"));
        }
        out
    }

    /// 把 `bytes` 作为完整输入流，读取第一条消息。
    async fn read_from_bytes(bytes: &[u8]) -> Result<Message, MessageError> {
        let (mut writer, mut reader) = duplex(bytes.len().max(1));
        writer
            .write_all(bytes)
            .await
            .expect("写入 duplex 缓冲区失败");
        drop(writer);
        read_message(&mut reader).await
    }

    /// 用 duplex 做一次 write → read 往返。
    async fn roundtrip(message: Message) {
        let (mut writer, mut reader) = duplex(16 * 1024);
        write_message(&mut writer, &message)
            .await
            .expect("写入应成功");
        let read = read_message(&mut reader).await.expect("读取应成功");
        assert_eq!(read, message);
    }

    // ---------- 往返 ----------

    #[tokio::test]
    async fn roundtrip_all_message_types_and_keepalive() {
        let messages = [
            Message::KeepAlive,
            Message::Choke,
            Message::Unchoke,
            Message::Interested,
            Message::NotInterested,
            Message::Have { index: 1 },
            Message::Bitfield(vec![0x80, 0x40]),
            Message::Bitfield(Vec::new()),
            Message::Request {
                index: 1,
                begin: 2,
                length: 3,
            },
            Message::Piece {
                index: 2,
                begin: 16_384,
                block: vec![0xAB; 16],
            },
            Message::Cancel {
                index: 1,
                begin: 2,
                length: 3,
            },
            Message::Port { port: 6881 },
            Message::Extended {
                id: 0,
                payload: b"de".to_vec(),
            },
            Message::Extended {
                id: 3,
                payload: vec![0u8; 32],
            },
            Message::Unknown { id: 99 },
        ];
        for message in messages {
            roundtrip(message).await;
        }
    }

    // ---------- 字节级向量 ----------

    #[test]
    fn byte_vectors_match_bep3() {
        let cases: Vec<(Message, Vec<u8>)> = vec![
            (Message::KeepAlive, vec![0, 0, 0, 0]),
            (Message::Choke, vec![0, 0, 0, 1, 0]),
            (Message::Unchoke, vec![0, 0, 0, 1, 1]),
            (Message::Interested, vec![0, 0, 0, 1, 2]),
            (Message::NotInterested, vec![0, 0, 0, 1, 3]),
            (Message::Have { index: 1 }, vec![0, 0, 0, 5, 4, 0, 0, 0, 1]),
            (Message::Bitfield(vec![0x80]), vec![0, 0, 0, 2, 5, 0x80]),
            (
                Message::Request {
                    index: 1,
                    begin: 2,
                    length: 3,
                },
                vec![0, 0, 0, 13, 6, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 3],
            ),
            (
                Message::Cancel {
                    index: 1,
                    begin: 2,
                    length: 3,
                },
                vec![0, 0, 0, 13, 8, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 3],
            ),
            (
                Message::Port { port: 6881 },
                vec![0, 0, 0, 3, 9, 0x1A, 0xE1],
            ),
            (Message::Unknown { id: 99 }, vec![0, 0, 0, 1, 99]),
        ];
        for (message, expected) in cases {
            let encoded = encode_message(&message).expect("编码应成功");
            assert_eq!(encoded, expected, "消息：{message:?}");
        }

        // 扩展消息（BEP 10）：id 20，负载 = 扩展 id(0) + "de" → L = 4。
        assert_eq!(
            encode_message(&Message::Extended {
                id: 0,
                payload: b"de".to_vec()
            })
            .expect("编码应成功"),
            vec![0, 0, 0, 4, 20, 0, b'd', b'e']
        );

        // piece：L = 1 + 4 + 4 + 8 = 17。
        let piece = Message::Piece {
            index: 1,
            begin: 2,
            block: vec![0xAA; 8],
        };
        let mut expected = vec![0, 0, 0, 17, 7, 0, 0, 0, 1, 0, 0, 0, 2];
        expected.extend_from_slice(&[0xAA; 8]);
        assert_eq!(encode_message(&piece).expect("编码应成功"), expected);
    }

    // ---------- 负载长度错误 ----------

    #[tokio::test]
    async fn payload_length_errors_are_reported() {
        // have 负载应为 4 字节，这里只有 3 字节。
        let result = read_from_bytes(&[0, 0, 0, 4, 4, 0, 0, 0]).await;
        assert!(matches!(
            result,
            Err(MessageError::InvalidLength {
                name: "have",
                expected: "4",
                actual: 3
            })
        ));

        // choke 无负载，这里多带 1 字节。
        let result = read_from_bytes(&[0, 0, 0, 2, 0, 0]).await;
        assert!(matches!(
            result,
            Err(MessageError::InvalidLength {
                name: "choke",
                expected: "0",
                actual: 1
            })
        ));

        // request 负载应为 12 字节，给 11 字节。
        let mut request = vec![0, 0, 0, 12, 6];
        request.extend_from_slice(&[0u8; 11]);
        assert!(matches!(
            read_from_bytes(&request).await,
            Err(MessageError::InvalidLength {
                name: "request",
                ..
            })
        ));

        // cancel 负载应为 12 字节，给 13 字节。
        let mut cancel = vec![0, 0, 0, 14, 8];
        cancel.extend_from_slice(&[0u8; 13]);
        assert!(matches!(
            read_from_bytes(&cancel).await,
            Err(MessageError::InvalidLength { name: "cancel", .. })
        ));

        // piece 负载 15 字节（块数据 7 字节）→ 错误。
        let mut piece_short = vec![0, 0, 0, 16, 7];
        piece_short.extend_from_slice(&[0u8; 15]);
        assert!(matches!(
            read_from_bytes(&piece_short).await,
            Err(MessageError::InvalidLength {
                name: "piece",
                expected: ">= 16",
                actual: 15
            })
        ));

        // piece 负载 16 字节（块数据 8 字节）→ 合法边界。
        let mut piece_ok = vec![0, 0, 0, 17, 7];
        piece_ok.extend_from_slice(&[0u8; 16]);
        match read_from_bytes(&piece_ok).await {
            Ok(Message::Piece { block, .. }) => assert_eq!(block.len(), 8),
            other => panic!("期望 Piece，实际：{other:?}"),
        }

        // port 负载应为 2 字节，给 1 字节。
        assert!(matches!(
            read_from_bytes(&[0, 0, 0, 2, 9, 0]).await,
            Err(MessageError::InvalidLength {
                name: "port",
                expected: "2",
                actual: 1
            })
        ));

        // 扩展消息至少要带 1 字节扩展 id：只有 id 20、无负载 → 错误。
        assert!(matches!(
            read_from_bytes(&[0, 0, 0, 1, 20]).await,
            Err(MessageError::InvalidLength {
                name: "extended",
                expected: ">= 1",
                actual: 0
            })
        ));
    }

    #[test]
    fn encode_rejects_piece_block_shorter_than_8_bytes() {
        let message = Message::Piece {
            index: 0,
            begin: 0,
            block: vec![0xAA; 7],
        };
        assert!(matches!(
            encode_message(&message),
            Err(MessageError::InvalidLength { name: "piece", .. })
        ));
    }

    // ---------- 未知 id ----------

    #[tokio::test]
    async fn unknown_id_discards_payload_and_next_message_decodes() {
        let mut bytes = vec![0, 0, 0, 5, 99, 1, 2, 3, 4]; // 未知 id=99，负载 4 字节
        bytes.extend_from_slice(&encode_message(&Message::Have { index: 1 }).expect("编码应成功"));

        let (mut writer, mut reader) = duplex(bytes.len());
        writer.write_all(&bytes).await.expect("写入失败");
        drop(writer);

        let first = read_message(&mut reader).await.expect("第一条应可读");
        assert_eq!(first, Message::Unknown { id: 99 });
        let second = read_message(&mut reader).await.expect("第二条应可读");
        assert_eq!(second, Message::Have { index: 1 });
    }

    #[tokio::test]
    async fn unknown_id_with_large_payload_is_discarded() {
        // 未知 id 带约 100 KB 负载：负载被完整丢弃，后续消息仍可读。
        let payload_len = 100_000usize;
        let length = 1 + payload_len;
        let mut bytes = Vec::with_capacity(4 + length + 9);
        bytes.extend_from_slice(&(length as u32).to_be_bytes());
        bytes.push(200);
        bytes.resize(4 + length, 0);
        bytes.extend_from_slice(&encode_message(&Message::KeepAlive).expect("编码应成功"));

        let (mut writer, mut reader) = duplex(bytes.len());
        writer.write_all(&bytes).await.expect("写入失败");
        drop(writer);

        assert_eq!(
            read_message(&mut reader).await.expect("应返回 Unknown"),
            Message::Unknown { id: 200 }
        );
        assert_eq!(
            read_message(&mut reader)
                .await
                .expect("下一条应为 KeepAlive"),
            Message::KeepAlive
        );
    }

    // ---------- 长度上限 ----------

    #[tokio::test]
    async fn length_over_limit_is_rejected_before_reading_payload() {
        // 只有 4 字节长度字段（声明 MAX + 1），没有任何 id/负载：必须在分配/继续读取前报错。
        let header = (MAX_MESSAGE_SIZE as u32 + 1).to_be_bytes();
        match read_from_bytes(&header).await {
            Err(MessageError::TooLarge { length, max }) => {
                assert_eq!(length, MAX_MESSAGE_SIZE + 1);
                assert_eq!(max, MAX_MESSAGE_SIZE);
            }
            other => panic!("期望 TooLarge，实际：{other:?}"),
        }
    }

    #[test]
    fn encode_rejects_over_limit_bitfield() {
        let too_big = vec![0u8; MAX_MESSAGE_SIZE]; // L = 1 + MAX > MAX
        assert!(matches!(
            encode_message(&Message::Bitfield(too_big)),
            Err(MessageError::TooLarge { length, max })
                if length == MAX_MESSAGE_SIZE + 1 && max == MAX_MESSAGE_SIZE
        ));

        // 恰好 MAX - 1 字节负载 → L == MAX，合法边界。
        let at_limit = vec![0u8; MAX_MESSAGE_SIZE - 1];
        let frame = encode_message(&Message::Bitfield(at_limit)).expect("恰好上限应合法");
        assert_eq!(frame.len(), 4 + MAX_MESSAGE_SIZE);
    }

    // ---------- 流式行为 ----------

    #[tokio::test]
    async fn two_back_to_back_messages() {
        let bytes = frames(&[Message::Choke, Message::Have { index: 5 }]);
        let (mut writer, mut reader) = duplex(bytes.len());
        writer.write_all(&bytes).await.expect("写入失败");
        drop(writer);

        assert_eq!(
            read_message(&mut reader).await.expect("第一条"),
            Message::Choke
        );
        assert_eq!(
            read_message(&mut reader).await.expect("第二条"),
            Message::Have { index: 5 }
        );
    }

    #[tokio::test]
    async fn byte_by_byte_stream() {
        let bytes = frames(&[Message::Have { index: 1 }, Message::KeepAlive]);
        // duplex 容量为 1 字节，强制逐字节到达。
        let (mut writer, mut reader) = duplex(1);
        let writer_task = tokio::spawn(async move {
            for byte in bytes {
                writer.write_all(&[byte]).await.expect("逐字节写入失败");
                tokio::task::yield_now().await;
            }
        });

        let first = read_message(&mut reader).await.expect("第一条消息应可读");
        let second = read_message(&mut reader).await.expect("第二条消息应可读");
        writer_task.await.expect("写任务不应 panic");
        assert_eq!(first, Message::Have { index: 1 });
        assert_eq!(second, Message::KeepAlive);
    }

    #[tokio::test]
    async fn eof_at_boundary_is_distinct_from_truncation() {
        // 边界处无任何字节：Eof。
        let (writer, mut reader) = duplex(16);
        drop(writer);
        assert!(matches!(
            read_message(&mut reader).await,
            Err(MessageError::Eof)
        ));

        // 长度字段只读到 2 字节就关闭：Io（UnexpectedEof）。
        let (mut writer, mut reader) = duplex(16);
        writer.write_all(&[0, 0]).await.expect("写入失败");
        drop(writer);
        assert!(matches!(
            read_message(&mut reader).await,
            Err(MessageError::Io(_))
        ));

        // 声明了 have(4 字节负载) 但只给了 2 字节：Io。
        let (mut writer, mut reader) = duplex(16);
        writer
            .write_all(&[0, 0, 0, 5, 4, 0, 0])
            .await
            .expect("写入失败");
        drop(writer);
        assert!(matches!(
            read_message(&mut reader).await,
            Err(MessageError::Io(_))
        ));
    }

    #[tokio::test]
    async fn fast_extension_messages_roundtrip() {
        for message in [
            Message::SuggestPiece { index: 3 },
            Message::HaveAll,
            Message::HaveNone,
            Message::RejectRequest {
                index: 1,
                begin: 16384,
                length: 16384,
            },
            Message::AllowedFast { index: 7 },
        ] {
            let frame = encode_message(&message).expect("编码应成功");
            let mut reader = &frame[..];
            let decoded = read_message(&mut reader).await.expect("解码应成功");
            assert_eq!(decoded, message);
            assert!(reader.is_empty());
        }
    }

    #[tokio::test]
    async fn hash_messages_roundtrip_and_reject_malformed() {
        let root = [0x5Au8; 32];
        let hashes = (0..64u8).collect::<Vec<_>>();
        roundtrip(Message::HashRequest {
            pieces_root: root,
            base_layer: 1,
            index: 2,
            length: 4,
            proof_layers: 0,
        })
        .await;
        roundtrip(Message::Hashes {
            pieces_root: root,
            base_layer: 1,
            index: 2,
            length: 4,
            proof_layers: 0,
            hashes: hashes.clone(),
        })
        .await;
        roundtrip(Message::HashReject {
            pieces_root: root,
            base_layer: 1,
            index: 2,
            length: 4,
            proof_layers: 0,
        })
        .await;

        // 非字典负载。
        let frame = [0, 0, 0, 4, 21, b'i', b'1', b'e'];
        assert!(matches!(
            read_from_bytes(&frame).await,
            Err(MessageError::InvalidPayload {
                name: "hash request",
                ..
            })
        ));
        // 缺少 pieces root。
        let payload = crate::bencode::Node::dict(vec![
            ("base layer", crate::bencode::Node::integer(0)),
            ("index", crate::bencode::Node::integer(0)),
            ("length", crate::bencode::Node::integer(2)),
            ("proof layers", crate::bencode::Node::integer(0)),
        ])
        .encode();
        let mut frame = vec![0, 0, 0, 0, 22];
        let len = (payload.len() + 1) as u32;
        frame[..4].copy_from_slice(&len.to_be_bytes());
        frame.extend_from_slice(&payload);
        assert!(matches!(
            read_from_bytes(&frame).await,
            Err(MessageError::InvalidPayload { name: "hashes", .. })
        ));
        // hashes 消息缺少 hashes 字段。
        let payload = crate::bencode::Node::dict(vec![
            ("pieces root", crate::bencode::Node::bytes(vec![0u8; 32])),
            ("base layer", crate::bencode::Node::integer(0)),
            ("index", crate::bencode::Node::integer(0)),
            ("length", crate::bencode::Node::integer(2)),
            ("proof layers", crate::bencode::Node::integer(0)),
        ])
        .encode();
        let mut frame = vec![0, 0, 0, 0, 22];
        let len = (payload.len() + 1) as u32;
        frame[..4].copy_from_slice(&len.to_be_bytes());
        frame.extend_from_slice(&payload);
        assert!(matches!(
            read_from_bytes(&frame).await,
            Err(MessageError::InvalidPayload { name: "hashes", .. })
        ));
    }
}
