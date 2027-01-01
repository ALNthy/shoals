//! BitTorrent 握手（BEP 3，M3，见 `docs/plan.md` §6 M3）。
//!
//! 握手固定 68 字节：`[19]["BitTorrent protocol"][8 字节 reserved][20 info_hash][20 peer_id]`。
//! reserved 全 0 表示不声明任何扩展；保留位解读见 [`Handshake::supports_extended`]、
//! [`Handshake::supports_dht`]、[`Handshake::supports_fast`]。

use tokio::io::{AsyncRead, AsyncReadExt};

/// 协议标识串（19 字节）。
pub const PROTOCOL: &[u8; 19] = b"BitTorrent protocol";

/// 握手总长度（字节）。
pub const HANDSHAKE_LEN: usize = 68;

/// 握手错误。
#[derive(Debug, thiserror::Error)]
pub enum HandshakeError {
    /// 读写握手时发生 IO 错误（含对端提前关闭导致的 `UnexpectedEof`）。
    #[error("握手 IO 失败：{0}")]
    Io(#[from] std::io::Error),
    /// 解析时输入不足 68 字节。
    #[error("握手数据不足 68 字节（实际 {actual} 字节）")]
    Truncated {
        /// 实际拿到的字节数。
        actual: usize,
    },
    /// `pstrlen` 不是 19。
    #[error("pstrlen 错误：期望 19，实际 {actual}")]
    InvalidPstrlen {
        /// 实际的 pstrlen 字节值。
        actual: u8,
    },
    /// 协议串不是 `BitTorrent protocol`。
    #[error("协议串不匹配")]
    InvalidProtocol,
    /// 对端握手中的 info_hash 与本 torrent 不一致。
    #[error("info_hash 不匹配")]
    InfoHashMismatch,
    /// 对端 peer_id 等于自己的 peer_id（连接到了自己）。
    #[error("对端 peer_id 等于自己的 peer_id（连接到自己）")]
    SelfConnection,
}

/// 握手消息。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Handshake {
    /// 8 字节保留位；[`Handshake::new`] 构造时全 0。
    pub reserved: [u8; 8],
    /// 20 字节 info hash。
    pub info_hash: [u8; 20],
    /// 20 字节 peer id。
    pub peer_id: [u8; 20],
}

impl Handshake {
    /// 构造握手：reserved 全 0（M3 不声明任何扩展）。
    pub fn new(info_hash: [u8; 20], peer_id: [u8; 20]) -> Self {
        Self {
            reserved: [0; 8],
            info_hash,
            peer_id,
        }
    }

    /// 编码为 68 字节：`[19]["BitTorrent protocol"][reserved][info_hash][peer_id]`。
    ///
    /// 各字段偏移：pstrlen 在 0，协议串在 1..20，reserved 在 20..28，
    /// info_hash 在 28..48，peer_id 在 48..68。
    pub fn encode(&self) -> [u8; HANDSHAKE_LEN] {
        let mut bytes = [0u8; HANDSHAKE_LEN];
        bytes[0] = 19;
        bytes[1..20].copy_from_slice(PROTOCOL);
        bytes[20..28].copy_from_slice(&self.reserved);
        bytes[28..48].copy_from_slice(&self.info_hash);
        bytes[48..68].copy_from_slice(&self.peer_id);
        bytes
    }

    /// reserved 第 5 字节的 `0x10` 位：对端是否声明支持扩展协议（BEP 10）。
    pub fn supports_extended(&self) -> bool {
        self.reserved[5] & 0x10 != 0
    }

    /// reserved 第 7 字节的 `0x01` 位：对端是否声明支持 DHT（BEP 5）。
    pub fn supports_dht(&self) -> bool {
        self.reserved[7] & 0x01 != 0
    }

    /// reserved 第 7 字节的 `0x04` 位：对端是否声明支持 Fast 扩展（BEP 6）。
    pub fn supports_fast(&self) -> bool {
        self.reserved[7] & 0x04 != 0
    }
}

/// 解析并校验握手字节。
///
/// 只读取前 68 字节（多出的忽略；不足 68 返回 [`HandshakeError::Truncated`]）。
/// 校验顺序与规则：
/// 1. `pstrlen == 19`；
/// 2. 协议串等于 `BitTorrent protocol`；
/// 3. `info_hash` 等于 `expected_info_hash`；
/// 4. 对端 `peer_id` 不等于 `own_peer_id`（相等视为连接到自己）。
pub fn parse(
    bytes: &[u8],
    expected_info_hash: &[u8; 20],
    own_peer_id: &[u8; 20],
) -> Result<Handshake, HandshakeError> {
    if bytes.len() < HANDSHAKE_LEN {
        return Err(HandshakeError::Truncated {
            actual: bytes.len(),
        });
    }
    if bytes[0] != 19 {
        return Err(HandshakeError::InvalidPstrlen { actual: bytes[0] });
    }
    if &bytes[1..20] != PROTOCOL.as_slice() {
        return Err(HandshakeError::InvalidProtocol);
    }
    let mut reserved = [0u8; 8];
    reserved.copy_from_slice(&bytes[20..28]);
    let mut info_hash = [0u8; 20];
    info_hash.copy_from_slice(&bytes[28..48]);
    let mut peer_id = [0u8; 20];
    peer_id.copy_from_slice(&bytes[48..68]);

    if &info_hash != expected_info_hash {
        return Err(HandshakeError::InfoHashMismatch);
    }
    if &peer_id == own_peer_id {
        return Err(HandshakeError::SelfConnection);
    }
    Ok(Handshake {
        reserved,
        info_hash,
        peer_id,
    })
}

/// 从异步读取器读取恰好 68 字节并校验（校验规则同 [`parse`]）。
///
/// # 错误
/// - 读取失败或对端提前关闭：[`HandshakeError::Io`]；
/// - 校验失败：其余变体，见 [`parse`]。
pub async fn read_handshake<R: AsyncRead + Unpin>(
    reader: &mut R,
    expected_info_hash: &[u8; 20],
    own_peer_id: &[u8; 20],
) -> Result<Handshake, HandshakeError> {
    let mut bytes = [0u8; HANDSHAKE_LEN];
    reader.read_exact(&mut bytes).await?;
    parse(&bytes, expected_info_hash, own_peer_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncWriteExt, duplex};

    const INFO_HASH: [u8; 20] = [0x11; 20];
    const OWN_PEER_ID: [u8; 20] = [0x22; 20];
    const REMOTE_PEER_ID: [u8; 20] = [0x33; 20];

    /// 构造合法的对端握手字节。
    fn valid_bytes() -> [u8; HANDSHAKE_LEN] {
        Handshake::new(INFO_HASH, REMOTE_PEER_ID).encode()
    }

    // ---------- 编码布局 ----------

    #[test]
    fn encode_layout_is_exactly_68_bytes_with_expected_offsets() {
        let mut handshake = Handshake::new(INFO_HASH, REMOTE_PEER_ID);
        handshake.reserved = [0xAA; 8];
        let bytes = handshake.encode();

        assert_eq!(bytes.len(), 68);
        assert_eq!(bytes[0], 19, "pstrlen 在偏移 0");
        assert_eq!(&bytes[1..20], b"BitTorrent protocol", "协议串在 1..20");
        assert_eq!(&bytes[20..28], &[0xAA; 8], "reserved 在 20..28");
        assert_eq!(&bytes[28..48], &INFO_HASH, "info_hash 在 28..48");
        assert_eq!(&bytes[48..68], &REMOTE_PEER_ID, "peer_id 在 48..68");
    }

    #[test]
    fn new_handshake_has_zero_reserved() {
        let handshake = Handshake::new(INFO_HASH, REMOTE_PEER_ID);
        assert_eq!(handshake.reserved, [0u8; 8]);
    }

    // ---------- 解析 ----------

    #[test]
    fn parse_accepts_valid_handshake_and_preserves_fields() {
        let mut original = Handshake::new(INFO_HASH, REMOTE_PEER_ID);
        original.reserved = [1, 2, 3, 4, 5, 6, 7, 8];
        let parsed = parse(&original.encode(), &INFO_HASH, &OWN_PEER_ID).expect("应解析成功");
        assert_eq!(parsed, original);
    }

    #[test]
    fn parse_ignores_extra_trailing_bytes() {
        let mut bytes = valid_bytes().to_vec();
        bytes.extend_from_slice(b"extra");
        let parsed = parse(&bytes, &INFO_HASH, &OWN_PEER_ID).expect("应解析成功");
        assert_eq!(parsed.peer_id, REMOTE_PEER_ID);
    }

    #[test]
    fn parse_rejects_truncated_input() {
        let bytes = valid_bytes();
        match parse(&bytes[..67], &INFO_HASH, &OWN_PEER_ID) {
            Err(HandshakeError::Truncated { actual }) => assert_eq!(actual, 67),
            other => panic!("期望 Truncated，实际：{other:?}"),
        }
        assert!(matches!(
            parse(&[], &INFO_HASH, &OWN_PEER_ID),
            Err(HandshakeError::Truncated { actual: 0 })
        ));
    }

    #[test]
    fn parse_rejects_bad_pstrlen() {
        let mut bytes = valid_bytes();
        bytes[0] = 18;
        match parse(&bytes, &INFO_HASH, &OWN_PEER_ID) {
            Err(HandshakeError::InvalidPstrlen { actual }) => assert_eq!(actual, 18),
            other => panic!("期望 InvalidPstrlen，实际：{other:?}"),
        }
    }

    #[test]
    fn parse_rejects_bad_protocol_string() {
        let mut bytes = valid_bytes();
        bytes[19] = b'X'; // 协议串最后一个字节
        assert!(matches!(
            parse(&bytes, &INFO_HASH, &OWN_PEER_ID),
            Err(HandshakeError::InvalidProtocol)
        ));
        let mut bytes = valid_bytes();
        bytes[1] = b'x';
        assert!(matches!(
            parse(&bytes, &INFO_HASH, &OWN_PEER_ID),
            Err(HandshakeError::InvalidProtocol)
        ));
    }

    #[test]
    fn parse_rejects_info_hash_mismatch() {
        let bytes = valid_bytes();
        let other_hash = [0x44; 20];
        assert!(matches!(
            parse(&bytes, &other_hash, &OWN_PEER_ID),
            Err(HandshakeError::InfoHashMismatch)
        ));
    }

    #[test]
    fn parse_rejects_self_connection() {
        // 对端 peer_id 等于自己的 peer_id。
        let bytes = Handshake::new(INFO_HASH, OWN_PEER_ID).encode();
        assert!(matches!(
            parse(&bytes, &INFO_HASH, &OWN_PEER_ID),
            Err(HandshakeError::SelfConnection)
        ));
    }

    // ---------- reserved 保留位 ----------

    #[test]
    fn reserved_bits_interpretation() {
        let mut handshake = Handshake::new(INFO_HASH, REMOTE_PEER_ID);
        assert!(!handshake.supports_extended());
        assert!(!handshake.supports_dht());
        assert!(!handshake.supports_fast());

        handshake.reserved[5] = 0x10;
        assert!(
            handshake.supports_extended(),
            "reserved[5] & 0x10 → 扩展协议"
        );
        assert!(!handshake.supports_dht());
        assert!(!handshake.supports_fast());

        handshake.reserved = [0; 8];
        handshake.reserved[7] = 0x01;
        assert!(handshake.supports_dht(), "reserved[7] & 0x01 → DHT");
        assert!(!handshake.supports_fast());
        assert!(!handshake.supports_extended());

        handshake.reserved[7] = 0x04;
        assert!(handshake.supports_fast(), "reserved[7] & 0x04 → Fast");
        assert!(!handshake.supports_dht());

        // 无关位不应误判。
        handshake.reserved = [0xFF; 8];
        handshake.reserved[5] = 0xEF; // 清掉 0x10
        handshake.reserved[7] = 0xFA; // 清掉 0x01 与 0x04
        assert!(!handshake.supports_extended());
        assert!(!handshake.supports_dht());
        assert!(!handshake.supports_fast());
    }

    // ---------- 异步读取 ----------

    #[tokio::test]
    async fn read_handshake_from_stream() {
        let (mut writer, mut reader) = duplex(128);
        let expected = Handshake::new(INFO_HASH, REMOTE_PEER_ID);
        writer
            .write_all(&expected.encode())
            .await
            .expect("写入握手失败");
        let parsed = read_handshake(&mut reader, &INFO_HASH, &OWN_PEER_ID)
            .await
            .expect("读取握手应成功");
        assert_eq!(parsed, expected);
    }

    #[tokio::test]
    async fn read_handshake_reports_io_error_on_eof() {
        let (mut writer, mut reader) = duplex(128);
        writer
            .write_all(&valid_bytes()[..30])
            .await
            .expect("写入部分握手失败");
        drop(writer);
        assert!(matches!(
            read_handshake(&mut reader, &INFO_HASH, &OWN_PEER_ID).await,
            Err(HandshakeError::Io(_))
        ));
    }

    #[tokio::test]
    async fn read_handshake_propagates_validation_errors() {
        let (mut writer, mut reader) = duplex(128);
        let mut bytes = valid_bytes();
        bytes[0] = 0;
        writer.write_all(&bytes).await.expect("写入握手失败");
        assert!(matches!(
            read_handshake(&mut reader, &INFO_HASH, &OWN_PEER_ID).await,
            Err(HandshakeError::InvalidPstrlen { actual: 0 })
        ));
    }
}
