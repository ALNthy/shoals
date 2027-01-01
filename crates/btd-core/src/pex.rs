//! PEX（BEP 11 `ut_pex`，M10，见 `docs/plan.md` §6 M10）。
//!
//! 通过 BEP 10 扩展握手声明本端接收 `ut_pex` 扩展消息的 id（[`OUR_UT_PEX_ID`]）；
//! 对端在扩展握手的 `m` 字典中给出我们要发送 `ut_pex` 时使用的 id。
//! PEX 消息是 bencode 字典：`{"added": <compact peers>, "dropped": <compact peers>}`，
//! 每个 compact peer 为 6 字节（IPv4 4 字节 + 端口 2 字节大端）；`added.f`/`dropped.f` 等忽略。

use std::net::SocketAddr;

use crate::bencode::{self, Node};
use crate::dht::{decode_peer, encode_peer};

/// 本端在扩展握手中声明的 `ut_pex` 接收扩展消息 id（对端发给我们时使用）。
pub const OUR_UT_PEX_ID: u8 = 2;

/// 一条 PEX 消息中我们关心的内容。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PexMessage {
    /// 对端新增通告的 peer（仅 IPv4 compact）。
    pub added: Vec<SocketAddr>,
    /// 对端通告移除的 peer（仅 IPv4 compact）。
    pub dropped: Vec<SocketAddr>,
}

/// 构造本端用于对端的扩展握手负载（只声明支持 `ut_pex`）。
pub fn build_extension_handshake() -> Vec<u8> {
    Node::dict(vec![
        (
            "m",
            Node::dict(vec![("ut_pex", Node::integer(i64::from(OUR_UT_PEX_ID)))]),
        ),
        (
            "v",
            Node::bytes(format!("btd/{}", env!("CARGO_PKG_VERSION"))),
        ),
    ])
    .encode()
}

/// 编码 PEX 消息：`{"added": <compact bytes>}`；非 IPv4 地址跳过；空列表编码为空字节串。
pub fn encode_pex(added: &[SocketAddr]) -> Vec<u8> {
    let mut compact = Vec::new();
    for addr in added {
        if let Some(bytes) = encode_peer(*addr) {
            compact.extend_from_slice(&bytes);
        }
    }
    Node::dict(vec![("added", Node::bytes(compact))]).encode()
}

/// 解析 PEX 消息负载。
///
/// `added` 与 `dropped` 均为可选字节串，长度必须是 6 的倍数；缺失视为空；未知字段忽略。
/// 非字典 / 非 bencode / 类型或长度错误返回错误文本。
pub fn parse_pex(payload: &[u8]) -> Result<PexMessage, String> {
    let root = bencode::parse(payload).map_err(|err| format!("PEX 消息不是合法 bencode：{err}"))?;
    if root.as_dict().is_none() {
        return Err("PEX 消息必须是字典".to_string());
    }
    let decode_field = |key: &[u8], name: &str| -> Result<Vec<SocketAddr>, String> {
        let Some(node) = root.get(key) else {
            return Ok(Vec::new());
        };
        let bytes = node
            .as_bytes()
            .ok_or_else(|| format!("PEX 的 {name} 必须是字节串"))?;
        if bytes.len() % 6 != 0 {
            return Err(format!("PEX 的 {name} 长度不是 6 的倍数"));
        }
        Ok(bytes.chunks_exact(6).filter_map(decode_peer).collect())
    };
    Ok(PexMessage {
        added: decode_field(b"added", "added")?,
        dropped: decode_field(b"dropped", "dropped")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    #[test]
    fn pex_roundtrip_with_added_and_dropped() {
        let added = vec![addr(6001), addr(6002)];
        let encoded = encode_pex(&added);
        assert_eq!(
            parse_pex(&encoded),
            Ok(PexMessage {
                added,
                dropped: vec![]
            })
        );

        // 同时含 dropped 与未知字段（added.f 等）也能解析，未知字段忽略。
        let mut compact = Vec::new();
        compact.extend_from_slice(&encode_peer(addr(7001)).expect("IPv4"));
        let raw = Node::dict(vec![
            ("added", Node::bytes(compact)),
            ("added.f", Node::bytes(vec![1])),
            ("dropped", Node::bytes(Vec::new())),
            ("dropped.f", Node::bytes(Vec::new())),
        ])
        .encode();
        let parsed = parse_pex(&raw).expect("应解析成功");
        assert_eq!(parsed.added, vec![addr(7001)]);
        assert!(parsed.dropped.is_empty());
    }

    #[test]
    fn pex_encodes_empty_and_skips_ipv6() {
        let encoded = encode_pex(&[]);
        let parsed = parse_pex(&encoded).expect("空列表应可解析");
        assert!(parsed.added.is_empty());

        let v6: SocketAddr = "[::1]:6881".parse().expect("地址");
        let encoded = encode_pex(&[v6, addr(6003)]);
        let parsed = parse_pex(&encoded).expect("应解析成功");
        assert_eq!(parsed.added, vec![addr(6003)]);
    }

    #[test]
    fn pex_rejects_invalid_payloads() {
        assert!(parse_pex(b"i1e").is_err(), "非字典");
        assert!(parse_pex(b"not bencode").is_err());
        // added 不是字节串。
        let bad_type = Node::dict(vec![("added", Node::integer(1))]).encode();
        assert!(parse_pex(&bad_type).is_err());
        // added 长度不是 6 的倍数。
        let bad_len = Node::dict(vec![("added", Node::bytes(vec![0u8; 5]))]).encode();
        assert!(parse_pex(&bad_len).is_err());
        // dropped 长度不是 6 的倍数。
        let bad_len = Node::dict(vec![("dropped", Node::bytes(vec![0u8; 7]))]).encode();
        assert!(parse_pex(&bad_len).is_err());
    }

    #[test]
    fn extension_handshake_declares_ut_pex_id() {
        let payload = build_extension_handshake();
        let parsed = crate::magnet::parse_extension_handshake(&payload).expect("应解析成功");
        assert_eq!(parsed.ut_pex_id, Some(OUR_UT_PEX_ID));
        assert_eq!(parsed.ut_metadata_id, None);
    }
}
