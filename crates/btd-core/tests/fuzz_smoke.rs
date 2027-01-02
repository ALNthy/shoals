//! 模糊测试 smoke（M30）：确定性伪随机输入驱动全部解析入口，确保不可信输入不 panic。
//!
//! 本地（无 nightly/clang）与每次 CI `cargo test` 运行；真正的 libFuzzer 目标见 `fuzz/`
//! 目录（CI 的 `fuzz` job 在 schedule/workflow_dispatch 运行）。

use std::task::{Context, Poll, Waker};

use btd_core::bencode;
use btd_core::dht;
use btd_core::magnet;
use btd_core::metainfo;
use btd_core::peer::message;
use btd_core::pex;

/// 简单的 xorshift64 伪随机数生成器（确定性，零依赖）。
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn byte(&mut self) -> u8 {
        (self.next() >> 24) as u8
    }
}

/// 用内存切片调用 `message::read_message` 一次（`&[u8]` 的 AsyncRead 立即就绪/EOF，
/// 无需异步运行时；no-op waker 单次 poll 到 Ready 或首次 Pending）。
fn drive_read_message(data: &[u8]) {
    let mut slice = data;
    let mut fut = std::pin::pin!(message::read_message(&mut slice));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(result) => {
            let _ = result;
        }
        Poll::Pending => {
            // 内存切片不会 Pending；为防未来实现变化仍再 poll 一次确认不 panic。
            let _ = fut.as_mut().poll(&mut cx);
        }
    }
}

/// 对一个输入调用全部解析入口（等价于 fuzz 的 7 个目标）。
fn feed_all(data: &[u8]) {
    let _ = bencode::parse(data);
    let _ = bencode::parse_prefix(data);
    let _ = metainfo::from_bytes(data);
    if let Ok(text) = std::str::from_utf8(data) {
        let _ = magnet::parse_magnet(text);
    }
    drive_read_message(data);
    let _ = dht::parse_message(data);
    let _ = dht::decode_nodes(data);
    let _ = dht::decode_peer(data);
    let _ = pex::parse_pex(data);
    let _ = magnet::parse_extension_handshake(data);
    let _ = magnet::parse_ut_metadata(data);
}

#[test]
fn parsers_do_not_panic_on_mutated_and_random_inputs() {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    // 结构种子：bencode/torrent/magnet/DHT/扩展握手/PEX/帧头等常见前缀，用随机字节变异。
    let seeds: &[&[u8]] = &[
        b"d4:infod4:name4:teste4:lengthi1e12:piece lengthi16384e6:pieces20:01234567890123456789ee",
        b"d8:intervali60e5:peers6:\x7f\x00\x00\x01\x1a\xe1e",
        b"magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=test&tr=http%3A%2F%2Fa%2F",
        b"d1:ad2:id20:abcdefghijklmnopqrst9:info_hash20:abcdefghijklmnopqrst1:q9:get_peers1:t2:aa1:y1:qe",
        b"d1:md11:ut_metadatai1ee13:metadata_sizei1024ee",
        b"d4:addedl6:\x01\x02\x03\x04\x05\x06ee",
        b"\x00\x00\x00\x05\x04have\x00\x00\x00\x00",
        b"\x10\x00\x00\x00\x08\x08bitfield\x03\xff\x00\x00",
        b"d4:spaml1:a1:bee",
        b"999999999999999999:x",
        b"l",
    ];
    for iteration in 0..1500 {
        let mut input: Vec<u8> = if iteration % 3 == 0 {
            let len = (rng.next() % 160) as usize;
            (0..len).map(|_| rng.byte()).collect()
        } else {
            let mut buf = seeds[(rng.next() as usize) % seeds.len()].to_vec();
            let mutations = 1 + (rng.next() % 6) as usize;
            for _ in 0..mutations {
                if buf.is_empty() {
                    break;
                }
                match rng.next() % 4 {
                    0 => {
                        let idx = (rng.next() as usize) % buf.len();
                        buf[idx] = rng.byte();
                    }
                    1 => {
                        let idx = (rng.next() as usize) % buf.len();
                        buf.truncate(idx);
                    }
                    2 => {
                        let idx = (rng.next() as usize) % (buf.len() + 1);
                        buf.insert(idx, rng.byte());
                    }
                    _ => {
                        let count = (rng.next() % 8) as usize;
                        buf.extend((0..count).map(|_| rng.byte()));
                    }
                }
            }
            buf
        };
        // 少量专门构造的「声明超大长度/深嵌套」输入。
        if iteration % 97 == 0 {
            input = b"999999999999999999999999999999:x".to_vec();
        } else if iteration % 97 == 1 {
            let mut deep = vec![b'l'; 200];
            deep.extend_from_slice(&[b'e'; 200]);
            input = deep;
        }
        feed_all(&input);
    }
}
