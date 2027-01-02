//! 安全威胁用例集成测试（M30）：不可信输入、恶意对端、路径逃逸等场景不 panic、不越界。
//!
//! 重复块/越界块与恶意 bitfield 的引擎级用例见单元测试：
//! `piece::tests::duplicate_and_unrequested_blocks_are_ignored`、
//! `engine::tests::duplicate_and_out_of_range_blocks_are_ignored`、
//! `peer::conn::tests::probe_rejects_invalid_bitfield`、`peer::conn::tests::probe_rejects_oversized_message`；
//! 路径安全单测见 `metainfo::tests::path_safety_table_*`；symlink 逃逸见 `storage::tests::prepare_rejects_symlink_*`。

use std::net::{Ipv4Addr, SocketAddr};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use btd_core::bencode::{self, Node};
use btd_core::magnet::{self, MagnetOptions};
use btd_core::metainfo;
use btd_core::peer::bitfield::Bitfield;
use btd_core::peer::message;

/// 构造一个多文件 torrent（给定各文件路径组件）；用于路径安全校验测试。
fn multi_file_torrent(paths: &[&[&str]]) -> Vec<u8> {
    let files: Vec<Node> = paths
        .iter()
        .map(|path| {
            Node::dict(vec![
                ("length", Node::integer(4)),
                (
                    "path",
                    Node::list(
                        path.iter()
                            .map(|component| Node::bytes(component.as_bytes().to_vec()))
                            .collect(),
                    ),
                ),
            ])
        })
        .collect();
    let info = Node::dict(vec![
        ("files", Node::list(files)),
        ("name", Node::bytes(b"root".to_vec())),
        ("piece length", Node::integer(16384)),
        ("pieces", Node::bytes(vec![0u8; 20])),
    ]);
    Node::dict(vec![("info", info)]).encode()
}

/// 构造单文件 torrent（给定 info.name）；用于文件名安全校验测试。
fn single_file_torrent(name: &[u8]) -> Vec<u8> {
    let info = Node::dict(vec![
        ("length", Node::integer(4)),
        ("name", Node::bytes(name.to_vec())),
        ("piece length", Node::integer(16384)),
        ("pieces", Node::bytes(vec![0u8; 20])),
    ]);
    Node::dict(vec![("info", info)]).encode()
}

#[test]
fn torrent_paths_with_traversal_and_windows_reserved_names_are_rejected() {
    // 合法对照（确保构造函数与校验规则一致）。
    assert!(metainfo::from_bytes(&multi_file_torrent(&[&["sub", "ok.bin"]])).is_ok());
    assert!(metainfo::from_bytes(&single_file_torrent(b"ok.bin")).is_ok());

    // 多文件路径组件：穿越、绝对路径、盘符、UNC、保留设备名、分隔符、NUL。
    let malicious: &[&[&str]] = &[
        &["..", "evil.bin"],
        &["."],
        &[""],
        &["/etc", "passwd"],
        &["C:\\Windows", "evil"],
        &["C:", "evil"],
        &["\\\\server\\share", "evil"],
        &["CON"],
        &["nul.txt"],
        &["a/b"],
        &["a\\b"],
        &["evil\0name"],
    ];
    for path in malicious {
        let torrent = multi_file_torrent(&[path]);
        assert!(
            metainfo::from_bytes(&torrent).is_err(),
            "应拒绝恶意路径组件：{path:?}"
        );
    }
    // 单文件 info.name 同样拒绝穿越/绝对路径/保留名。
    for name in [
        &b"../evil.bin"[..],
        b"/abs.bin",
        b"C:\\evil.bin",
        b"..",
        b"CON",
        b"",
        b"bad\0name",
    ] {
        let torrent = single_file_torrent(name);
        assert!(
            metainfo::from_bytes(&torrent).is_err(),
            "应拒绝恶意单文件名：{name:?}"
        );
    }
}

#[test]
fn malicious_bencode_inputs_error_without_panic_or_oom() {
    let cases: &[&[u8]] = &[
        b"999999999999999999999999999999:x", // 声明的字节串长度远超输入（不得预分配巨量内存）
        b"i999999999999999999999999999999e", // 超大整数
        b"i-0e",
        b"i01e",
        b"d", // 截断
        b"l",
        b"i1",
        b"5:abc",
        b"-1:a",
        b"x",
        b"1:a trailing",
        b"d1:ai1e1:a",
    ];
    for case in cases {
        assert!(
            bencode::parse(case).is_err(),
            "应拒绝非法 bencode：{case:?}"
        );
    }
    // 嵌套深度超过 MAX_BENCODE_DEPTH 应拒绝（200 层空列表）。
    let mut deep = vec![b'l'; 200];
    deep.extend(std::iter::repeat_n(b'e', 200));
    assert!(bencode::parse(&deep).is_err(), "超深嵌套应被拒绝");
    // 浅层嵌套合法。
    assert!(bencode::parse(b"ll0:ee").is_ok());
}

#[test]
fn oversized_message_frame_is_rejected_before_reading_payload() {
    // 帧长声明超过 MAX_MESSAGE_SIZE：在读取 id/负载与分配之前报 TooLarge。
    let mut frame = Vec::new();
    frame.extend_from_slice(&(btd_core::MAX_MESSAGE_SIZE as u32 + 1).to_be_bytes());
    frame.push(7);
    let mut slice = &frame[..];
    let mut fut = std::pin::pin!(message::read_message(&mut slice));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(Err(message::MessageError::TooLarge { .. })) => {}
        other => panic!("应返回 TooLarge：{other:?}"),
    }
}

#[test]
fn malformed_bitfields_are_rejected() {
    // 长度与 piece 数不符（过短/过长）被拒绝。
    assert!(Bitfield::from_bytes(&[], 8).is_err());
    assert!(Bitfield::from_bytes(&[0xFF, 0xFF], 8).is_err());
    // 合法长度但越界访问安全。
    let bits = Bitfield::from_bytes(&[0xFF], 8).expect("1 字节对应 8 个 piece");
    assert!(bits.has(7));
    assert!(!bits.has(8));
    // 最后字节未用位：9 个 piece 只需 2 字节；多余位不计入 piece 数（has 越界返回 false）。
    assert!(btd_core::peer::bitfield::Bitfield::from_bytes(&[0; 2], 9).is_ok());
}

#[tokio::test]
async fn slow_metadata_peer_times_out_without_hanging() {
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("绑定失败");
    let addr: SocketAddr = listener.local_addr().expect("获取地址失败");
    tokio::spawn(async move {
        use tokio::io::AsyncWriteExt;
        while let Ok((mut stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                // 慢速攻击：只发送 1 字节握手前缀后挂起。
                let _ = stream.write_all(&[0x13]).await;
                tokio::time::sleep(Duration::from_secs(30)).await;
            });
        }
    });
    let mut options = MagnetOptions::new([0x44u8; 20]);
    options.extra_peers = vec![addr];
    options.connect_timeout = Duration::from_secs(2);
    options.handshake_timeout = Duration::from_millis(200);
    options.request_timeout = Duration::from_millis(300);
    let link = magnet::parse_magnet("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567")
        .expect("合法 magnet");
    let started = Instant::now();
    let result = magnet::resolve_metadata(&link, &options).await;
    assert!(
        matches!(result, Err(magnet::MagnetError::FetchFailed { .. })),
        "应返回 FetchFailed（超时）：{result:?}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "慢速对端应在短超时内放弃，实际耗时 {:?}",
        started.elapsed()
    );
}
