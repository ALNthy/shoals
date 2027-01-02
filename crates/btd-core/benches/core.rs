//! 可移植的核心基线基准（M26，`docs/plan.md` §6 M26）。
//!
//! 仅使用 v0.5 与 M26 均存在的公开 API，用于对比 v0.5 提交（`62e71a0`）的基线数据
//! （结果记录在 `docs/benchmarks.md`）：
//! - `message/read_*`：自由函数 `read_message` 解码内存中的帧；
//! - `storage/write_piece_*` / `storage/read_piece_*`：单 piece 阻塞读写（含按需打开/关闭文件）；
//! - `piece/assemble_one_piece`：PieceManager 收齐一个 64 KiB piece（v0.5 在主循环内计算
//!   SHA-1；M26 已把校验移出主循环，由 `io.rs` 的 `piece/hash_piece_64k` 单独计量）。

use std::future::Future;
use std::hint::black_box;
use std::pin::pin;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use btd_core::metainfo::Metainfo;
use btd_core::peer::bitfield::Bitfield;
use btd_core::peer::message::read_message;
use btd_core::piece::{BlockOutcome, PieceManager};
use btd_core::storage::Storage;
use criterion::{Criterion, criterion_group, criterion_main};
use sha1::{Digest, Sha1};

/// 把就绪型 future 轮询到完成（单线程；基准里对内存 reader 的 async 读取立即就绪，无需运行时）。
fn block_on<F: Future>(future: F) -> F::Output {
    let mut cx = Context::from_waker(Waker::noop());
    let mut future = pin!(future);
    loop {
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(output) => return output,
            Poll::Pending => std::thread::yield_now(),
        }
    }
}

/// 编码一个 bencode 字节串。
fn bencode_bytes(output: &mut Vec<u8>, bytes: &[u8]) {
    output.extend_from_slice(format!("{}:", bytes.len()).as_bytes());
    output.extend_from_slice(bytes);
}

/// 由真实数据构造单文件 V1 `.torrent` 字节（`file.bin`，键按字典序排列）。
fn torrent_bytes(data: &[u8], piece_length: u32) -> Vec<u8> {
    let mut pieces = Vec::new();
    for chunk in data.chunks(piece_length as usize) {
        let digest: [u8; 20] = Sha1::digest(chunk).into();
        pieces.extend_from_slice(&digest);
    }
    let mut info = Vec::new();
    info.extend_from_slice(b"d6:lengthi");
    info.extend_from_slice(data.len().to_string().as_bytes());
    info.push(b'e');
    info.extend_from_slice(b"4:name8:file.bin");
    info.extend_from_slice(b"12:piece lengthi");
    info.extend_from_slice(piece_length.to_string().as_bytes());
    info.push(b'e');
    info.extend_from_slice(b"6:pieces");
    bencode_bytes(&mut info, &pieces);
    info.push(b'e');
    let mut torrent = Vec::new();
    torrent.extend_from_slice(b"d4:info");
    torrent.extend_from_slice(&info);
    torrent.push(b'e');
    torrent
}

/// 解析单文件 Metainfo（数据为 `vec![seed; total_len]` 的确定性填充，哈希由真实数据计算）。
fn make_metainfo(data: &[u8], piece_length: u32) -> Metainfo {
    btd_core::metainfo::from_bytes(&torrent_bytes(data, piece_length)).expect("torrent 应合法")
}

/// 构造一条 have 帧字节。
fn have_frame(index: u32) -> [u8; 9] {
    let mut frame = [0u8; 9];
    frame[..4].copy_from_slice(&5u32.to_be_bytes());
    frame[4] = 4;
    frame[5..].copy_from_slice(&index.to_be_bytes());
    frame
}

/// 构造一条 piece 帧字节（块数据为 `block_len` 字节的确定性填充）。
fn piece_frame(index: u32, begin: u32, block_len: usize) -> Vec<u8> {
    let length = 9 + block_len;
    let mut frame = Vec::with_capacity(4 + length);
    frame.extend_from_slice(&(length as u32).to_be_bytes());
    frame.push(7);
    frame.extend_from_slice(&index.to_be_bytes());
    frame.extend_from_slice(&begin.to_be_bytes());
    frame.extend((0..block_len).map(|i| (i % 251) as u8));
    frame
}

fn bench_message(c: &mut Criterion) {
    let have = have_frame(42);
    c.bench_function("message/read_have_frame", |b| {
        b.iter(|| {
            let mut slice = &have[..];
            let message = block_on(read_message(&mut slice)).expect("解码 have");
            black_box(message);
        });
    });

    let piece = piece_frame(3, 16_384, 16_384);
    c.bench_function("message/read_piece_frame_16k", |b| {
        b.iter(|| {
            let mut slice = &piece[..];
            let message = block_on(read_message(&mut slice)).expect("解码 piece");
            black_box(message);
        });
    });
}

fn bench_storage(c: &mut Criterion) {
    // 单文件 64 KiB / 4 个 16 KiB piece。
    let data = vec![0x5Au8; 4 * 16_384];
    let metainfo = make_metainfo(&data, 16_384);
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let storage = Storage::prepare(dir.path(), &metainfo).expect("准备存储失败");
    let piece0 = vec![0x11u8; 16_384];
    storage.write_piece(0, &piece0).expect("初始写入失败");

    c.bench_function("storage/write_piece_16k", |b| {
        b.iter(|| {
            storage
                .write_piece(0, black_box(&piece0))
                .expect("写入 piece");
        });
    });

    c.bench_function("storage/write_piece_x4", |b| {
        b.iter(|| {
            for index in 0..4u32 {
                storage
                    .write_piece(index, black_box(&piece0))
                    .expect("写入 piece");
            }
        });
    });

    c.bench_function("storage/read_piece_16k", |b| {
        b.iter(|| {
            let data = storage.read_piece(0).expect("读取 piece");
            black_box(data);
        });
    });
}

fn bench_piece(c: &mut Criterion) {
    // 单个 64 KiB piece（4 块），全部块已在内存中。
    let data = vec![0x77u8; 65_536];
    let metainfo = make_metainfo(&data, 65_536);
    let blocks: Vec<Vec<u8>> = (0..4)
        .map(|block| {
            let start = block * 16_384;
            data[start..start + 16_384].to_vec()
        })
        .collect();
    let full = {
        let mut bitfield = Bitfield::empty(1);
        bitfield.set(0);
        bitfield
    };

    c.bench_function("piece/assemble_one_piece", |b| {
        b.iter(|| {
            let mut manager =
                PieceManager::new(&metainfo, Bitfield::empty(1), Duration::from_secs(60));
            let peer = 1u64;
            manager.register_peer(peer);
            manager.set_peer_bitfield(peer, &full);
            let now = Instant::now();
            for (block, block_data) in blocks.iter().enumerate() {
                let request = manager.request_work(peer, now).expect("应分配到块请求");
                let outcome = manager.on_block_received(peer, request, black_box(block_data), now);
                if block == 3 {
                    match outcome {
                        BlockOutcome::PieceReady { index, data, .. } => {
                            assert_eq!(index, 0);
                            black_box(data);
                        }
                        other => panic!("期望 PieceReady，实际：{other:?}"),
                    }
                } else {
                    assert!(matches!(outcome, BlockOutcome::Accepted { .. }));
                }
            }
            manager.mark_owned(0);
        });
    });
}

criterion_group!(benches, bench_message, bench_storage, bench_piece);
criterion_main!(benches);
