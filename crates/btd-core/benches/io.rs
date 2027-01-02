//! M26 新路径基准（`docs/plan.md` §6 M26）：持久 `MessageReader`、批量写、批量重校验、
//! 读缓存命中、单 piece 校验与两阶段收齐。
//!
//! 与 `benches/core.rs` 的可移植基线项对应，数据记录在 `docs/benchmarks.md`。

use std::future::Future;
use std::hint::black_box;
use std::pin::pin;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use btd_core::metainfo::Metainfo;
use btd_core::peer::bitfield::Bitfield;
use btd_core::peer::message::{Message, MessageReader};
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

/// 解析单文件 Metainfo（哈希由真实数据计算）。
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

/// 构造一条 piece 帧字节。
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

fn bench_message_reader(c: &mut Criterion) {
    // 100 条 have 帧拼接：持久 MessageReader 一次 read 读入缓冲后逐条解析。
    let mut stream = Vec::new();
    for index in 0..100u32 {
        stream.extend_from_slice(&have_frame(index));
    }
    c.bench_function("message_reader/stream_haves_100", |b| {
        b.iter(|| {
            let mut reader = MessageReader::new(&stream[..]);
            for expected in 0..100u32 {
                match block_on(reader.read_message()).expect("解码 have") {
                    Message::Have { index } => assert_eq!(index, expected),
                    other => panic!("期望 Have，实际：{other:?}"),
                }
            }
        });
    });

    let piece = piece_frame(3, 16_384, 16_384);
    c.bench_function("message_reader/piece_frame_16k", |b| {
        b.iter(|| {
            let mut reader = MessageReader::new(&piece[..]);
            let message = block_on(reader.read_message()).expect("解码 piece");
            black_box(message);
        });
    });

    // 持久 MessageReader 连续读取 10 条 16 KiB piece 帧（一次构造 reader，均摊每帧）。
    let mut piece_stream = Vec::new();
    for index in 0..10u32 {
        piece_stream.extend_from_slice(&piece_frame(index, 0, 16_384));
    }
    c.bench_function("message_reader/piece_stream_10", |b| {
        b.iter(|| {
            let mut reader = MessageReader::new(&piece_stream[..]);
            let mut total = 0usize;
            for expected in 0..10u32 {
                match block_on(reader.read_message()).expect("解码 piece") {
                    Message::Piece { index, block, .. } => {
                        assert_eq!(index, expected);
                        total += block.len();
                    }
                    other => panic!("期望 Piece，实际：{other:?}"),
                }
            }
            black_box(total);
        });
    });
}

fn bench_storage(c: &mut Criterion) {
    // 单文件 64 KiB / 4 个 16 KiB piece：对照 core.rs 的 `storage/write_piece_x4`。
    let data = vec![0x5Au8; 4 * 16_384];
    let metainfo = make_metainfo(&data, 16_384);
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let storage = Storage::prepare(dir.path(), &metainfo).expect("准备存储失败");
    let piece = vec![0x11u8; 16_384];
    let batch: Vec<(u32, &[u8])> = (0..4u32).map(|index| (index, piece.as_slice())).collect();

    c.bench_function("storage/write_pieces_batch4", |b| {
        b.iter(|| {
            storage
                .write_pieces(black_box(&batch))
                .expect("批量写入 piece");
        });
    });

    // 读缓存命中：预热一次后 `read_piece_cached` 只返回共享 Arc（不读盘）。
    storage.write_piece(0, &piece).expect("初始写入失败");
    let _ = storage.read_piece_cached(0).expect("预热读缓存");
    c.bench_function("storage/read_piece_cached_hit", |b| {
        b.iter(|| {
            let data = storage.read_piece_cached(0).expect("缓存命中");
            black_box(data);
        });
    });

    // 批量重校验（4 MiB / 64 个 64 KiB piece，一个 4 MiB 窗口）对照逐 piece 读盘校验。
    let verify_data = vec![0xC7u8; 4 * 1024 * 1024];
    let verify_meta = make_metainfo(&verify_data, 64 * 1024);
    let verify_dir = tempfile::tempdir().expect("创建临时目录失败");
    let verify_storage = Storage::prepare(verify_dir.path(), &verify_meta).expect("准备存储失败");
    let chunk_refs: Vec<(u32, &[u8])> = verify_data
        .chunks(64 * 1024)
        .enumerate()
        .map(|(index, chunk)| (index as u32, chunk))
        .collect();
    verify_storage
        .write_pieces(&chunk_refs)
        .expect("写入校验数据失败");
    let mut needed = Bitfield::empty(verify_meta.piece_count);
    for index in 0..verify_meta.piece_count {
        needed.set(index);
    }

    c.bench_function("storage/verify_pieces_4mib", |b| {
        b.iter(|| {
            let owned = verify_storage
                .verify_pieces(&verify_meta, &needed)
                .expect("批量重校验");
            assert_eq!(owned.count(), verify_meta.piece_count);
            black_box(owned);
        });
    });

    c.bench_function("storage/verify_read_piece_loop_4mib", |b| {
        b.iter(|| {
            for index in 0..verify_meta.piece_count {
                let data = verify_storage.read_piece(index).expect("逐 piece 读取");
                assert!(verify_meta.verify_piece(index, &data));
            }
        });
    });
}

fn bench_piece(c: &mut Criterion) {
    // 单 piece 64 KiB 的 SHA-1 校验（M26 起在阻塞线程池执行，不占主循环）。
    let data = vec![0x77u8; 65_536];
    let metainfo = make_metainfo(&data, 65_536);
    c.bench_function("piece/hash_piece_64k", |b| {
        b.iter(|| {
            assert!(metainfo.verify_piece(0, black_box(&data)));
        });
    });

    // 两阶段收齐：解析块 → PieceReady（不再哈希）→ on_piece_verified → on_piece_written → mark_owned。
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
    c.bench_function("piece/complete_piece_two_phase", |b| {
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
            assert_eq!(manager.on_piece_verified(0, true), None);
            manager.on_piece_written(0);
            manager.mark_owned(0);
        });
    });
}

criterion_group!(benches, bench_message_reader, bench_storage, bench_piece);
criterion_main!(benches);
