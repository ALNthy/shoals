//! `fixturegen` 命令行集成测试（M3，见 `docs/plan.md` §6 M3）。

use std::process::Command;

use btd_core::metainfo;
use sha1::{Digest, Sha1};

/// 构造 `fixturegen` 二进制命令。
fn fixturegen() -> Command {
    Command::new(env!("CARGO_BIN_EXE_fixturegen"))
}

#[test]
fn generates_deterministic_bin_and_valid_torrent() {
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let out = dir.path().to_str().expect("临时路径应为 UTF-8");
    let output = fixturegen()
        .args([
            "--out",
            out,
            "--name",
            "sample",
            "--size",
            "40000",
            "--piece-length",
            "16384",
            "--announce",
            "http://tracker.invalid/announce",
        ])
        .output()
        .expect("运行 fixturegen 失败");
    assert!(
        output.status.success(),
        "fixturegen 应成功退出：\n{}",
        String::from_utf8_lossy(&output.stderr)
    );

    // .bin：长度与确定性字节公式。
    let bin = std::fs::read(dir.path().join("sample.bin")).expect("应生成 sample.bin");
    assert_eq!(bin.len(), 40000);
    for (index, byte) in bin.iter().enumerate() {
        let expected = ((index as u64 * 31 + 7) % 256) as u8;
        assert_eq!(*byte, expected, "第 {index} 字节");
    }

    // .torrent：可被 btd-core 解析，字段与数据一致。
    let torrent_bytes =
        std::fs::read(dir.path().join("sample.torrent")).expect("应生成 sample.torrent");
    let meta = metainfo::from_bytes(&torrent_bytes).expect("生成的 torrent 应通过校验");
    assert_eq!(meta.name, "sample.bin");
    assert!(meta.is_single_file);
    assert_eq!(meta.total_length, 40000);
    assert_eq!(meta.piece_length, 16384);
    assert_eq!(meta.piece_count, 3, "ceil(40000 / 16384) = 3");
    assert_eq!(
        meta.trackers,
        vec!["http://tracker.invalid/announce".to_string()]
    );
    assert_eq!(
        meta.files,
        vec![metainfo::FileEntry {
            path: vec!["sample.bin".to_string()],
            length: 40000,
            offset: 0,
        }]
    );

    // piece 哈希由真实数据分片 SHA-1 得出（16384 + 16384 + 7232 字节）。
    let expected_hashes: Vec<[u8; 20]> = bin
        .chunks(16384)
        .map(|chunk| Sha1::digest(chunk).into())
        .collect();
    assert_eq!(expected_hashes.len(), 3);
    assert_eq!(meta.piece_hashes, expected_hashes);
}

#[test]
fn generates_torrent_without_tracker_and_creates_output_dir() {
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    // 输出目录尚不存在：fixturegen 应自动创建。
    let out_dir = dir.path().join("nested").join("out");
    let out = out_dir.to_str().expect("临时路径应为 UTF-8");
    let output = fixturegen()
        .args([
            "--out",
            out,
            "--name",
            "tiny",
            "--size",
            "100",
            "--piece-length",
            "16384",
        ])
        .output()
        .expect("运行 fixturegen 失败");
    assert!(
        output.status.success(),
        "fixturegen 应成功退出：\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let torrent_bytes = std::fs::read(out_dir.join("tiny.torrent")).expect("应生成 tiny.torrent");
    let meta = metainfo::from_bytes(&torrent_bytes).expect("生成的 torrent 应通过校验");
    assert_eq!(meta.name, "tiny.bin");
    assert_eq!(meta.total_length, 100);
    assert_eq!(meta.piece_count, 1);
    assert!(meta.trackers.is_empty(), "未给 --announce 时不应有 tracker");
}

#[test]
fn rejects_invalid_arguments() {
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let out = dir.path().to_str().expect("临时路径应为 UTF-8");
    let cases = [
        vec![
            "--out",
            out,
            "--name",
            "a",
            "--size",
            "0",
            "--piece-length",
            "16384",
        ],
        vec![
            "--out",
            out,
            "--name",
            "a",
            "--size",
            "100",
            "--piece-length",
            "0",
        ],
        vec![
            "--out",
            out,
            "--name",
            "bad/name",
            "--size",
            "100",
            "--piece-length",
            "16384",
        ],
        vec![
            "--out",
            out,
            "--name",
            "a",
            "--size",
            "100",
            "--piece-length",
            "16384",
            "--announce",
            "",
        ],
    ];
    for args in cases {
        let output = fixturegen()
            .args(&args)
            .output()
            .expect("运行 fixturegen 失败");
        assert_eq!(output.status.code(), Some(1), "参数 {args:?} 应退出 1");
        let stderr = String::from_utf8(output.stderr).expect("stderr 应为 UTF-8");
        assert!(
            stderr.starts_with("error: "),
            "stderr 应以 `error:` 开头：\n{stderr}"
        );
    }
    // 用法错误（缺少必需参数）退出 2。
    let output = fixturegen().output().expect("运行 fixturegen 失败");
    assert_eq!(output.status.code(), Some(2));
}
