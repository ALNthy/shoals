//! `fixturegen`：开发工具——生成确定性的测试数据与对应的单文件 `.torrent`（M3，见 `docs/plan.md` §6 M3）。
//!
//! 用法：`fixturegen --out <dir> --name <n> --size <N> --piece-length <P> [--announce <url>] [--v2|--hybrid]`。
//! - 写 `<dir>/<n>.bin`：第 i 字节 = `((i as u64 * 31 + 7) % 256) as u8`；
//! - 写 `<dir>/<n>.torrent`：单文件 torrent，`info.name` 为 `<n>.bin`（与写出的数据文件同名，
//!   便于 rqbit 等客户端在同目录做种）；
//! - 默认生成 v1 torrent（piece 哈希为 SHA-1）；`--v2` 生成 BEP 52 v2-only（SHA-256，
//!   `meta version = 2` + `file tree` + `piece layers`）；`--hybrid` 同时写 v1 与 v2 字段
//!   （M23）。
//!
//! 生成后会用 `btd_core::metainfo` 再校验一次，保证产出的是可用夹具。
//! 本工具是开发辅助，不随发布分发。

#![forbid(unsafe_code)]

use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use btd_core::MAX_PIECE_LENGTH;
use btd_core::bencode::Node;
use clap::Parser;
use sha1::{Digest, Sha1};

/// 生成测试数据与 `.torrent` 夹具的命令行工具。
#[derive(Debug, Parser)]
#[command(
    name = "fixturegen",
    version,
    about = "生成确定性的测试数据与 .torrent 夹具"
)]
struct Cli {
    /// 输出目录（不存在时自动创建）
    #[arg(long)]
    out: PathBuf,
    /// 文件名（不含扩展名）；同时作为数据文件名与 torrent 名的前缀
    #[arg(long)]
    name: String,
    /// 数据字节数（正整数）
    #[arg(long)]
    size: u64,
    /// 每个 piece 的字节数（正整数，≤ 256 MiB）
    #[arg(long)]
    piece_length: u32,
    /// announce URL（可选；省略时生成的 torrent 不含 tracker）
    #[arg(long)]
    announce: Option<String>,
    /// 生成 BEP 52 v2-only torrent（SHA-256；piece length 必须是 2 的幂且 ≥ 16 KiB）
    #[arg(long, conflicts_with = "hybrid")]
    v2: bool,
    /// 生成 hybrid（v1 + v2）torrent（M23）
    #[arg(long, conflicts_with = "v2")]
    hybrid: bool,
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(&cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            // 与 btd 一致的失败约定：stderr 以 `error: ` 开头，退出码 1。
            eprintln!("error: {err:#}");
            ExitCode::FAILURE
        }
    }
}

/// 第 `i` 个数据字节的确定性取值：`((i * 31 + 7) % 256) as u8`。
///
/// 使用 wrapping 运算，避免极大的 `size` 在调试构建下溢出 panic（按 u64 模 2^64 后再取模 256）。
fn data_byte(i: u64) -> u8 {
    (i.wrapping_mul(31).wrapping_add(7) % 256) as u8
}

/// 校验参数取值，给出明确的错误信息（IO 之前先失败）。
fn validate_args(cli: &Cli) -> Result<()> {
    if cli.name.is_empty() {
        bail!("--name 不能为空");
    }
    if cli.name == "." || cli.name == ".." || cli.name.contains(['/', '\\', '\0']) {
        bail!("--name 不能包含路径分隔符或 NUL，也不能是 . 或 ..");
    }
    if cli.size == 0 {
        bail!("--size 必须为正整数");
    }
    if cli.size > i64::MAX as u64 {
        bail!("--size 过大（最多 {}）", i64::MAX);
    }
    if cli.piece_length == 0 {
        bail!("--piece-length 必须为正整数");
    }
    if u64::from(cli.piece_length) > MAX_PIECE_LENGTH {
        bail!("--piece-length 超过上限 {MAX_PIECE_LENGTH} 字节（256 MiB）");
    }
    if matches!(&cli.announce, Some(url) if url.is_empty()) {
        bail!("--announce 不能为空");
    }
    if (cli.v2 || cli.hybrid) && !btd_core::v2::is_valid_piece_length(cli.piece_length) {
        bail!("--v2/--hybrid 的 --piece-length 必须是 2 的幂且至少 16384 字节");
    }
    Ok(())
}

/// 生成数据与 torrent 文件并写入磁盘。
fn run(cli: &Cli) -> Result<()> {
    validate_args(cli)?;

    // 1. 确定性数据。
    let data: Vec<u8> = (0..cli.size).map(data_byte).collect();

    // 2. 构造单文件 torrent 的 info 字典（btd-core 的 bencode 编码器）。
    let piece_length = cli.piece_length as usize;
    let bin_name = format!("{}.bin", cli.name);
    let mut info_entries: Vec<(&str, Node)> = vec![
        ("name", Node::bytes(bin_name.as_bytes())),
        ("piece length", Node::integer(i64::from(cli.piece_length))),
    ];
    let mut piece_layers: Vec<(Vec<u8>, Node)> = Vec::new();
    if cli.v2 || cli.hybrid {
        // v2 元数据（BEP 52）：16 KiB 块 Merkle 树；大文件写入 piece layers（仅覆盖数据的哈希）。
        let root = btd_core::v2::file_root(&data).context("计算 v2 pieces root 失败")?;
        let layer = if data.len() > piece_length {
            btd_core::v2::piece_layer(&data, cli.piece_length)
        } else {
            Vec::new()
        };
        let mut leaf_props = vec![
            ("length", Node::integer(cli.size as i64)),
            ("pieces root", Node::bytes(root.to_vec())),
        ];
        leaf_props.sort_by(|a, b| a.0.cmp(b.0));
        let file_tree = Node::dict(vec![(
            bin_name.as_str(),
            Node::dict(vec![("", Node::dict(leaf_props))]),
        )]);
        info_entries.push(("file tree", file_tree));
        info_entries.push(("meta version", Node::integer(2)));
        if !layer.is_empty() {
            let mut bytes = Vec::with_capacity(layer.len() * 32);
            for hash in &layer {
                bytes.extend_from_slice(hash);
            }
            piece_layers.push((root.to_vec(), Node::bytes(bytes)));
        }
    }
    if !cli.v2 {
        // v1 字段（默认与 hybrid）：每个 piece 的 SHA-1，最后一块按实际字节数（不补零）。
        let mut pieces = Vec::new();
        for chunk in data.chunks(piece_length) {
            let digest: [u8; 20] = Sha1::digest(chunk).into();
            pieces.extend_from_slice(&digest);
        }
        info_entries.push(("length", Node::integer(cli.size as i64)));
        info_entries.push(("pieces", Node::bytes(pieces)));
    }
    let info = Node::dict(info_entries);

    let mut entries: Vec<(&str, Node)> = Vec::new();
    if let Some(announce) = &cli.announce {
        entries.push(("announce", Node::bytes(announce.as_bytes())));
    }
    entries.push(("info", info));
    if cli.v2 || cli.hybrid {
        entries.push(("piece layers", Node::dict(piece_layers)));
    }
    let torrent = Node::dict(entries).encode();

    // 生成结果必须通过 btd-core 的元数据校验，避免产出不可用的夹具。
    btd_core::metainfo::from_bytes(&torrent).context("生成的 torrent 未通过元数据校验")?;

    // 4. 写盘：<out>/<n>.bin 与 <out>/<n>.torrent。
    fs::create_dir_all(&cli.out)
        .with_context(|| format!("创建输出目录 {} 失败", cli.out.display()))?;
    let bin_path = cli.out.join(&bin_name);
    let torrent_path = cli.out.join(format!("{}.torrent", cli.name));
    fs::write(&bin_path, &data).with_context(|| format!("写入 {} 失败", bin_path.display()))?;
    fs::write(&torrent_path, &torrent)
        .with_context(|| format!("写入 {} 失败", torrent_path.display()))?;

    println!("wrote {} ({} bytes)", bin_path.display(), data.len());
    println!("wrote {} ({} bytes)", torrent_path.display(), torrent.len());
    Ok(())
}
