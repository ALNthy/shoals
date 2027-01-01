//! `fixturegen`：开发工具——生成确定性的测试数据与对应的单文件 `.torrent`（M3，见 `docs/plan.md` §6 M3）。
//!
//! 用法：`fixturegen --out <dir> --name <n> --size <N> --piece-length <P> [--announce <url>]`。
//! - 写 `<dir>/<n>.bin`：第 i 字节 = `((i as u64 * 31 + 7) % 256) as u8`；
//! - 写 `<dir>/<n>.torrent`：单文件 torrent，`info.name` 为 `<n>.bin`（与写出的数据文件同名，
//!   便于 rqbit 等客户端在同目录做种），piece 哈希由真实数据分片 SHA-1 得到，
//!   使用 `btd-core` 的 bencode 编码器构造。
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
    Ok(())
}

/// 生成数据与 torrent 文件并写入磁盘。
fn run(cli: &Cli) -> Result<()> {
    validate_args(cli)?;

    // 1. 确定性数据。
    let data: Vec<u8> = (0..cli.size).map(data_byte).collect();

    // 2. piece 哈希：对真实数据按 piece_length 分片做 SHA-1，按顺序拼接。
    let piece_length = cli.piece_length as usize;
    let mut pieces = Vec::new();
    for chunk in data.chunks(piece_length) {
        let digest: [u8; 20] = Sha1::digest(chunk).into();
        pieces.extend_from_slice(&digest);
    }

    // 3. 构造单文件 torrent：info 用 btd-core 的 bencode 编码器编码。
    let bin_name = format!("{}.bin", cli.name);
    let info = Node::dict(vec![
        ("length", Node::integer(cli.size as i64)),
        ("name", Node::bytes(bin_name.as_bytes())),
        ("piece length", Node::integer(i64::from(cli.piece_length))),
        ("pieces", Node::bytes(pieces)),
    ]);
    let mut entries: Vec<(&str, Node)> = Vec::new();
    if let Some(announce) = &cli.announce {
        entries.push(("announce", Node::bytes(announce.as_bytes())));
    }
    entries.push(("info", info));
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
