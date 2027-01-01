//! `btd`：BitTorrent 下载器的命令行入口。
//!
//! 已实现：`info`（M1，解析 `.torrent` 并展示元数据）。
//! 其余子命令（`peers`、`probe`、`download`、`serve`）已注册但尚未实现，
//! 调用时会明确提示「未实现」并以退出码 1 结束；各子命令计划见 `docs/plan.md` §6。

#![forbid(unsafe_code)]

use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use btd_core::metainfo::{self, Metainfo};
use clap::{ArgAction, Parser, Subcommand};
use serde::Serialize;
use tracing_subscriber::EnvFilter;

/// BitTorrent 下载器（CLI + 本地守护进程）。
#[derive(Debug, Parser)]
#[command(name = "btd", version, about)]
struct Cli {
    /// 提高日志详细程度（可重复：-v 为 debug，-vv 为 trace）
    #[arg(short, long, action = ArgAction::Count)]
    verbose: u8,

    #[command(subcommand)]
    command: Command,
}

/// 顶层子命令；括号内为计划实现该子命令的里程碑。
#[derive(Debug, Subcommand)]
enum Command {
    /// 解析 .torrent 文件并展示元数据（M1 已实现）
    Info {
        /// .torrent 文件路径
        path: PathBuf,
        /// 以 JSON 输出（此时 stdout 只输出 JSON）
        #[arg(long)]
        json: bool,
    },
    /// 通过 tracker 查询 peer 列表（M2 实现）
    Peers,
    /// 探测单个 peer 连接（M3 实现）
    Probe,
    /// 下载 .torrent（M4 实现）
    Download,
    /// 启动本地守护进程与 HTTP API（M6 实现）
    Serve,
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    init_logging(cli.verbose);

    match run(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            // 可处理的失败：stderr 以 `error: ` 开头，退出码 1（docs/plan.md §4 第 9 条）。
            // `{err:#}` 输出 anyhow 的完整错误链（外层上下文 + 根因）。
            eprintln!("error: {err:#}");
            ExitCode::FAILURE
        }
    }
}

/// 分发子命令。
fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Info { path, json } => cmd_info(&path, json),
        Command::Peers => bail!("未实现：btd peers，将在 M2 实现"),
        Command::Probe => bail!("未实现：btd probe，将在 M3 实现"),
        Command::Download => bail!("未实现：btd download，将在 M4 实现"),
        Command::Serve => bail!("未实现：btd serve，将在 M6 实现"),
    }
}

/// `btd info`：读取 `.torrent`，输出人类可读格式或 JSON。
///
/// 成功退出 0；IO、解析或校验失败返回错误（由 `main` 以 `error: ...` 输出并退出 1）。
fn cmd_info(path: &Path, as_json: bool) -> Result<()> {
    let bytes = read_torrent_file(path)?;
    let metainfo = metainfo::from_bytes(&bytes)?;
    if as_json {
        // stdout 只输出 JSON（日志走 stderr）。
        let json = serde_json::to_string_pretty(&InfoJson::new(&metainfo))?;
        println!("{json}");
    } else {
        print!("{}", render_human(&metainfo));
    }
    Ok(())
}

/// 读取 `.torrent` 文件；读取前先检查文件大小不超过 [`btd_core::MAX_TORRENT_SIZE`]，
/// 避免把过大的文件整个读入内存（`metainfo::from_bytes` 内部还会再检查一次）。
fn read_torrent_file(path: &Path) -> Result<Vec<u8>> {
    let metadata = fs::metadata(path).with_context(|| format!("无法读取 {}", path.display()))?;
    let size = metadata.len();
    let max = btd_core::MAX_TORRENT_SIZE as u64;
    if size > max {
        bail!("{} 过大：{size} 字节（上限 {max} 字节）", path.display());
    }
    fs::read(path).with_context(|| format!("无法读取 {}", path.display()))
}

/// 人类可读输出（稳定格式，见 `docs/plan.md` §6 M1）。
///
/// 没有 tracker 时 `Trackers:` 下一行输出 `  <none>`；多文件路径用 `/` 连接各组件。
fn render_human(m: &Metainfo) -> String {
    let mut out = String::new();
    let name = &m.name;
    let info_hash = hex_lower(&m.info_hash);
    let kind = if m.is_single_file {
        "single-file"
    } else {
        "multi-file"
    };
    let total_length = m.total_length;
    let piece_length = m.piece_length;
    let piece_count = m.piece_count;
    let private = if m.private { "yes" } else { "no" };

    let _ = writeln!(out, "Name: {name}");
    let _ = writeln!(out, "Info hash: {info_hash}");
    let _ = writeln!(out, "Type: {kind}");
    let _ = writeln!(out, "Total size: {total_length}");
    let _ = writeln!(out, "Piece length: {piece_length}");
    let _ = writeln!(out, "Piece count: {piece_count}");
    let _ = writeln!(out, "Private: {private}");
    let _ = writeln!(out, "Trackers:");
    if m.trackers.is_empty() {
        let _ = writeln!(out, "  <none>");
    } else {
        for tracker in &m.trackers {
            let _ = writeln!(out, "  - {tracker}");
        }
    }
    let _ = writeln!(out, "Files:");
    for file in &m.files {
        let display_path = file.path.join("/");
        let length = file.length;
        let _ = writeln!(out, "  - {display_path} ({length})");
    }
    out
}

/// `--json` 输出所用的 DTO；字段与 `docs/plan.md` §6 M1 的字段清单一致。
#[derive(Debug, Serialize)]
struct InfoJson<'a> {
    /// torrent 名称。
    name: &'a str,
    /// 40 位小写 hex 的 info_hash。
    info_hash: String,
    /// 是否单文件。
    single_file: bool,
    /// 总字节数。
    total_length: u64,
    /// piece 长度（字节）。
    piece_length: u32,
    /// piece 数量。
    piece_count: u32,
    /// 是否私有。
    private: bool,
    /// tracker 列表（已展平、去重、保序）。
    trackers: &'a [String],
    /// 文件列表；单文件时只有一项且 `path == name`。
    files: Vec<FileJson>,
}

/// `--json` 输出中的文件条目。
#[derive(Debug, Serialize)]
struct FileJson {
    /// 用 `/` 连接的相对路径。
    path: String,
    /// 文件字节数。
    length: u64,
}

impl<'a> InfoJson<'a> {
    /// 从解析结果构造 JSON DTO。
    fn new(m: &'a Metainfo) -> Self {
        Self {
            name: &m.name,
            info_hash: hex_lower(&m.info_hash),
            single_file: m.is_single_file,
            total_length: m.total_length,
            piece_length: m.piece_length,
            piece_count: m.piece_count,
            private: m.private,
            trackers: &m.trackers,
            files: m
                .files
                .iter()
                .map(|file| FileJson {
                    path: file.path.join("/"),
                    length: file.length,
                })
                .collect(),
        }
    }
}

/// 把字节编码为小写十六进制字符串（用于输出 info_hash）。
fn hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// 初始化 `tracing` 日志，统一写 stderr。
///
/// 设置了 `RUST_LOG` 时以它为准（语法见 `EnvFilter`）；否则按 `-v` 次数选择级别：
/// 0 次为 info，1 次为 debug，2 次及以上为 trace。
fn init_logging(verbose: u8) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        let level = match verbose {
            0 => "info",
            1 => "debug",
            _ => "trace",
        };
        EnvFilter::new(level)
    });

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
}
