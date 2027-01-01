//! `btd`：BitTorrent 下载器的命令行入口。
//!
//! M0 只建立子命令骨架：`info`、`peers`、`probe`、`download`、`serve` 均已注册，
//! 但调用任一子命令都会明确提示「未实现」并以退出码 1 结束。
//! 各子命令的实现在后续里程碑加入，见 `docs/plan.md` §6。

#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Result, bail};
use clap::{ArgAction, Parser, Subcommand};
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
    /// 解析 .torrent 文件并展示元数据（M1 实现）
    Info {
        /// .torrent 文件路径
        path: PathBuf,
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
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

/// 执行子命令；M0 所有分支都返回「未实现」错误。
fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Info { path } => {
            bail!("未实现：btd info（{}），将在 M1 实现", path.display())
        }
        Command::Peers => bail!("未实现：btd peers，将在 M2 实现"),
        Command::Probe => bail!("未实现：btd probe，将在 M3 实现"),
        Command::Download => bail!("未实现：btd download，将在 M4 实现"),
        Command::Serve => bail!("未实现：btd serve，将在 M6 实现"),
    }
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
