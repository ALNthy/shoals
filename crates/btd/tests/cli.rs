//! `btd` 命令行冒烟测试（对应 M0 验收项，见 `docs/plan.md` §6 M0）。

use std::process::Command;

/// 构造 `btd` 二进制命令。
fn btd() -> Command {
    Command::new(env!("CARGO_BIN_EXE_btd"))
}

/// `--help` 应成功退出并列出全部 5 个子命令。
#[test]
fn help_lists_all_subcommands() {
    let output = btd().arg("--help").output().expect("运行 btd --help 失败");

    assert!(output.status.success(), "--help 应退出 0");
    let stdout = String::from_utf8(output.stdout).expect("--help 的 stdout 应为 UTF-8");
    for name in ["info", "peers", "probe", "download", "serve"] {
        assert!(
            stdout.contains(name),
            "--help 应列出子命令 {name}，实际输出：\n{stdout}"
        );
    }
}

/// 未实现的子命令应明确提示「未实现」，stderr 以 `error:` 开头，退出码 1。
#[test]
fn unimplemented_info_exits_1_with_error_prefix() {
    let output = btd()
        .args(["info", "fixtures/whatever.torrent"])
        .output()
        .expect("运行 btd info 失败");

    assert_eq!(output.status.code(), Some(1), "未实现的子命令应退出 1");
    let stderr = String::from_utf8(output.stderr).expect("stderr 应为 UTF-8");
    assert!(
        stderr.starts_with("error: "),
        "stderr 应以 `error:` 开头，实际输出：\n{stderr}"
    );
    assert!(
        stderr.contains("未实现"),
        "stderr 应明确说明未实现，实际输出：\n{stderr}"
    );
}

/// 未知子命令属于用法错误，退出码应为 2（clap 默认行为）。
#[test]
fn unknown_subcommand_exits_2() {
    let output = btd()
        .arg("no-such-subcommand")
        .output()
        .expect("运行 btd 失败");

    assert_eq!(output.status.code(), Some(2), "未知子命令应退出 2");
}
