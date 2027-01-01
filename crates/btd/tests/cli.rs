//! `btd` 命令行集成测试（M0 冒烟 + M1 `btd info`，见 `docs/plan.md` §6 M0/M1）。

use std::path::PathBuf;
use std::process::Command;

/// single-exact.torrent 的 info_hash（由独立实现核对，见 fixtures/README.md）。
const SINGLE_EXACT_HASH: &str = "e7d445c641467485a109bfaa0cfca4e49c2aeecc";
/// multi-mixed.torrent 的 info_hash（由独立实现核对，见 fixtures/README.md）。
const MULTI_MIXED_HASH: &str = "ebb52f02007b82724de5afe975c60a8974a29750";

/// 构造 `btd` 二进制命令。
fn btd() -> Command {
    Command::new(env!("CARGO_BIN_EXE_btd"))
}

/// workspace 根下 `fixtures/` 中某个夹具的路径。
fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("fixtures")
        .join(name)
}

/// 运行命令并返回 `(退出码, stdout, stderr)`。
fn run(args: &[&str]) -> (Option<i32>, String, String) {
    let output = btd().args(args).output().expect("启动 btd 失败");
    (
        output.status.code(),
        String::from_utf8(output.stdout).expect("stdout 应为 UTF-8"),
        String::from_utf8(output.stderr).expect("stderr 应为 UTF-8"),
    )
}

// ---------- M0 冒烟 ----------

/// `--help` 应成功退出并列出全部 5 个子命令。
#[test]
fn help_lists_all_subcommands() {
    let (code, stdout, _) = run(&["--help"]);
    assert_eq!(code, Some(0), "--help 应退出 0");
    for name in ["info", "peers", "probe", "download", "serve"] {
        assert!(
            stdout.contains(name),
            "--help 应列出子命令 {name}，实际输出：\n{stdout}"
        );
    }
}

/// 尚未实现的子命令应明确提示「未实现」，stderr 以 `error:` 开头，退出码 1。
#[test]
fn unimplemented_subcommand_exits_1_with_error_prefix() {
    let (code, _, stderr) = run(&["peers"]);
    assert_eq!(code, Some(1), "未实现的子命令应退出 1");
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
    let (code, _, _) = run(&["no-such-subcommand"]);
    assert_eq!(code, Some(2), "未知子命令应退出 2");
}

/// `info` 缺少路径参数属于用法错误，退出码 2。
#[test]
fn info_without_path_exits_2() {
    let (code, _, _) = run(&["info"]);
    assert_eq!(code, Some(2), "info 缺少路径参数应退出 2");
}

// ---------- M1：btd info ----------

/// 人类可读输出与稳定格式快照一致（单文件）。
#[test]
fn info_human_single_file_matches_snapshot() {
    let path = fixture("single-exact.torrent");
    let (code, stdout, stderr) = run(&["info", path.to_str().expect("夹具路径应为 UTF-8")]);
    assert_eq!(code, Some(0), "info 应成功退出，stderr：\n{stderr}");
    let expected = [
        "Name: exact.bin".to_string(),
        format!("Info hash: {SINGLE_EXACT_HASH}"),
        "Type: single-file".to_string(),
        "Total size: 32768".to_string(),
        "Piece length: 16384".to_string(),
        "Piece count: 2".to_string(),
        "Private: no".to_string(),
        "Trackers:".to_string(),
        "  - http://tracker.invalid/announce".to_string(),
        "Files:".to_string(),
        "  - exact.bin (32768)".to_string(),
    ]
    .join("\n")
        + "\n";
    assert_eq!(stdout, expected);
    assert!(stderr.is_empty(), "成功时 stderr 应为空：\n{stderr}");
}

/// 人类可读输出与稳定格式快照一致（多文件，含跨目录路径与空文件）。
#[test]
fn info_human_multi_file_matches_snapshot() {
    let path = fixture("multi-mixed.torrent");
    let (code, stdout, _) = run(&["info", path.to_str().expect("夹具路径应为 UTF-8")]);
    assert_eq!(code, Some(0));
    let expected = [
        "Name: multi-mixed".to_string(),
        format!("Info hash: {MULTI_MIXED_HASH}"),
        "Type: multi-file".to_string(),
        "Total size: 25000".to_string(),
        "Piece length: 16384".to_string(),
        "Piece count: 2".to_string(),
        "Private: no".to_string(),
        "Trackers:".to_string(),
        "  - http://tracker.invalid/announce".to_string(),
        "Files:".to_string(),
        "  - a.txt (20000)".to_string(),
        "  - sub/b.bin (5000)".to_string(),
        "  - empty.txt (0)".to_string(),
    ]
    .join("\n")
        + "\n";
    assert_eq!(stdout, expected);
}

/// `--json` 输出可解析且字段正确（多文件）。
#[test]
fn info_json_multi_file_fields() {
    let path = fixture("multi-mixed.torrent");
    let (code, stdout, stderr) =
        run(&["info", "--json", path.to_str().expect("夹具路径应为 UTF-8")]);
    assert_eq!(code, Some(0), "info --json 应成功退出，stderr：\n{stderr}");
    // stdout 只输出 JSON，可被直接解析。
    let value: serde_json::Value =
        serde_json::from_str(&stdout).expect("stdout 应为合法 JSON（且不含其它内容）");
    assert_eq!(value["name"], "multi-mixed");
    assert_eq!(value["info_hash"], MULTI_MIXED_HASH);
    assert_eq!(value["single_file"], false);
    assert_eq!(value["total_length"], 25000);
    assert_eq!(value["piece_length"], 16384);
    assert_eq!(value["piece_count"], 2);
    assert_eq!(value["private"], false);
    assert_eq!(
        value["trackers"],
        serde_json::json!(["http://tracker.invalid/announce"])
    );
    assert_eq!(
        value["files"],
        serde_json::json!([
            {"path": "a.txt", "length": 20000},
            {"path": "sub/b.bin", "length": 5000},
            {"path": "empty.txt", "length": 0},
        ])
    );
}

/// `--json` 输出可解析且字段正确（单文件：`files` 只有一项且 `path == name`）。
#[test]
fn info_json_single_file_fields() {
    let path = fixture("single-one-piece.torrent");
    let (code, stdout, _) = run(&["info", "--json", path.to_str().expect("夹具路径应为 UTF-8")]);
    assert_eq!(code, Some(0));
    let value: serde_json::Value = serde_json::from_str(&stdout).expect("stdout 应为合法 JSON");
    assert_eq!(value["name"], "hello.bin");
    assert_eq!(
        value["info_hash"],
        "1ac5c18b7e7f335d65230283fa7182f8fe1ceba0"
    );
    assert_eq!(value["single_file"], true);
    assert_eq!(value["total_length"], 1000);
    assert_eq!(value["piece_length"], 16384);
    assert_eq!(value["piece_count"], 1);
    assert_eq!(value["private"], false);
    assert_eq!(
        value["files"],
        serde_json::json!([{"path": "hello.bin", "length": 1000}])
    );
    // 输出字段集合与计划一致（不多不少）。
    let mut keys: Vec<&str> = value
        .as_object()
        .expect("顶层应为对象")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "files",
            "info_hash",
            "name",
            "piece_count",
            "piece_length",
            "private",
            "single_file",
            "total_length",
            "trackers",
        ]
    );
}

/// 文件不存在：退出码 1，stderr 以 `error:` 开头，stdout 无输出。
#[test]
fn info_nonexistent_file_exits_1() {
    let path = fixture("not-exist.torrent");
    let (code, stdout, stderr) = run(&["info", path.to_str().expect("夹具路径应为 UTF-8")]);
    assert_eq!(code, Some(1), "不存在的文件应退出 1");
    assert!(stdout.is_empty(), "失败时 stdout 应为空：\n{stdout}");
    assert!(
        stderr.starts_with("error: "),
        "stderr 应以 `error:` 开头，实际输出：\n{stderr}"
    );
}

/// 畸形 torrent：退出码 1，stderr 以 `error:` 开头。
#[test]
fn info_malformed_torrent_exits_1() {
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let path = dir.path().join("bad.torrent");
    std::fs::write(&path, b"d4:infod6:lengthi1e").expect("写入临时夹具失败");
    let (code, stdout, stderr) = run(&["info", path.to_str().expect("临时路径应为 UTF-8")]);
    assert_eq!(code, Some(1), "畸形 torrent 应退出 1");
    assert!(stdout.is_empty(), "失败时 stdout 应为空：\n{stdout}");
    assert!(
        stderr.starts_with("error: "),
        "stderr 应以 `error:` 开头，实际输出：\n{stderr}"
    );
}

/// 文件超过 10 MiB 上限：退出码 1，stderr 以 `error:` 开头并说明过大。
#[test]
fn info_oversized_file_exits_1() {
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let path = dir.path().join("huge.torrent");
    let size = btd_core::MAX_TORRENT_SIZE + 1;
    std::fs::write(&path, vec![b'x'; size]).expect("写入超大临时文件失败");
    let (code, stdout, stderr) = run(&["info", path.to_str().expect("临时路径应为 UTF-8")]);
    assert_eq!(code, Some(1), "超大文件应退出 1");
    assert!(stdout.is_empty(), "失败时 stdout 应为空：\n{stdout}");
    assert!(
        stderr.starts_with("error: ") && stderr.contains("过大"),
        "stderr 应说明文件过大，实际输出：\n{stderr}"
    );
}
