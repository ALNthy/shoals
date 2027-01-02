//! `btd` 命令行集成测试（M0 冒烟 + M1 `btd info` + M2 `btd peers` + M3 `btd probe`
//! + M4 `btd download`，见 `docs/plan.md` §6）。

use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Command;
use std::sync::{Arc, Mutex};

use btd_core::bencode::Node;
use btd_core::peer::handshake::Handshake;
use sha1::{Digest, Sha1};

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

/// `--help` 应成功退出并列出全部 6 个子命令（M31 新增 doctor）。
#[test]
fn help_lists_all_subcommands() {
    let (code, stdout, _) = run(&["--help"]);
    assert_eq!(code, Some(0), "--help 应退出 0");
    for name in ["info", "peers", "probe", "download", "doctor", "serve"] {
        assert!(
            stdout.contains(name),
            "--help 应列出子命令 {name}，实际输出：\n{stdout}"
        );
    }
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

// ---------- M2：btd peers ----------

/// 构造一个合法的最小单文件 torrent：`length` 字节（piece length 16384，1 个 piece）。
/// `trackers` 依次写入 `announce`（第一个）与 `announce-list`（其余每个单独成 tier）。
fn build_torrent(name: &str, length: i64, trackers: &[&str]) -> Vec<u8> {
    let info = Node::dict(vec![
        ("length", Node::integer(length)),
        ("name", Node::bytes(name)),
        ("piece length", Node::integer(16384)),
        ("pieces", Node::bytes(vec![0u8; 20])),
    ]);
    let mut entries: Vec<(&str, Node)> = Vec::new();
    if let Some((first, rest)) = trackers.split_first() {
        entries.push(("announce", Node::bytes(*first)));
        if !rest.is_empty() {
            let tiers = rest
                .iter()
                .map(|url| Node::list(vec![Node::bytes(*url)]))
                .collect();
            entries.push(("announce-list", Node::list(tiers)));
        }
    }
    entries.push(("info", info));
    Node::dict(entries).encode()
}

/// 把 torrent 字节写入临时目录，返回其路径字符串。
fn write_torrent(dir: &tempfile::TempDir, file_name: &str, bytes: &[u8]) -> String {
    let path = dir.path().join(file_name);
    std::fs::write(&path, bytes).expect("写入临时 torrent 失败");
    path.to_str().expect("临时路径应为 UTF-8").to_string()
}

/// 在后台线程启动返回固定状态码与响应体的 mock tracker（127.0.0.1 随机端口）。
///
/// 返回 `http://<addr>/announce` 基址与已记录请求原始 query 的共享列表。
fn spawn_mock_tracker(status: u16, body: Vec<u8>) -> (String, Arc<Mutex<Vec<String>>>) {
    let recorded: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let std_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("绑定 mock tracker 失败");
    // tokio 的 from_std 要求 listener 已处于非阻塞模式，否则 accept 会阻塞整个运行时。
    std_listener
        .set_nonblocking(true)
        .expect("设置 mock tracker 非阻塞失败");
    let addr = std_listener
        .local_addr()
        .expect("获取 mock tracker 地址失败");
    let thread_recorded = recorded.clone();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("创建 mock tracker 运行时失败");
        runtime.block_on(async move {
            let listener =
                tokio::net::TcpListener::from_std(std_listener).expect("转换 listener 失败");
            let app = axum::Router::new().route(
                "/announce",
                axum::routing::get(move |uri: axum::http::Uri| {
                    let recorded = thread_recorded.clone();
                    let body = body.clone();
                    async move {
                        if let Ok(mut guard) = recorded.lock() {
                            guard.push(uri.query().unwrap_or("").to_string());
                        }
                        let status = axum::http::StatusCode::from_u16(status)
                            .unwrap_or(axum::http::StatusCode::INTERNAL_SERVER_ERROR);
                        (status, body)
                    }
                }),
            );
            let _ = axum::serve(listener, app).await;
        });
    });
    (format!("http://{addr}/announce"), recorded)
}

/// 构造只含 `interval` 与 compact IPv4 peers 的成功响应体。
fn peers_body(interval: i64, compact: Vec<u8>) -> Vec<u8> {
    Node::dict(vec![
        ("interval", Node::integer(interval)),
        ("peers", Node::bytes(compact)),
    ])
    .encode()
}

#[test]
fn peers_mock_tracker_human_output_exits_0() {
    let body = peers_body(1800, vec![1, 2, 3, 4, 0x1F, 0x90, 5, 6, 7, 8, 0x01, 0xBB]);
    let (tracker_url, _recorded) = spawn_mock_tracker(200, body);
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let torrent = build_torrent("a.bin", 1000, &[&tracker_url]);
    let path = write_torrent(&dir, "mock.torrent", &torrent);
    let (code, stdout, stderr) = run(&["peers", &path]);
    assert_eq!(
        code,
        Some(0),
        "至少一个 tracker 成功应退出 0，stderr：\n{stderr}"
    );
    let expected = format!(
        "Tracker {tracker_url}: ok (interval 1800s, 2 peers)\nPeers (2):\n  1.2.3.4:8080\n  5.6.7.8:443\n"
    );
    assert_eq!(stdout, expected);
    assert!(stderr.is_empty(), "成功时 stderr 应为空：\n{stderr}");
}

#[test]
fn peers_json_fields_and_request_query() {
    let body = peers_body(900, vec![9, 9, 9, 9, 0, 80, 1, 2, 3, 4, 0x1F, 0x90]);
    let (tracker_base, recorded) = spawn_mock_tracker(200, body);
    let tracker_url = format!("{tracker_base}?passkey=ab%2Fcd");
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let torrent = build_torrent("a.bin", 5000, &[&tracker_url]);
    let path = write_torrent(&dir, "mock.torrent", &torrent);
    let (code, stdout, stderr) = run(&[
        "peers",
        "--json",
        "--port",
        "6882",
        "--numwant",
        "7",
        "--timeout",
        "5",
        &path,
    ]);
    assert_eq!(code, Some(0), "stderr：\n{stderr}");

    let value: serde_json::Value = serde_json::from_str(&stdout).expect("stdout 应为合法 JSON");
    assert_eq!(
        value["peers"],
        serde_json::json!(["1.2.3.4:8080", "9.9.9.9:80"])
    );
    assert_eq!(
        value["trackers"],
        serde_json::json!([{
            "url": tracker_url,
            "ok": true,
            "interval": 900,
            "peers": 2,
            "error": null,
        }])
    );

    // 断言 mock tracker 收到的原始 query：passkey 原样保留、参数齐全且无 event。
    let queries = recorded.lock().expect("锁").clone();
    assert_eq!(queries.len(), 1, "应只收到一次请求");
    let query = &queries[0];
    assert!(
        query.starts_with("passkey=ab%2Fcd&"),
        "原 query 应原样保留：{query}"
    );
    let pairs: HashMap<&str, &str> = query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .collect();
    let info_hash = pairs.get("info_hash").expect("应有 info_hash");
    assert_eq!(info_hash.len(), 60, "info_hash 应为 60 字符：{info_hash}");
    assert!(
        info_hash.starts_with('%'),
        "info_hash 应全为 %XX 编码：{info_hash}"
    );
    let peer_id = pairs.get("peer_id").expect("应有 peer_id");
    assert_eq!(peer_id.len(), 60, "peer_id 应为 60 字符：{peer_id}");
    assert_eq!(pairs.get("port"), Some(&"6882"));
    assert_eq!(pairs.get("uploaded"), Some(&"0"));
    assert_eq!(pairs.get("downloaded"), Some(&"0"));
    assert_eq!(pairs.get("left"), Some(&"5000"));
    assert_eq!(pairs.get("compact"), Some(&"1"));
    assert_eq!(pairs.get("numwant"), Some(&"7"));
    assert!(!pairs.contains_key("event"), "M2 不应发送 event：{query}");
}

#[test]
fn peers_skipped_and_failed_trackers_exit_1() {
    let failure_body = Node::dict(vec![(
        "failure reason",
        Node::bytes("torrent not registered"),
    )])
    .encode();
    let (failure_url, _recorded_failure) = spawn_mock_tracker(200, failure_body);
    let (error_url, _recorded_error) = spawn_mock_tracker(500, b"oops".to_vec());
    let udp = "udp://tracker.example:6969/announce";
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let torrent = build_torrent("a.bin", 1000, &[udp, &failure_url, &error_url]);
    let path = write_torrent(&dir, "mock.torrent", &torrent);

    let (code, stdout, stderr) = run(&["peers", &path]);
    assert_eq!(code, Some(1), "全部 tracker 失败应退出 1");
    let expected = format!(
        "Tracker {udp}: skipped (unsupported scheme)\n\
Tracker {failure_url}: failed (tracker 返回错误：torrent not registered)\n\
Tracker {error_url}: failed (tracker 返回 HTTP 状态码 500)\n\
Peers (0):\n"
    );
    assert_eq!(stdout, expected);
    assert!(
        stderr.starts_with("error: "),
        "stderr 应以 `error:` 开头：\n{stderr}"
    );
}

#[test]
fn peers_json_reports_skipped_and_one_success_exits_0() {
    let body = peers_body(1800, vec![1, 2, 3, 4, 0x1F, 0x90]);
    let (ok_url, _recorded) = spawn_mock_tracker(200, body);
    let udp = "udp://tracker.example:6969/announce";
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let torrent = build_torrent("a.bin", 1000, &[udp, &ok_url]);
    let path = write_torrent(&dir, "mock.torrent", &torrent);

    let (code, stdout, stderr) = run(&["peers", "--json", &path]);
    assert_eq!(
        code,
        Some(0),
        "至少一个 tracker 成功应退出 0，stderr：\n{stderr}"
    );
    let value: serde_json::Value = serde_json::from_str(&stdout).expect("stdout 应为合法 JSON");
    assert_eq!(value["peers"], serde_json::json!(["1.2.3.4:8080"]));
    assert_eq!(
        value["trackers"][0],
        serde_json::json!({
            "url": udp,
            "ok": false,
            "interval": null,
            "peers": 0,
            "error": "unsupported scheme",
        })
    );
    assert_eq!(
        value["trackers"][1],
        serde_json::json!({
            "url": &ok_url,
            "ok": true,
            "interval": 1800,
            "peers": 1,
            "error": null,
        })
    );
}

#[test]
fn peers_without_trackers_exits_1() {
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let torrent = build_torrent("a.bin", 1000, &[]);
    let path = write_torrent(&dir, "no-tracker.torrent", &torrent);
    let (code, stdout, stderr) = run(&["peers", &path]);
    assert_eq!(code, Some(1), "无 tracker 应退出 1");
    assert!(stdout.is_empty(), "无 tracker 时 stdout 应为空：\n{stdout}");
    assert!(
        stderr.starts_with("error: ") && stderr.contains("没有任何 tracker"),
        "stderr 应说明没有 tracker：\n{stderr}"
    );
}

#[test]
fn peers_usage_errors_exit_2() {
    let (code, _, _) = run(&["peers"]);
    assert_eq!(code, Some(2), "缺少路径参数应退出 2");
    let (code, _, _) = run(&["peers", "some.torrent", "--port", "not-a-port"]);
    assert_eq!(code, Some(2), "非法 --port 应退出 2");
}

#[test]
fn peers_nonexistent_torrent_exits_1() {
    let (code, stdout, stderr) = run(&["peers", "fixtures/not-exist.torrent"]);
    assert_eq!(code, Some(1));
    assert!(stdout.is_empty());
    assert!(stderr.starts_with("error: "), "stderr：\n{stderr}");
}

// ---------- M3：btd probe ----------

/// single-one-piece.torrent 的 info_hash 原始字节。
const SINGLE_ONE_PIECE_INFO_HASH: [u8; 20] = [
    0x1a, 0xc5, 0xc1, 0x8b, 0x7e, 0x7f, 0x33, 0x5d, 0x65, 0x23, 0x02, 0x83, 0xfa, 0x71, 0x82, 0xf8,
    0xfe, 0x1c, 0xeb, 0xa0,
];
/// dummy peer 的 peer_id。
const DUMMY_PEER_ID: [u8; 20] = [0x33; 20];

/// 拼一条原始消息帧（4 字节大端长度 + id + 负载）。
fn frame(id: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + payload.len());
    out.extend_from_slice(&((payload.len() + 1) as u32).to_be_bytes());
    out.push(id);
    out.extend_from_slice(payload);
    out
}

/// 在后台线程启动 dummy peer：接受一个连接，读取 68 字节握手后把 `response` 字节写回并关闭。
fn spawn_dummy_peer(response: Vec<u8>) -> std::net::SocketAddr {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let std_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("绑定 dummy peer 失败");
    std_listener
        .set_nonblocking(true)
        .expect("设置 dummy peer 非阻塞失败");
    let addr = std_listener.local_addr().expect("获取 dummy peer 地址失败");
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("创建 dummy peer 运行时失败");
        runtime.block_on(async move {
            let listener =
                tokio::net::TcpListener::from_std(std_listener).expect("转换 listener 失败");
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let mut handshake = [0u8; 68];
            if stream.read_exact(&mut handshake).await.is_err() {
                return;
            }
            let _ = stream.write_all(&response).await;
            let _ = stream.flush().await;
        });
    });
    addr
}

#[test]
fn probe_without_torrent_exits_2() {
    let (code, _, _) = run(&["probe", "127.0.0.1:1"]);
    assert_eq!(code, Some(2), "缺少 --torrent 应退出 2");
}

#[test]
fn probe_connection_refused_exits_1() {
    // 绑定后立即释放，得到一个本地未监听端口。
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("绑定失败");
    let addr = listener.local_addr().expect("获取地址失败");
    drop(listener);

    let torrent = fixture("single-one-piece.torrent");
    let addr_text = addr.to_string();
    let (code, stdout, stderr) = run(&[
        "probe",
        &addr_text,
        "--torrent",
        torrent.to_str().expect("夹具路径应为 UTF-8"),
        "--timeout",
        "2",
    ]);
    assert_eq!(code, Some(1), "连接被拒应退出 1");
    assert!(stdout.is_empty(), "失败时 stdout 应为空：\n{stdout}");
    assert!(
        stderr.starts_with("error: "),
        "stderr 应以 `error:` 开头：\n{stderr}"
    );
}

#[test]
fn probe_human_output_matches_snapshot() {
    // 对端握手：reserved 声明 ext(0x10) + dht(0x01) + fast(0x04)。
    let mut handshake = Handshake::new(SINGLE_ONE_PIECE_INFO_HASH, DUMMY_PEER_ID);
    handshake.reserved = [0, 0, 0, 0, 0, 0x10, 0, 0x05];
    let mut response = handshake.encode().to_vec();
    response.extend_from_slice(&frame(4, &0u32.to_be_bytes())); // have 0
    response.extend_from_slice(&frame(5, &[0x80])); // bitfield: 1 个 piece 已拥有
    let addr = spawn_dummy_peer(response);

    let torrent = fixture("single-one-piece.torrent");
    let addr_text = addr.to_string();
    let (code, stdout, stderr) = run(&[
        "probe",
        &addr_text,
        "--torrent",
        torrent.to_str().expect("夹具路径应为 UTF-8"),
        "--timeout",
        "2",
        "--wait",
        "1",
    ]);
    assert_eq!(code, Some(0), "握手成功应退出 0，stderr：\n{stderr}");
    let expected = format!(
        "Connected: {addr}\n\
Peer ID: {}\n\
Reserved: 0000000000100005\n\
Extensions: ext=yes dht=yes fast=yes\n\
Pieces: 1/1\n\
Have: 0\n",
        "33".repeat(20)
    );
    assert_eq!(stdout, expected);
    assert!(stderr.is_empty(), "成功时 stderr 应为空：\n{stderr}");
}

#[test]
fn probe_without_bitfield_matches_snapshot() {
    // 对端发完握手就关闭连接。
    let handshake = Handshake::new(SINGLE_ONE_PIECE_INFO_HASH, DUMMY_PEER_ID);
    let addr = spawn_dummy_peer(handshake.encode().to_vec());

    let torrent = fixture("single-one-piece.torrent");
    let addr_text = addr.to_string();
    let (code, stdout, stderr) = run(&[
        "probe",
        &addr_text,
        "--torrent",
        torrent.to_str().expect("夹具路径应为 UTF-8"),
        "--timeout",
        "2",
        "--wait",
        "1",
    ]);
    assert_eq!(
        code,
        Some(0),
        "握手成功但无 bitfield 仍应退出 0，stderr：\n{stderr}"
    );
    let expected = format!(
        "Connected: {addr}\n\
Peer ID: {}\n\
Reserved: 0000000000000000\n\
Extensions: ext=no dht=no fast=no\n\
Pieces: unknown (no bitfield received)\n\
Have: <none>\n",
        "33".repeat(20)
    );
    assert_eq!(stdout, expected);
}

// ---------- M4：btd download ----------

/// 生成确定性源数据（与 fixturegen 相同公式）。
fn sample_data(len: usize) -> Vec<u8> {
    (0..len)
        .map(|index| ((index as u64 * 31 + 7) % 256) as u8)
        .collect()
}

/// 构造带真实 piece 哈希的单文件 torrent（info.name = <name>，无 tracker）。
fn build_real_torrent(name: &str, data: &[u8], piece_length: u32) -> Vec<u8> {
    let pieces: Vec<u8> = data
        .chunks(piece_length as usize)
        .flat_map(|chunk| <[u8; 20]>::from(Sha1::digest(chunk)))
        .collect();
    let info = Node::dict(vec![
        ("length", Node::integer(data.len() as i64)),
        ("name", Node::bytes(name)),
        ("piece length", Node::integer(i64::from(piece_length))),
        ("pieces", Node::bytes(pieces)),
    ]);
    Node::dict(vec![("info", info)]).encode()
}

/// 在后台线程启动做种 mock：握手后响应 interested=unchoke、request=真实数据块，并发送全 1 bitfield。
fn spawn_seeder(
    info_hash: [u8; 20],
    piece_count: u32,
    data: Vec<u8>,
    piece_length: u32,
) -> std::net::SocketAddr {
    use btd_core::peer::bitfield::Bitfield;
    use btd_core::peer::message::{self, Message};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let std_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("绑定 seeder 失败");
    std_listener
        .set_nonblocking(true)
        .expect("设置 seeder 非阻塞失败");
    let addr = std_listener.local_addr().expect("获取 seeder 地址失败");
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("创建 seeder 运行时失败");
        runtime.block_on(async move {
            let listener =
                tokio::net::TcpListener::from_std(std_listener).expect("转换 listener 失败");
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let mut handshake = [0u8; 68];
            if stream.read_exact(&mut handshake).await.is_err() {
                return;
            }
            let own = Handshake::new(info_hash, [0x55; 20]).encode();
            if stream.write_all(&own).await.is_err() {
                return;
            }
            // 全部 piece 拥有的 bitfield。
            let byte_len = Bitfield::byte_len(piece_count);
            let mut bits = vec![0xFFu8; byte_len];
            if piece_count % 8 != 0 {
                bits[byte_len - 1] = 0xFFu8 << (8 - piece_count % 8);
            }
            if message::write_message(&mut stream, &Message::Bitfield(bits))
                .await
                .is_err()
            {
                return;
            }
            loop {
                let Ok(msg) = message::read_message(&mut stream).await else {
                    break;
                };
                match msg {
                    Message::Interested => {
                        if message::write_message(&mut stream, &Message::Unchoke)
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Message::Request {
                        index,
                        begin,
                        length,
                    } => {
                        let start = index as usize * piece_length as usize + begin as usize;
                        let end = (start + length as usize).min(data.len());
                        let block = data
                            .get(start..end)
                            .map(|slice| slice.to_vec())
                            .unwrap_or_default();
                        let piece_message = Message::Piece {
                            index,
                            begin,
                            block,
                        };
                        if message::write_message(&mut stream, &piece_message)
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    _ => {}
                }
            }
        });
    });
    addr
}

/// 在后台线程启动一个「接受连接后立刻关闭」的对端：用于制造握手阶段失败。
fn spawn_closing_peer() -> std::net::SocketAddr {
    let std_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("绑定失败");
    std_listener.set_nonblocking(true).expect("设置非阻塞失败");
    let addr = std_listener.local_addr().expect("获取地址失败");
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("创建运行时失败");
        runtime.block_on(async move {
            let listener =
                tokio::net::TcpListener::from_std(std_listener).expect("转换 listener 失败");
            // 每次接受连接后立即关闭：让引擎的连接失败退避重试都能快速失败。
            loop {
                if listener.accept().await.is_err() {
                    break;
                }
            }
        });
    });
    addr
}

#[test]
fn download_from_mock_peer_writes_identical_file() {
    let data = sample_data(40000);
    let torrent_bytes = build_real_torrent("sample.bin", &data, 16384);
    let meta = btd_core::metainfo::from_bytes(&torrent_bytes).expect("生成的 torrent 应合法");
    let addr = spawn_seeder(
        meta.info_hash,
        meta.piece_count,
        data.clone(),
        meta.piece_length,
    );
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let torrent_path = write_torrent(&dir, "sample.torrent", &torrent_bytes);
    // 不存在的嵌套输出目录应自动创建。
    let out_dir = dir.path().join("out").join("nested");
    let out_text = out_dir.to_str().expect("路径应为 UTF-8");
    let peer_text = addr.to_string();
    let (code, stdout, stderr) = run(&[
        "download",
        &torrent_path,
        "--out",
        out_text,
        "--port",
        "0",
        "--peer",
        &peer_text,
    ]);
    assert_eq!(code, Some(0), "下载应成功退出，stderr：\n{stderr}");
    assert_eq!(
        std::fs::read(out_dir.join("sample.bin")).expect("应生成 sample.bin"),
        data
    );
    // 成功时 stdout 只有一行结果；stderr 可能包含 tracing 日志/进度，不做断言。
    let expected = format!("Downloaded sample.bin (40000 bytes, 3 pieces) to {out_text}\n");
    assert_eq!(stdout, expected);
    let _ = stderr;
}

#[test]
fn download_falls_back_to_next_peer_candidate() {
    let data = sample_data(1000);
    let torrent_bytes = build_real_torrent("small.bin", &data, 16384);
    let meta = btd_core::metainfo::from_bytes(&torrent_bytes).expect("生成的 torrent 应合法");
    let bad = spawn_closing_peer();
    let good = spawn_seeder(
        meta.info_hash,
        meta.piece_count,
        data.clone(),
        meta.piece_length,
    );
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let torrent_path = write_torrent(&dir, "small.torrent", &torrent_bytes);
    let out_dir = dir.path().join("out");
    let out_text = out_dir.to_str().expect("路径应为 UTF-8");
    let bad_text = bad.to_string();
    let good_text = good.to_string();
    let (code, stdout, stderr) = run(&[
        "download",
        &torrent_path,
        "--out",
        out_text,
        "--port",
        "0",
        "--peer",
        &bad_text,
        "--peer",
        &good_text,
    ]);
    assert_eq!(
        code,
        Some(0),
        "第一个候选失败后应回退到第二个，stderr：\n{stderr}"
    );
    assert_eq!(
        std::fs::read(out_dir.join("small.bin")).expect("应生成 small.bin"),
        data
    );
    assert!(
        stdout.starts_with("Downloaded small.bin (1000 bytes, 1 pieces)"),
        "stdout：\n{stdout}"
    );
}

#[test]
fn download_handshake_failure_exits_1() {
    let data = sample_data(1000);
    let torrent_bytes = build_real_torrent("small.bin", &data, 16384);
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let torrent_path = write_torrent(&dir, "small.torrent", &torrent_bytes);
    let out_dir = dir.path().join("out");
    let out_text = out_dir.to_str().expect("路径应为 UTF-8");
    let bad_text = spawn_closing_peer().to_string();
    let (code, _, stderr) = run(&[
        "download",
        &torrent_path,
        "--out",
        out_text,
        "--port",
        "0",
        "--peer",
        &bad_text,
    ]);
    assert_eq!(code, Some(1), "对端握手失败应退出 1");
    // stderr 还包含 tracing 日志与进度行：错误行以 `error: ` 开头。
    assert!(
        stderr.lines().any(|line| line.starts_with("error: ")),
        "stderr 应包含以 `error:` 开头的错误行：\n{stderr}"
    );
}

#[test]
fn download_usage_errors_exit_2() {
    // 缺少 --out。
    let (code, _, _) = run(&["download", "some.torrent", "--peer", "127.0.0.1:1"]);
    assert_eq!(code, Some(2));
    // 缺少 torrent 路径。
    let (code, _, _) = run(&["download", "--out", "out", "--peer", "127.0.0.1:1"]);
    assert_eq!(code, Some(2));
    // 非法 peer 地址。
    let (code, _, _) = run(&[
        "download",
        "some.torrent",
        "--out",
        "out",
        "--peer",
        "not-an-addr",
    ]);
    assert_eq!(code, Some(2));
}

#[test]
fn download_resumes_existing_data() {
    let data = sample_data(40000); // 3 个 piece
    let torrent_bytes = build_real_torrent("resume.bin", &data, 16384);
    let meta = btd_core::metainfo::from_bytes(&torrent_bytes).expect("生成的 torrent 应合法");
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let torrent_path = write_torrent(&dir, "resume.torrent", &torrent_bytes);
    let out_dir = dir.path().join("out");
    std::fs::create_dir_all(&out_dir).expect("创建输出目录失败");
    // 预置：piece 0 与 2 正确，piece 1 损坏 → 启动重校验后只下载 piece 1。
    let mut partial = data.clone();
    partial[16384] ^= 0xFF;
    std::fs::write(out_dir.join("resume.bin"), &partial).expect("写入预置文件失败");
    let addr = spawn_seeder(
        meta.info_hash,
        meta.piece_count,
        data.clone(),
        meta.piece_length,
    );
    let out_text = out_dir.to_str().expect("路径应为 UTF-8");
    let peer_text = addr.to_string();
    let (code, _stdout, stderr) = run(&[
        "download",
        &torrent_path,
        "--out",
        out_text,
        "--port",
        "0",
        "--peer",
        &peer_text,
    ]);
    assert_eq!(code, Some(0), "续传应成功，stderr：\n{stderr}");
    assert_eq!(
        std::fs::read(out_dir.join("resume.bin")).expect("读回文件失败"),
        data
    );
}

// ---------- M6：btd serve ----------

/// 通过原始 TCP 发一个 HTTP/1.1 GET（`Connection: close`），返回 `(状态码, 完整响应文本)`。
fn http_get(addr: &str, path: &str) -> (u16, String) {
    use std::io::{Read, Write};
    use std::time::Duration;

    let mut stream = std::net::TcpStream::connect(addr).expect("连接失败");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("设置读超时失败");
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .expect("设置写超时失败");
    let request = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).expect("写请求失败");
    let mut response = String::new();
    stream.read_to_string(&mut response).expect("读响应失败");
    let status = response
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or(0);
    (status, response)
}

#[test]
fn serve_without_out_exits_2() {
    let (code, _, _) = run(&["serve"]);
    assert_eq!(code, Some(2), "serve 缺少 --out 应退出 2");
}

#[test]
fn download_help_lists_sequential() {
    let (code, stdout, _) = run(&["download", "--help"]);
    assert_eq!(code, Some(0), "download --help 应退出 0");
    assert!(
        stdout.contains("--sequential"),
        "download --help 应列出 --sequential：\n{stdout}"
    );
}

#[test]
fn download_help_lists_tracker_flag() {
    let (code, stdout, _) = run(&["download", "--help"]);
    assert_eq!(code, Some(0), "download --help 应退出 0");
    assert!(
        stdout.contains("--tracker"),
        "download --help 应列出 --tracker：\n{stdout}"
    );
}

#[test]
fn download_help_lists_rate_limit_flags() {
    let (code, stdout, _) = run(&["download", "--help"]);
    assert_eq!(code, Some(0), "download --help 应退出 0");
    for flag in [
        "--max-down",
        "--max-up",
        "--ipv4-only",
        "--announce-ip",
        "--announce-port",
        "--lsd",
        "--portmap",
        "--portmap-gateway",
        "--socks5",
        "--socks5-user",
        "--socks5-password",
        "--encrypt",
        "--utp",
        "--utp-port",
    ] {
        assert!(
            stdout.contains(flag),
            "download --help 应列出 {flag}：\n{stdout}"
        );
    }
}

#[test]
fn serve_help_lists_rate_limit_flags() {
    let (code, stdout, _) = run(&["serve", "--help"]);
    assert_eq!(code, Some(0), "serve --help 应退出 0");
    for flag in [
        "--max-down",
        "--max-up",
        "--max-active-downloads",
        "--max-active-seeds",
        "--ipv4-only",
        "--announce-ip",
        "--announce-port",
        "--socks5",
        "--socks5-user",
        "--socks5-password",
        "--encrypt",
    ] {
        assert!(
            stdout.contains(flag),
            "serve --help 应列出 {flag}：\n{stdout}"
        );
    }
}

#[test]
fn serve_help_lists_no_seed() {
    let (code, stdout, _) = run(&["serve", "--help"]);
    assert_eq!(code, Some(0), "serve --help 应退出 0");
    assert!(
        stdout.contains("--no-seed"),
        "serve --help 应列出 --no-seed：\n{stdout}"
    );
}

#[test]
fn serve_cli_prints_port_and_serves_api_and_static() {
    use std::io::{BufRead, BufReader};
    use std::process::Stdio;
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    let dir = tempfile::tempdir().expect("创建临时目录失败");
    // 工作目录下的 web/dist 作为静态资源目录。
    let dist = dir.path().join("web").join("dist");
    std::fs::create_dir_all(&dist).expect("创建 web/dist 失败");
    std::fs::write(dist.join("index.html"), "<html>shoals-ok</html>")
        .expect("写入 index.html 失败");
    let out_dir = dir.path().join("downloads");

    let mut child = Command::new(env!("CARGO_BIN_EXE_btd"))
        .args([
            "serve",
            "--port",
            "0",
            "--listen-port",
            "0",
            "--out",
            out_dir.to_str().expect("路径应为 UTF-8"),
        ])
        .current_dir(dir.path())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("启动 btd serve 失败");

    // 等待 stderr 出现 "listening on http://127.0.0.1:<port>"（--port 0 由系统分配）。
    let stderr = child.stderr.take().expect("应捕获 stderr");
    let (line_tx, line_rx) = mpsc::channel::<String>();
    std::thread::spawn(move || {
        let reader = BufReader::new(stderr);
        for line in reader.lines().map_while(Result::ok) {
            if line_tx.send(line).is_err() {
                break;
            }
        }
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut addr = None;
    while Instant::now() < deadline {
        match line_rx.recv_timeout(Duration::from_millis(200)) {
            Ok(line) => {
                if let Some(found) = line.trim().strip_prefix("listening on http://") {
                    addr = Some(found.to_string());
                    break;
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    let addr = addr.expect("未在 10 秒内看到 listening 行");

    // API 可用。
    let (status, body) = http_get(&addr, "/api/v1/session");
    assert_eq!(status, 200, "会话接口应返回 200：{body}");
    assert!(body.contains("\"version\""), "会话响应应含 version：{body}");
    let (status, body) = http_get(&addr, "/api/v1/torrents");
    assert_eq!(status, 200, "列表接口应返回 200：{body}");
    assert!(body.contains("[]"), "初始列表应为空数组：{body}");

    // 静态资源可用（web/dist/index.html）。
    let (status, body) = http_get(&addr, "/");
    assert_eq!(status, 200, "静态首页应返回 200：{body}");
    assert!(body.contains("<html>shoals-ok</html>"), "body：{body}");

    let _ = child.kill();
    let _ = child.wait();
}

#[test]
fn download_seed_mode_listens_on_ephemeral_port() {
    use std::io::{BufRead, BufReader};
    use std::process::Stdio;
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    let data = sample_data(1000);
    let torrent_bytes = build_real_torrent("seed.bin", &data, 16384);
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let out_dir = dir.path().join("out");
    std::fs::create_dir_all(&out_dir).expect("创建输出目录失败");
    // 预置完整数据 → 启动后校验为完整并直接进入做种。
    std::fs::write(out_dir.join("seed.bin"), &data).expect("写入预置文件失败");
    let torrent_path = write_torrent(&dir, "seed.torrent", &torrent_bytes);

    let mut child = Command::new(env!("CARGO_BIN_EXE_btd"))
        .args([
            "download",
            &torrent_path,
            "--out",
            out_dir.to_str().expect("路径应为 UTF-8"),
            "--port",
            "0",
            "--seed",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("启动 btd download --seed 失败");

    // 从 stderr 日志中解析实际监听端口（--port 0 由系统分配）。
    let stderr = child.stderr.take().expect("应捕获 stderr");
    let (line_tx, line_rx) = mpsc::channel::<String>();
    std::thread::spawn(move || {
        let reader = BufReader::new(stderr);
        for line in reader.lines().map_while(Result::ok) {
            if line_tx.send(line).is_err() {
                break;
            }
        }
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut port: Option<u16> = None;
    while Instant::now() < deadline && port.is_none() {
        match line_rx.recv_timeout(Duration::from_millis(200)) {
            Ok(line) => {
                if let Some(pos) = line.find("port=") {
                    let digits: String = line[pos + 5..]
                        .chars()
                        .take_while(|c| c.is_ascii_digit())
                        .collect();
                    if let Ok(value) = digits.parse::<u16>() {
                        port = Some(value);
                    }
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    let port = port.expect("未在 10 秒内从日志中看到监听端口（port=<n>）");
    // 做种端口可连接。
    std::net::TcpStream::connect(("127.0.0.1", port)).expect("做种端口应可连接");
    let _ = child.kill();
    let _ = child.wait();
}

// ---------- M9：magnet（BEP 9/10） ----------

/// 处理 mock magnet peer 的一次连接：标准握手（声明扩展）→ 扩展握手 → 响应 ut_metadata 请求；
/// 之后按普通做种响应 interested / request。
async fn handle_magnet_connection(
    mut stream: tokio::net::TcpStream,
    info_hash: [u8; 20],
    info_bytes: Vec<u8>,
    data: Vec<u8>,
    piece_length: u32,
    piece_count: u32,
) {
    use btd_core::magnet::{
        OUR_UT_METADATA_ID, UtMetadataMessage, build_extension_handshake, encode_ut_metadata_data,
        parse_extension_handshake, parse_ut_metadata,
    };
    use btd_core::peer::bitfield::Bitfield;
    use btd_core::peer::message::{self, Message};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut client_handshake = [0u8; 68];
    if stream.read_exact(&mut client_handshake).await.is_err() {
        return;
    }
    let mut own = Handshake::new(info_hash, [0x55; 20]);
    own.reserved[5] |= 0x10;
    if stream.write_all(&own.encode()).await.is_err() {
        return;
    }
    let ext_payload = build_extension_handshake(Some(info_bytes.len()));
    if message::write_message(
        &mut stream,
        &Message::Extended {
            id: 0,
            payload: ext_payload,
        },
    )
    .await
    .is_err()
    {
        return;
    }
    let byte_len = Bitfield::byte_len(piece_count);
    let mut bits = vec![0xFFu8; byte_len];
    if piece_count % 8 != 0 {
        bits[byte_len - 1] = 0xFFu8 << (8 - piece_count % 8);
    }
    if message::write_message(&mut stream, &Message::Bitfield(bits))
        .await
        .is_err()
    {
        return;
    }
    // 客户端在扩展握手中声明接收 ut_metadata 的 id（默认 1）。
    let mut client_ut_metadata_id = OUR_UT_METADATA_ID;
    loop {
        let Ok(msg) = message::read_message(&mut stream).await else {
            break;
        };
        match msg {
            Message::Extended { id: 0, payload } => {
                if let Ok(parsed) = parse_extension_handshake(&payload) {
                    if let Some(their_id) = parsed.ut_metadata_id {
                        client_ut_metadata_id = their_id;
                    }
                }
            }
            Message::Extended { id, payload } if id == OUR_UT_METADATA_ID => {
                if let Ok(UtMetadataMessage::Request { piece }) = parse_ut_metadata(&payload) {
                    let start = piece as usize * 16384;
                    if start >= info_bytes.len() {
                        continue;
                    }
                    let end = (start + 16384).min(info_bytes.len());
                    let response =
                        encode_ut_metadata_data(piece, info_bytes.len(), &info_bytes[start..end]);
                    let msg = Message::Extended {
                        id: client_ut_metadata_id,
                        payload: response,
                    };
                    if message::write_message(&mut stream, &msg).await.is_err() {
                        return;
                    }
                }
            }
            Message::Interested => {
                if message::write_message(&mut stream, &Message::Unchoke)
                    .await
                    .is_err()
                {
                    return;
                }
            }
            Message::Request {
                index,
                begin,
                length,
            } => {
                let start = index as usize * piece_length as usize + begin as usize;
                let end = (start + length as usize).min(data.len());
                let block = data
                    .get(start..end)
                    .map(|slice| slice.to_vec())
                    .unwrap_or_default();
                let piece = Message::Piece {
                    index,
                    begin,
                    block,
                };
                if message::write_message(&mut stream, &piece).await.is_err() {
                    return;
                }
            }
            _ => {}
        }
    }
}

/// 在后台线程启动 mock magnet peer：可接受多次连接（元数据连接 + 下载连接）。
fn spawn_magnet_seeder(
    info_hash: [u8; 20],
    info_bytes: Vec<u8>,
    data: Vec<u8>,
    piece_length: u32,
    piece_count: u32,
) -> std::net::SocketAddr {
    let std_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("绑定失败");
    std_listener.set_nonblocking(true).expect("设置非阻塞失败");
    let addr = std_listener.local_addr().expect("获取地址失败");
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("创建运行时失败");
        runtime.block_on(async move {
            let listener =
                tokio::net::TcpListener::from_std(std_listener).expect("转换 listener 失败");
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                handle_magnet_connection(
                    stream,
                    info_hash,
                    info_bytes.clone(),
                    data.clone(),
                    piece_length,
                    piece_count,
                )
                .await;
            }
        });
    });
    addr
}

#[test]
fn download_magnet_fetches_metadata_downloads_and_saves_torrent() {
    let data = sample_data(40000); // 3 个 piece（16384、16384、7232）
    let info_bytes = {
        let pieces: Vec<u8> = data
            .chunks(16384)
            .flat_map(|chunk| <[u8; 20]>::from(Sha1::digest(chunk)))
            .collect();
        Node::dict(vec![
            ("length", Node::integer(data.len() as i64)),
            ("name", Node::bytes("mag.bin")),
            ("piece length", Node::integer(16384)),
            ("pieces", Node::bytes(pieces)),
        ])
        .encode()
    };
    let info_hash: [u8; 20] = Sha1::digest(&info_bytes).into();
    let mut hex_hash = String::new();
    for byte in info_hash {
        hex_hash.push_str(&format!("{byte:02x}"));
    }
    let addr = spawn_magnet_seeder(info_hash, info_bytes, data.clone(), 16384, 3);
    let magnet = format!("magnet:?xt=urn:btih:{hex_hash}&dn=mag.bin");

    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let out_dir = dir.path().join("out");
    let out_text = out_dir.to_str().expect("路径应为 UTF-8");
    let peer_text = addr.to_string();
    let (code, stdout, stderr) = run(&[
        "download", &magnet, "--out", out_text, "--peer", &peer_text, "--port", "0",
    ]);
    assert_eq!(code, Some(0), "magnet 下载应成功，stderr：\n{stderr}");
    assert_eq!(
        std::fs::read(out_dir.join("mag.bin")).expect("应生成 mag.bin"),
        data
    );
    let expected = format!("Downloaded mag.bin (40000 bytes, 3 pieces) to {out_text}\n");
    assert_eq!(stdout, expected);

    // 从 magnet 重建并保存的 .torrent 可被解析，且 info_hash 一致。
    let saved = std::fs::read(out_dir.join("mag.bin.torrent")).expect("应保存 .torrent");
    let meta = btd_core::metainfo::from_bytes(&saved).expect("保存的 torrent 应合法");
    assert_eq!(meta.info_hash, info_hash);
    assert_eq!(meta.name, "mag.bin");
    assert_eq!(meta.total_length, 40000);
    assert_eq!(meta.piece_count, 3);
}

#[test]
fn download_invalid_magnet_exits_1_with_error() {
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let out_text = dir.path().to_str().expect("路径应为 UTF-8");
    let (code, stdout, stderr) = run(&["download", "magnet:?dn=no-hash", "--out", out_text]);
    assert_eq!(code, Some(1), "非法 magnet 应退出 1");
    assert!(stdout.is_empty(), "失败时 stdout 应为空：\n{stdout}");
    assert!(
        stderr.lines().any(|line| line.starts_with("error: ")),
        "stderr 应包含 error: 行：\n{stderr}"
    );
}

// ---------- M10：DHT（BEP 5）/ UDP tracker（BEP 15）/ PEX（BEP 11） ----------

#[test]
fn download_two_processes_interoperate_via_dht_only() {
    use std::io::{BufRead, BufReader};
    use std::process::Stdio;
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    let data = sample_data(40000); // 3 个 piece
    let torrent_bytes = build_real_torrent("dht.bin", &data, 16384);
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let seed_dir = dir.path().join("seed");
    let leech_dir = dir.path().join("leech");
    std::fs::create_dir_all(&seed_dir).expect("创建种子目录失败");
    // 预置完整数据：A 启动后直接进入做种。
    std::fs::write(seed_dir.join("dht.bin"), &data).expect("写入预置文件失败");
    let torrent_path = write_torrent(&dir, "dht.torrent", &torrent_bytes);

    // A：做种 + DHT（随机 BT 端口与随机 DHT 端口）。
    let mut child_a = Command::new(env!("CARGO_BIN_EXE_btd"))
        .args([
            "download",
            &torrent_path,
            "--out",
            seed_dir.to_str().expect("路径应为 UTF-8"),
            "--port",
            "0",
            "--seed",
            "--dht-port",
            "0",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("启动做种进程失败");

    // 从 stderr 日志中解析 DHT 实际监听端口（--dht-port 0 由系统分配）。
    let stderr = child_a.stderr.take().expect("应捕获 stderr");
    let (line_tx, line_rx) = mpsc::channel::<String>();
    std::thread::spawn(move || {
        let reader = BufReader::new(stderr);
        for line in reader.lines().map_while(Result::ok) {
            if line_tx.send(line).is_err() {
                break;
            }
        }
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut dht_port: Option<u16> = None;
    while Instant::now() < deadline && dht_port.is_none() {
        match line_rx.recv_timeout(Duration::from_millis(200)) {
            Ok(line) => {
                if let Some(pos) = line.find("dht_port=") {
                    let digits: String = line[pos + 9..]
                        .chars()
                        .take_while(|c| c.is_ascii_digit())
                        .collect();
                    if let Ok(value) = digits.parse::<u16>() {
                        dht_port = Some(value);
                    }
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    let dht_port = dht_port.expect("未在 10 秒内从日志中看到 DHT 端口（dht_port=<n>）");
    // 等 A 完成首次 DHT 本地登记（否则 B 的首轮 get_peers 可能查不到）。
    std::thread::sleep(Duration::from_millis(200));

    // B：空目录、无 --peer、无 tracker，仅 --dht-bootstrap 指向 A 的 DHT 端口。
    let output_b = Command::new(env!("CARGO_BIN_EXE_btd"))
        .args([
            "download",
            &torrent_path,
            "--out",
            leech_dir.to_str().expect("路径应为 UTF-8"),
            "--port",
            "0",
            "--dht-bootstrap",
            &format!("127.0.0.1:{dht_port}"),
        ])
        .output()
        .expect("运行下载进程失败");
    let _ = child_a.kill();
    let _ = child_a.wait();
    assert!(
        output_b.status.success(),
        "B 应仅靠 DHT 完成下载：status={:?}\nstdout={}\nstderr={}",
        output_b.status,
        String::from_utf8_lossy(&output_b.stdout),
        String::from_utf8_lossy(&output_b.stderr)
    );
    assert_eq!(
        std::fs::read(leech_dir.join("dht.bin")).expect("读回下载文件失败"),
        data
    );
}

#[test]
fn socks5_credentials_require_pair() {
    let (code, _, stderr) = run(&[
        "download",
        "missing.torrent",
        "--socks5",
        "127.0.0.1:1080",
        "--socks5-user",
        "u",
    ]);
    assert_eq!(
        code,
        Some(2),
        "缺少 --socks5-password 应为用法错误：{stderr}"
    );
    assert!(stderr.contains("--socks5-password"), "{stderr}");

    let (code, _, stderr) = run(&["serve", "--socks5-user", "u"]);
    assert_eq!(
        code,
        Some(2),
        "未给 --socks5 时凭据参数应为用法错误：{stderr}"
    );
    assert!(stderr.contains("--socks5"), "{stderr}");
}

// ---------- M23：BEP 52 v2 / hybrid ----------

/// 构造单文件 v2 / hybrid torrent（真实数据与 merkle piece layer）。
fn build_v2_torrent(
    name: &str,
    data: &[u8],
    piece_length: u32,
    hybrid: bool,
    corrupt_layer: bool,
) -> Vec<u8> {
    let root = btd_core::v2::file_root(data).expect("root");
    let layer = if data.len() as u64 > u64::from(piece_length) {
        btd_core::v2::piece_layer(data, piece_length)
    } else {
        Vec::new()
    };
    let leaf = Node::dict(vec![(
        "",
        Node::dict(vec![
            ("length", Node::integer(data.len() as i64)),
            ("pieces root", Node::bytes(root.to_vec())),
        ]),
    )]);
    let mut info_entries: Vec<(&str, Node)> = vec![
        ("file tree", Node::dict(vec![(name.to_string(), leaf)])),
        ("meta version", Node::integer(2)),
        ("name", Node::bytes(name)),
        ("piece length", Node::integer(i64::from(piece_length))),
    ];
    if hybrid {
        let pieces: Vec<u8> = data
            .chunks(piece_length as usize)
            .flat_map(|chunk| <[u8; 20]>::from(Sha1::digest(chunk)))
            .collect();
        info_entries.push(("length", Node::integer(data.len() as i64)));
        info_entries.push(("pieces", Node::bytes(pieces)));
    }
    let mut layer_bytes = Vec::with_capacity(layer.len() * 32);
    for hash in &layer {
        layer_bytes.extend_from_slice(hash);
    }
    if corrupt_layer && !layer_bytes.is_empty() {
        layer_bytes[0] ^= 0xFF;
    }
    let layer_entries: Vec<(Vec<u8>, Node)> = if layer.is_empty() {
        Vec::new()
    } else {
        vec![(root.to_vec(), Node::bytes(layer_bytes))]
    };
    Node::dict(vec![
        ("info", Node::dict(info_entries)),
        ("piece layers", Node::dict(layer_entries)),
    ])
    .encode()
}

#[test]
fn download_v2_and_hybrid_torrents_from_peer() {
    for hybrid in [false, true] {
        let data = sample_data(40000);
        let torrent = build_v2_torrent("v.bin", &data, 16384, hybrid, false);
        let meta = btd_core::metainfo::from_bytes(&torrent).expect("生成的 torrent 应合法");
        assert_eq!(
            meta.version,
            if hybrid {
                btd_core::metainfo::TorrentVersion::Hybrid
            } else {
                btd_core::metainfo::TorrentVersion::V2
            }
        );
        assert_eq!(meta.piece_count, 3);
        let addr = spawn_seeder(meta.info_hash, meta.piece_count, data.clone(), 16384);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let torrent_path = write_torrent(&dir, "v.torrent", &torrent);
        let out_dir = dir.path().join("out");
        let out_text = out_dir.to_str().expect("路径应为 UTF-8");
        let peer_text = addr.to_string();
        let (code, stdout, stderr) = run(&[
            "download",
            torrent_path.as_str(),
            "--out",
            out_text,
            "--peer",
            &peer_text,
            "--port",
            "0",
        ]);
        assert_eq!(
            code,
            Some(0),
            "hybrid={hybrid} 下载应成功，stderr：\n{stderr}"
        );
        assert_eq!(
            std::fs::read(out_dir.join("v.bin")).expect("应生成 v.bin"),
            data
        );
        assert_eq!(
            stdout,
            format!("Downloaded v.bin (40000 bytes, 3 pieces) to {out_text}\n"),
            "hybrid={hybrid}"
        );
    }
}

#[test]
fn info_rejects_v2_torrent_with_wrong_merkle_root() {
    let data = sample_data(40000);
    let torrent = build_v2_torrent("bad.bin", &data, 16384, false, true);
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let torrent_path = write_torrent(&dir, "bad.torrent", &torrent);
    let (code, stdout, stderr) = run(&["info", torrent_path.as_str()]);
    assert_eq!(code, Some(1), "merkle root 错误的 torrent 应退出 1");
    assert!(stdout.is_empty(), "失败时 stdout 应为空：\n{stdout}");
    assert!(
        stderr.starts_with("error: "),
        "stderr 应以 error: 开头：\n{stderr}"
    );
    assert!(
        stderr.contains("merkle root"),
        "错误信息应指出 merkle root：\n{stderr}"
    );
}

// ---------- M24：MSE/PE 加密 ----------

/// 启动要求 MSE/RC4 的 mock 做种端（支持多次连接，RC4 加密消息流）。
fn spawn_mse_seeder(
    info_hash: [u8; 20],
    piece_count: u32,
    data: Vec<u8>,
    piece_length: u32,
) -> std::net::SocketAddr {
    use btd_core::peer::bitfield::Bitfield;
    use btd_core::peer::message::{self, Message};

    let std_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("绑定 MSE seeder 失败");
    std_listener
        .set_nonblocking(true)
        .expect("设置 MSE seeder 非阻塞失败");
    let addr = std_listener.local_addr().expect("获取 seeder 地址失败");
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("创建 seeder 运行时失败");
        runtime.block_on(async move {
            let listener =
                tokio::net::TcpListener::from_std(std_listener).expect("转换 listener 失败");
            let data = Arc::new(data);
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let peer_id = [0x55u8; 20];
                let own = Handshake::new(info_hash, peer_id).encode();
                let Ok(negotiated) =
                    btd_core::mse::accept(&mut stream, &info_hash, &own, &peer_id, &[]).await
                else {
                    // 明文尝试等非 MSE 连接：直接断开。
                    continue;
                };
                let data = Arc::clone(&data);
                tokio::spawn(async move {
                    let (read_half, write_half) = stream.into_split();
                    let mut reader = btd_core::mse::Rc4Reader::new(
                        read_half,
                        negotiated.recv,
                        negotiated.leftover,
                    );
                    let mut writer = btd_core::mse::Rc4Writer::new(write_half, negotiated.send);
                    let byte_len = Bitfield::byte_len(piece_count);
                    let mut bits = vec![0xFFu8; byte_len];
                    if piece_count % 8 != 0 {
                        bits[byte_len - 1] = 0xFFu8 << (8 - piece_count % 8);
                    }
                    if message::write_message(&mut writer, &Message::Bitfield(bits))
                        .await
                        .is_err()
                    {
                        return;
                    }
                    loop {
                        let Ok(msg) = message::read_message(&mut reader).await else {
                            break;
                        };
                        match msg {
                            Message::Interested => {
                                if message::write_message(&mut writer, &Message::Unchoke)
                                    .await
                                    .is_err()
                                {
                                    break;
                                }
                            }
                            Message::Request {
                                index,
                                begin,
                                length,
                            } => {
                                let start = index as usize * piece_length as usize + begin as usize;
                                let end = (start + length as usize).min(data.len());
                                let block = data
                                    .get(start..end)
                                    .map(|slice| slice.to_vec())
                                    .unwrap_or_default();
                                if message::write_message(
                                    &mut writer,
                                    &Message::Piece {
                                        index,
                                        begin,
                                        block,
                                    },
                                )
                                .await
                                .is_err()
                                {
                                    break;
                                }
                            }
                            _ => {}
                        }
                    }
                });
            }
        });
    });
    addr
}

#[test]
fn download_with_encrypt_policy_from_mse_peer() {
    let data = sample_data(40000);
    let torrent = build_real_torrent("enc.bin", &data, 16384);
    let meta = btd_core::metainfo::from_bytes(&torrent).expect("torrent 应合法");
    let addr = spawn_mse_seeder(meta.info_hash, meta.piece_count, data.clone(), 16384);
    for policy in ["forced", "enabled"] {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let torrent_path = write_torrent(&dir, "enc.torrent", &torrent);
        let out_dir = dir.path().join(format!("out-{policy}"));
        let out_text = out_dir.to_str().expect("路径应为 UTF-8");
        let peer_text = addr.to_string();
        let (code, stdout, stderr) = run(&[
            "download",
            &torrent_path,
            "--out",
            out_text,
            "--peer",
            &peer_text,
            "--port",
            "0",
            "--encrypt",
            policy,
        ]);
        assert_eq!(
            code,
            Some(0),
            "policy={policy} 应下载成功，stderr：\n{stderr}"
        );
        assert_eq!(
            std::fs::read(out_dir.join("enc.bin")).expect("应生成 enc.bin"),
            data
        );
        assert_eq!(
            stdout,
            format!("Downloaded enc.bin (40000 bytes, 3 pieces) to {out_text}\n")
        );
    }
}

#[test]
fn invalid_encrypt_policy_is_usage_error() {
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let out = dir.path().to_str().expect("路径应为 UTF-8");
    let (code, _, stderr) = run(&[
        "download",
        "missing.torrent",
        "--out",
        out,
        "--encrypt",
        "sometimes",
    ]);
    assert_eq!(code, Some(2), "非法 --encrypt 应为用法错误：{stderr}");
    assert!(
        stderr.contains("sometimes"),
        "stderr 应指出非法值：{stderr}"
    );
}

// ---------- M25：uTP（BEP 29） ----------

#[test]
fn download_two_processes_over_utp_only() {
    use std::io::{BufRead, BufReader};
    use std::process::Stdio;
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    let data = sample_data(40_000);
    let torrent = build_real_torrent("utp.bin", &data, 16384);
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let seed_dir = dir.path().join("seed");
    let out_dir = dir.path().join("out");
    std::fs::create_dir_all(&seed_dir).expect("创建种子目录失败");
    std::fs::write(seed_dir.join("utp.bin"), &data).expect("写入预置文件失败");
    let torrent_path = write_torrent(&dir, "utp.torrent", &torrent);
    let utp_port = {
        let socket = std::net::UdpSocket::bind(("127.0.0.1", 0)).expect("绑定空闲 UDP 端口失败");
        socket.local_addr().expect("地址").port()
    };

    // 做种端只把 uTP 监听在固定端口（--port 0 使 TCP 端口随机，不可能是 utp_port），
    // 下载端只能通过 uTP 连接。
    let mut child = Command::new(env!("CARGO_BIN_EXE_btd"))
        .args([
            "download",
            &torrent_path,
            "--out",
            seed_dir.to_str().expect("路径应为 UTF-8"),
            "--port",
            "0",
            "--seed",
            "--utp",
            "--utp-port",
            &utp_port.to_string(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("启动 uTP 做种进程失败");
    let stderr = child.stderr.take().expect("应捕获 stderr");
    let (line_tx, line_rx) = mpsc::channel::<String>();
    std::thread::spawn(move || {
        let reader = BufReader::new(stderr);
        for line in reader.lines().map_while(Result::ok) {
            if line_tx.send(line).is_err() {
                break;
            }
        }
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut ready = false;
    while Instant::now() < deadline && !ready {
        match line_rx.recv_timeout(Duration::from_millis(200)) {
            Ok(line) if line.contains("uTP 监听已启动") => {
                assert!(
                    line.contains(&format!("port={utp_port}")),
                    "uTP 日志应包含端口：{line}"
                );
                ready = true;
            }
            Ok(_) => {}
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    assert!(ready, "未在 10 秒内看到 uTP 监听日志");

    let out_text = out_dir.to_str().expect("路径应为 UTF-8");
    let (code, stdout, stderr) = run(&[
        "download",
        &torrent_path,
        "--out",
        out_text,
        "--port",
        "0",
        "--peer",
        &format!("127.0.0.1:{utp_port}"),
        "--utp",
    ]);
    let _ = child.kill();
    let _ = child.wait();
    assert_eq!(code, Some(0), "uTP 回环下载应成功，stderr：\n{stderr}");
    assert_eq!(
        std::fs::read(out_dir.join("utp.bin")).expect("应生成 utp.bin"),
        data
    );
    assert_eq!(
        stdout,
        format!("Downloaded utp.bin (40000 bytes, 3 pieces) to {out_text}\n")
    );
}

#[test]
fn utp_port_without_utp_is_usage_error() {
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let out = dir.path().to_str().expect("路径应为 UTF-8");
    let (code, _, stderr) = run(&[
        "download",
        "missing.torrent",
        "--out",
        out,
        "--utp-port",
        "6881",
    ]);
    assert_eq!(code, Some(2), "--utp-port 需配合 --utp：{stderr}");
    assert!(
        stderr.contains("--utp"),
        "stderr 应提示缺少 --utp：{stderr}"
    );
}

// ---------- M27：配置与会话持久化 ----------

/// 发一个 HTTP/1.1 请求（`Connection: close`），返回 `(状态码, 响应体)`。
fn http_request(
    addr: &str,
    method: &str,
    path: &str,
    content_type: Option<&str>,
    body: &[u8],
) -> (u16, String) {
    use std::io::{Read, Write};
    use std::time::Duration;

    let mut stream = std::net::TcpStream::connect(addr).expect("连接失败");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("设置读超时失败");
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .expect("设置写超时失败");
    let mut request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    if let Some(content_type) = content_type {
        request.push_str(&format!("Content-Type: {content_type}\r\n"));
    }
    request.push_str("\r\n");
    stream.write_all(request.as_bytes()).expect("写请求失败");
    stream.write_all(body).expect("写请求体失败");
    let mut response = String::new();
    stream.read_to_string(&mut response).expect("读响应失败");
    let status = response
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or(0);
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or_default();
    (status, body)
}

/// 同步等待 torrent 详情达到期望状态（最多 8 秒）；返回最终详情 JSON。
fn wait_torrent_state(addr: &str, id: u64, want: &str) -> serde_json::Value {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(8);
    loop {
        let (status, body) =
            http_request(addr, "GET", &format!("/api/v1/torrents/{id}"), None, &[]);
        if status == 200 {
            if let Ok(value) = serde_json::from_str::<serde_json::Value>(&body) {
                if value["state"] == want || std::time::Instant::now() >= deadline {
                    return value;
                }
            }
        }
        if std::time::Instant::now() >= deadline {
            return serde_json::json!({ "state": "timeout", "body": body });
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

/// 构造 multipart 表单上传 `.torrent` 的 HTTP 请求。
fn upload_torrent(addr: &str, torrent: &[u8]) -> (u16, String) {
    let boundary = "----shoals-cli-boundary-7MA4YWxkTrZu0gW";
    let mut body = Vec::new();
    body.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"x.torrent\"\r\nContent-Type: application/x-bittorrent\r\n\r\n"
        )
        .as_bytes(),
    );
    body.extend_from_slice(torrent);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    http_request(
        addr,
        "POST",
        "/api/v1/torrents",
        Some(&format!("multipart/form-data; boundary={boundary}")),
        &body,
    )
}

/// 启动 `btd serve` 子进程并等待 stderr 打印监听地址（其余 stderr 持续读取后丢弃）。
struct ServeProcess {
    child: std::process::Child,
    addr: String,
}

impl ServeProcess {
    /// 以 `work_dir` 为工作目录启动 `btd serve`（固定 `--port 0 --listen-port 0` 并追加 `extra_args`）。
    fn start(work_dir: &std::path::Path, extra_args: &[&str]) -> Self {
        use std::io::{BufRead, BufReader};
        use std::process::Stdio;
        use std::sync::mpsc;
        use std::time::Duration;

        let mut command = btd();
        // 测试禁公网：默认关闭 DHT（避免向默认 bootstrap 发 DNS/UDP）；需要 DHT 的用例显式覆盖。
        command
            .arg("serve")
            .args(["--port", "0", "--listen-port", "0", "--no-dht"])
            .args(extra_args);
        let mut child = command
            .current_dir(work_dir)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("启动 btd serve 失败");
        let stderr = child.stderr.take().expect("应捕获 stderr");
        let (addr_tx, addr_rx) = mpsc::channel::<String>();
        std::thread::spawn(move || {
            let reader = BufReader::new(stderr);
            for line in reader.lines().map_while(Result::ok) {
                if let Some(found) = line.trim().strip_prefix("listening on http://") {
                    let _ = addr_tx.send(found.to_string());
                }
            }
        });
        let addr = addr_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("未在 10 秒内看到 listening 行");
        Self { child, addr }
    }

    /// 强杀子进程（不触发优雅关闭；等待其退出）。
    fn kill(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// 构造带真实 piece 哈希的多文件 torrent：`<name>/a.txt` + `<name>/sub/b.bin`。
fn build_multifile_torrent_for_cli(name: &str, a: &[u8], b: &[u8], piece_length: u32) -> Vec<u8> {
    let mut data = a.to_vec();
    data.extend_from_slice(b);
    let pieces: Vec<u8> = data
        .chunks(piece_length as usize)
        .flat_map(|chunk| <[u8; 20]>::from(Sha1::digest(chunk)))
        .collect();
    let files = Node::list(vec![
        Node::dict(vec![
            ("length", Node::integer(a.len() as i64)),
            ("path", Node::list(vec![Node::bytes("a.txt")])),
        ]),
        Node::dict(vec![
            ("length", Node::integer(b.len() as i64)),
            (
                "path",
                Node::list(vec![Node::bytes("sub"), Node::bytes("b.bin")]),
            ),
        ]),
    ]);
    let info = Node::dict(vec![
        ("files", files),
        ("name", Node::bytes(name)),
        ("piece length", Node::integer(i64::from(piece_length))),
        ("pieces", Node::bytes(pieces)),
    ]);
    Node::dict(vec![("info", info)]).encode()
}

#[test]
fn serve_help_lists_state_dir_and_config() {
    let (code, stdout, _) = run(&["serve", "--help"]);
    assert_eq!(code, Some(0), "serve --help 应退出 0");
    for flag in ["--state-dir", "--config"] {
        assert!(
            stdout.contains(flag),
            "serve --help 应列出 {flag}：\n{stdout}"
        );
    }
}

#[test]
fn serve_config_file_provides_defaults_and_cli_overrides() {
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    // 配置文件：相对路径 out 相对于配置文件所在目录解析。
    let config_path = dir.path().join("serve.toml");
    std::fs::write(
        &config_path,
        "port = 0\nlisten_port = 0\nout = \"downloads\"\nmax_down = 1000\nmax_up = 2000\nmax_active_downloads = 3\nmax_active_seeds = 4\n",
    )
    .expect("写配置失败");
    let config_arg = config_path.to_str().expect("路径应为 UTF-8");

    // 1) 仅配置文件（不传 --out）：默认目录为 <配置目录>/downloads，设置来自配置。
    let server = ServeProcess::start(dir.path(), &["--config", config_arg]);
    let (status, body) = http_request(&server.addr, "GET", "/api/v1/session", None, &[]);
    assert_eq!(status, 200, "会话接口应返回 200：{body}");
    let info: serde_json::Value = serde_json::from_str(&body).expect("JSON 解析失败");
    let expected_out = dir.path().join("downloads").display().to_string();
    assert_eq!(
        info["default_out_dir"],
        expected_out.as_str(),
        "配置文件的相对 out 应相对配置文件目录解析"
    );
    assert_eq!(info["max_down_bps"], 1000);
    assert_eq!(info["max_up_bps"], 2000);
    assert_eq!(info["max_active_downloads"], 3);
    assert_eq!(info["max_active_seeds"], 4);
    server.kill();

    // 2) CLI 显式参数覆盖配置文件。
    let server = ServeProcess::start(
        dir.path(),
        &[
            "--config",
            config_arg,
            "--out",
            "cli-out",
            "--max-down",
            "5000",
            "--max-active-downloads",
            "9",
        ],
    );
    let (status, body) = http_request(&server.addr, "GET", "/api/v1/session", None, &[]);
    assert_eq!(status, 200);
    let info: serde_json::Value = serde_json::from_str(&body).expect("JSON 解析失败");
    assert_eq!(
        info["default_out_dir"], "cli-out",
        "CLI 给出的相对 out 应保持相对当前工作目录"
    );
    assert_eq!(info["max_down_bps"], 5000, "CLI 显式值应覆盖配置文件");
    assert_eq!(info["max_up_bps"], 2000, "未显式给出的字段仍取配置文件");
    assert_eq!(info["max_active_downloads"], 9);
    assert_eq!(info["max_active_seeds"], 4);
    server.kill();
}

#[test]
fn serve_invalid_config_exits_1_with_clear_error() {
    let dir = tempfile::tempdir().expect("创建临时目录失败");

    // 未知键。
    let path = dir.path().join("unknown.toml");
    std::fs::write(&path, "out = \"out\"\nunknown_key = 1\n").expect("写配置失败");
    let (code, _, stderr) = run(&["serve", "--config", path.to_str().expect("UTF-8")]);
    assert_eq!(code, Some(1), "非法配置应退出 1：{stderr}");
    assert!(
        stderr.starts_with("error:"),
        "stderr 应以 error: 开头：{stderr}"
    );
    assert!(stderr.contains("unknown_key"), "错误应指出未知键：{stderr}");

    // 非法枚举值。
    let path = dir.path().join("bad_encrypt.toml");
    std::fs::write(&path, "out = \"out\"\nencrypt = \"aes\"\n").expect("写配置失败");
    let (code, _, stderr) = run(&["serve", "--config", path.to_str().expect("UTF-8")]);
    assert_eq!(code, Some(1), "非法枚举值应退出 1：{stderr}");
    assert!(stderr.starts_with("error:"));
    assert!(stderr.contains("encrypt"), "错误应指出字段名：{stderr}");

    // 不存在的配置文件。
    let missing = dir.path().join("missing.toml");
    let (code, _, stderr) = run(&["serve", "--config", missing.to_str().expect("UTF-8")]);
    assert_eq!(code, Some(1), "缺失配置文件应退出 1：{stderr}");
    assert!(stderr.starts_with("error:"));
    assert!(stderr.contains("读取配置文件"), "错误应清晰：{stderr}");

    // 配置文件提供 socks5 但凭据不成对。
    let path = dir.path().join("bad_socks.toml");
    std::fs::write(
        &path,
        "out = \"out\"\nsocks5 = \"127.0.0.1:9050\"\nsocks5_user = \"u\"\n",
    )
    .expect("写配置失败");
    let (code, _, stderr) = run(&["serve", "--config", path.to_str().expect("UTF-8")]);
    assert_eq!(code, Some(1), "凭据不成对应退出 1：{stderr}");
    assert!(stderr.starts_with("error:"));
    assert!(
        stderr.contains("socks5"),
        "错误应提示 socks5 凭据：{stderr}"
    );

    // 配置文件与 CLI 都未提供 out → 用法错误退出 2。
    let path = dir.path().join("no_out.toml");
    std::fs::write(&path, "max_down = 100\n").expect("写配置失败");
    let (code, _, stderr) = run(&["serve", "--config", path.to_str().expect("UTF-8")]);
    assert_eq!(code, Some(2), "缺少 out 应退出 2：{stderr}");
    assert!(stderr.starts_with("error:"));
}

#[test]
fn serve_state_dir_restores_list_choices_limits_and_pause_after_kill() {
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    // 静态资源目录（工作目录下 web/dist）。
    let dist = dir.path().join("web").join("dist");
    std::fs::create_dir_all(&dist).expect("创建 web/dist 失败");
    std::fs::write(dist.join("index.html"), "<html>shoals</html>").expect("写 index.html 失败");
    let out_dir = dir.path().join("downloads");
    let state_dir = dir.path().join("state");
    // 预置完整多文件数据：bundle/a.txt(20000) + bundle/sub/b.bin(5000)，piece 16384。
    let a: Vec<u8> = (0..20000usize)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(5))
        .collect();
    let b: Vec<u8> = (0..5000usize)
        .map(|i| (i as u8).wrapping_mul(17).wrapping_add(9))
        .collect();
    let torrent = build_multifile_torrent_for_cli("bundle", &a, &b, 16384);
    let meta = btd_core::metainfo::from_bytes(&torrent).expect("torrent 应合法");
    let info_hash: String = meta
        .info_hash
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let root = out_dir.join("bundle");
    std::fs::create_dir_all(root.join("sub")).expect("创建目录失败");
    std::fs::write(root.join("a.txt"), &a).expect("写 a.txt 失败");
    std::fs::write(root.join("sub").join("b.bin"), &b).expect("写 b.bin 失败");
    let out_arg = out_dir.to_str().expect("路径应为 UTF-8");
    let state_arg = state_dir.to_str().expect("路径应为 UTF-8");
    let args = ["--out", out_arg, "--state-dir", state_arg];

    // 第一次启动：上传 → 等 seeding → 改选择/限速/全局设置 → 暂停。
    let server = ServeProcess::start(dir.path(), &args);
    let (status, body) = upload_torrent(&server.addr, &torrent);
    assert_eq!(status, 201, "上传应返回 201：{body}");
    let added: serde_json::Value = serde_json::from_str(&body).expect("JSON 解析失败");
    let id = added["id"].as_u64().expect("应有 id");
    let seeded = wait_torrent_state(&server.addr, id, "seeding");
    assert_eq!(seeded["state"], "seeding", "数据完整时应进入做种：{seeded}");
    let (status, body) = http_request(
        &server.addr,
        "PATCH",
        &format!("/api/v1/torrents/{id}/files"),
        Some("application/json"),
        br#"{"priorities":["skip","normal"]}"#,
    );
    assert_eq!(status, 200, "PATCH files 失败：{body}");
    let reseeded = wait_torrent_state(&server.addr, id, "seeding");
    assert_eq!(reseeded["state"], "seeding");
    let (status, body) = http_request(
        &server.addr,
        "PATCH",
        &format!("/api/v1/torrents/{id}/limits"),
        Some("application/json"),
        br#"{"max_down_bps":123,"max_up_bps":456}"#,
    );
    assert_eq!(status, 200, "PATCH limits 失败：{body}");
    let (status, body) = http_request(
        &server.addr,
        "PATCH",
        "/api/v1/session",
        Some("application/json"),
        br#"{"max_down_bps":789,"max_active_downloads":5}"#,
    );
    assert_eq!(status, 200, "PATCH session 失败：{body}");
    let (status, _) = http_request(
        &server.addr,
        "POST",
        &format!("/api/v1/torrents/{id}/pause"),
        None,
        &[],
    );
    assert_eq!(status, 200);
    let paused = wait_torrent_state(&server.addr, id, "paused");
    assert_eq!(paused["state"], "paused");
    // 强杀（直接 kill，不触发优雅关闭）：状态在每次变更时已原子写入。
    server.kill();

    // 重启同一状态目录：恢复列表/选择/限速/暂停状态。
    let server = ServeProcess::start(dir.path(), &args);
    let (status, body) = http_request(&server.addr, "GET", "/api/v1/torrents", None, &[]);
    assert_eq!(status, 200);
    let list: Vec<serde_json::Value> = serde_json::from_str(&body).expect("JSON 解析失败");
    assert_eq!(list.len(), 1, "强杀重启后应恢复 1 个 torrent：{list:?}");
    assert_eq!(list[0]["id"], id);
    assert_eq!(list[0]["info_hash"], info_hash.as_str());
    assert_eq!(list[0]["state"], "paused", "暂停状态应恢复");
    let (status, body) = http_request(
        &server.addr,
        "GET",
        &format!("/api/v1/torrents/{id}"),
        None,
        &[],
    );
    assert_eq!(status, 200);
    let detail: serde_json::Value = serde_json::from_str(&body).expect("JSON 解析失败");
    assert_eq!(detail["max_down_bps"], 123);
    assert_eq!(detail["max_up_bps"], 456);
    assert_eq!(detail["files"][0]["priority"], "skip");
    assert_eq!(detail["files"][1]["priority"], "normal");
    let (status, body) = http_request(&server.addr, "GET", "/api/v1/session", None, &[]);
    assert_eq!(status, 200);
    let info: serde_json::Value = serde_json::from_str(&body).expect("JSON 解析失败");
    assert_eq!(info["max_down_bps"], 789);
    assert_eq!(info["max_active_downloads"], 5);
    assert!(state_dir.join("session.json").is_file());
    server.kill();
}

#[test]
fn serve_settings_precedence_cli_over_config_over_state() {
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let dist = dir.path().join("web").join("dist");
    std::fs::create_dir_all(&dist).expect("创建 web/dist 失败");
    std::fs::write(dist.join("index.html"), "<html>shoals</html>").expect("写 index.html 失败");
    let out_arg = dir.path().join("downloads");
    let out_str = out_arg.to_str().expect("UTF-8");
    let state_arg = dir.path().join("state");
    let state_str = state_arg.to_str().expect("UTF-8");
    let base_args = ["--out", out_str, "--state-dir", state_str];

    // 第一次：PATCH 全局限速 3000 并持久化到状态文件。
    let server = ServeProcess::start(dir.path(), &base_args);
    let (status, body) = http_request(
        &server.addr,
        "PATCH",
        "/api/v1/session",
        Some("application/json"),
        br#"{"max_down_bps":3000}"#,
    );
    assert_eq!(status, 200, "PATCH session 失败：{body}");
    server.kill();

    // 第二次：仅配置文件（max_down = 1000）→ 配置覆盖状态文件。
    let config_path = dir.path().join("serve.toml");
    std::fs::write(&config_path, "max_down = 1000\n").expect("写配置失败");
    let config_arg = config_path.to_str().expect("UTF-8");
    let config_args = [
        "--config",
        config_arg,
        "--out",
        out_str,
        "--state-dir",
        state_str,
    ];
    let server = ServeProcess::start(dir.path(), &config_args);
    let (status, body) = http_request(&server.addr, "GET", "/api/v1/session", None, &[]);
    assert_eq!(status, 200);
    let info: serde_json::Value = serde_json::from_str(&body).expect("JSON 解析失败");
    assert_eq!(info["max_down_bps"], 1000, "配置文件应覆盖状态文件保存值");
    server.kill();

    // 第三次：配置文件 + CLI 显式 --max-down 500 → CLI 覆盖配置文件。
    let cli_args = [
        "--config",
        config_arg,
        "--max-down",
        "500",
        "--out",
        out_str,
        "--state-dir",
        state_str,
    ];
    let server = ServeProcess::start(dir.path(), &cli_args);
    let (status, body) = http_request(&server.addr, "GET", "/api/v1/session", None, &[]);
    assert_eq!(status, 200);
    let info: serde_json::Value = serde_json::from_str(&body).expect("JSON 解析失败");
    assert_eq!(info["max_down_bps"], 500, "CLI 显式值应覆盖配置文件");
    server.kill();

    // 第四次：无配置无 CLI → 使用状态文件保存值（3000）。
    let server = ServeProcess::start(dir.path(), &base_args);
    let (status, body) = http_request(&server.addr, "GET", "/api/v1/session", None, &[]);
    assert_eq!(status, 200);
    let info: serde_json::Value = serde_json::from_str(&body).expect("JSON 解析失败");
    assert_eq!(
        info["max_down_bps"], 3000,
        "未显式指定时应使用状态文件保存值"
    );
    server.kill();
}

// ---------- M29：远程访问与鉴权 ----------

#[test]
fn serve_help_lists_bind_and_token() {
    let (code, stdout, _) = run(&["serve", "--help"]);
    assert_eq!(code, Some(0), "serve --help 应退出 0");
    for flag in ["--bind", "--token", "--no-dht", "--dht-bootstrap"] {
        assert!(
            stdout.contains(flag),
            "serve --help 应列出 {flag}：\n{stdout}"
        );
    }
}

#[test]
fn serve_no_dht_and_dht_bootstrap_conflict_is_usage_error() {
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let out = dir.path().to_str().expect("路径应为 UTF-8");
    let (code, _, stderr) = run(&[
        "serve",
        "--out",
        out,
        "--port",
        "0",
        "--listen-port",
        "0",
        "--no-dht",
        "--dht-bootstrap",
        "127.0.0.1:6881",
    ]);
    assert_eq!(code, Some(2), "互斥参数应为用法错误（退出码 2）：{stderr}");
}

#[test]
fn serve_non_loopback_bind_requires_token() {
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let out = dir.path().to_str().expect("路径应为 UTF-8");
    let (code, _, stderr) = run(&[
        "serve",
        "--out",
        out,
        "--bind",
        "0.0.0.0",
        "--port",
        "0",
        "--listen-port",
        "0",
    ]);
    assert_eq!(code, Some(1), "非回环绑定无令牌应退出 1：{stderr}");
    assert!(
        stderr.starts_with("error:"),
        "stderr 应以 error: 开头：{stderr}"
    );
    assert!(
        stderr.contains("--token"),
        "错误应提示需要 --token：{stderr}"
    );

    // 配置文件提供 bind 但无 token 同样拒绝启动。
    let config = dir.path().join("bind.toml");
    std::fs::write(
        &config,
        "out = \"downloads\"\nbind = \"0.0.0.0\"\nport = 0\nlisten_port = 0\n",
    )
    .expect("写配置失败");
    let (code, _, stderr) = run(&["serve", "--config", config.to_str().expect("UTF-8")]);
    assert_eq!(code, Some(1), "配置文件非回环绑定无令牌应退出 1：{stderr}");
    assert!(stderr.contains("token"), "错误应提示需要 token：{stderr}");
}

#[test]
fn serve_invalid_bind_and_token_values_exit_with_clear_errors() {
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let out = dir.path().to_str().expect("路径应为 UTF-8");
    // --bind 非 IP：clap 用法错误退出 2。
    let (code, _, stderr) = run(&["serve", "--out", out, "--bind", "not-an-ip", "--token", "x"]);
    assert_eq!(code, Some(2), "非法 --bind 应退出 2：{stderr}");

    // 空令牌：退出 1。
    let (code, _, stderr) = run(&[
        "serve",
        "--out",
        out,
        "--port",
        "0",
        "--listen-port",
        "0",
        "--token",
        "",
    ]);
    assert_eq!(code, Some(1), "空令牌应退出 1：{stderr}");
    assert!(stderr.starts_with("error:"));
    assert!(stderr.contains("令牌"), "错误应说明令牌问题：{stderr}");

    // 含空白令牌：退出 1（无法安全放入 Cookie/头部）。
    let (code, _, stderr) = run(&[
        "serve",
        "--out",
        out,
        "--port",
        "0",
        "--listen-port",
        "0",
        "--token",
        "bad token",
    ]);
    assert_eq!(code, Some(1), "含空白令牌应退出 1：{stderr}");
    assert!(stderr.contains("ASCII"), "错误应说明字符集限制：{stderr}");
}

#[test]
fn serve_with_token_requires_token_for_http() {
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let dist = dir.path().join("web").join("dist");
    std::fs::create_dir_all(&dist).expect("创建 web/dist 失败");
    std::fs::write(dist.join("index.html"), "<html>shoals-token</html>")
        .expect("写 index.html 失败");
    let out_dir = dir.path().join("downloads");
    let out = out_dir.to_str().expect("路径应为 UTF-8");

    let server = ServeProcess::start(dir.path(), &["--out", out, "--token", "s3cret"]);
    // 无令牌：API 401（JSON code unauthorized），静态首页 401。
    let (status, body) = http_request(&server.addr, "GET", "/api/v1/session", None, &[]);
    assert_eq!(status, 401, "无令牌 API 应返回 401：{body}");
    assert!(
        body.contains("unauthorized"),
        "401 应返回 JSON code unauthorized：{body}"
    );
    let (status, _) = http_request(&server.addr, "GET", "/", None, &[]);
    assert_eq!(status, 401, "无令牌首页应返回 401");

    // 带 query 令牌：API 与首页都 200。
    let (status, body) = http_request(
        &server.addr,
        "GET",
        "/api/v1/session?token=s3cret",
        None,
        &[],
    );
    assert_eq!(status, 200, "带令牌 API 应返回 200：{body}");
    assert!(body.contains("\"version\""), "会话响应应含 version：{body}");
    let (status, body) = http_request(&server.addr, "GET", "/?token=s3cret", None, &[]);
    assert_eq!(status, 200, "带令牌首页应返回 200：{body}");
    assert!(body.contains("shoals-token"), "首页应返回构建产物：{body}");
    server.kill();
}

// ---------- M31：CLI 完善与诊断 ----------

/// 把字节转小写 hex（测试断言用）。
fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

#[test]
fn download_help_lists_json_skip_high_and_groups() {
    let (code, stdout, _) = run(&["download", "--help"]);
    assert_eq!(code, Some(0), "download --help 应退出 0");
    for needle in [
        "--json",
        "--skip",
        "--high",
        "网络",
        "文件与顺序",
        "限速",
        "输出",
    ] {
        assert!(
            stdout.contains(needle),
            "download --help 应包含 {needle}：\n{stdout}"
        );
    }
}

#[test]
fn doctor_help_lists_options() {
    let (code, stdout, _) = run(&["doctor", "--help"]);
    assert_eq!(code, Some(0), "doctor --help 应退出 0");
    for flag in [
        "--port",
        "--listen-port",
        "--dht-bootstrap",
        "--out",
        "--json",
    ] {
        assert!(
            stdout.contains(flag),
            "doctor --help 应列出 {flag}：\n{stdout}"
        );
    }
}

#[test]
fn probe_json_outputs_fields_with_and_without_bitfield() {
    // 有 bitfield 与 have 的对端。
    let mut handshake = Handshake::new(SINGLE_ONE_PIECE_INFO_HASH, DUMMY_PEER_ID);
    handshake.reserved = [0, 0, 0, 0, 0, 0x10, 0, 0x05];
    let mut response = handshake.encode().to_vec();
    response.extend_from_slice(&frame(4, &0u32.to_be_bytes()));
    response.extend_from_slice(&frame(5, &[0x80]));
    let addr = spawn_dummy_peer(response);
    let torrent = fixture("single-one-piece.torrent");
    let torrent_text = torrent.to_str().expect("夹具路径应为 UTF-8");
    let addr_text = addr.to_string();
    let (code, stdout, stderr) = run(&[
        "probe",
        &addr_text,
        "--torrent",
        torrent_text,
        "--timeout",
        "2",
        "--wait",
        "1",
        "--json",
    ]);
    assert_eq!(code, Some(0), "probe --json 应退出 0，stderr：\n{stderr}");
    assert!(stderr.is_empty(), "成功时 stderr 应为空：\n{stderr}");
    // 单行 JSON：除末尾换行外不含换行。
    assert_eq!(stdout.matches('\n').count(), 1, "应为单行 JSON：\n{stdout}");
    let json: serde_json::Value = serde_json::from_str(&stdout).expect("stdout 应为 JSON");
    assert_eq!(json["addr"], addr_text);
    assert_eq!(json["peer_id"], "33".repeat(20));
    assert_eq!(json["reserved"], "0000000000100005");
    assert_eq!(json["extensions"]["extended"], true);
    assert_eq!(json["extensions"]["dht"], true);
    assert_eq!(json["extensions"]["fast"], true);
    assert_eq!(json["pieces"]["have"], 1);
    assert_eq!(json["pieces"]["total"], 1);
    assert_eq!(json["have"], serde_json::json!([0]));

    // 无 bitfield：握手后立即关闭。
    let handshake = Handshake::new(SINGLE_ONE_PIECE_INFO_HASH, DUMMY_PEER_ID);
    let addr = spawn_dummy_peer(handshake.encode().to_vec());
    let addr_text = addr.to_string();
    let (code, stdout, stderr) = run(&[
        "probe",
        &addr_text,
        "--torrent",
        torrent_text,
        "--timeout",
        "2",
        "--wait",
        "1",
        "--json",
    ]);
    assert_eq!(code, Some(0), "probe --json 应退出 0，stderr：\n{stderr}");
    let json: serde_json::Value = serde_json::from_str(&stdout).expect("stdout 应为 JSON");
    assert_eq!(json["reserved"], "0000000000000000");
    assert_eq!(json["extensions"]["extended"], false);
    assert_eq!(json["extensions"]["dht"], false);
    assert_eq!(json["extensions"]["fast"], false);
    assert!(
        json["pieces"].is_null(),
        "无 bitfield 时 pieces 应为 null：{json}"
    );
    assert_eq!(json["have"], serde_json::json!([]));
}

#[test]
fn download_json_outputs_single_line_result() {
    let data = sample_data(40000);
    let torrent_bytes = build_real_torrent("sample.bin", &data, 16384);
    let meta = btd_core::metainfo::from_bytes(&torrent_bytes).expect("生成的 torrent 应合法");
    let addr = spawn_seeder(
        meta.info_hash,
        meta.piece_count,
        data.clone(),
        meta.piece_length,
    );
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let torrent_path = write_torrent(&dir, "sample.torrent", &torrent_bytes);
    let out_dir = dir.path().join("out");
    let out_text = out_dir.to_str().expect("路径应为 UTF-8");
    let (code, stdout, stderr) = run(&[
        "download",
        &torrent_path,
        "--out",
        out_text,
        "--port",
        "0",
        "--peer",
        &addr.to_string(),
        "--json",
    ]);
    assert_eq!(
        code,
        Some(0),
        "download --json 应退出 0，stderr：\n{stderr}"
    );
    assert_eq!(stdout.matches('\n').count(), 1, "应为单行 JSON：\n{stdout}");
    let json: serde_json::Value = serde_json::from_str(&stdout).expect("stdout 应为 JSON");
    assert_eq!(json["name"], "sample.bin");
    assert_eq!(json["info_hash"], hex(&meta.info_hash).as_str());
    assert_eq!(json["out_dir"], out_text);
    assert_eq!(json["total_bytes"], 40000);
    assert_eq!(json["piece_count"], 3);
    assert_eq!(json["resumed_pieces"], 0);
    assert_eq!(json["downloaded_pieces"], 3);
    assert!(
        json["peers_used"].as_u64().unwrap_or(0) >= 1,
        "应至少使用 1 个 peer：{json}"
    );
    assert_eq!(json["seeding"], false);
    assert_eq!(
        std::fs::read(out_dir.join("sample.bin")).expect("应生成 sample.bin"),
        data
    );
}

#[test]
fn download_file_priority_flags_validate_and_download() {
    let data = sample_data(40000);
    let torrent_bytes = build_real_torrent("sample.bin", &data, 16384);
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let torrent_path = write_torrent(&dir, "sample.torrent", &torrent_bytes);
    let out_dir = dir.path().join("out");
    let out_text = out_dir.to_str().expect("路径应为 UTF-8");
    let torrent_text = torrent_path.as_str();

    // 未知路径：退出 1，stderr 列出可用文件。
    let (code, stdout, stderr) = run(&[
        "download",
        torrent_text,
        "--out",
        out_text,
        "--skip",
        "nope.bin",
    ]);
    assert_eq!(code, Some(1), "未知 --skip 路径应退出 1：\n{stderr}");
    assert!(stdout.is_empty(), "失败时 stdout 应为空：\n{stdout}");
    assert!(
        stderr.starts_with("error: ")
            && stderr.contains("nope.bin")
            && stderr.contains("sample.bin"),
        "错误应指明未知路径与可用文件：\n{stderr}"
    );

    // 同一文件同时在 --skip 与 --high：退出 1。
    let (code, _, stderr) = run(&[
        "download",
        torrent_text,
        "--out",
        out_text,
        "--skip",
        "sample.bin",
        "--high",
        "sample.bin",
    ]);
    assert_eq!(code, Some(1), "冲突路径应退出 1：\n{stderr}");
    assert!(stderr.contains("不能同时在"), "错误应说明冲突：\n{stderr}");

    // --high 指定存在的文件：正常下载（人类可读输出不回归）。
    let meta = btd_core::metainfo::from_bytes(&torrent_bytes).expect("生成的 torrent 应合法");
    let addr = spawn_seeder(
        meta.info_hash,
        meta.piece_count,
        data.clone(),
        meta.piece_length,
    );
    let (code, stdout, stderr) = run(&[
        "download",
        torrent_text,
        "--out",
        out_text,
        "--port",
        "0",
        "--peer",
        &addr.to_string(),
        "--high",
        "sample.bin",
    ]);
    assert_eq!(code, Some(0), "--high 下载应成功，stderr：\n{stderr}");
    let expected = format!("Downloaded sample.bin (40000 bytes, 3 pieces) to {out_text}\n");
    assert_eq!(stdout, expected);
}

/// 本地 mock DHT 节点（UDP）：对收到的 KRPC 查询回显事务 id 并回 `ping` 响应（M31 doctor 测试用）。
fn spawn_mock_dht_udp() -> std::net::SocketAddr {
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").expect("绑定 mock DHT 失败");
    let addr = socket.local_addr().expect("获取 mock DHT 地址失败");
    std::thread::spawn(move || {
        let mut buf = [0u8; 2048];
        while let Ok((n, src)) = socket.recv_from(&mut buf) {
            let Ok(node) = btd_core::bencode::parse(&buf[..n]) else {
                continue;
            };
            let Some(tid) = node.get(b"t").and_then(Node::as_bytes) else {
                continue;
            };
            let response =
                btd_core::dht::build_response(tid, vec![("id", Node::bytes(vec![0x11u8; 20]))]);
            let _ = socket.send_to(&response, src);
        }
    });
    addr
}

/// 从 doctor 的 JSON 报告中取某项检查的状态字符串。
fn doctor_status(report: &serde_json::Value, name: &str) -> Option<String> {
    report["checks"]
        .as_array()?
        .iter()
        .find(|check| check["name"] == name)
        .and_then(|check| check["status"].as_str())
        .map(ToString::to_string)
}

#[test]
fn doctor_json_reports_checks_and_exits_0_with_mock_dht() {
    let dht = spawn_mock_dht_udp();
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let out = dir.path().join("out");
    let (code, stdout, stderr) = run(&[
        "doctor",
        "--json",
        "--port",
        "0",
        "--listen-port",
        "0",
        "--dht-bootstrap",
        &dht.to_string(),
        "--out",
        out.to_str().expect("UTF-8"),
    ]);
    assert_eq!(code, Some(0), "doctor 应退出 0，stderr：\n{stderr}");
    let report: serde_json::Value = serde_json::from_str(&stdout).expect("stdout 应为 JSON");
    assert_eq!(report["ok"], true, "报告：{report}");
    assert_eq!(
        report["version"],
        format!("shoals {}", env!("CARGO_PKG_VERSION"))
    );
    for name in [
        "env",
        "cwd_writable",
        "out_dir",
        "http_port",
        "bt_port",
        "dht_udp",
        "dht_bootstrap",
    ] {
        assert_eq!(
            doctor_status(&report, name).as_deref(),
            Some("ok"),
            "检查项 {name} 应为 ok：{report}"
        );
    }
    assert!(
        matches!(
            doctor_status(&report, "web_dist").as_deref(),
            Some("ok") | Some("warn")
        ),
        "web_dist 应为 ok 或 warn：{report}"
    );
}

#[test]
fn doctor_human_output_lines_and_exit_0() {
    let dht = spawn_mock_dht_udp();
    let (code, stdout, stderr) = run(&[
        "doctor",
        "--port",
        "0",
        "--listen-port",
        "0",
        "--dht-bootstrap",
        &dht.to_string(),
    ]);
    assert_eq!(code, Some(0), "doctor 应退出 0，stderr：\n{stderr}");
    for line in stdout.lines() {
        assert!(
            line.starts_with("[ok] ") || line.starts_with("[warn] ") || line.starts_with("[fail] "),
            "每行应以 [ok|warn|fail] 开头：\n{line}"
        );
    }
    assert!(stdout.contains("[ok] env: "), "应包含 env 检查：\n{stdout}");
    assert!(
        stdout.contains("[ok] http_port: "),
        "应包含 http_port 检查：\n{stdout}"
    );
    assert!(
        stdout.contains("[ok] dht_bootstrap: 1/1 "),
        "应包含 dht_bootstrap 响应：\n{stdout}"
    );
}

#[test]
fn doctor_port_in_use_fails_exit_1_and_still_outputs_json() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("绑定失败");
    let port = listener.local_addr().expect("获取地址失败").port();
    let dht = spawn_mock_dht_udp();
    let (code, stdout, stderr) = run(&[
        "doctor",
        "--json",
        "--port",
        &port.to_string(),
        "--listen-port",
        "0",
        "--dht-bootstrap",
        &dht.to_string(),
    ]);
    assert_eq!(code, Some(1), "端口被占用应退出 1：\n{stderr}");
    assert!(
        stderr.starts_with("error: "),
        "stderr 应以 error: 开头：\n{stderr}"
    );
    let report: serde_json::Value = serde_json::from_str(&stdout).expect("stdout 仍应为 JSON");
    assert_eq!(report["ok"], false);
    assert_eq!(doctor_status(&report, "http_port").as_deref(), Some("fail"));
    drop(listener);
}

#[test]
fn doctor_out_is_file_fails_exit_1() {
    let dht = spawn_mock_dht_udp();
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let file = dir.path().join("not-a-dir");
    std::fs::write(&file, b"x").expect("写文件失败");
    let (code, stdout, stderr) = run(&[
        "doctor",
        "--json",
        "--port",
        "0",
        "--listen-port",
        "0",
        "--dht-bootstrap",
        &dht.to_string(),
        "--out",
        file.to_str().expect("UTF-8"),
    ]);
    assert_eq!(code, Some(1), "--out 指向文件应退出 1：\n{stderr}");
    let report: serde_json::Value = serde_json::from_str(&stdout).expect("stdout 仍应为 JSON");
    assert_eq!(report["ok"], false);
    assert_eq!(doctor_status(&report, "out_dir").as_deref(), Some("fail"));
    assert!(
        stderr.contains("1 项失败"),
        "stderr 应说明失败项数：\n{stderr}"
    );
}

#[test]
fn doctor_unreachable_dht_warns_but_exits_0() {
    // 绑定但不读取的 UDP 端口：doctor 的 ping 不会得到响应 → warn，不影响退出码。
    let silent = std::net::UdpSocket::bind("127.0.0.1:0").expect("绑定 UDP 失败");
    let addr = silent.local_addr().expect("获取地址失败");
    let (code, stdout, stderr) = run(&[
        "doctor",
        "--json",
        "--port",
        "0",
        "--listen-port",
        "0",
        "--dht-bootstrap",
        &addr.to_string(),
    ]);
    assert_eq!(
        code,
        Some(0),
        "bootstrap 无响应应为 warn 而非失败：\n{stderr}"
    );
    let report: serde_json::Value = serde_json::from_str(&stdout).expect("stdout 应为 JSON");
    assert_eq!(report["ok"], true);
    assert_eq!(
        doctor_status(&report, "dht_bootstrap").as_deref(),
        Some("warn")
    );
    drop(silent);
}

// ---------- M35：文档覆盖全部公开接口与参数 ----------

#[test]
fn user_guide_covers_all_cli_flags_subcommands_and_config_keys() {
    let guide = include_str!("../../../docs/user-guide.md");
    // 提取每个子命令 help 中出现的全部 --flags（排除 --help/--version）。
    let help_commands: &[&[&str]] = &[
        &["--help"],
        &["info", "--help"],
        &["peers", "--help"],
        &["probe", "--help"],
        &["download", "--help"],
        &["doctor", "--help"],
        &["serve", "--help"],
    ];
    let mut flags: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for args in help_commands {
        let (code, stdout, _) = run(args);
        assert_eq!(code, Some(0), "--help 应退出 0：{args:?}");
        let bytes = stdout.as_bytes();
        let mut i = 0;
        while i + 2 < bytes.len() {
            if bytes[i] == b'-' && bytes[i + 1] == b'-' {
                let rest = &stdout[i + 2..];
                let len = rest
                    .bytes()
                    .take_while(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
                    .count();
                if len > 0 {
                    let flag = &rest[..len];
                    if flag != "help" && flag != "version" {
                        flags.insert(format!("--{flag}"));
                    }
                    i += 2 + len;
                    continue;
                }
            }
            i += 1;
        }
    }
    assert!(
        flags.len() >= 30,
        "应提取到足够多的 CLI 选项，实际：{flags:?}"
    );
    for flag in &flags {
        assert!(
            guide.contains(flag.as_str()),
            "docs/user-guide.md 应覆盖选项 {flag}"
        );
    }
    // 子命令名。
    for sub in ["info", "peers", "probe", "download", "doctor", "serve"] {
        assert!(
            guide.contains(&format!("`btd {sub}")),
            "docs/user-guide.md 应记录子命令 `btd {sub}`"
        );
    }
    // TOML 配置键（与 crates/btd/src/config.rs 的 ServeConfig 字段一致）。
    for key in [
        "port",
        "listen_port",
        "out",
        "state_dir",
        "no_seed",
        "max_down",
        "max_up",
        "max_active_downloads",
        "max_active_seeds",
        "ipv4_only",
        "announce_ip",
        "announce_port",
        "socks5",
        "socks5_user",
        "socks5_password",
        "encrypt",
        "bind",
        "token",
        "dht",
        "dht_bootstrap",
    ] {
        assert!(
            guide.contains(&format!("`{key}`")),
            "docs/user-guide.md 应记录配置键 `{key}`"
        );
    }
    // 环境变量。
    for env_name in ["RUST_LOG", "BTD_SOAK_SECONDS", "RQBIT_BIN", "BTD_BIN"] {
        assert!(
            guide.contains(env_name),
            "docs/user-guide.md 应记录环境变量 {env_name}"
        );
    }
}

#[test]
fn docs_cover_core_modules_protocols_and_licenses() {
    let architecture = include_str!("../../../docs/architecture.md");
    for module in [
        "bencode",
        "metainfo",
        "v2",
        "storage",
        "piece",
        "rate",
        "engine",
        "tracker",
        "udp_tracker",
        "dht",
        "magnet",
        "pex",
        "lsd",
        "portmap",
        "webseed",
        "socks5",
        "mse",
        "utp",
        "resume",
        "error",
    ] {
        assert!(
            architecture.contains(&format!("`{module}.rs`")),
            "docs/architecture.md 应覆盖模块 {module}.rs"
        );
    }
    for module in [
        "handshake",
        "message",
        "bitfield",
        "conn",
        "manager",
        "stats",
    ] {
        assert!(
            architecture.contains(&format!("`peer/{module}.rs`")),
            "docs/architecture.md 应覆盖模块 peer/{module}.rs"
        );
    }
    for path in [
        "btd/src/main.rs",
        "serve.rs",
        "config.rs",
        "state.rs",
        "build.rs",
        "web/",
        "fuzz/",
    ] {
        assert!(
            architecture.contains(path),
            "docs/architecture.md 应覆盖 {path}"
        );
    }
    let protocols = include_str!("../../../docs/protocols.md");
    for bep in [
        "BEP 3", "BEP 5", "BEP 6", "BEP 9", "BEP 10", "BEP 11", "BEP 12", "BEP 14", "BEP 15",
        "BEP 19", "BEP 23", "BEP 27", "BEP 29", "BEP 47", "BEP 52",
    ] {
        assert!(protocols.contains(bep), "docs/protocols.md 应覆盖 {bep}");
    }
    let licenses = include_str!("../../../docs/licenses.md");
    assert!(
        licenses.contains("GPL-3.0-only"),
        "docs/licenses.md 应声明项目许可"
    );
    for dep in [
        "anyhow",
        "axum",
        "clap",
        "criterion",
        "hex",
        "proptest",
        "rand",
        "reqwest",
        "serde",
        "serde_json",
        "sha1",
        "sha2",
        "tempfile",
        "thiserror",
        "tokio",
        "tokio-stream",
        "tokio-util",
        "toml",
        "tower-http",
        "tracing",
        "tracing-subscriber",
        "url",
        "libfuzzer-sys",
        "vue",
        "naive-ui",
        "pinia",
        "vite",
        "typescript",
        "vue-tsc",
        "@vitejs/plugin-vue",
        "@playwright/test",
    ] {
        assert!(licenses.contains(dep), "docs/licenses.md 应列出依赖 {dep}");
    }
    let readme = include_str!("../../../README.md");
    for doc in [
        "docs/user-guide.md",
        "docs/api.md",
        "docs/protocols.md",
        "docs/architecture.md",
        "docs/security.md",
        "docs/interop.md",
        "docs/benchmarks.md",
        "docs/licenses.md",
        "docs/plan.md",
        "CHANGELOG.md",
    ] {
        assert!(readme.contains(doc), "README 应链接文档 {doc}");
    }
}
