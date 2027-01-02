//! 与真实第三方客户端 rqbit 的互通集成测试（见 `docs/plan.md` §5/§6）。
//!
//! 这些测试**全部标记 `#[ignore]`**：CI 只跑离线测试，不要求安装 rqbit。
//! 本机装有 rqbit（`PATH` 中，或通过环境变量 `RQBIT_BIN` 指定可执行文件路径）时手动运行：
//!
//! ```text
//! cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1
//! ```
//!
//! 若未找到 rqbit，每个测试打印「跳过」并直接返回。
//! 所有场景只走本机回环网络：关闭 rqbit 的 DHT、LSD、UPnP 与 tracker，不访问公网。
//!
//! 覆盖的验收项：
//! - M4：rqbit 做种 → `btd download`（小于 1 piece、整 2 piece、非整倍数三种尺寸）；
//! - M5：多文件（含空文件、子目录、非 ASCII 文件名）逐文件内容一致；
//! - M8：`btd --seed` 做种 → rqbit 完整下载；
//! - M12：`btd serve` 共享监听做种 → rqbit 完整下载；
//! - M9：rqbit 做种 → `btd` 通过 magnet（BEP 9/10 ut_metadata）下载；
//! - M10：`udp://` tracker（BEP 15，本地 mock 转发到真实 rqbit 对端）；
//! - M10：PEX（BEP 11）接收 —— rqbit 发来的 PEX 给 btd 带来新的 peer 并完成下载。
//!
//! 说明：rqbit 默认对端读超时为 10 秒（`--peer-read-write-timeout`），无流量的连接会被它
//! 断开；PEX 测试按此特性设计转接 peer 持续有流量，不依赖修改 rqbit 参数。

use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use btd_core::bencode::Node;
use sha1::{Digest, Sha1};

/// rqbit 全局离线参数：关闭 DHT、DHT 持久化、LSD、UPnP 与 tracker。
const RQBIT_GLOBAL_ARGS: [&str; 5] = [
    "--disable-dht",
    "--disable-dht-persistence",
    "--disable-lsd",
    "--disable-upnp-port-forward",
    "--disable-trackers",
];

/// 测试用 `btd` 二进制路径（由 cargo 注入）。
fn btd_bin() -> &'static str {
    env!("CARGO_BIN_EXE_btd")
}

/// 查找 rqbit 可执行文件：优先环境变量 `RQBIT_BIN`，其次在 `PATH` 中查找。
fn rqbit_binary() -> Option<PathBuf> {
    if let Ok(value) = std::env::var("RQBIT_BIN") {
        let path = PathBuf::from(value);
        if path.is_file() {
            return Some(path);
        }
    }
    let name = if cfg!(windows) { "rqbit.exe" } else { "rqbit" };
    let path_var = std::env::var_os("PATH")?;
    std::env::split_paths(&path_var)
        .map(|dir| dir.join(name))
        .find(|candidate| candidate.is_file())
}

/// Windows 下以 CREATE_NO_WINDOW 启动子进程，避免测试时弹出控制台窗口。
#[cfg(windows)]
fn hide_console(cmd: &mut Command) {
    use std::os::windows::process::CommandExt;
    cmd.creation_flags(0x0800_0000);
}

/// 非 Windows 平台无需隐藏控制台。
#[cfg(not(windows))]
fn hide_console(_cmd: &mut Command) {}

/// 预选一个空闲的本机 TCP 端口（绑定后立即释放）。
fn free_port() -> u16 {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("绑定空闲端口失败");
    let port = listener.local_addr().expect("获取本地地址失败").port();
    drop(listener);
    port
}

/// 等待本机端口可连接（最多 `timeout`）。
fn wait_port(port: u16, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    let addr: SocketAddr = ([127, 0, 0, 1], port).into();
    while Instant::now() < deadline {
        if TcpStream::connect_timeout(&addr, Duration::from_millis(200)).is_ok() {
            return;
        }
        std::thread::sleep(Duration::from_millis(30));
    }
    panic!("等待端口 {port} 可连接超时");
}

/// 子进程守卫：离开作用域时杀掉并回收子进程（测试失败/提前返回也不会遗留进程）。
struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// 运行命令并等待退出（带超时；超时则杀掉子进程并 panic）。
fn run_with_timeout(mut cmd: Command, timeout: Duration) -> Output {
    hide_console(&mut cmd);
    cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = cmd.spawn().expect("启动子进程失败");
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait().expect("等待子进程失败") {
            Some(_) => break,
            None if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("子进程运行超时（{timeout:?}）");
            }
            None => std::thread::sleep(Duration::from_millis(30)),
        }
    }
    child.wait_with_output().expect("读取子进程输出失败")
}

/// 生成确定性源数据：第 i 字节 = `(i * 31 + 7) % 256`。
fn sample_data(len: usize) -> Vec<u8> {
    (0..len)
        .map(|index| ((index as u64 * 31 + 7) % 256) as u8)
        .collect()
}

/// 构造带真实 piece 哈希的单文件 torrent（可选 announce）。
fn build_single_torrent(
    name: &str,
    data: &[u8],
    piece_length: u32,
    announce: Option<&str>,
) -> Vec<u8> {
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
    let mut entries: Vec<(&str, Node)> = Vec::new();
    if let Some(url) = announce {
        entries.push(("announce", Node::bytes(url)));
    }
    entries.push(("info", info));
    Node::dict(entries).encode()
}

/// 构造带真实 piece 哈希的多文件 torrent（`info.name = name`，文件按 `(path, data)` 顺序拼接）。
fn build_multi_torrent(name: &str, files: &[(&str, &[u8])], piece_length: u32) -> Vec<u8> {
    let mut stream: Vec<u8> = Vec::new();
    let mut file_entries: Vec<Node> = Vec::new();
    for (path, data) in files {
        stream.extend_from_slice(data);
        let components = path.split('/').map(Node::bytes).collect::<Vec<_>>();
        file_entries.push(Node::dict(vec![
            ("length", Node::integer(data.len() as i64)),
            ("path", Node::list(components)),
        ]));
    }
    let pieces: Vec<u8> = stream
        .chunks(piece_length as usize)
        .flat_map(|chunk| <[u8; 20]>::from(Sha1::digest(chunk)))
        .collect();
    let info = Node::dict(vec![
        ("files", Node::list(file_entries)),
        ("name", Node::bytes(name)),
        ("piece length", Node::integer(i64::from(piece_length))),
        ("pieces", Node::bytes(pieces)),
    ]);
    Node::dict(vec![("info", info)]).encode()
}

/// 把 torrent 字节写入 `dir/name` 并返回路径。
fn write_torrent(dir: &Path, name: &str, bytes: &[u8]) -> PathBuf {
    let path = dir.join(name);
    fs::write(&path, bytes).expect("写入 torrent 失败");
    path
}

/// 构造 rqbit 命令（应用全局离线参数）。
fn rqbit_command(rqbit: &Path) -> Command {
    let mut cmd = Command::new(rqbit);
    cmd.args(RQBIT_GLOBAL_ARGS);
    hide_console(&mut cmd);
    cmd
}

/// 启动 rqbit 做种进程（数据需已按 torrent 布局放在 `out_dir`），等待其监听端口就绪。
///
/// `overwrite = true` 打开已有文件（rqbit 要求 `--overwrite` 才能对已有数据做种/续传）。
fn start_rqbit_seeder(
    rqbit: &Path,
    torrent: &Path,
    out_dir: &Path,
    port: u16,
    overwrite: bool,
) -> ChildGuard {
    fs::create_dir_all(out_dir).expect("创建 rqbit 输出目录失败");
    let mut cmd = rqbit_command(rqbit);
    cmd.args([
        "--listen-port",
        &port.to_string(),
        "--listen-ip",
        "127.0.0.1",
    ])
    .arg("download")
    .arg("-o")
    .arg(out_dir)
    .arg("--disable-http-api");
    if overwrite {
        cmd.arg("--overwrite");
    }
    cmd.arg(torrent);
    cmd.stdout(Stdio::null()).stderr(Stdio::null());
    let child = cmd.spawn().expect("启动 rqbit 做种进程失败");
    let guard = ChildGuard(child);
    wait_port(port, Duration::from_secs(30));
    guard
}

/// 启动 rqbit 下载/转接进程：空目录开始、限速下载并连接指定初始 peer。
fn start_rqbit_relay(
    rqbit: &Path,
    torrent: &Path,
    out_dir: &Path,
    port: u16,
    download_limit: u32,
    initial_peer_port: u16,
) -> ChildGuard {
    fs::create_dir_all(out_dir).expect("创建 rqbit 输出目录失败");
    let mut cmd = rqbit_command(rqbit);
    cmd.args([
        "--ratelimit-download",
        &download_limit.to_string(),
        "--listen-port",
        &port.to_string(),
        "--listen-ip",
        "127.0.0.1",
    ])
    .arg("download")
    .arg("-o")
    .arg(out_dir)
    .arg("--disable-http-api")
    .args(["--initial-peers", &format!("127.0.0.1:{initial_peer_port}")])
    .arg(torrent);
    cmd.stdout(Stdio::null()).stderr(Stdio::null());
    let child = cmd.spawn().expect("启动 rqbit 转接进程失败");
    let guard = ChildGuard(child);
    wait_port(port, Duration::from_secs(30));
    guard
}

/// 用 btd 同步下载（`btd download`，等待退出并返回输出）。
fn btd_download(torrent_arg: &str, out_dir: &Path, peers: &[u16], extra: &[&str]) -> Output {
    let mut cmd = Command::new(btd_bin());
    hide_console(&mut cmd);
    cmd.arg("download")
        .arg(torrent_arg)
        .arg("--out")
        .arg(out_dir)
        .args(["--port", "0"]);
    for port in peers {
        cmd.args(["--peer", &format!("127.0.0.1:{port}")]);
    }
    cmd.args(extra);
    run_with_timeout(cmd, Duration::from_secs(120))
}

/// 断言进程成功退出，失败时附带 stdout/stderr 方便排查。
fn assert_success(output: &Output) {
    assert!(
        output.status.success(),
        "进程失败：status={:?}\nstdout={}\nstderr={}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

// ---------------------------------------------------------------------------
// M4：rqbit 做种 → btd 下载（三种尺寸）
// ---------------------------------------------------------------------------

#[test]
#[ignore = "需要本机安装 rqbit（RQBIT_BIN 或 PATH）"]
fn rqbit_seeder_to_btd_download_three_sizes() {
    let Some(rqbit) = rqbit_binary() else {
        eprintln!("跳过：未找到 rqbit（可设置 RQBIT_BIN）");
        return;
    };
    for (name, size) in [
        ("small.bin", 1000),
        ("exact.bin", 32768),
        ("odd.bin", 40001),
    ] {
        let data = sample_data(size);
        let torrent = build_single_torrent(name, &data, 16384, None);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let seed_dir = dir.path().join("seed");
        fs::create_dir_all(&seed_dir).expect("创建种子目录失败");
        fs::write(seed_dir.join(name), &data).expect("写入预置文件失败");
        let torrent_path = write_torrent(dir.path(), "t.torrent", &torrent);
        let port = free_port();
        let _seeder = start_rqbit_seeder(&rqbit, &torrent_path, &seed_dir, port, true);
        let out_dir = dir.path().join("out");
        let output = btd_download(&torrent_path.to_string_lossy(), &out_dir, &[port], &[]);
        assert_success(&output);
        assert_eq!(
            fs::read(out_dir.join(name)).expect("读回下载文件失败"),
            data,
            "size={size} 时下载内容应与源一致"
        );
    }
}

// ---------------------------------------------------------------------------
// M5：多文件（空文件、子目录、非 ASCII 文件名）rqbit 做种 → btd 下载
// ---------------------------------------------------------------------------

#[test]
#[ignore = "需要本机安装 rqbit（RQBIT_BIN 或 PATH）"]
fn rqbit_seeder_to_btd_multi_file_matches_tree() {
    let Some(rqbit) = rqbit_binary() else {
        eprintln!("跳过：未找到 rqbit（可设置 RQBIT_BIN）");
        return;
    };
    let a = sample_data(2100);
    let b = sample_data(50000);
    let c = "非 ASCII 文件名内容\n".as_bytes().to_vec();
    let torrent = build_multi_torrent(
        "bundle",
        &[
            ("a.txt", &a),
            ("sub/b.bin", &b),
            ("empty.txt", &[]),
            ("中文名.txt", &c),
        ],
        16384,
    );
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    // rqbit 多文件种子目录布局：<seed_dir>/bundle/<path>。
    let root = dir.path().join("seed").join("bundle");
    fs::create_dir_all(root.join("sub")).expect("创建种子目录失败");
    fs::write(root.join("a.txt"), &a).expect("写入 a.txt 失败");
    fs::write(root.join("sub").join("b.bin"), &b).expect("写入 b.bin 失败");
    fs::write(root.join("empty.txt"), []).expect("写入 empty.txt 失败");
    fs::write(root.join("中文名.txt"), &c).expect("写入中文名.txt 失败");
    let torrent_path = write_torrent(dir.path(), "bundle.torrent", &torrent);
    let port = free_port();
    let _seeder = start_rqbit_seeder(&rqbit, &torrent_path, &dir.path().join("seed"), port, true);
    let out_dir = dir.path().join("out");
    let output = btd_download(&torrent_path.to_string_lossy(), &out_dir, &[port], &[]);
    assert_success(&output);
    // btd 输出布局与标准一致：<out>/bundle/<path>。
    let out_root = out_dir.join("bundle");
    assert_eq!(
        fs::read(out_root.join("a.txt")).expect("读回 a.txt 失败"),
        a
    );
    assert_eq!(
        fs::read(out_root.join("sub").join("b.bin")).expect("读回 sub/b.bin 失败"),
        b
    );
    assert!(
        fs::read(out_root.join("empty.txt"))
            .expect("读回 empty.txt 失败")
            .is_empty()
    );
    assert_eq!(
        fs::read(out_root.join("中文名.txt")).expect("读回中文名.txt 失败"),
        c
    );
}

// ---------------------------------------------------------------------------
// M8：btd 做种 → rqbit 完整下载
// ---------------------------------------------------------------------------

#[test]
#[ignore = "需要本机安装 rqbit（RQBIT_BIN 或 PATH）"]
fn btd_seeder_to_rqbit_download() {
    let Some(rqbit) = rqbit_binary() else {
        eprintln!("跳过：未找到 rqbit（可设置 RQBIT_BIN）");
        return;
    };
    let data = sample_data(3_000_000);
    let torrent = build_single_torrent("big.bin", &data, 16384, None);
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let seed_dir = dir.path().join("seed");
    fs::create_dir_all(&seed_dir).expect("创建种子目录失败");
    fs::write(seed_dir.join("big.bin"), &data).expect("写入预置文件失败");
    let torrent_path = write_torrent(dir.path(), "big.torrent", &torrent);

    let port = free_port();
    let mut cmd = Command::new(btd_bin());
    hide_console(&mut cmd);
    cmd.arg("download")
        .arg(&torrent_path)
        .arg("--out")
        .arg(&seed_dir)
        .args(["--port", &port.to_string(), "--seed"])
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let _seeder = ChildGuard(cmd.spawn().expect("启动 btd 做种进程失败"));
    wait_port(port, Duration::from_secs(30));

    let out_dir = dir.path().join("out");
    fs::create_dir_all(&out_dir).expect("创建下载目录失败");
    let mut rq = rqbit_command(&rqbit);
    rq.args([
        "--listen-port",
        &free_port().to_string(),
        "--listen-ip",
        "127.0.0.1",
    ])
    .arg("download")
    .arg("-o")
    .arg(&out_dir)
    .arg("--disable-http-api")
    .arg("-e")
    .args(["--initial-peers", &format!("127.0.0.1:{port}")])
    .arg(&torrent_path);
    let output = run_with_timeout(rq, Duration::from_secs(120));
    assert_success(&output);
    assert_eq!(
        fs::read(out_dir.join("big.bin")).expect("读回 rqbit 下载文件失败"),
        data
    );
}

#[test]
#[ignore = "需要本机安装 rqbit（RQBIT_BIN 或 PATH）"]
fn btd_seeder_multi_file_to_rqbit_download() {
    let Some(rqbit) = rqbit_binary() else {
        eprintln!("跳过：未找到 rqbit（可设置 RQBIT_BIN）");
        return;
    };
    // M34：btd 多文件做种 → rqbit 完整下载（含空文件、子目录、非 ASCII 文件名）。
    let a = sample_data(2100);
    let b = sample_data(50000);
    let c = "非 ASCII 文件名内容\n".as_bytes().to_vec();
    let torrent = build_multi_torrent(
        "bundle",
        &[
            ("a.txt", &a),
            ("sub/b.bin", &b),
            ("empty.txt", &[]),
            ("中文名.txt", &c),
        ],
        16384,
    );
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    // btd 多文件布局：<out>/bundle/<path>；预置完整数据使 btd 校验后做种。
    let seed_root = dir.path().join("seed").join("bundle");
    fs::create_dir_all(seed_root.join("sub")).expect("创建种子目录失败");
    fs::write(seed_root.join("a.txt"), &a).expect("写入 a.txt 失败");
    fs::write(seed_root.join("sub").join("b.bin"), &b).expect("写入 b.bin 失败");
    fs::write(seed_root.join("empty.txt"), []).expect("写入 empty.txt 失败");
    fs::write(seed_root.join("中文名.txt"), &c).expect("写入中文名.txt 失败");
    let torrent_path = write_torrent(dir.path(), "bundle.torrent", &torrent);

    let port = free_port();
    let mut cmd = Command::new(btd_bin());
    hide_console(&mut cmd);
    cmd.arg("download")
        .arg(&torrent_path)
        .arg("--out")
        .arg(dir.path().join("seed"))
        .args(["--port", &port.to_string(), "--seed"])
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let _seeder = ChildGuard(cmd.spawn().expect("启动 btd 做种进程失败"));
    wait_port(port, Duration::from_secs(30));

    let out_dir = dir.path().join("out");
    fs::create_dir_all(&out_dir).expect("创建下载目录失败");
    let mut rq = rqbit_command(&rqbit);
    rq.args([
        "--listen-port",
        &free_port().to_string(),
        "--listen-ip",
        "127.0.0.1",
    ])
    .arg("download")
    .arg("-o")
    .arg(&out_dir)
    .arg("--disable-http-api")
    .arg("-e")
    .args(["--initial-peers", &format!("127.0.0.1:{port}")])
    .arg(&torrent_path);
    let output = run_with_timeout(rq, Duration::from_secs(120));
    assert_success(&output);
    // rqbit 多文件输出布局：<out>/bundle/<path>。
    let out_root = out_dir.join("bundle");
    assert_eq!(
        fs::read(out_root.join("a.txt")).expect("读回 a.txt 失败"),
        a
    );
    assert_eq!(
        fs::read(out_root.join("sub").join("b.bin")).expect("读回 sub/b.bin 失败"),
        b
    );
    assert!(
        fs::read(out_root.join("empty.txt"))
            .expect("读回 empty.txt 失败")
            .is_empty()
    );
    assert_eq!(
        fs::read(out_root.join("中文名.txt")).expect("读回 中文名.txt 失败"),
        c
    );
}

/// 向 `127.0.0.1:port` 发送一个简单 HTTP/1.1 请求并返回（状态码，响应体）。
fn http_request(
    port: u16,
    method: &str,
    path: &str,
    content_type: Option<&str>,
    body: &[u8],
) -> (u16, String) {
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(10))
        .expect("连接 btd serve HTTP 失败");
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let mut request = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    if let Some(ct) = content_type {
        request.push_str(&format!("Content-Type: {ct}\r\n"));
    }
    request.push_str("\r\n");
    stream
        .write_all(request.as_bytes())
        .expect("发送请求头失败");
    stream.write_all(body).expect("发送请求体失败");
    stream.flush().expect("flush 请求失败");
    let mut response = Vec::new();
    stream.read_to_end(&mut response).expect("读取响应失败");
    let text = String::from_utf8_lossy(&response);
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((text.as_ref(), ""));
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or(0);
    (status, body.to_string())
}

// ---------------------------------------------------------------------------
// M12：btd serve 共享监听做种 → rqbit 完整下载
// ---------------------------------------------------------------------------

#[test]
#[ignore = "需要本机安装 rqbit（RQBIT_BIN 或 PATH）"]
fn serve_seeder_to_rqbit_download() {
    let Some(rqbit) = rqbit_binary() else {
        eprintln!("跳过：未找到 rqbit（可设置 RQBIT_BIN）");
        return;
    };
    let data = sample_data(3_000_000);
    let torrent = build_single_torrent("served.bin", &data, 16384, None);
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let seed_dir = dir.path().join("seed");
    fs::create_dir_all(&seed_dir).expect("创建种子目录失败");
    fs::write(seed_dir.join("served.bin"), &data).expect("写入预置文件失败");
    let torrent_path = write_torrent(dir.path(), "served.torrent", &torrent);

    let http_port = free_port();
    let bt_port = free_port();
    let mut cmd = Command::new(btd_bin());
    hide_console(&mut cmd);
    cmd.arg("serve")
        .args(["--port", &http_port.to_string()])
        .args(["--listen-port", &bt_port.to_string()])
        // 测试禁公网：关闭默认启用的 DHT（避免向默认 bootstrap 发 DNS/UDP）。
        .arg("--no-dht")
        .arg("--out")
        .arg(&seed_dir)
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let _server = ChildGuard(cmd.spawn().expect("启动 btd serve 失败"));
    wait_port(http_port, Duration::from_secs(30));
    wait_port(bt_port, Duration::from_secs(30));

    // 经 HTTP API 上传 torrent：预置完整数据 → 校验后进入 seeding。
    let boundary = "----shoals-serve-boundary";
    let mut body = Vec::new();
    body.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"served.torrent\"\r\nContent-Type: application/x-bittorrent\r\n\r\n"
        )
        .as_bytes(),
    );
    body.extend_from_slice(&torrent);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    let (status, response) = http_request(
        http_port,
        "POST",
        "/api/v1/torrents",
        Some(&format!("multipart/form-data; boundary={boundary}")),
        &body,
    );
    assert_eq!(status, 201, "上传 torrent 应返回 201：{response}");
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (status, detail) = http_request(http_port, "GET", "/api/v1/torrents/1", None, &[]);
        assert_eq!(status, 200, "查询详情应返回 200：{detail}");
        if detail.contains("\"state\":\"seeding\"") {
            break;
        }
        assert!(Instant::now() < deadline, "等待进入 seeding 超时：{detail}");
        std::thread::sleep(Duration::from_millis(100));
    }

    // rqbit 从 btd serve 的共享 BT 端口完整下载。
    let out_dir = dir.path().join("out");
    fs::create_dir_all(&out_dir).expect("创建下载目录失败");
    let mut rq = rqbit_command(&rqbit);
    rq.args([
        "--listen-port",
        &free_port().to_string(),
        "--listen-ip",
        "127.0.0.1",
    ])
    .arg("download")
    .arg("-o")
    .arg(&out_dir)
    .arg("--disable-http-api")
    .arg("-e")
    .args(["--initial-peers", &format!("127.0.0.1:{bt_port}")])
    .arg(&torrent_path);
    let output = run_with_timeout(rq, Duration::from_secs(120));
    assert_success(&output);
    assert_eq!(
        fs::read(out_dir.join("served.bin")).expect("读回 rqbit 下载文件失败"),
        data
    );

    // 下载结束后 serve 仍保持 seeding。
    let (status, detail) = http_request(http_port, "GET", "/api/v1/torrents/1", None, &[]);
    assert_eq!(status, 200, "查询详情应返回 200：{detail}");
    assert!(
        detail.contains("\"state\":\"seeding\""),
        "serve 完成后应保持 seeding：{detail}"
    );
}

// ---------------------------------------------------------------------------
// M9：rqbit 做种 → btd 通过 magnet 获取元数据并下载
// ---------------------------------------------------------------------------

#[test]
#[ignore = "需要本机安装 rqbit（RQBIT_BIN 或 PATH）"]
fn rqbit_seeder_to_btd_magnet_download() {
    let Some(rqbit) = rqbit_binary() else {
        eprintln!("跳过：未找到 rqbit（可设置 RQBIT_BIN）");
        return;
    };
    let data = sample_data(40001);
    let torrent = build_single_torrent("odd.bin", &data, 16384, None);
    let meta = btd_core::metainfo::from_bytes(&torrent).expect("解析 torrent 失败");
    let info_hash: String = meta.info_hash.iter().map(|b| format!("{b:02x}")).collect();
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let seed_dir = dir.path().join("seed");
    fs::create_dir_all(&seed_dir).expect("创建种子目录失败");
    fs::write(seed_dir.join("odd.bin"), &data).expect("写入预置文件失败");
    let torrent_path = write_torrent(dir.path(), "odd.torrent", &torrent);
    let port = free_port();
    let _seeder = start_rqbit_seeder(&rqbit, &torrent_path, &seed_dir, port, true);

    let out_dir = dir.path().join("out");
    let magnet = format!("magnet:?xt=urn:btih:{info_hash}&dn=odd.bin");
    let output = btd_download(&magnet, &out_dir, &[port], &[]);
    assert_success(&output);
    assert_eq!(
        fs::read(out_dir.join("odd.bin")).expect("读回 magnet 下载文件失败"),
        data
    );
    let saved = out_dir.join("odd.bin.torrent");
    let saved_bytes = fs::read(&saved).expect("应保存从 magnet 重建的 .torrent");
    let saved_meta = btd_core::metainfo::from_bytes(&saved_bytes).expect("重建的 .torrent 应合法");
    assert_eq!(saved_meta.info_hash, meta.info_hash);
}

// ---------------------------------------------------------------------------
// M10：本地 mock UDP tracker（BEP 15）转发到真实 rqbit 对端
// ---------------------------------------------------------------------------

/// 启动极简 UDP tracker mock 线程（BEP 15 connect + announce），返回地址与记录的 announce event。
///
/// announce 响应固定返回 `peers`；事件码按 BEP 15：0 none / 1 completed / 2 started / 3 stopped。
fn spawn_udp_tracker(peers: Vec<SocketAddr>) -> (SocketAddr, Arc<Mutex<Vec<u32>>>) {
    let socket = UdpSocket::bind("127.0.0.1:0").expect("绑定 mock UDP tracker 失败");
    socket
        .set_read_timeout(Some(Duration::from_millis(200)))
        .expect("设置读超时失败");
    let addr = socket.local_addr().expect("获取 mock UDP tracker 地址失败");
    let events: Arc<Mutex<Vec<u32>>> = Arc::new(Mutex::new(Vec::new()));
    let events_thread = Arc::clone(&events);
    std::thread::spawn(move || {
        let mut buf = [0u8; 4096];
        loop {
            let Ok((n, src)) = socket.recv_from(&mut buf) else {
                continue;
            };
            let data = &buf[..n];
            if n >= 16 && data[..8] == 0x0000_0417_2710_1980u64.to_be_bytes() {
                // connect：action(0) + transaction_id + connection_id。
                let mut reply = Vec::with_capacity(16);
                reply.extend_from_slice(&0u32.to_be_bytes());
                reply.extend_from_slice(&data[12..16]);
                reply.extend_from_slice(&0x1122_3344_5566_7788u64.to_be_bytes());
                let _ = socket.send_to(&reply, src);
            } else if n >= 98 && data[8..12] == 1u32.to_be_bytes() {
                // announce：记录 event 并返回固定 peer 列表。
                let event = u32::from_be_bytes([data[80], data[81], data[82], data[83]]);
                events_thread.lock().expect("锁").push(event);
                let mut reply = Vec::new();
                reply.extend_from_slice(&1u32.to_be_bytes());
                reply.extend_from_slice(&data[12..16]);
                reply.extend_from_slice(&1800u32.to_be_bytes());
                reply.extend_from_slice(&0u32.to_be_bytes());
                reply.extend_from_slice(&(peers.len() as u32).to_be_bytes());
                for peer in &peers {
                    if let SocketAddr::V4(v4) = peer {
                        reply.extend_from_slice(&v4.ip().octets());
                        reply.extend_from_slice(&v4.port().to_be_bytes());
                    }
                }
                let _ = socket.send_to(&reply, src);
            }
        }
    });
    (addr, events)
}

#[test]
#[ignore = "需要本机安装 rqbit（RQBIT_BIN 或 PATH）"]
fn rqbit_seeder_to_btd_via_udp_tracker_mock() {
    let Some(rqbit) = rqbit_binary() else {
        eprintln!("跳过：未找到 rqbit（可设置 RQBIT_BIN）");
        return;
    };
    let data = sample_data(40001);
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let seed_dir = dir.path().join("seed");
    fs::create_dir_all(&seed_dir).expect("创建种子目录失败");
    fs::write(seed_dir.join("odd.bin"), &data).expect("写入预置文件失败");
    let port = free_port();
    let seed_addr: SocketAddr = ([127, 0, 0, 1], port).into();
    let (tracker_addr, events) = spawn_udp_tracker(vec![seed_addr]);
    let announce = format!("udp://{tracker_addr}/announce");
    let torrent = build_single_torrent("odd.bin", &data, 16384, Some(&announce));
    let torrent_path = write_torrent(dir.path(), "odd_udp.torrent", &torrent);
    let _seeder = start_rqbit_seeder(&rqbit, &torrent_path, &seed_dir, port, true);
    let out_dir = dir.path().join("out");
    // 不给 --peer：候选只能来自 udp:// tracker 的 announce 响应。
    let output = btd_download(&torrent_path.to_string_lossy(), &out_dir, &[], &[]);
    assert_success(&output);
    assert_eq!(
        fs::read(out_dir.join("odd.bin")).expect("读回下载文件失败"),
        data
    );
    let recorded = events.lock().expect("锁").clone();
    assert_eq!(
        recorded,
        vec![2, 1, 3],
        "tracker 应依次收到 started(2)、completed(1)、stopped(3)"
    );
}

// ---------------------------------------------------------------------------
// M10：PEX（BEP 11）接收 —— rqbit 发来的 PEX 给 btd 带来新 peer
// ---------------------------------------------------------------------------

#[test]
#[ignore = "需要本机安装 rqbit（RQBIT_BIN 或 PATH）"]
fn rqbit_pex_brings_new_peer_to_btd() {
    let Some(rqbit) = rqbit_binary() else {
        eprintln!("跳过：未找到 rqbit（可设置 RQBIT_BIN）");
        return;
    };
    let data = sample_data(4_000_000); // 4 MB，S1 限速 200 KB/s 时 10 秒内拿不全
    let torrent = build_single_torrent("mid.bin", &data, 16384, None);
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let torrent_path = write_torrent(dir.path(), "mid.torrent", &torrent);

    // S2：完整做种者，地址不会直接告诉 btd，只能通过 S1 的 PEX 得知。
    let seed_good = dir.path().join("seed_good");
    fs::create_dir_all(&seed_good).expect("创建种子目录失败");
    fs::write(seed_good.join("mid.bin"), &data).expect("写入预置文件失败");
    let p_good = free_port();
    let _good = start_rqbit_seeder(&rqbit, &torrent_path, &seed_good, p_good, true);

    // S1：空目录、以 200 KB/s 从 S2 持续下载（链路有流量且始终不完整）。
    // rqbit 在收到 btd 的扩展握手约 10 秒后，会把出站 peer（S2）通过 PEX 通告给 btd。
    let p_relay = free_port();
    let relay_dir = dir.path().join("relay");
    let _relay = start_rqbit_relay(&rqbit, &torrent_path, &relay_dir, p_relay, 200_000, p_good);
    std::thread::sleep(Duration::from_millis(1500));

    let out_dir = dir.path().join("out");
    let log_path = dir.path().join("btd.log");
    let log = fs::File::create(&log_path).expect("创建日志文件失败");
    let mut cmd = Command::new(btd_bin());
    hide_console(&mut cmd);
    cmd.args(["-v", "download"])
        .arg(&torrent_path)
        .arg("--out")
        .arg(&out_dir)
        .args(["--port", "0", "--peer", &format!("127.0.0.1:{p_relay}")])
        .stdout(Stdio::null())
        .stderr(log);
    let mut btd = ChildGuard(cmd.spawn().expect("启动 btd 失败"));
    let deadline = Instant::now() + Duration::from_secs(60);
    let status = loop {
        if let Some(status) = btd.0.try_wait().expect("等待 btd 失败") {
            break status;
        }
        if Instant::now() >= deadline {
            let log_text = fs::read_to_string(&log_path).unwrap_or_default();
            panic!("等待 btd 完成超时，日志：\n{log_text}");
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    let log_text = fs::read_to_string(&log_path).expect("读取 btd 日志失败");
    assert!(status.success(), "btd 退出失败：{status:?}\n{log_text}");
    assert_eq!(
        fs::read(out_dir.join("mid.bin")).expect("读回下载文件失败"),
        data
    );
    assert!(
        log_text.contains("收到 PEX peer 列表"),
        "btd 日志中应有收到 PEX 的记录：\n{log_text}"
    );
    let good_addr = format!("127.0.0.1:{p_good}");
    assert!(
        log_text
            .lines()
            .any(|line| line.contains("已连接 peer") && line.contains(&good_addr)),
        "btd 应连接 PEX 通告的新 peer {good_addr}：\n{log_text}"
    );
}

// ---------- M23：hybrid v1 兼容层与 rqbit 互通 ----------

/// 构造单文件 hybrid torrent（v1 pieces + v2 file tree / piece layers）。
fn build_hybrid_torrent(name: &str, data: &[u8], piece_length: u32) -> Vec<u8> {
    let pieces: Vec<u8> = data
        .chunks(piece_length as usize)
        .flat_map(|chunk| <[u8; 20]>::from(Sha1::digest(chunk)))
        .collect();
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
    let info = Node::dict(vec![
        ("file tree", Node::dict(vec![(name.to_string(), leaf)])),
        ("length", Node::integer(data.len() as i64)),
        ("meta version", Node::integer(2)),
        ("name", Node::bytes(name)),
        ("piece length", Node::integer(i64::from(piece_length))),
        ("pieces", Node::bytes(pieces)),
    ]);
    let layer_bytes: Vec<u8> = layer.iter().flat_map(|h| h.iter().copied()).collect();
    let layer_entries: Vec<(Vec<u8>, Node)> = if layer.is_empty() {
        Vec::new()
    } else {
        vec![(root.to_vec(), Node::bytes(layer_bytes))]
    };
    Node::dict(vec![
        ("info", info),
        ("piece layers", Node::dict(layer_entries)),
    ])
    .encode()
}

#[test]
#[ignore]
fn rqbit_downloads_from_btd_seeding_hybrid_v1_layer() {
    let Some(rqbit) = rqbit_binary() else {
        eprintln!("跳过：未找到 rqbit（可设置 RQBIT_BIN）");
        return;
    };
    let data = sample_data(40_000);
    let torrent = build_hybrid_torrent("hybrid.bin", &data, 16384);
    let dir = tempfile::tempdir().expect("创建临时目录失败");
    let seed_dir = dir.path().join("seed");
    fs::create_dir_all(&seed_dir).expect("创建种子目录失败");
    fs::write(seed_dir.join("hybrid.bin"), &data).expect("写入预置文件失败");
    let torrent_path = write_torrent(dir.path(), "hybrid.torrent", &torrent);

    let port = free_port();
    let mut cmd = Command::new(btd_bin());
    hide_console(&mut cmd);
    cmd.arg("download")
        .arg(&torrent_path)
        .arg("--out")
        .arg(&seed_dir)
        .args(["--port", &port.to_string(), "--seed"])
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let _seeder = ChildGuard(cmd.spawn().expect("启动 btd 做种进程失败"));
    wait_port(port, Duration::from_secs(30));

    let out_dir = dir.path().join("out");
    fs::create_dir_all(&out_dir).expect("创建下载目录失败");
    let mut rq = rqbit_command(&rqbit);
    rq.args([
        "--listen-port",
        &free_port().to_string(),
        "--listen-ip",
        "127.0.0.1",
    ])
    .arg("download")
    .arg("-o")
    .arg(&out_dir)
    .arg("--disable-http-api")
    .arg("-e")
    .args(["--initial-peers", &format!("127.0.0.1:{port}")])
    .arg(&torrent_path);
    let output = run_with_timeout(rq, Duration::from_secs(120));
    assert_success(&output);
    assert_eq!(
        fs::read(out_dir.join("hybrid.bin")).expect("读回 rqbit 下载文件失败"),
        data
    );
}
