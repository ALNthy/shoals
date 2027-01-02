//! 本地服务发现 LSD（BEP 14，M20，见 `docs/plan.md` §6 M20）。
//!
//! - 定期向组播组（默认 `239.192.152.143:6771`）发送 `NOTIFY ssdp:alive`，`Location` 为
//!   `http://<ip>:<port>/<percent-encoded info_hash>`；
//! - 收到同 info_hash 的 `NOTIFY ssdp:alive` 时把它通告的地址交给候选 peer 回调；
//! - 收到 `BT-SEARCH`（携带 `Port` 与 `Infohash`）时把来源 `ip:port` 加入候选，并单播回复
//!   `NOTIFY ssdp:alive`；
//! - 测试可通过 `LsdConfig.group` 指定回环单播地址；组播地址时自动加入组（可能因端口
//!   被其它进程占用而失败，失败只记录日志，不影响下载）。
//!
//! `internal_port == 0` 表示使用引擎实际监听端口（由引擎在启动时填充）。

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::tracker::percent_encode;

/// BEP 14 默认组播地址。
pub const LSD_MULTICAST: (Ipv4Addr, u16) = (Ipv4Addr::new(239, 192, 152, 143), 6771);

/// LSD 配置（默认关闭；由 `EngineConfig.lsd = Some(..)` 启用）。
#[derive(Debug, Clone)]
pub struct LsdConfig {
    /// 本端 BT 监听端口；`0` 表示由引擎填入实际监听端口。
    pub internal_port: u16,
    /// 通告周期（默认 5 分钟）。
    pub announce_interval: Duration,
    /// 发送目标（默认组播 `239.192.152.143:6771`；测试可用回环单播地址）。
    pub group: SocketAddr,
    /// 是否显式指定本地绑定地址；`None` 时组播绑 `0.0.0.0:组端口`、非组播绑 `0.0.0.0:0`。
    pub bind_addr: Option<SocketAddr>,
    /// 通告给其它客户端的本端 IPv4 地址；`None` 时按路由自动探测（回退 127.0.0.1）。
    pub announce_ip: Option<Ipv4Addr>,
}

impl Default for LsdConfig {
    fn default() -> Self {
        Self {
            internal_port: 0,
            announce_interval: Duration::from_secs(300),
            group: SocketAddr::from(LSD_MULTICAST),
            bind_addr: None,
            announce_ip: None,
        }
    }
}

/// LSD 任务句柄：`local_addr` 为实际绑定的 UDP 地址（测试向它发送入站报文）。
pub struct LsdHandle {
    /// 实际绑定的本地 UDP 地址。
    pub local_addr: SocketAddr,
    /// 后台任务。
    pub task: JoinHandle<()>,
}

/// 启动 LSD 任务。失败返回 IO 错误（调用方仅记录日志，不影响下载）。
pub fn spawn_lsd(
    info_hash: [u8; 20],
    config: LsdConfig,
    peers_tx: mpsc::UnboundedSender<Vec<SocketAddr>>,
    cancel: CancellationToken,
) -> std::io::Result<LsdHandle> {
    let bind_addr = config.bind_addr.unwrap_or_else(|| {
        let multicast = matches!(config.group, SocketAddr::V4(v4) if v4.ip().is_multicast());
        if multicast {
            SocketAddr::from(([0, 0, 0, 0], config.group.port()))
        } else {
            SocketAddr::from(([0, 0, 0, 0], 0))
        }
    });
    let std_socket = std::net::UdpSocket::bind(bind_addr)?;
    std_socket.set_nonblocking(true)?;
    let socket = UdpSocket::from_std(std_socket)?;
    if let SocketAddr::V4(v4) = config.group {
        if v4.ip().is_multicast() {
            socket.join_multicast_v4(*v4.ip(), Ipv4Addr::UNSPECIFIED)?;
            let _ = socket.set_multicast_loop_v4(true);
            let _ = socket.set_multicast_ttl_v4(4);
        }
    }
    let local_addr = socket.local_addr()?;
    let announce_ip = config
        .announce_ip
        .unwrap_or_else(|| detect_local_ip(config.group));
    let port = config.internal_port;
    let location = format!("http://{announce_ip}:{port}/{}", percent_encode(&info_hash));
    let task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(config.announce_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut buf = [0u8; 2048];
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                _ = interval.tick() => {
                    let msg = build_alive(&location, 900);
                    if let Err(err) = socket.send_to(msg.as_bytes(), config.group).await {
                        tracing::debug!(error = %err, "LSD 发送通告失败");
                    }
                }
                received = socket.recv_from(&mut buf) => {
                    if let Ok((len, src)) = received {
                        let text = String::from_utf8_lossy(&buf[..len]);
                        match classify(&text, &info_hash) {
                            LsdMessage::Peer(addr) => {
                                let _ = peers_tx.send(vec![addr]);
                            }
                            LsdMessage::Search { port } => {
                                if port != 0 && port != config.internal_port {
                                    let addr = SocketAddr::new(src.ip(), port);
                                    let _ = peers_tx.send(vec![addr]);
                                }
                                // 单播回复 alive，让搜索方也能发现本端。
                                let reply = build_alive(&location, 900);
                                let _ = socket.send_to(reply.as_bytes(), src).await;
                            }
                            LsdMessage::Ignore => {}
                        }
                    }
                }
            }
        }
    });
    Ok(LsdHandle { local_addr, task })
}

/// 解析后的 LSD 报文含义。
#[derive(Debug, PartialEq, Eq)]
enum LsdMessage {
    /// 同 info_hash 的 alive 通告：对方 `ip:port`。
    Peer(SocketAddr),
    /// 同 info_hash 的 `BT-SEARCH`：对方声明的监听端口。
    Search { port: u16 },
    /// 无关或忽略。
    Ignore,
}

/// 构造 `NOTIFY ssdp:alive` 报文。
fn build_alive(location: &str, max_age: u32) -> String {
    format!(
        "NOTIFY * HTTP/1.1\r\nHost: 239.192.152.143:6771\r\nCache-Control: max-age={max_age}\r\nLocation: {location}\r\nNTS: ssdp:alive\r\n\r\n"
    )
}

/// 解析 LSD 报文：匹配 info_hash 的 `NOTIFY` 或 `BT-SEARCH`，其余忽略。
fn classify(text: &str, info_hash: &[u8; 20]) -> LsdMessage {
    let mut lines = text.lines();
    let Some(first) = lines.next() else {
        return LsdMessage::Ignore;
    };
    let first = first.trim();
    let mut headers = std::collections::HashMap::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
        }
    }
    if first.starts_with("NOTIFY * HTTP/1.1") {
        if headers.get("nts").map(String::as_str) != Some("ssdp:alive") {
            return LsdMessage::Ignore;
        }
        let Some(location) = headers.get("location") else {
            return LsdMessage::Ignore;
        };
        let Ok(url) = url::Url::parse(location) else {
            return LsdMessage::Ignore;
        };
        let path = url.path().trim_start_matches('/');
        if percent_decode(path) != info_hash {
            return LsdMessage::Ignore;
        }
        let Some(port) = url.port() else {
            return LsdMessage::Ignore;
        };
        let Some(host) = url.host_str().and_then(|host| host.parse::<IpAddr>().ok()) else {
            return LsdMessage::Ignore;
        };
        LsdMessage::Peer(SocketAddr::new(host, port))
    } else if first.starts_with("BT-SEARCH * HTTP/1.1") {
        let Some(hash) = headers.get("infohash") else {
            return LsdMessage::Ignore;
        };
        let decoded = hex::decode(hash).ok();
        if decoded.as_deref() != Some(&info_hash[..]) {
            return LsdMessage::Ignore;
        }
        let port = headers
            .get("port")
            .and_then(|port| port.parse::<u16>().ok())
            .unwrap_or(0);
        LsdMessage::Search { port }
    } else {
        LsdMessage::Ignore
    }
}

/// RFC 3986 percent-decoding（`%XX`）；格式错误返回空（自然不匹配 info_hash）。
fn percent_decode(input: &str) -> Vec<u8> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            let hex_part = std::str::from_utf8(&bytes[index + 1..index + 3]).ok();
            match hex_part.and_then(|part| u8::from_str_radix(part, 16).ok()) {
                Some(byte) => {
                    out.push(byte);
                    index += 3;
                    continue;
                }
                None => return Vec::new(),
            }
        }
        out.push(bytes[index]);
        index += 1;
    }
    out
}

/// 探测到达 `target` 所用的本机 IPv4（UDP connect 不发包）；失败回退 127.0.0.1。
fn detect_local_ip(target: SocketAddr) -> Ipv4Addr {
    if let Ok(socket) = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)) {
        if socket.connect(target).is_ok() {
            if let Ok(local) = socket.local_addr() {
                if let IpAddr::V4(v4) = local.ip() {
                    return v4;
                }
            }
        }
    }
    Ipv4Addr::LOCALHOST
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_hash() -> [u8; 20] {
        [0xAB; 20]
    }

    #[tokio::test]
    async fn lsd_announces_and_discovers_peer() {
        let info_hash = sample_hash();
        let mock = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("绑定 mock 失败");
        let mock_addr = mock.local_addr().expect("地址");
        let config = LsdConfig {
            internal_port: 6881,
            announce_interval: Duration::from_millis(40),
            group: mock_addr,
            bind_addr: Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))),
            announce_ip: Some(Ipv4Addr::LOCALHOST),
        };
        let (peers_tx, mut peers_rx) = mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        let handle = spawn_lsd(info_hash, config, peers_tx, cancel.clone()).expect("启动 LSD");

        // mock 收到定期 alive 通告（Location 指向本端监听端口）。
        let mut buf = [0u8; 2048];
        let (len, _) = tokio::time::timeout(Duration::from_secs(2), mock.recv_from(&mut buf))
            .await
            .expect("等待 alive 通告超时")
            .expect("recv 失败");
        let text = String::from_utf8_lossy(&buf[..len]);
        assert!(text.starts_with("NOTIFY * HTTP/1.1"), "{text}");
        assert!(text.contains("Location: http://127.0.0.1:6881/"), "{text}");
        assert!(text.contains("NTS: ssdp:alive"), "{text}");

        // mock 向本端发送同 info_hash 的 alive 通告 → 发现 peer 127.0.0.1:5555。
        let notify = build_alive(
            &format!("http://127.0.0.1:5555/{}", percent_encode(&info_hash)),
            900,
        );
        mock.send_to(notify.as_bytes(), handle.local_addr)
            .await
            .expect("发送通知失败");
        let batch = tokio::time::timeout(Duration::from_secs(2), peers_rx.recv())
            .await
            .expect("等待发现 peer 超时")
            .expect("通道");
        assert_eq!(batch, vec![SocketAddr::from(([127, 0, 0, 1], 5555))]);

        // 不同 info_hash 的通告应被忽略。
        let other = build_alive(
            &format!("http://127.0.0.1:6666/{}", percent_encode(&[0xCD; 20])),
            900,
        );
        mock.send_to(other.as_bytes(), handle.local_addr)
            .await
            .expect("发送通知失败");
        assert!(
            tokio::time::timeout(Duration::from_millis(150), peers_rx.recv())
                .await
                .is_err(),
            "不同 info_hash 不应产生候选"
        );

        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(2), handle.task).await;
    }

    #[tokio::test]
    async fn lsd_responds_to_bt_search() {
        let info_hash = sample_hash();
        let mock = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("绑定 mock 失败");
        let mock_addr = mock.local_addr().expect("地址");
        let config = LsdConfig {
            internal_port: 6881,
            announce_interval: Duration::from_secs(3600),
            group: mock_addr,
            bind_addr: Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))),
            announce_ip: Some(Ipv4Addr::LOCALHOST),
        };
        let (peers_tx, mut peers_rx) = mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        let handle = spawn_lsd(info_hash, config, peers_tx, cancel.clone()).expect("启动 LSD");

        let search = format!(
            "BT-SEARCH * HTTP/1.1\r\nHost: 239.192.152.143:6771\r\nPort: 6666\r\nInfohash: {}\r\nCookie: abc\r\n\r\n",
            hex::encode(info_hash)
        );
        mock.send_to(search.as_bytes(), handle.local_addr)
            .await
            .expect("发送 BT-SEARCH 失败");
        let batch = tokio::time::timeout(Duration::from_secs(2), peers_rx.recv())
            .await
            .expect("等待搜索来源超时")
            .expect("通道");
        assert_eq!(batch, vec![SocketAddr::from(([127, 0, 0, 1], 6666))]);
        // 同时收到单播 alive 回复。
        let mut buf = [0u8; 2048];
        let (len, _) = tokio::time::timeout(Duration::from_secs(2), mock.recv_from(&mut buf))
            .await
            .expect("等待回复超时")
            .expect("recv 失败");
        let text = String::from_utf8_lossy(&buf[..len]);
        assert!(text.starts_with("NOTIFY * HTTP/1.1"), "{text}");
        assert!(text.contains("Location: http://127.0.0.1:6881/"), "{text}");
        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(2), handle.task).await;
    }

    #[test]
    fn classify_rejects_malformed_messages() {
        let hash = sample_hash();
        assert_eq!(classify("garbage", &hash), LsdMessage::Ignore);
        assert_eq!(
            classify("NOTIFY * HTTP/1.1\r\nNTS: ssdp:byebye\r\n\r\n", &hash),
            LsdMessage::Ignore
        );
        let bad_port = format!(
            "NOTIFY * HTTP/1.1\r\nNTS: ssdp:alive\r\nLocation: http://127.0.0.1:abc/{}\r\n\r\n",
            percent_encode(&hash)
        );
        assert_eq!(classify(&bad_port, &hash), LsdMessage::Ignore);
        // percent_encode 与 percent_decode 对 20 字节往返一致。
        assert_eq!(percent_decode(&percent_encode(&hash)), hash);
    }
}
