//! UDP tracker 协议（BEP 15，M10，见 `docs/plan.md` §6 M10）。
//!
//! 流程：`connect` 获取 `connection_id`（64 位）→ `announce` 查询 peers（compact IPv4）。
//! 每个请求在超时后重试，最多 [`MAX_UDP_RETRIES`] 次；tracker 返回的 `action=3` 错误包
//! 解析为 [`TrackerError::UdpTrackerError`]。

use std::net::SocketAddr;
use std::time::Duration;

use tokio::net::UdpSocket;
use tokio::time::timeout;

use crate::tracker::{
    AnnounceEvent, AnnounceParams, AnnounceResponse, DEFAULT_INTERVAL, MAX_INTERVAL, MIN_INTERVAL,
    TrackerError,
};

/// connect 请求的协议魔数（BEP 15）。
pub const PROTOCOL_MAGIC: u64 = 0x0000_0417_2710_1980;
/// action：connect。
pub const ACTION_CONNECT: u32 = 0;
/// action：announce。
pub const ACTION_ANNOUNCE: u32 = 1;
/// action：错误响应。
pub const ACTION_ERROR: u32 = 3;
/// 单个请求的最大发送次数（首次 + 重试）。
pub const MAX_UDP_RETRIES: usize = 3;

/// 判断 tracker URL 是否为 UDP scheme（`udp://`，大小写不敏感）。
pub fn is_udp_scheme(url: &str) -> bool {
    url.split_once("://")
        .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("udp"))
}

/// 解析 `udp://host:port[/path]` 为 socket 地址（域名经系统解析；取第一个结果）。
async fn resolve_udp_url(url: &str) -> Result<SocketAddr, TrackerError> {
    let Some((scheme, rest)) = url.split_once("://") else {
        return Err(TrackerError::InvalidUdpUrl {
            url: url.to_string(),
        });
    };
    if !scheme.eq_ignore_ascii_case("udp") {
        return Err(TrackerError::InvalidUdpUrl {
            url: url.to_string(),
        });
    }
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if authority.is_empty() {
        return Err(TrackerError::InvalidUdpUrl {
            url: url.to_string(),
        });
    }
    let mut addrs =
        tokio::net::lookup_host(authority)
            .await
            .map_err(|_| TrackerError::InvalidUdpUrl {
                url: url.to_string(),
            })?;
    addrs.next().ok_or_else(|| TrackerError::InvalidUdpUrl {
        url: url.to_string(),
    })
}

/// BEP 15 事件编码。
fn event_code(event: Option<AnnounceEvent>) -> u32 {
    match event {
        None => 0,
        Some(AnnounceEvent::Completed) => 1,
        Some(AnnounceEvent::Started) => 2,
        Some(AnnounceEvent::Stopped) => 3,
    }
}

/// 构造 connect 请求（16 字节）。
pub fn build_connect_request(transaction_id: u32) -> [u8; 16] {
    let mut out = [0u8; 16];
    out[..8].copy_from_slice(&PROTOCOL_MAGIC.to_be_bytes());
    out[8..12].copy_from_slice(&ACTION_CONNECT.to_be_bytes());
    out[12..16].copy_from_slice(&transaction_id.to_be_bytes());
    out
}

/// 构造 announce 请求（98 字节）。`key` 为客户端随机标识（BEP 15）。
pub fn build_announce_request(
    connection_id: u64,
    transaction_id: u32,
    key: u32,
    params: &AnnounceParams,
) -> [u8; 98] {
    let mut out = [0u8; 98];
    out[0..8].copy_from_slice(&connection_id.to_be_bytes());
    out[8..12].copy_from_slice(&ACTION_ANNOUNCE.to_be_bytes());
    out[12..16].copy_from_slice(&transaction_id.to_be_bytes());
    out[16..36].copy_from_slice(&params.info_hash);
    out[36..56].copy_from_slice(&params.peer_id);
    out[56..64].copy_from_slice(&params.downloaded.to_be_bytes());
    out[64..72].copy_from_slice(&params.left.to_be_bytes());
    out[72..80].copy_from_slice(&params.uploaded.to_be_bytes());
    out[80..84].copy_from_slice(&event_code(params.event).to_be_bytes());
    // IP 地址字段：0 表示使用请求来源地址。
    out[84..88].copy_from_slice(&0u32.to_be_bytes());
    out[88..92].copy_from_slice(&key.to_be_bytes());
    out[92..96].copy_from_slice(&params.numwant.to_be_bytes());
    out[96..98].copy_from_slice(&params.port.to_be_bytes());
    out
}

/// 解析 connect 响应：返回 `connection_id`。
pub fn parse_connect_response(response: &[u8], transaction_id: u32) -> Result<u64, TrackerError> {
    if response.len() < 16 {
        return Err(TrackerError::UdpResponse {
            reason: "connect 响应过短",
        });
    }
    let action = u32::from_be_bytes([response[0], response[1], response[2], response[3]]);
    let tid = u32::from_be_bytes([response[4], response[5], response[6], response[7]]);
    if action != ACTION_CONNECT || tid != transaction_id {
        return Err(TrackerError::UdpResponse {
            reason: "connect 响应 action/transaction_id 不匹配",
        });
    }
    let mut id = [0u8; 8];
    id.copy_from_slice(&response[8..16]);
    Ok(u64::from_be_bytes(id))
}

/// 解析 announce 响应：返回 [`AnnounceResponse`]（compact IPv4 peers + 夹取后的 interval）。
pub fn parse_announce_response(
    response: &[u8],
    transaction_id: u32,
) -> Result<AnnounceResponse, TrackerError> {
    if response.len() < 20 {
        return Err(TrackerError::UdpResponse {
            reason: "announce 响应过短",
        });
    }
    let action = u32::from_be_bytes([response[0], response[1], response[2], response[3]]);
    let tid = u32::from_be_bytes([response[4], response[5], response[6], response[7]]);
    if action != ACTION_ANNOUNCE || tid != transaction_id {
        return Err(TrackerError::UdpResponse {
            reason: "announce 响应 action/transaction_id 不匹配",
        });
    }
    let interval_raw = u32::from_be_bytes([response[8], response[9], response[10], response[11]]);
    let interval = if interval_raw == 0 {
        DEFAULT_INTERVAL
    } else {
        u64::from(interval_raw).clamp(MIN_INTERVAL, MAX_INTERVAL)
    };
    let peers_bytes = &response[20..];
    if peers_bytes.len() % 6 != 0 {
        return Err(TrackerError::UdpResponse {
            reason: "peers 长度不是 6 的倍数",
        });
    }
    let mut peers = Vec::with_capacity(peers_bytes.len() / 6);
    for chunk in peers_bytes.chunks_exact(6) {
        let ip = std::net::Ipv4Addr::new(chunk[0], chunk[1], chunk[2], chunk[3]);
        let port = u16::from_be_bytes([chunk[4], chunk[5]]);
        peers.push(SocketAddr::from((ip, port)));
    }
    Ok(AnnounceResponse { interval, peers })
}

/// 发送一个 UDP 请求并等待匹配 `transaction_id` 的响应；超时后最多重试到 [`MAX_UDP_RETRIES`] 次。
///
/// tracker 返回 `action=3` 错误包时立即返回 [`TrackerError::UdpTrackerError`]（不重试）。
async fn exchange(
    socket: &UdpSocket,
    addr: SocketAddr,
    request: &[u8],
    transaction_id: u32,
    request_timeout: Duration,
) -> Result<Vec<u8>, TrackerError> {
    let mut buf = vec![0u8; 2048];
    for _attempt in 0..MAX_UDP_RETRIES {
        socket.send_to(request, addr).await?;
        let deadline = tokio::time::Instant::now() + request_timeout;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break; // 本轮超时，重发
            }
            match timeout(remaining, socket.recv_from(&mut buf)).await {
                Ok(Ok((n, _src))) => {
                    let packet = &buf[..n];
                    if packet.len() < 8 {
                        continue; // 过短的数据包忽略，继续等待
                    }
                    let action = u32::from_be_bytes([packet[0], packet[1], packet[2], packet[3]]);
                    let tid = u32::from_be_bytes([packet[4], packet[5], packet[6], packet[7]]);
                    if tid != transaction_id {
                        continue; // 不属于本次请求的响应
                    }
                    if action == ACTION_ERROR {
                        let message = String::from_utf8_lossy(&packet[8..]).into_owned();
                        return Err(TrackerError::UdpTrackerError { message });
                    }
                    return Ok(packet.to_vec());
                }
                Ok(Err(err)) => return Err(TrackerError::Io(err)),
                Err(_) => break, // 本轮超时，重发
            }
        }
    }
    Err(TrackerError::UdpTimeout)
}

/// 向 `udp://` tracker 完成一次 connect + announce（BEP 15）。
///
/// `timeout` 为每个请求单次等待响应的超时（超时后重试至 [`MAX_UDP_RETRIES`] 次）。
pub async fn announce(
    tracker_url: &str,
    params: &AnnounceParams,
    request_timeout: Duration,
) -> Result<AnnounceResponse, TrackerError> {
    let target = resolve_udp_url(tracker_url).await?;
    let bind_addr: SocketAddr = if target.is_ipv6() {
        ([0u16; 8], 0).into()
    } else {
        ([0u8; 4], 0).into()
    };
    let socket = UdpSocket::bind(bind_addr).await?;

    // 1. connect：获取 connection_id。
    let connect_tid: u32 = rand::random();
    let connect_request = build_connect_request(connect_tid);
    let connect_response = exchange(
        &socket,
        target,
        &connect_request,
        connect_tid,
        request_timeout,
    )
    .await?;
    let connection_id = parse_connect_response(&connect_response, connect_tid)?;

    // 2. announce：查询 peers。
    let announce_tid: u32 = rand::random();
    let key: u32 = rand::random();
    let announce_request = build_announce_request(connection_id, announce_tid, key, params);
    let announce_response = exchange(
        &socket,
        target,
        &announce_request,
        announce_tid,
        request_timeout,
    )
    .await?;
    parse_announce_response(&announce_response, announce_tid)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    use crate::tracker::AnnounceParams;

    fn sample_params() -> AnnounceParams {
        let mut info_hash = [0u8; 20];
        for (i, b) in info_hash.iter_mut().enumerate() {
            *b = i as u8;
        }
        let mut peer_id = [0u8; 20];
        peer_id.copy_from_slice(b"-BT0001-ABCDEF123456");
        AnnounceParams {
            info_hash,
            peer_id,
            port: 6881,
            uploaded: 0,
            downloaded: 0,
            left: 32768,
            numwant: 50,
            event: Some(AnnounceEvent::Started),
            ip: None,
        }
    }

    #[test]
    fn udp_scheme_detection() {
        assert!(is_udp_scheme("udp://tracker.example:6969/announce"));
        assert!(is_udp_scheme("UDP://127.0.0.1:6969"));
        assert!(!is_udp_scheme("http://tracker.example/announce"));
        assert!(!is_udp_scheme("udp:/missing"));
        assert!(!is_udp_scheme(""));
    }

    #[test]
    fn connect_request_layout() {
        let req = build_connect_request(0x11223344);
        assert_eq!(req.len(), 16);
        assert_eq!(&req[..8], &PROTOCOL_MAGIC.to_be_bytes());
        assert_eq!(&req[8..12], &0u32.to_be_bytes());
        assert_eq!(&req[12..16], &0x11223344u32.to_be_bytes());
    }

    #[test]
    fn announce_request_layout_and_event_codes() {
        let params = sample_params();
        let req = build_announce_request(0x0102030405060708, 7, 0xAABBCCDD, &params);
        assert_eq!(req.len(), 98);
        assert_eq!(&req[0..8], &0x0102030405060708u64.to_be_bytes());
        assert_eq!(&req[8..12], &ACTION_ANNOUNCE.to_be_bytes());
        assert_eq!(&req[12..16], &7u32.to_be_bytes());
        assert_eq!(&req[16..36], &params.info_hash);
        assert_eq!(&req[36..56], &params.peer_id);
        assert_eq!(&req[56..64], &0u64.to_be_bytes()); // downloaded
        assert_eq!(&req[64..72], &32768u64.to_be_bytes()); // left
        assert_eq!(&req[72..80], &0u64.to_be_bytes()); // uploaded
        assert_eq!(&req[80..84], &2u32.to_be_bytes()); // event started = 2
        assert_eq!(&req[84..88], &0u32.to_be_bytes()); // ip
        assert_eq!(&req[88..92], &0xAABBCCDDu32.to_be_bytes()); // key
        assert_eq!(&req[92..96], &50u32.to_be_bytes()); // numwant
        assert_eq!(&req[96..98], &6881u16.to_be_bytes()); // port

        // 事件编码：None=0、Completed=1、Started=2、Stopped=3。
        for (event, code) in [
            (None, 0u32),
            (Some(AnnounceEvent::Completed), 1),
            (Some(AnnounceEvent::Started), 2),
            (Some(AnnounceEvent::Stopped), 3),
        ] {
            let mut p = params.clone();
            p.event = event;
            let req = build_announce_request(1, 1, 1, &p);
            assert_eq!(&req[80..84], &code.to_be_bytes(), "event={event:?}");
        }
    }

    #[test]
    fn parse_responses_validate_action_tid_and_lengths() {
        // connect 成功。
        let mut resp = [0u8; 16];
        resp[0..4].copy_from_slice(&ACTION_CONNECT.to_be_bytes());
        resp[4..8].copy_from_slice(&9u32.to_be_bytes());
        resp[8..16].copy_from_slice(&0xDEADBEEFCAFEBABEu64.to_be_bytes());
        assert_eq!(
            parse_connect_response(&resp, 9).expect("应成功"),
            0xDEADBEEFCAFEBABE
        );
        // 过短 / action 错 / tid 错。
        assert!(matches!(
            parse_connect_response(&resp[..15], 9),
            Err(TrackerError::UdpResponse { .. })
        ));
        assert!(parse_connect_response(&resp, 10).is_err());
        resp[0] = 1;
        assert!(parse_connect_response(&resp, 9).is_err());

        // announce 成功：interval 与 compact peers。
        let mut a = Vec::new();
        a.extend_from_slice(&ACTION_ANNOUNCE.to_be_bytes());
        a.extend_from_slice(&5u32.to_be_bytes());
        a.extend_from_slice(&1800u32.to_be_bytes());
        a.extend_from_slice(&3u32.to_be_bytes()); // leechers
        a.extend_from_slice(&4u32.to_be_bytes()); // seeders
        a.extend_from_slice(&[1, 2, 3, 4, 0x1F, 0x90, 5, 6, 7, 8, 0x01, 0xBB]);
        let parsed = parse_announce_response(&a, 5).expect("应成功");
        assert_eq!(parsed.interval, 1800);
        assert_eq!(
            parsed.peers,
            vec![
                "1.2.3.4:8080".parse::<SocketAddr>().expect("地址"),
                "5.6.7.8:443".parse::<SocketAddr>().expect("地址"),
            ]
        );
        // interval 夹取：0 → 缺省 1800；30 → 60；99999 → 21600。
        for (raw, expected) in [(0u32, 1800u64), (30, 60), (99999, 21600)] {
            let mut b = a.clone();
            b[8..12].copy_from_slice(&raw.to_be_bytes());
            assert_eq!(
                parse_announce_response(&b, 5).expect("应成功").interval,
                expected
            );
        }
        // peers 长度不是 6 的倍数。
        let mut bad = a.clone();
        bad.push(0);
        assert!(matches!(
            parse_announce_response(&bad, 5),
            Err(TrackerError::UdpResponse { .. })
        ));
        // tid 不匹配 / 过短。
        assert!(parse_announce_response(&a, 6).is_err());
        assert!(parse_announce_response(&a[..19], 5).is_err());
    }

    /// mock UDP tracker 的行为与记录。
    #[derive(Debug, Default)]
    struct MockStats {
        connect_requests: usize,
        announce_requests: Vec<Vec<u8>>,
    }

    /// 启动 mock UDP tracker：响应 connect/announce；`ignore_first_connects` 用于测试重试；
    /// `error_message` 非空时对所有请求回复 action=3 错误包。
    async fn spawn_mock_udp_tracker(
        peers: Vec<SocketAddr>,
        ignore_first_connects: usize,
        error_message: Option<&'static str>,
    ) -> (SocketAddr, Arc<Mutex<MockStats>>) {
        let socket = UdpSocket::bind(("127.0.0.1", 0)).await.expect("绑定失败");
        let addr = socket.local_addr().expect("地址失败");
        let stats: Arc<Mutex<MockStats>> = Arc::new(Mutex::new(MockStats::default()));
        let stats_task = Arc::clone(&stats);
        tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            let mut ignored = 0usize;
            loop {
                let Ok((n, src)) = socket.recv_from(&mut buf).await else {
                    break;
                };
                let packet = &buf[..n];
                if packet.len() < 16 {
                    continue;
                }
                let action = u32::from_be_bytes([packet[8], packet[9], packet[10], packet[11]]);
                let tid = u32::from_be_bytes([packet[12], packet[13], packet[14], packet[15]]);
                if action == ACTION_CONNECT {
                    stats_task.lock().expect("锁").connect_requests += 1;
                    if ignored < ignore_first_connects {
                        ignored += 1;
                        continue; // 丢弃前 N 个 connect，测试超时重试
                    }
                }
                if action == ACTION_ANNOUNCE {
                    stats_task
                        .lock()
                        .expect("锁")
                        .announce_requests
                        .push(packet.to_vec());
                }
                let mut reply = Vec::new();
                if let Some(message) = error_message {
                    reply.extend_from_slice(&ACTION_ERROR.to_be_bytes());
                    reply.extend_from_slice(&tid.to_be_bytes());
                    reply.extend_from_slice(message.as_bytes());
                } else if action == ACTION_CONNECT {
                    reply.extend_from_slice(&ACTION_CONNECT.to_be_bytes());
                    reply.extend_from_slice(&tid.to_be_bytes());
                    reply.extend_from_slice(&0x0102030405060708u64.to_be_bytes());
                } else if action == ACTION_ANNOUNCE {
                    reply.extend_from_slice(&ACTION_ANNOUNCE.to_be_bytes());
                    reply.extend_from_slice(&tid.to_be_bytes());
                    reply.extend_from_slice(&1800u32.to_be_bytes());
                    reply.extend_from_slice(&0u32.to_be_bytes());
                    reply.extend_from_slice(&1u32.to_be_bytes());
                    for peer in &peers {
                        if let SocketAddr::V4(v4) = peer {
                            reply.extend_from_slice(&v4.ip().octets());
                            reply.extend_from_slice(&v4.port().to_be_bytes());
                        }
                    }
                }
                let _ = socket.send_to(&reply, src).await;
            }
        });
        (addr, stats)
    }

    #[tokio::test]
    async fn udp_announce_roundtrip_with_mock_tracker() {
        let peer_a: SocketAddr = "1.2.3.4:8080".parse().expect("地址");
        let peer_b: SocketAddr = "5.6.7.8:443".parse().expect("地址");
        let (addr, stats) = spawn_mock_udp_tracker(vec![peer_a, peer_b], 0, None).await;
        let url = format!("udp://{addr}/announce");
        let response = announce(&url, &sample_params(), Duration::from_millis(500))
            .await
            .expect("announce 应成功");
        assert_eq!(response.interval, 1800);
        assert_eq!(response.peers, vec![peer_a, peer_b]);

        let stats = stats.lock().expect("锁");
        assert_eq!(stats.connect_requests, 1);
        assert_eq!(stats.announce_requests.len(), 1);
        let req = &stats.announce_requests[0];
        assert_eq!(
            &req[0..8],
            &0x0102030405060708u64.to_be_bytes(),
            "应使用 connect 返回的 connection_id"
        );
        assert_eq!(&req[16..36], &sample_params().info_hash, "info_hash");
        assert_eq!(&req[80..84], &2u32.to_be_bytes(), "event=started");
        assert_eq!(&req[96..98], &6881u16.to_be_bytes(), "port");
    }

    #[tokio::test]
    async fn udp_announce_retries_after_lost_packet() {
        // mock tracker 丢弃第一个 connect：客户端应在超时后重发并成功。
        let peer: SocketAddr = "9.9.9.9:6881".parse().expect("地址");
        let (addr, stats) = spawn_mock_udp_tracker(vec![peer], 1, None).await;
        let url = format!("udp://{addr}/announce");
        let response = announce(&url, &sample_params(), Duration::from_millis(60))
            .await
            .expect("重试后应成功");
        assert_eq!(response.peers, vec![peer]);
        assert_eq!(
            stats.lock().expect("锁").connect_requests,
            2,
            "应重试一次 connect"
        );
    }

    #[tokio::test]
    async fn udp_tracker_error_packet_is_reported() {
        let (addr, _stats) = spawn_mock_udp_tracker(Vec::new(), 0, Some("bad request")).await;
        let url = format!("udp://{addr}/announce");
        match announce(&url, &sample_params(), Duration::from_millis(300)).await {
            Err(TrackerError::UdpTrackerError { message }) => {
                assert_eq!(message, "bad request");
            }
            other => panic!("期望 UdpTrackerError，实际：{other:?}"),
        }
    }

    #[tokio::test]
    async fn udp_announce_times_out_without_response() {
        // 启动 tracker 但让它不回包（error 模式没有；用 ignore 丢弃所有 connect）。
        let (addr, _stats) = spawn_mock_udp_tracker(Vec::new(), usize::MAX, None).await;
        let url = format!("udp://{addr}/announce");
        let result = timeout(
            Duration::from_secs(2),
            announce(&url, &sample_params(), Duration::from_millis(30)),
        )
        .await
        .expect("总超时");
        assert!(
            matches!(result, Err(TrackerError::UdpTimeout)),
            "实际：{result:?}"
        );
    }

    #[tokio::test]
    async fn udp_invalid_urls_are_rejected() {
        for bad in ["udp://", "http://tracker.example/announce", "not a url"] {
            assert!(
                matches!(
                    announce(bad, &sample_params(), Duration::from_millis(50)).await,
                    Err(TrackerError::InvalidUdpUrl { .. })
                ),
                "输入 {bad:?}"
            );
        }
    }
}
