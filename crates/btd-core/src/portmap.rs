//! 端口映射：NAT-PMP（RFC 6886）与 UPnP IGD（M20，见 `docs/plan.md` §6 M20）。
//!
//! - NAT-PMP：向网关 UDP 5351 发送 TCP 映射请求（内部端口 = 本端监听端口，建议外部端口相同），
//!   按获得的 lifetime 一半周期续期；取消时发送 lifetime=0 释放映射。失败只记录日志并重试。
//! - UPnP：SSDP 组播发现 IGD → HTTP 获取设备描述 → 解析 WANIPConnection/WANPPPConnection 的
//!   `controlURL` → SOAP AddPortMapping / DeletePortMapping（半租期续期，取消时删除）。
//!   解析/网络失败仅记录日志，不影响下载。
//! - 默认关闭：仅当 `EngineConfig.port_mapping = Some(..)` 时由引擎启动独立任务。
//! - 已知限制：UPnP 仅支持 IPv4 IGD 的基本端口映射，描述 XML 解析为简化实现。

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use tokio::net::UdpSocket;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// NAT-PMP 默认网关端口。
pub const NATPMP_PORT: u16 = 5351;
/// UPnP SSDP 组播地址。
pub const SSDP_ADDR: &str = "239.255.255.250:1900";

/// 端口映射配置（默认关闭；由 `EngineConfig.port_mapping = Some(..)` 启用）。
#[derive(Debug, Clone)]
pub struct PortMapConfig {
    /// 本端 BT 监听端口；`0` 表示由引擎填入实际监听端口。
    pub internal_port: u16,
    /// NAT-PMP 网关地址（UDP，默认端口 [`NATPMP_PORT`]）。
    pub gateway: SocketAddr,
    /// NAT-PMP 请求的映射生命周期（秒）。
    pub requested_lifetime_secs: u32,
    /// 等待网关响应的超时。
    pub response_timeout: Duration,
    /// 映射/发现失败后的重试间隔。
    pub retry_interval: Duration,
    /// 覆盖续期间隔（测试用；`None` 使用租期一半）。
    pub renew_interval: Option<Duration>,
    /// 是否同时尝试 UPnP IGD 映射。
    pub enable_upnp: bool,
    /// UPnP 映射租期（秒）。
    pub upnp_lease_secs: u32,
}

impl PortMapConfig {
    /// 以默认参数构造：请求租期 3600s、响应超时 2s、重试 60s、同时启用 UPnP。
    pub fn new(internal_port: u16, gateway: SocketAddr) -> Self {
        Self {
            internal_port,
            gateway,
            requested_lifetime_secs: 3600,
            response_timeout: Duration::from_secs(2),
            retry_interval: Duration::from_secs(60),
            renew_interval: None,
            enable_upnp: true,
            upnp_lease_secs: 3600,
        }
    }
}

/// 启动端口映射任务（NAT-PMP 循环 + 可选 UPnP 子任务）。失败仅记录日志。
pub fn spawn_port_mapping(config: PortMapConfig, cancel: CancellationToken) -> JoinHandle<()> {
    if config.enable_upnp {
        let upnp_cancel = cancel.clone();
        let upnp_config = config.clone();
        tokio::spawn(async move {
            run_upnp(&upnp_config, upnp_cancel).await;
        });
    }
    tokio::spawn(async move {
        run_natpmp(config, cancel).await;
    })
}

/// 构造 NAT-PMP TCP 映射请求（12 字节，版本 0、opcode 2；lifetime=0 表示释放）。
pub fn build_mapping_request(internal_port: u16, lifetime_secs: u32) -> [u8; 12] {
    let port = internal_port.to_be_bytes();
    let life = lifetime_secs.to_be_bytes();
    [
        0, 2, 0, 0, port[0], port[1], port[0], port[1], life[0], life[1], life[2], life[3],
    ]
}

/// 解析 NAT-PMP 映射响应；仅当版本/opcode/result 合法且内部端口匹配时返回（外部端口, 生命周期秒）。
pub fn parse_mapping_response(bytes: &[u8], expected_internal_port: u16) -> Option<(u16, u32)> {
    if bytes.len() < 16 || bytes[0] != 0 || bytes[1] != 130 {
        return None;
    }
    let result = u16::from_be_bytes([bytes[2], bytes[3]]);
    if result != 0 {
        tracing::debug!(result, "NAT-PMP 映射失败");
        return None;
    }
    let internal = u16::from_be_bytes([bytes[8], bytes[9]]);
    if internal != expected_internal_port {
        return None;
    }
    let external = u16::from_be_bytes([bytes[10], bytes[11]]);
    let lifetime = u32::from_be_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]);
    Some((external, lifetime))
}

/// NAT-PMP 后台循环：映射 → 续期 → 取消时释放。
async fn run_natpmp(config: PortMapConfig, cancel: CancellationToken) {
    let Ok(socket) = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).await else {
        tracing::debug!("NAT-PMP 绑定本地 UDP 端口失败");
        return;
    };
    loop {
        let request = build_mapping_request(config.internal_port, config.requested_lifetime_secs);
        let _ = socket.send_to(&request, config.gateway).await;
        let mut buf = [0u8; 64];
        let response =
            tokio::time::timeout(config.response_timeout, socket.recv_from(&mut buf)).await;
        let grant = match response {
            Ok(Ok((len, _src))) => parse_mapping_response(&buf[..len], config.internal_port),
            _ => None,
        };
        if let Some((external_port, lifetime_secs)) = grant {
            tracing::info!(
                internal_port = config.internal_port,
                external_port,
                lifetime_secs,
                gateway = %config.gateway,
                "NAT-PMP 端口映射成功"
            );
            let renew = config
                .renew_interval
                .unwrap_or_else(|| Duration::from_secs((u64::from(lifetime_secs) / 2).max(1)));
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    // 释放映射（lifetime=0），尽力发送一次。
                    let release = build_mapping_request(config.internal_port, 0);
                    let _ = socket.send_to(&release, config.gateway).await;
                    break;
                }
                _ = tokio::time::sleep(renew) => {}
            }
        } else {
            tracing::debug!(gateway = %config.gateway, "NAT-PMP 映射暂未成功，稍后重试");
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                _ = tokio::time::sleep(config.retry_interval) => {}
            }
        }
    }
}

/// 从 IGD 设备描述 XML 中提取 `WANIPConnection`/`WANPPPConnection` 的 controlURL 与服务名。
pub fn parse_control_url(xml: &str) -> Option<(String, &'static str)> {
    for block in xml.split("<service>").skip(1) {
        let service = if block.contains("WANIPConnection") {
            "WANIPConnection"
        } else if block.contains("WANPPPConnection") {
            "WANPPPConnection"
        } else {
            continue;
        };
        let start = block.find("<controlURL>")?;
        let rest = &block[start + "<controlURL>".len()..];
        let end = rest.find("</controlURL>")?;
        let url = rest[..end].trim();
        if !url.is_empty() {
            return Some((url.to_string(), service));
        }
    }
    None
}

/// 构造 AddPortMapping 的 SOAP 请求体。
pub fn build_soap_add(
    service: &str,
    external_port: u16,
    internal_port: u16,
    client_ip: Ipv4Addr,
    lease_secs: u32,
) -> String {
    format!(
        "<?xml version=\"1.0\"?>\r\n<s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\" s:encodingStyle=\"http://schemas.xmlsoap.org/soap/encoding/\"><s:Body><u:AddPortMapping xmlns:u=\"urn:schemas-upnp-org:service:{service}:1\"><NewRemoteHost></NewRemoteHost><NewExternalPort>{external_port}</NewExternalPort><NewProtocol>TCP</NewProtocol><NewInternalPort>{internal_port}</NewInternalPort><NewInternalClient>{client_ip}</NewInternalClient><NewEnabled>1</NewEnabled><NewPortMappingDescription>shoals</NewPortMappingDescription><NewLeaseDuration>{lease_secs}</NewLeaseDuration></u:AddPortMapping></s:Body></s:Envelope>"
    )
}

/// 构造 DeletePortMapping 的 SOAP 请求体。
pub fn build_soap_delete(service: &str, external_port: u16) -> String {
    format!(
        "<?xml version=\"1.0\"?>\r\n<s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\" s:encodingStyle=\"http://schemas.xmlsoap.org/soap/encoding/\"><s:Body><u:DeletePortMapping xmlns:u=\"urn:schemas-upnp-org:service:{service}:1\"><NewRemoteHost></NewRemoteHost><NewExternalPort>{external_port}</NewExternalPort><NewProtocol>TCP</NewProtocol></u:DeletePortMapping></s:Body></s:Envelope>"
    )
}

/// 探测到达 `target` 的本机 IPv4（UPnP 的 NewInternalClient）；失败回退 127.0.0.1。
fn local_ip_for(target: SocketAddr) -> Ipv4Addr {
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

/// 发送 SSDP M-SEARCH 并返回第一个 IGD 描述 URL。
async fn discover_igd() -> Option<String> {
    let Ok(socket) = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).await else {
        return None;
    };
    let target: SocketAddr = SSDP_ADDR.parse().ok()?;
    let message = "M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: \"ssdp:discover\"\r\nMX: 2\r\nST: urn:schemas-upnp-org:device:InternetGatewayDevice:1\r\n\r\n";
    if socket.send_to(message.as_bytes(), target).await.is_err() {
        return None;
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let mut buf = [0u8; 2048];
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return None;
        }
        match tokio::time::timeout(remaining, socket.recv_from(&mut buf)).await {
            Ok(Ok((len, _))) => {
                let text = String::from_utf8_lossy(&buf[..len]);
                for line in text.lines() {
                    if let Some((name, value)) = line.split_once(':') {
                        if name.trim().eq_ignore_ascii_case("location") {
                            return Some(value.trim().to_string());
                        }
                    }
                }
            }
            _ => return None,
        }
    }
}

/// 发送 SOAP 请求；成功（HTTP 2xx）返回 true。
async fn soap_request(
    client: &reqwest::Client,
    control_url: &str,
    service: &str,
    action: &str,
    body: String,
) -> bool {
    let soap_action = format!("\"urn:schemas-upnp-org:service:{service}:1#{action}\"");
    let result = client
        .post(control_url)
        .header("SOAPAction", soap_action)
        .header("Content-Type", "text/xml; charset=\"utf-8\"")
        .timeout(Duration::from_secs(5))
        .body(body)
        .send()
        .await;
    matches!(result, Ok(response) if response.status().is_success())
}

/// UPnP IGD 后台循环：发现 → 添加映射 → 续期；取消时删除映射。
async fn run_upnp(config: &PortMapConfig, cancel: CancellationToken) {
    let Ok(client) = crate::tracker::build_http_client(crate::CONNECT_TIMEOUT) else {
        return;
    };
    let target_ip = local_ip_for(config.gateway);
    loop {
        let Some(location) = discover_igd().await else {
            tracing::debug!("UPnP 未发现 IGD，稍后重试");
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                _ = tokio::time::sleep(config.retry_interval) => continue,
            }
        };
        let description = match client
            .get(&location)
            .timeout(Duration::from_secs(5))
            .send()
            .await
        {
            Ok(response) if response.status().is_success() => {
                response.text().await.unwrap_or_default()
            }
            _ => {
                tracing::debug!("UPnP 获取设备描述失败");
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return,
                    _ = tokio::time::sleep(config.retry_interval) => continue,
                }
            }
        };
        let Some((control_path, service)) = parse_control_url(&description) else {
            tracing::debug!("UPnP 描述中未找到 WANIPConnection/WANPPPConnection");
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                _ = tokio::time::sleep(config.retry_interval) => continue,
            }
        };
        let control_url = match url::Url::parse(&location).and_then(|base| base.join(&control_path))
        {
            Ok(url) => url.to_string(),
            Err(_) => continue,
        };
        loop {
            let add = build_soap_add(
                service,
                config.internal_port,
                config.internal_port,
                target_ip,
                config.upnp_lease_secs,
            );
            if soap_request(&client, &control_url, service, "AddPortMapping", add).await {
                tracing::info!(
                    internal_port = config.internal_port,
                    service,
                    "UPnP 端口映射成功"
                );
                let renew = config.renew_interval.unwrap_or_else(|| {
                    Duration::from_secs((u64::from(config.upnp_lease_secs) / 2).max(1))
                });
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        let delete = build_soap_delete(service, config.internal_port);
                        let _ = soap_request(&client, &control_url, service, "DeletePortMapping", delete).await;
                        return;
                    }
                    _ = tokio::time::sleep(renew) => {}
                }
            } else {
                tracing::debug!("UPnP AddPortMapping 失败，稍后重试");
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return,
                    _ = tokio::time::sleep(config.retry_interval) => break,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    #[test]
    fn natpmp_request_and_response_layout() {
        let request = build_mapping_request(4242, 3600);
        assert_eq!(
            request,
            [0, 2, 0, 0, 0x10, 0x92, 0x10, 0x92, 0, 0, 0x0E, 0x10]
        );
        let mut response = [0u8; 16];
        response[0] = 0;
        response[1] = 130;
        response[8..10].copy_from_slice(&4242u16.to_be_bytes());
        response[10..12].copy_from_slice(&51000u16.to_be_bytes());
        response[12..16].copy_from_slice(&3600u32.to_be_bytes());
        assert_eq!(parse_mapping_response(&response, 4242), Some((51000, 3600)));
        assert_eq!(parse_mapping_response(&response, 1234), None);
        // 非零 result 视为失败。
        response[3] = 1;
        assert_eq!(parse_mapping_response(&response, 4242), None);
    }

    #[tokio::test]
    async fn natpmp_maps_renews_and_releases() {
        let gateway = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("绑定 mock 网关失败");
        let gateway_addr = gateway.local_addr().expect("地址");
        let recorded: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));
        let mock_recorded = Arc::clone(&recorded);
        let mock_task = tokio::spawn(async move {
            let mut buf = [0u8; 64];
            loop {
                let Ok((len, src)) = gateway.recv_from(&mut buf).await else {
                    break;
                };
                if len < 12 {
                    continue;
                }
                let request = buf[..12].to_vec();
                mock_recorded.lock().expect("锁").push(request.clone());
                let lifetime =
                    u32::from_be_bytes([request[8], request[9], request[10], request[11]]);
                if request[1] == 2 && lifetime > 0 {
                    let mut response = [0u8; 16];
                    response[1] = 130;
                    response[8..10].copy_from_slice(&request[4..6]);
                    response[10..12].copy_from_slice(&51000u16.to_be_bytes());
                    response[12..16].copy_from_slice(&3600u32.to_be_bytes());
                    let _ = gateway.send_to(&response, src).await;
                }
            }
        });
        let config = PortMapConfig {
            internal_port: 4242,
            gateway: gateway_addr,
            requested_lifetime_secs: 3600,
            response_timeout: Duration::from_millis(500),
            retry_interval: Duration::from_millis(100),
            renew_interval: Some(Duration::from_millis(60)),
            enable_upnp: false,
            upnp_lease_secs: 3600,
        };
        let cancel = CancellationToken::new();
        let task = spawn_port_mapping(config, cancel.clone());
        // 初次映射 + 至少一次续期。
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let mapping_count = recorded
                .lock()
                .expect("锁")
                .iter()
                .filter(|packet| packet[1] == 2 && packet[8..12] != [0, 0, 0, 0])
                .count();
            if mapping_count >= 2 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "等待续期请求超时：{:?}",
                recorded.lock().expect("锁")
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            recorded.lock().expect("锁")[0],
            build_mapping_request(4242, 3600)
        );
        // 取消后发送 lifetime=0 的释放请求。
        cancel.cancel();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let released = recorded
                .lock()
                .expect("锁")
                .iter()
                .any(|packet| packet[1] == 2 && packet[8..12] == [0, 0, 0, 0]);
            if released {
                break;
            }
            assert!(tokio::time::Instant::now() < deadline, "等待释放请求超时");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
        mock_task.abort();
    }

    #[test]
    fn upnp_control_url_and_soap_bodies() {
        let xml = r#"<root>
            <device><serviceList>
              <service>
                <serviceType>urn:schemas-upnp-org:service:WANIPConnection:1</serviceType>
                <controlURL>/ctl/IPConn</controlURL>
              </service>
              <service>
                <serviceType>urn:schemas-upnp-org:service:WANPPPConnection:1</serviceType>
                <controlURL>/ctl/PPPConn</controlURL>
              </service>
            </serviceList></device>
        </root>"#;
        assert_eq!(
            parse_control_url(xml),
            Some(("/ctl/IPConn".to_string(), "WANIPConnection"))
        );
        assert_eq!(parse_control_url("<root></root>"), None);
        let add = build_soap_add(
            "WANIPConnection",
            6881,
            6881,
            Ipv4Addr::new(192, 168, 1, 10),
            3600,
        );
        assert!(add.contains("AddPortMapping"), "{add}");
        assert!(
            add.contains("<NewExternalPort>6881</NewExternalPort>"),
            "{add}"
        );
        assert!(
            add.contains("<NewInternalClient>192.168.1.10</NewInternalClient>"),
            "{add}"
        );
        let delete = build_soap_delete("WANIPConnection", 6881);
        assert!(delete.contains("DeletePortMapping"), "{delete}");
    }
}
