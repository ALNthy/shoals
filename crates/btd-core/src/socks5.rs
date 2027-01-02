//! SOCKS5 出站代理（M22，见 `docs/plan.md` §6 M22）。
//!
//! - 自实现 RFC 1928 的 TCP CONNECT 与 RFC 1929 用户名/密码认证，用于 peer 连接；
//! - HTTP(S) tracker 与 web seed 的 HTTP 请求通过 reqwest 的 `socks5h://` 代理（DNS 由代理解析）；
//! - UDP（DHT、UDP tracker）不经 SOCKS5：启用代理时 UDP tracker 视为不可用并跳过，DHT 仅显式开启时
//!   仍直连（任务单已确认不支持 SOCKS5 UDP ASSOCIATE）；
//! - 错误信息区分连接/超时/协议/认证/被拒绝等情形，便于日志排查；不引入新的第三方依赖。

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// SOCKS5 代理配置（地址 + 可选用户名/密码认证）。
#[derive(Debug, Clone)]
pub struct Socks5Proxy {
    /// 代理服务器地址。
    pub addr: SocketAddr,
    /// 用户名（与 `password` 成对出现才启用认证）。
    pub username: Option<String>,
    /// 密码。
    pub password: Option<String>,
}

impl Socks5Proxy {
    /// 无认证的 SOCKS5 代理。
    pub fn new(addr: SocketAddr) -> Self {
        Self {
            addr,
            username: None,
            password: None,
        }
    }

    /// 附加用户名/密码认证（RFC 1929）。
    pub fn with_credentials(
        mut self,
        username: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        self.username = Some(username.into());
        self.password = Some(password.into());
        self
    }

    /// 供 reqwest 使用的代理 URL（`socks5h://[user:pass@]addr`，凭据 percent-encode）。
    pub fn url(&self) -> String {
        match (&self.username, &self.password) {
            (Some(user), Some(pass)) => format!(
                "socks5h://{}:{}@{}",
                crate::tracker::percent_encode(user.as_bytes()),
                crate::tracker::percent_encode(pass.as_bytes()),
                self.addr
            ),
            _ => format!("socks5h://{}", self.addr),
        }
    }
}

/// SOCKS5 连接错误（每种失败原因一个独立变体，`Display` 信息面向用户与日志）。
#[derive(Debug, thiserror::Error)]
pub enum Socks5Error {
    /// 与代理或目标的 TCP/握手 IO 失败。
    #[error("SOCKS5 IO 失败：{0}")]
    Io(#[from] std::io::Error),
    /// 整个连接过程超过超时。
    #[error("SOCKS5 连接超时")]
    Timeout,
    /// 代理返回了不符合 SOCKS5 的报文（版本/地址类型等）。
    #[error("SOCKS5 协议错误：{0}")]
    Protocol(&'static str),
    /// 代理不接受客户端提供的认证方式。
    #[error("SOCKS5 代理不接受可用的认证方式")]
    NoAcceptableMethod,
    /// 代理要求认证但未配置用户名/密码。
    #[error("SOCKS5 代理要求用户名/密码认证，但未配置凭据")]
    AuthenticationRequired,
    /// 用户名/密码认证被拒绝（带 RFC 1929 状态码）。
    #[error("SOCKS5 用户名/密码认证失败（status={0}）")]
    AuthenticationFailed(u8),
    /// CONNECT 被代理拒绝（带 RFC 1928 reply 字段）。
    #[error("SOCKS5 CONNECT 被拒绝（reply={0}）")]
    Reply(u8),
}

/// 经 SOCKS5 代理连接 `target`（TCP CONNECT），返回已建立连接的流。
///
/// `timeout` 覆盖「连接代理 + 认证 + CONNECT」全过程。仅支持 IPv4/IPv6 目标地址。
///
/// # 错误
/// - 连接/读写失败：[`Socks5Error::Io`]；
/// - 超时：[`Socks5Error::Timeout`]；
/// - 认证协商/失败：[`Socks5Error::NoAcceptableMethod`]、[`Socks5Error::AuthenticationRequired`]、
///   [`Socks5Error::AuthenticationFailed`]；
/// - CONNECT 被拒绝：[`Socks5Error::Reply`]；
/// - 代理报文非法：[`Socks5Error::Protocol`]。
pub async fn connect(
    proxy: &Socks5Proxy,
    target: SocketAddr,
    timeout: Duration,
) -> Result<TcpStream, Socks5Error> {
    tokio::time::timeout(timeout, async {
        let mut stream = TcpStream::connect(proxy.addr).await?;
        let has_credentials = proxy.username.is_some() && proxy.password.is_some();

        // 1. 方法协商：no-auth（0x00）；有凭据时同时提供用户名/密码（0x02）。
        let mut methods = vec![0x00u8];
        if has_credentials {
            methods.push(0x02);
        }
        let mut greeting = vec![0x05, methods.len() as u8];
        greeting.extend_from_slice(&methods);
        stream.write_all(&greeting).await?;
        stream.flush().await?;
        let mut method_reply = [0u8; 2];
        stream.read_exact(&mut method_reply).await?;
        if method_reply[0] != 0x05 {
            return Err(Socks5Error::Protocol("方法协商版本不是 5"));
        }
        match method_reply[1] {
            0x00 => {}
            0x02 => {
                let (Some(username), Some(password)) = (&proxy.username, &proxy.password) else {
                    return Err(Socks5Error::AuthenticationRequired);
                };
                if username.len() > 255 || password.len() > 255 {
                    return Err(Socks5Error::Protocol("用户名或密码超过 255 字节"));
                }
                // 2. RFC 1929 用户名/密码子协商。
                let mut auth = vec![0x01, username.len() as u8];
                auth.extend_from_slice(username.as_bytes());
                auth.push(password.len() as u8);
                auth.extend_from_slice(password.as_bytes());
                stream.write_all(&auth).await?;
                stream.flush().await?;
                let mut auth_reply = [0u8; 2];
                stream.read_exact(&mut auth_reply).await?;
                if auth_reply[0] != 0x01 {
                    return Err(Socks5Error::Protocol("认证子协商版本不是 1"));
                }
                if auth_reply[1] != 0x00 {
                    return Err(Socks5Error::AuthenticationFailed(auth_reply[1]));
                }
            }
            0xFF => return Err(Socks5Error::NoAcceptableMethod),
            _ => return Err(Socks5Error::Protocol("代理选择了未提供的认证方式")),
        }

        // 3. CONNECT 请求（IPv4 / IPv6 地址）。
        let mut request = vec![0x05, 0x01, 0x00];
        match target {
            SocketAddr::V4(v4) => {
                request.push(0x01);
                request.extend_from_slice(&v4.ip().octets());
                request.extend_from_slice(&v4.port().to_be_bytes());
            }
            SocketAddr::V6(v6) => {
                request.push(0x04);
                request.extend_from_slice(&v6.ip().octets());
                request.extend_from_slice(&v6.port().to_be_bytes());
            }
        }
        stream.write_all(&request).await?;
        stream.flush().await?;
        let mut reply_head = [0u8; 4];
        stream.read_exact(&mut reply_head).await?;
        if reply_head[0] != 0x05 {
            return Err(Socks5Error::Protocol("CONNECT 回复版本不是 5"));
        }
        if reply_head[1] != 0x00 {
            return Err(Socks5Error::Reply(reply_head[1]));
        }
        // 4. 读取 BND.ADDR + BND.PORT（长度取决于地址类型），丢弃。
        let skip_len = match reply_head[3] {
            0x01 => 4 + 2,
            0x04 => 16 + 2,
            0x03 => {
                let mut len = [0u8; 1];
                stream.read_exact(&mut len).await?;
                usize::from(len[0]) + 2
            }
            _ => return Err(Socks5Error::Protocol("CONNECT 回复地址类型非法")),
        };
        let mut skip = vec![0u8; skip_len];
        stream.read_exact(&mut skip).await?;
        Ok(stream)
    })
    .await
    .map_err(|_| Socks5Error::Timeout)?
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use tokio::net::TcpListener;

    /// 极简 SOCKS5 mock：处理方法协商/认证/CONNECT 并转发到目标；可配置认证与拒绝码。
    async fn spawn_mock_socks5(
        required_auth: Option<(String, String)>,
        reply_code: u8,
    ) -> (SocketAddr, Arc<Mutex<Vec<SocketAddr>>>) {
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("绑定 mock SOCKS5 失败");
        let addr = listener.local_addr().expect("地址");
        let recorded: Arc<Mutex<Vec<SocketAddr>>> = Arc::new(Mutex::new(Vec::new()));
        let recorded_listener = Arc::clone(&recorded);
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let required = required_auth.clone();
                let recorded = Arc::clone(&recorded_listener);
                tokio::spawn(async move {
                    let mut head = [0u8; 2];
                    if stream.read_exact(&mut head).await.is_err() || head[0] != 0x05 {
                        return;
                    }
                    let mut methods = vec![0u8; head[1] as usize];
                    if stream.read_exact(&mut methods).await.is_err() {
                        return;
                    }
                    let method = match &required {
                        Some(_) if methods.contains(&0x02) => 0x02,
                        Some(_) => 0xFF,
                        None if methods.contains(&0x00) => 0x00,
                        None => 0xFF,
                    };
                    if stream.write_all(&[0x05, method]).await.is_err() {
                        return;
                    }
                    if method == 0xFF {
                        return;
                    }
                    if method == 0x02 {
                        let Some((expected_user, expected_pass)) = required else {
                            return;
                        };
                        let mut prefix = [0u8; 2];
                        if stream.read_exact(&mut prefix).await.is_err() {
                            return;
                        }
                        let mut user = vec![0u8; prefix[1] as usize];
                        if stream.read_exact(&mut user).await.is_err() {
                            return;
                        }
                        let mut plen = [0u8; 1];
                        if stream.read_exact(&mut plen).await.is_err() {
                            return;
                        }
                        let mut pass = vec![0u8; plen[0] as usize];
                        if stream.read_exact(&mut pass).await.is_err() {
                            return;
                        }
                        let ok = prefix[0] == 0x01
                            && user == expected_user.as_bytes()
                            && pass == expected_pass.as_bytes();
                        if stream
                            .write_all(&[0x01, if ok { 0 } else { 1 }])
                            .await
                            .is_err()
                        {
                            return;
                        }
                        if !ok {
                            return;
                        }
                    }
                    let mut req = [0u8; 4];
                    if stream.read_exact(&mut req).await.is_err() {
                        return;
                    }
                    let target = match req[3] {
                        0x01 => {
                            let mut addr = [0u8; 6];
                            if stream.read_exact(&mut addr).await.is_err() {
                                return;
                            }
                            SocketAddr::from((
                                [addr[0], addr[1], addr[2], addr[3]],
                                u16::from_be_bytes([addr[4], addr[5]]),
                            ))
                        }
                        0x04 => {
                            let mut addr = [0u8; 18];
                            if stream.read_exact(&mut addr).await.is_err() {
                                return;
                            }
                            let mut octets = [0u8; 16];
                            octets.copy_from_slice(&addr[..16]);
                            SocketAddr::from((
                                std::net::Ipv6Addr::from(octets),
                                u16::from_be_bytes([addr[16], addr[17]]),
                            ))
                        }
                        0x03 => {
                            let mut len = [0u8; 1];
                            if stream.read_exact(&mut len).await.is_err() {
                                return;
                            }
                            let mut host = vec![0u8; len[0] as usize];
                            let mut port = [0u8; 2];
                            if stream.read_exact(&mut host).await.is_err()
                                || stream.read_exact(&mut port).await.is_err()
                            {
                                return;
                            }
                            let Ok(ip) = std::str::from_utf8(&host)
                                .ok()
                                .and_then(|text| text.parse().ok())
                                .ok_or(())
                            else {
                                return;
                            };
                            SocketAddr::new(ip, u16::from_be_bytes(port))
                        }
                        _ => return,
                    };
                    recorded.lock().expect("锁").push(target);
                    if reply_code != 0 {
                        let _ = stream
                            .write_all(&[0x05, reply_code, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
                            .await;
                        return;
                    }
                    let Ok(mut upstream) = TcpStream::connect(target).await else {
                        let _ = stream
                            .write_all(&[0x05, 0x05, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
                            .await;
                        return;
                    };
                    if stream
                        .write_all(&[0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
                        .await
                        .is_err()
                    {
                        return;
                    }
                    let _ = tokio::io::copy_bidirectional(&mut stream, &mut upstream).await;
                });
            }
        });
        (addr, recorded)
    }

    async fn spawn_echo_server() -> SocketAddr {
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("绑定 echo");
        let addr = listener.local_addr().expect("地址");
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 64];
                    while let Ok(n) = stream.read(&mut buf).await {
                        if n == 0 || stream.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        addr
    }

    #[tokio::test]
    async fn socks5_no_auth_tunnels_tcp() {
        let echo = spawn_echo_server().await;
        let (proxy_addr, recorded) = spawn_mock_socks5(None, 0).await;
        let proxy = Socks5Proxy::new(proxy_addr);
        let mut stream = connect(&proxy, echo, Duration::from_secs(2))
            .await
            .expect("无认证 SOCKS5 连接应成功");
        stream.write_all(b"ping").await.expect("写失败");
        let mut buf = [0u8; 4];
        stream.read_exact(&mut buf).await.expect("读失败");
        assert_eq!(&buf, b"ping");
        assert_eq!(*recorded.lock().expect("锁"), vec![echo]);
    }

    #[tokio::test]
    async fn socks5_user_password_auth_and_failures() {
        let echo = spawn_echo_server().await;
        let (proxy_addr, _recorded) =
            spawn_mock_socks5(Some(("user".into(), "pass".into())), 0).await;
        let good = Socks5Proxy::new(proxy_addr).with_credentials("user", "pass");
        let stream = connect(&good, echo, Duration::from_secs(2))
            .await
            .expect("正确凭据应成功");
        drop(stream);

        let bad = Socks5Proxy::new(proxy_addr).with_credentials("user", "wrong");
        match connect(&bad, echo, Duration::from_secs(2)).await {
            Err(Socks5Error::AuthenticationFailed(1)) => {}
            other => panic!("期望 AuthenticationFailed(1)，实际：{other:?}"),
        }
        let no_creds = Socks5Proxy::new(proxy_addr);
        match connect(&no_creds, echo, Duration::from_secs(2)).await {
            Err(Socks5Error::NoAcceptableMethod) => {}
            other => panic!("期望 NoAcceptableMethod，实际：{other:?}"),
        }

        // CONNECT 被拒绝：返回 Reply(code)。
        let (reject_addr, _) = spawn_mock_socks5(None, 5).await;
        match connect(&Socks5Proxy::new(reject_addr), echo, Duration::from_secs(2)).await {
            Err(Socks5Error::Reply(5)) => {}
            other => panic!("期望 Reply(5)，实际：{other:?}"),
        }
    }

    #[test]
    fn proxy_url_formats_credentials_and_ipv6() {
        let plain = Socks5Proxy::new("127.0.0.1:1080".parse().expect("addr"));
        assert_eq!(plain.url(), "socks5h://127.0.0.1:1080");
        let auth = plain.with_credentials("u@x", "p:w");
        assert_eq!(auth.url(), "socks5h://u%40x:p%3Aw@127.0.0.1:1080");
        let v6 = Socks5Proxy::new("[::1]:1080".parse().expect("addr"));
        assert_eq!(v6.url(), "socks5h://[::1]:1080");
    }
}
