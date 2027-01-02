//! DHT（BEP 5，M10，见 `docs/plan.md` §6 M10）的简化实现。
//!
//! 组件：
//! - KRPC 编解码（UDP 上的 bencode 字典：query `y=q` / response `y=r` / error `y=e`）；
//! - compact 编码：节点信息（20 字节 id + 4 字节 IPv4 + 2 字节端口 = 26 字节）、
//!   peer 信息（6 字节 IPv4 + 端口）；
//! - [`RoutingTable`]：160 个 k-bucket（k = [`K_BUCKET`]），按 XOR 距离取最近节点；
//! - **token**：`SHA-1(secret ‖ IP)[..8]`，绑定来源 IP，支持当前/上一代 secret（周期轮换），
//!   `announce_peer` 必须携带有效 token；
//! - [`PeerStore`]：保存 `announce_peer` 通告的 peer，带过期时间；
//! - [`spawn_dht`]：启动服务器任务（响应 `ping` / `find_node` / `get_peers` / `announce_peer`）
//!   与客户端任务（bootstrap 后周期性地对目标 `info_hash` 做 `get_peers` 迭代查询，
//!   向返回 token 的节点 `announce_peer` 并本地登记，把发现的 peer 通过 channel 交给引擎）。
//!
//! 简化点：只支持 IPv4 compact 节点/peer；`announce_peer` 通告的 peer 同时登记在本地 store
//! （使本地互通场景无需完整的 Kademlia 收敛）；不实现路由表的节点驱逐与桶分裂。

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rand::RngCore;
use sha1::{Digest, Sha1};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::bencode::{self, Node};

/// 节点 ID（20 字节）。
pub type NodeId = [u8; 20];

/// k-bucket 大小。
pub const K_BUCKET: usize = 8;

/// 默认 token 轮换周期。
pub const DEFAULT_TOKEN_ROTATE_INTERVAL: Duration = Duration::from_secs(300);

/// 通告的 peer 默认过期时间。
pub const PEER_EXPIRE: Duration = Duration::from_secs(30 * 60);

/// 单次 KRPC 请求等待响应的默认超时。
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

/// 默认的 lookup/announce 周期。
pub const DEFAULT_LOOKUP_INTERVAL: Duration = Duration::from_secs(60);

/// 每轮 lookup 最多查询的节点数（M28 适配：并行迭代后提高上限，公网更易收敛到持有目标
/// info_hash 的节点）。
const LOOKUP_MAX_NODES: usize = 64;
/// 每批并行发送 `get_peers` 的节点数（M28 适配：公网部分节点不响应，足够大的并发可加速收敛）。
const LOOKUP_FANOUT: usize = 16;
/// 候选节点池上限（M28 适配；超出后不再接纳新节点，避免被恶意/海量 nodes 撑大）。
const LOOKUP_MAX_CANDIDATES: usize = 128;

/// 单个 info_hash 在 peer store 中最多保存的 peer 数。
const PEER_STORE_LIMIT: usize = 100;

/// DHT 配置。
#[derive(Debug, Clone)]
pub struct DhtConfig {
    /// UDP 监听端口（`0` 由系统分配）。
    pub listen_port: u16,
    /// bootstrap 节点地址（用于首次查询并加入路由表）；可为空。
    pub bootstrap: Vec<SocketAddr>,
    /// 周期 lookup / announce 间隔。
    pub lookup_interval: Duration,
    /// 单次 KRPC 请求等待响应的超时。
    pub request_timeout: Duration,
    /// token secret 轮换周期。
    pub token_rotate_interval: Duration,
}

impl DhtConfig {
    /// 用默认参数构造（lookup 60s、请求超时 2s、token 轮换 300s）。
    pub fn new(listen_port: u16) -> Self {
        Self {
            listen_port,
            bootstrap: Vec::new(),
            lookup_interval: DEFAULT_LOOKUP_INTERVAL,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            token_rotate_interval: DEFAULT_TOKEN_ROTATE_INTERVAL,
        }
    }
}

// ---------------------------------------------------------------------------
// KRPC 消息
// ---------------------------------------------------------------------------

/// KRPC 消息（BEP 5）。
#[derive(Debug, Clone, PartialEq)]
pub enum KrpcMessage {
    /// 查询（`y=q`）：方法名与方法参数（字典）。
    Query {
        /// 事务 id（原样回显）。
        transaction: Vec<u8>,
        /// 方法名：`ping` / `find_node` / `get_peers` / `announce_peer`。
        method: String,
        /// 参数字典（`a`）。
        args: Node,
    },
    /// 响应（`y=r`）：返回内容（字典）。
    Response {
        /// 事务 id。
        transaction: Vec<u8>,
        /// 返回字典（`r`）。
        values: Node,
    },
    /// 错误（`y=e`）：`[code, message]`。
    Error {
        /// 事务 id。
        transaction: Vec<u8>,
        /// 错误码（201 通用 / 202 服务器 / 203 协议 / 204 方法未知）。
        code: i64,
        /// 错误文本。
        message: String,
    },
}

/// 构造 KRPC query 字节。
pub fn build_query(transaction: &[u8], method: &str, args: Vec<(&str, Node)>) -> Vec<u8> {
    Node::dict(vec![
        ("t", Node::bytes(transaction)),
        ("y", Node::bytes("q")),
        ("q", Node::bytes(method.as_bytes())),
        ("a", Node::dict(args)),
    ])
    .encode()
}

/// 构造 KRPC response 字节。
pub fn build_response(transaction: &[u8], values: Vec<(&str, Node)>) -> Vec<u8> {
    Node::dict(vec![
        ("t", Node::bytes(transaction)),
        ("y", Node::bytes("r")),
        ("r", Node::dict(values)),
    ])
    .encode()
}

/// 构造 KRPC error 字节。
pub fn build_error(transaction: &[u8], code: i64, message: &str) -> Vec<u8> {
    Node::dict(vec![
        ("t", Node::bytes(transaction)),
        ("y", Node::bytes("e")),
        (
            "e",
            Node::list(vec![Node::integer(code), Node::bytes(message)]),
        ),
    ])
    .encode()
}

/// 解析 KRPC 消息；字段缺失或类型错误返回错误文本。
pub fn parse_message(data: &[u8]) -> Result<KrpcMessage, String> {
    let root = bencode::parse(data).map_err(|err| format!("不是合法 bencode：{err}"))?;
    if root.as_dict().is_none() {
        return Err("KRPC 消息必须是字典".to_string());
    }
    let transaction = root
        .get(b"t")
        .and_then(Node::as_bytes)
        .ok_or_else(|| "KRPC 消息缺少 t".to_string())?
        .to_vec();
    let y = root
        .get(b"y")
        .and_then(Node::as_bytes)
        .ok_or_else(|| "KRPC 消息缺少 y".to_string())?;
    match y {
        b"q" => {
            let method_bytes = root
                .get(b"q")
                .and_then(Node::as_bytes)
                .ok_or_else(|| "query 缺少 q".to_string())?;
            let method = std::str::from_utf8(method_bytes)
                .map_err(|_| "q 不是合法 UTF-8".to_string())?
                .to_string();
            let args = root.get(b"a").ok_or_else(|| "query 缺少 a".to_string())?;
            if args.as_dict().is_none() {
                return Err("a 必须是字典".to_string());
            }
            Ok(KrpcMessage::Query {
                transaction,
                method,
                args: args.clone(),
            })
        }
        b"r" => {
            let values = root
                .get(b"r")
                .ok_or_else(|| "response 缺少 r".to_string())?;
            if values.as_dict().is_none() {
                return Err("r 必须是字典".to_string());
            }
            Ok(KrpcMessage::Response {
                transaction,
                values: values.clone(),
            })
        }
        b"e" => {
            let list = root
                .get(b"e")
                .and_then(Node::as_list)
                .ok_or_else(|| "error 缺少 e 列表".to_string())?;
            let code = list
                .first()
                .and_then(Node::as_integer)
                .ok_or_else(|| "e[0] 应为错误码整数".to_string())?;
            let message = list
                .get(1)
                .and_then(Node::as_bytes)
                .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
                .unwrap_or_default();
            Ok(KrpcMessage::Error {
                transaction,
                code,
                message,
            })
        }
        _ => Err("未知的 y 类型".to_string()),
    }
}

// ---------------------------------------------------------------------------
// compact 编码
// ---------------------------------------------------------------------------

/// 编码 compact 节点信息（每项 26 字节：20 id + 4 IPv4 + 2 端口大端）；非 IPv4 地址跳过。
pub fn encode_nodes(nodes: &[(NodeId, SocketAddr)]) -> Vec<u8> {
    let mut out = Vec::new();
    for (id, addr) in nodes {
        if let SocketAddr::V4(v4) = addr {
            out.extend_from_slice(id);
            out.extend_from_slice(&v4.ip().octets());
            out.extend_from_slice(&v4.port().to_be_bytes());
        }
    }
    out
}

/// 解码 compact 节点信息；长度不是 26 的倍数返回错误。
pub fn decode_nodes(bytes: &[u8]) -> Result<Vec<(NodeId, SocketAddr)>, String> {
    if bytes.len() % 26 != 0 {
        return Err("nodes 长度不是 26 的倍数".to_string());
    }
    Ok(bytes
        .chunks_exact(26)
        .map(|chunk| {
            let mut id = [0u8; 20];
            id.copy_from_slice(&chunk[..20]);
            let ip = Ipv4Addr::new(chunk[20], chunk[21], chunk[22], chunk[23]);
            let port = u16::from_be_bytes([chunk[24], chunk[25]]);
            (id, SocketAddr::from((ip, port)))
        })
        .collect())
}

/// 编码 compact peer（6 字节：IPv4 4 字节 + 端口 2 字节大端）；非 IPv4 返回 `None`。
pub fn encode_peer(addr: SocketAddr) -> Option<[u8; 6]> {
    match addr {
        SocketAddr::V4(v4) => {
            let octets = v4.ip().octets();
            let port = v4.port().to_be_bytes();
            Some([octets[0], octets[1], octets[2], octets[3], port[0], port[1]])
        }
        SocketAddr::V6(_) => None,
    }
}

/// 解码单个 compact peer（必须恰好 6 字节）。
pub fn decode_peer(bytes: &[u8]) -> Option<SocketAddr> {
    if bytes.len() != 6 {
        return None;
    }
    let ip = Ipv4Addr::new(bytes[0], bytes[1], bytes[2], bytes[3]);
    let port = u16::from_be_bytes([bytes[4], bytes[5]]);
    Some(SocketAddr::from((ip, port)))
}

/// 取出字段的 20 字节值（节点 id / info_hash）。
fn bytes20(node: &Node) -> Option<NodeId> {
    node.as_bytes()
        .and_then(|bytes| <[u8; 20]>::try_from(bytes).ok())
}

// ---------------------------------------------------------------------------
// 路由表
// ---------------------------------------------------------------------------

/// 路由表中的一个节点。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeInfo {
    /// 节点 id。
    pub id: NodeId,
    /// 节点 UDP 地址。
    pub addr: SocketAddr,
}

/// Kademlia 路由表：160 个 k-bucket（不分裂），按与本地节点 id 的 XOR 距离分桶。
#[derive(Debug)]
pub struct RoutingTable {
    local_id: NodeId,
    buckets: Vec<Vec<NodeInfo>>,
}

impl RoutingTable {
    /// 创建以 `local_id` 为本地节点的空路由表。
    pub fn new(local_id: NodeId) -> Self {
        Self {
            local_id,
            buckets: vec![Vec::new(); 160],
        }
    }

    /// 两个 id 的 XOR 距离中最高不同位的位置（0 = 最高位不同），即桶下标。
    fn bucket_index(local_id: &NodeId, id: &NodeId) -> usize {
        for (index, (a, b)) in local_id.iter().zip(id.iter()).enumerate() {
            let diff = a ^ b;
            if diff != 0 {
                return index * 8 + diff.leading_zeros() as usize;
            }
        }
        159
    }

    /// 插入或刷新节点：与本地同 id 忽略；桶满则忽略新节点。
    pub fn insert(&mut self, id: NodeId, addr: SocketAddr) {
        if id == self.local_id {
            return;
        }
        let index = Self::bucket_index(&self.local_id, &id);
        let bucket = &mut self.buckets[index];
        if let Some(existing) = bucket.iter_mut().find(|node| node.id == id) {
            existing.addr = addr;
            return;
        }
        if bucket.len() < K_BUCKET {
            bucket.push(NodeInfo { id, addr });
        }
    }

    /// 与 `target` XOR 距离最近的至多 `count` 个节点（升序）。
    pub fn closest(&self, target: &NodeId, count: usize) -> Vec<NodeInfo> {
        let mut all: Vec<&NodeInfo> = self.buckets.iter().flatten().collect();
        all.sort_by_key(|node| xor_distance(&node.id, target));
        all.into_iter().take(count).cloned().collect()
    }

    /// 路由表中的节点总数。
    pub fn len(&self) -> usize {
        self.buckets.iter().map(Vec::len).sum()
    }

    /// 路由表是否为空。
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// XOR 距离 `a ⊕ b`（按字节序比较即得距离大小）。
fn xor_distance(a: &NodeId, b: &NodeId) -> NodeId {
    let mut out = [0u8; 20];
    for (i, slot) in out.iter_mut().enumerate() {
        *slot = a[i] ^ b[i];
    }
    out
}

// ---------------------------------------------------------------------------
// token 与 peer store
// ---------------------------------------------------------------------------

/// token secret（当前与上一代；用于平滑轮换）。
#[derive(Debug, Clone)]
pub struct TokenSecrets {
    current: [u8; 16],
    previous: [u8; 16],
}

impl Default for TokenSecrets {
    fn default() -> Self {
        Self::new()
    }
}

impl TokenSecrets {
    /// 用随机 secret 初始化。
    pub fn new() -> Self {
        Self {
            current: random_secret(),
            previous: random_secret(),
        }
    }

    /// 轮换：上一代 ← 当前，当前 ← 新随机值。
    pub fn rotate(&mut self) {
        self.previous = self.current;
        self.current = random_secret();
    }
}

fn random_secret() -> [u8; 16] {
    let mut secret = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut secret);
    secret
}

/// 计算 token：`SHA-1(secret ‖ ip)[..8]`（与来源 IP 绑定）。
pub fn make_token(secret: &[u8; 16], ip: IpAddr) -> Vec<u8> {
    let mut hasher = Sha1::new();
    hasher.update(secret);
    match ip {
        IpAddr::V4(v4) => hasher.update(v4.octets()),
        IpAddr::V6(v6) => hasher.update(v6.octets()),
    }
    let digest = hasher.finalize();
    digest[..8].to_vec()
}

/// token 是否等于当前或上一代 secret 对应的值。
pub fn token_valid(secrets: &TokenSecrets, ip: IpAddr, token: &[u8]) -> bool {
    token == make_token(&secrets.current, ip) || token == make_token(&secrets.previous, ip)
}

/// peer store 中的一条记录。
#[derive(Debug, Clone)]
struct StoredPeer {
    addr: SocketAddr,
    expires: Instant,
}

/// 保存 `announce_peer` 通告的 peer（按 info_hash 分组、带过期时间）。
#[derive(Debug, Default)]
pub struct PeerStore {
    peers: HashMap<NodeId, Vec<StoredPeer>>,
}

impl PeerStore {
    /// 登记一个 peer（刷新已有地址的过期时间；每个 info_hash 最多保存 [`PEER_STORE_LIMIT`] 个）。
    pub fn store(&mut self, info_hash: NodeId, addr: SocketAddr, now: Instant, ttl: Duration) {
        let list = self.peers.entry(info_hash).or_default();
        list.retain(|peer| peer.expires > now && peer.addr != addr);
        if list.len() >= PEER_STORE_LIMIT {
            list.remove(0);
        }
        list.push(StoredPeer {
            addr,
            expires: now + ttl,
        });
    }

    /// 取出 info_hash 对应的未过期 peer。
    pub fn get(&mut self, info_hash: &NodeId, now: Instant) -> Vec<SocketAddr> {
        let Some(list) = self.peers.get_mut(info_hash) else {
            return Vec::new();
        };
        list.retain(|peer| peer.expires > now);
        list.iter().map(|peer| peer.addr).collect()
    }
}

// ---------------------------------------------------------------------------
// 节点状态与任务
// ---------------------------------------------------------------------------

/// DHT 节点共享状态（服务器任务与客户端任务共用）。
struct DhtState {
    node_id: NodeId,
    routing: RoutingTable,
    token_secrets: TokenSecrets,
    peer_store: PeerStore,
    peer_ttl: Duration,
}

/// 已启动的 DHT 句柄。
pub struct DhtHandle {
    /// 实际绑定的 UDP 地址（含系统分配的端口）。
    pub local_addr: SocketAddr,
    /// 服务器任务（响应 KRPC 查询、转发响应给客户端任务）。
    pub server: JoinHandle<()>,
    /// 客户端任务（bootstrap、周期 lookup / announce，向 `peers_tx` 发送发现的 peer）。
    pub client: JoinHandle<()>,
}

fn random_node_id() -> NodeId {
    let mut id = [0u8; 20];
    rand::thread_rng().fill_bytes(&mut id);
    id
}

/// 启动 DHT 节点：绑定 `0.0.0.0:listen_port`，运行服务器与客户端任务。
///
/// 客户端任务会周期性对 `info_hash` 做 `get_peers` 查询、向返回 token 的节点 `announce_peer`
/// 通告 `announce_peer` 地址，并把发现的 peer 通过 `peers_tx` 发给引擎。
/// 监听地址会以 `dht_port = <port>` 记录到 tracing 日志。
///
/// # 错误
/// UDP 绑定失败时返回 IO 错误。
pub async fn spawn_dht(
    config: DhtConfig,
    info_hash: NodeId,
    announce_peer: SocketAddr,
    peers_tx: mpsc::UnboundedSender<Vec<SocketAddr>>,
    cancel: CancellationToken,
) -> Result<DhtHandle, std::io::Error> {
    let bind_addr = SocketAddr::from(([0, 0, 0, 0], config.listen_port));
    let socket = Arc::new(UdpSocket::bind(bind_addr).await?);
    let local_addr = socket.local_addr()?;
    tracing::info!(dht_port = local_addr.port(), "DHT 监听已启动");

    let node_id = random_node_id();
    let state = Arc::new(Mutex::new(DhtState {
        node_id,
        routing: RoutingTable::new(node_id),
        token_secrets: TokenSecrets::new(),
        peer_store: PeerStore::default(),
        peer_ttl: PEER_EXPIRE,
    }));
    let (responses_tx, responses_rx) = mpsc::unbounded_channel();
    let server = tokio::spawn(dht_server_task(
        Arc::clone(&socket),
        Arc::clone(&state),
        responses_tx,
        cancel.clone(),
        config.token_rotate_interval,
    ));
    let client = tokio::spawn(dht_client_task(
        socket,
        state,
        info_hash,
        announce_peer,
        config,
        responses_rx,
        peers_tx,
        cancel,
    ));
    Ok(DhtHandle {
        local_addr,
        server,
        client,
    })
}

/// 对单个 info_hash 执行一次 DHT `get_peers` 查询并返回发现的 peer（M28 适配：
/// 无 tracker 的磁力链接在元数据获取阶段经 DHT 发现候选 peer）。
///
/// 与 [`spawn_dht`] 不同，本函数不常驻：临时绑定 `config.listen_port`（0 = 随机）的 UDP socket，
/// 在 `timeout` 内做一轮并行迭代 lookup（[`lookup_and_announce`]），**一旦通过 progress 收到
/// 首批 peer 后只再等一个短暂收集窗口（300 ms）即提前结束并返回**，把剩余时间留给元数据拉取；
/// 未发现 peer 时等满 `timeout` 返回空。关闭临时任务后返回去重、保留首次出现顺序的 peer。
/// `bootstrap` 为空且路由表为空时立即返回空列表。绑定失败返回空列表（仅 IPv4，同 [`spawn_dht`]）。
pub async fn lookup_peers(
    config: &DhtConfig,
    info_hash: NodeId,
    announce_peer: SocketAddr,
    timeout: Duration,
) -> Vec<SocketAddr> {
    let bind_addr = SocketAddr::from(([0, 0, 0, 0], config.listen_port));
    let Ok(socket) = UdpSocket::bind(bind_addr).await else {
        return Vec::new();
    };
    let socket = Arc::new(socket);
    let node_id = random_node_id();
    let state = Arc::new(Mutex::new(DhtState {
        node_id,
        routing: RoutingTable::new(node_id),
        token_secrets: TokenSecrets::new(),
        peer_store: PeerStore::default(),
        peer_ttl: PEER_EXPIRE,
    }));
    let (responses_tx, mut responses_rx) = mpsc::unbounded_channel();
    let cancel = CancellationToken::new();
    let server = tokio::spawn(dht_server_task(
        Arc::clone(&socket),
        Arc::clone(&state),
        responses_tx,
        cancel.clone(),
        config.token_rotate_interval,
    ));
    // 外层 future 被取消（例如 HTTP 请求超时）时也要停止临时 server 任务，避免泄漏。
    struct DhtCleanup {
        cancel: CancellationToken,
        abort: tokio::task::AbortHandle,
    }
    impl Drop for DhtCleanup {
        fn drop(&mut self) {
            self.cancel.cancel();
            self.abort.abort();
        }
    }
    let _cleanup = DhtCleanup {
        cancel: cancel.clone(),
        abort: server.abort_handle(),
    };
    let started = tokio::time::Instant::now();
    let (progress_tx, mut progress_rx) = mpsc::unbounded_channel::<Vec<SocketAddr>>();
    let mut tid_counter: u32 = rand::random();
    let mut discovered: Vec<SocketAddr> = Vec::new();
    let push_peers = |chunk: Vec<SocketAddr>, discovered: &mut Vec<SocketAddr>| {
        for peer in chunk {
            if !discovered.contains(&peer) {
                discovered.push(peer);
            }
        }
    };
    {
        let mut lookup = Box::pin(lookup_and_announce(
            &socket,
            &state,
            &mut responses_rx,
            &info_hash,
            announce_peer,
            &config.bootstrap,
            config.request_timeout,
            &mut tid_counter,
            Some(&progress_tx),
        ));
        let deadline = tokio::time::Instant::now() + timeout;
        // M28 适配：首批 peer 到达后继续收集一段时间（公网多数候选不可连，需要足够多的候选
        // 供并发拉取）；最多再等 `GRACE_AFTER_FIRST`，或收满 `MIN_PEERS` 个后再等 `GRACE_FULL`
        // 即提前返回（把时间留给元数据拉取）。
        const MIN_PEERS: usize = 16;
        const GRACE_AFTER_FIRST: Duration = Duration::from_millis(1500);
        const GRACE_FULL: Duration = Duration::from_millis(200);
        let mut grace_deadline: Option<tokio::time::Instant> = None;
        loop {
            let wait_until = grace_deadline.unwrap_or(deadline);
            if tokio::time::Instant::now() >= wait_until {
                break;
            }
            tokio::select! {
                biased;
                result = &mut lookup => {
                    push_peers(result, &mut discovered);
                    break;
                }
                chunk = progress_rx.recv() => {
                    if let Some(chunk) = chunk {
                        push_peers(chunk, &mut discovered);
                        let now = tokio::time::Instant::now();
                        grace_deadline.get_or_insert(now + GRACE_AFTER_FIRST);
                        if discovered.len() >= MIN_PEERS {
                            let short = now + GRACE_FULL;
                            grace_deadline = Some(grace_deadline.map_or(short, |cur| cur.min(short)));
                        }
                    }
                }
                _ = tokio::time::sleep_until(wait_until) => break,
            }
        }
    }
    tracing::debug!(
        peers = discovered.len(),
        elapsed_ms = started.elapsed().as_millis(),
        "DHT 一次性查找结束"
    );
    cancel.cancel();
    let _ = server.await;
    discovered
}

/// 服务器任务：处理收到的 KRPC 查询；把 Response/Error 转发给客户端任务。
async fn dht_server_task(
    socket: Arc<UdpSocket>,
    state: Arc<Mutex<DhtState>>,
    responses_tx: mpsc::UnboundedSender<(SocketAddr, KrpcMessage)>,
    cancel: CancellationToken,
    token_rotate_interval: Duration,
) {
    let mut buf = vec![0u8; 8192];
    let mut rotate = tokio::time::interval(token_rotate_interval);
    rotate.tick().await; // 第一次立即触发，跳过
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            _ = rotate.tick() => {
                let mut guard = state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                guard.token_secrets.rotate();
            }
            result = socket.recv_from(&mut buf) => {
                let Ok((n, src)) = result else { continue; };
                let Ok(message) = parse_message(&buf[..n]) else { continue; };
                match message {
                    KrpcMessage::Response { .. } | KrpcMessage::Error { .. } => {
                        let _ = responses_tx.send((src, message));
                    }
                    KrpcMessage::Query { .. } => {
                        if let Some(reply) = handle_query(&state, &message, src, Instant::now()) {
                            let _ = socket.send_to(&reply, src).await;
                        }
                    }
                }
            }
        }
    }
}

/// 处理一个 KRPC 查询，返回需要发回的响应/错误字节；无效查询返回 `None`。
fn handle_query(
    state: &Arc<Mutex<DhtState>>,
    message: &KrpcMessage,
    src: SocketAddr,
    now: Instant,
) -> Option<Vec<u8>> {
    let KrpcMessage::Query {
        transaction,
        method,
        args,
    } = message
    else {
        return None;
    };
    let mut guard = state
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    // 把查询方加入路由表。
    if let Some(id) = args.get(b"id").and_then(bytes20) {
        guard.routing.insert(id, src);
    }
    let own_id = guard.node_id;
    let reply = match method.as_str() {
        "ping" => build_response(transaction, vec![("id", Node::bytes(own_id))]),
        "find_node" => {
            let Some(target) = args.get(b"target").and_then(bytes20) else {
                return Some(build_error(transaction, 203, "bad target"));
            };
            let closest = guard.routing.closest(&target, K_BUCKET);
            let nodes: Vec<(NodeId, SocketAddr)> =
                closest.iter().map(|node| (node.id, node.addr)).collect();
            build_response(
                transaction,
                vec![
                    ("id", Node::bytes(own_id)),
                    ("nodes", Node::bytes(encode_nodes(&nodes))),
                ],
            )
        }
        "get_peers" => {
            let Some(info_hash) = args.get(b"info_hash").and_then(bytes20) else {
                return Some(build_error(transaction, 203, "bad info_hash"));
            };
            let token = make_token(&guard.token_secrets.current, src.ip());
            let peers = guard.peer_store.get(&info_hash, now);
            let mut values: Vec<(&str, Node)> =
                vec![("id", Node::bytes(own_id)), ("token", Node::bytes(token))];
            if peers.is_empty() {
                let closest = guard.routing.closest(&info_hash, K_BUCKET);
                let nodes: Vec<(NodeId, SocketAddr)> =
                    closest.iter().map(|node| (node.id, node.addr)).collect();
                values.push(("nodes", Node::bytes(encode_nodes(&nodes))));
            } else {
                let entries: Vec<Node> = peers
                    .iter()
                    .filter_map(|addr| encode_peer(*addr))
                    .map(|bytes| Node::bytes(bytes.to_vec()))
                    .collect();
                values.push(("values", Node::list(entries)));
            }
            build_response(transaction, values)
        }
        "announce_peer" => {
            let Some(info_hash) = args.get(b"info_hash").and_then(bytes20) else {
                return Some(build_error(transaction, 203, "bad info_hash"));
            };
            let Some(token) = args.get(b"token").and_then(Node::as_bytes) else {
                return Some(build_error(transaction, 203, "missing token"));
            };
            if !token_valid(&guard.token_secrets, src.ip(), token) {
                return Some(build_error(transaction, 203, "bad token"));
            }
            let implied_port = args
                .get(b"implied_port")
                .and_then(Node::as_integer)
                .unwrap_or(0)
                != 0;
            let port = if implied_port {
                src.port()
            } else {
                match args
                    .get(b"port")
                    .and_then(Node::as_integer)
                    .and_then(|port| u16::try_from(port).ok())
                {
                    Some(port) => port,
                    None => return Some(build_error(transaction, 203, "bad port")),
                }
            };
            let peer = SocketAddr::new(src.ip(), port);
            let ttl = guard.peer_ttl;
            guard.peer_store.store(info_hash, peer, now, ttl);
            build_response(transaction, vec![("id", Node::bytes(own_id))])
        }
        _ => build_error(transaction, 204, "Method Unknown"),
    };
    Some(reply)
}

/// 客户端任务：立即执行一轮 lookup/announce，之后每 `lookup_interval` 重复一次。
#[allow(clippy::too_many_arguments)]
async fn dht_client_task(
    socket: Arc<UdpSocket>,
    state: Arc<Mutex<DhtState>>,
    info_hash: NodeId,
    announce_peer: SocketAddr,
    config: DhtConfig,
    mut responses_rx: mpsc::UnboundedReceiver<(SocketAddr, KrpcMessage)>,
    peers_tx: mpsc::UnboundedSender<Vec<SocketAddr>>,
    cancel: CancellationToken,
) {
    let mut tid_counter: u32 = rand::random();
    loop {
        // M28 适配：发现的每个 peer 通过 progress 实时发给引擎，不必等整轮 lookup 结束。
        let _ = lookup_and_announce(
            &socket,
            &state,
            &mut responses_rx,
            &info_hash,
            announce_peer,
            &config.bootstrap,
            config.request_timeout,
            &mut tid_counter,
            Some(&peers_tx),
        )
        .await;
        tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            _ = tokio::time::sleep(config.lookup_interval) => {}
        }
    }
}

/// 取下一个事务 id（4 字节大端）。
fn next_tid(counter: &mut u32) -> Vec<u8> {
    *counter = counter.wrapping_add(1);
    counter.to_be_bytes().to_vec()
}

/// 两个 20 字节节点 id 的 XOR 距离（按字节字典序比较即 Kademlia 距离序）。
fn xor20(a: &NodeId, b: &NodeId) -> [u8; 20] {
    let mut out = [0u8; 20];
    for (dst, (x, y)) in out.iter_mut().zip(a.iter().zip(b.iter())) {
        *dst = x ^ y;
    }
    out
}

/// 一轮并行迭代 lookup + announce（M28 适配：按 XOR 距离从候选池中每批最多 [`LOOKUP_FANOUT`]
/// 个节点并发 `get_peers`，避免顺序等待慢/不响应节点拖满查找时间）。
///
/// 1. 候选池来自 bootstrap（id 未知，优先查询）与路由表最近节点；
/// 2. 每批选择距离 `info_hash` 最近的未查询候选（最多 `LOOKUP_FANOUT` 个）并发发送
///    `get_peers`，等待响应至多 `request_timeout`（本批全部响应后提前结束）；
/// 3. 响应中的 `values` 即 peer，`nodes` 加入路由表与候选池，`token` 记录；最多查询
///    [`LOOKUP_MAX_NODES`] 个节点、候选池最多 [`LOOKUP_MAX_CANDIDATES`] 个；
/// 4. 最后向返回 token 的节点（最多 `K_BUCKET` 个）并发发送 `announce_peer`（至多等一个
///    `request_timeout`，尽力而为），并在本地 peer store 登记 `announce_peer`。
///
/// 返回去重后的 peer（保留首次出现顺序）。`progress` 为 `Some` 时每发现一个新 peer 立即发送
/// 一条只含该 peer 的消息（引擎与 magnet 元数据获取可边查边试，无需等待整轮结束）。
#[allow(clippy::too_many_arguments)]
async fn lookup_and_announce(
    socket: &UdpSocket,
    state: &Arc<Mutex<DhtState>>,
    responses_rx: &mut mpsc::UnboundedReceiver<(SocketAddr, KrpcMessage)>,
    info_hash: &NodeId,
    announce_peer: SocketAddr,
    bootstrap: &[SocketAddr],
    request_timeout: Duration,
    tid_counter: &mut u32,
    progress: Option<&mpsc::UnboundedSender<Vec<SocketAddr>>>,
) -> Vec<SocketAddr> {
    let node_id = {
        let guard = state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.node_id
    };
    // 候选池：addr -> 已知 node id（bootstrap 为 None，作为未知 id 优先查询）。
    let mut candidates: HashMap<SocketAddr, Option<NodeId>> = HashMap::new();
    for addr in bootstrap {
        candidates.entry(*addr).or_insert(None);
    }
    {
        let guard = state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for node in guard.routing.closest(info_hash, K_BUCKET) {
            candidates.entry(node.addr).or_insert(Some(node.id));
        }
    }
    let mut queried: HashSet<SocketAddr> = HashSet::new();
    let mut discovered: Vec<SocketAddr> = Vec::new();
    let mut discovered_set: HashSet<SocketAddr> = HashSet::new();
    let mut tokens: Vec<(SocketAddr, Vec<u8>)> = Vec::new();

    while queried.len() < LOOKUP_MAX_NODES {
        // 选择本批节点：未知 id（bootstrap）key 为全 0 → 排最前；已知 id 按 XOR 距离升序。
        let mut pool: Vec<(SocketAddr, [u8; 20])> = candidates
            .iter()
            .filter(|(addr, _)| !queried.contains(*addr))
            .map(|(addr, id)| {
                let key = match id {
                    Some(id) => xor20(id, info_hash),
                    None => [0u8; 20],
                };
                (*addr, key)
            })
            .collect();
        pool.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
        pool.truncate(LOOKUP_FANOUT);
        if pool.is_empty() {
            break;
        }

        // 并发发送本批 get_peers。
        let mut pending: HashMap<Vec<u8>, SocketAddr> = HashMap::new();
        for (addr, _) in &pool {
            queried.insert(*addr);
            let tid = next_tid(tid_counter);
            let packet = build_query(
                &tid,
                "get_peers",
                vec![
                    ("id", Node::bytes(node_id)),
                    ("info_hash", Node::bytes(*info_hash)),
                ],
            );
            if socket.send_to(&packet, addr).await.is_ok() {
                pending.insert(tid, *addr);
            }
        }
        let deadline = tokio::time::Instant::now() + request_timeout;
        while !pending.is_empty() {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            match tokio::time::timeout(remaining, responses_rx.recv()).await {
                Ok(Some((src, msg))) => match msg {
                    KrpcMessage::Response {
                        transaction,
                        values,
                    } if pending.get(&transaction) == Some(&src) => {
                        pending.remove(&transaction);
                        // 记录响应者节点。
                        if let Some(id) = values.get(b"id").and_then(bytes20) {
                            {
                                let mut guard = state
                                    .lock()
                                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                                guard.routing.insert(id, src);
                            }
                            candidates.insert(src, Some(id));
                        }
                        if let Some(token) = values.get(b"token").and_then(Node::as_bytes) {
                            tokens.push((src, token.to_vec()));
                        }
                        if let Some(list) = values.get(b"values").and_then(Node::as_list) {
                            for entry in list {
                                if let Some(peer) = entry.as_bytes().and_then(decode_peer) {
                                    if discovered_set.insert(peer) {
                                        discovered.push(peer);
                                        if let Some(tx) = progress {
                                            let _ = tx.send(vec![peer]);
                                        }
                                    }
                                }
                            }
                        }
                        if let Some(nodes) = values.get(b"nodes").and_then(Node::as_bytes) {
                            if let Ok(decoded) = decode_nodes(nodes) {
                                let mut guard = state
                                    .lock()
                                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                                for (id, node_addr) in decoded {
                                    guard.routing.insert(id, node_addr);
                                    let known = candidates.contains_key(&node_addr);
                                    if known
                                        || (candidates.len() < LOOKUP_MAX_CANDIDATES
                                            && !queried.contains(&node_addr))
                                    {
                                        candidates.insert(node_addr, Some(id));
                                    }
                                }
                            }
                        }
                    }
                    KrpcMessage::Error {
                        transaction,
                        code,
                        message,
                    } if pending.get(&transaction) == Some(&src) => {
                        pending.remove(&transaction);
                        tracing::debug!(peer = %src, code, message = %message, "DHT 返回错误");
                    }
                    _ => {}
                },
                Ok(None) => break,
                Err(_) => break,
            }
        }
    }

    // 向返回 token 的节点并发通告自身（最多 K 个；至多等一个请求超时，尽力而为）。
    let port = announce_peer.port();
    let mut pending_announce: HashMap<Vec<u8>, SocketAddr> = HashMap::new();
    for (addr, token) in tokens.into_iter().take(K_BUCKET) {
        let tid = next_tid(tid_counter);
        let packet = build_query(
            &tid,
            "announce_peer",
            vec![
                ("id", Node::bytes(node_id)),
                ("info_hash", Node::bytes(*info_hash)),
                ("port", Node::integer(i64::from(port))),
                ("token", Node::bytes(token)),
                ("implied_port", Node::integer(0)),
            ],
        );
        if socket.send_to(&packet, addr).await.is_ok() {
            pending_announce.insert(tid, addr);
        }
    }
    let deadline = tokio::time::Instant::now() + request_timeout;
    while !pending_announce.is_empty() {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        match tokio::time::timeout(remaining, responses_rx.recv()).await {
            Ok(Some((src, msg))) => {
                let transaction = match &msg {
                    KrpcMessage::Response { transaction, .. }
                    | KrpcMessage::Error { transaction, .. } => transaction,
                    KrpcMessage::Query { .. } => continue,
                };
                if pending_announce.get(transaction) == Some(&src) {
                    pending_announce.remove(transaction);
                }
            }
            Ok(None) | Err(_) => break,
        }
    }
    // 本地登记：本地节点可直接作为 get_peers 的响应者提供该 peer。
    {
        let mut guard = state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let ttl = guard.peer_ttl;
        guard
            .peer_store
            .store(*info_hash, announce_peer, Instant::now(), ttl);
    }
    discovered
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    fn id_from_byte(tag: u8) -> NodeId {
        [tag; 20]
    }

    // ---------- KRPC ----------

    #[test]
    fn krpc_query_response_error_roundtrip() {
        let q = build_query(
            b"aa",
            "get_peers",
            vec![
                ("id", Node::bytes([1u8; 20].to_vec())),
                ("info_hash", Node::bytes([2u8; 20].to_vec())),
            ],
        );
        match parse_message(&q).expect("应解析成功") {
            KrpcMessage::Query {
                transaction,
                method,
                args,
            } => {
                assert_eq!(transaction, b"aa");
                assert_eq!(method, "get_peers");
                assert_eq!(
                    args.get(b"id").and_then(Node::as_bytes),
                    Some(&[1u8; 20][..])
                );
                assert_eq!(
                    args.get(b"info_hash").and_then(Node::as_bytes),
                    Some(&[2u8; 20][..])
                );
            }
            other => panic!("期望 Query，实际：{other:?}"),
        }

        let r = build_response(b"bb", vec![("id", Node::bytes([3u8; 20].to_vec()))]);
        match parse_message(&r).expect("应解析成功") {
            KrpcMessage::Response {
                transaction,
                values,
            } => {
                assert_eq!(transaction, b"bb");
                assert_eq!(
                    values.get(b"id").and_then(Node::as_bytes),
                    Some(&[3u8; 20][..])
                );
            }
            other => panic!("期望 Response，实际：{other:?}"),
        }

        let e = build_error(b"cc", 203, "bad token");
        match parse_message(&e).expect("应解析成功") {
            KrpcMessage::Error {
                transaction,
                code,
                message,
            } => {
                assert_eq!(transaction, b"cc");
                assert_eq!(code, 203);
                assert_eq!(message, "bad token");
            }
            other => panic!("期望 Error，实际：{other:?}"),
        }
    }

    #[test]
    fn krpc_rejects_malformed_messages() {
        assert!(parse_message(b"").is_err());
        assert!(parse_message(b"i1e").is_err()); // 非字典
        assert!(parse_message(b"garbage").is_err());
        // 缺 t / y。
        let empty: Vec<(&str, Node)> = Vec::new();
        let no_t = Node::dict(vec![("y", Node::bytes("r")), ("r", Node::dict(empty))]).encode();
        assert!(parse_message(&no_t).is_err());
        let no_y = Node::dict(vec![("t", Node::bytes("a"))]).encode();
        assert!(parse_message(&no_y).is_err());
        // query 缺 q / a 非字典；r 非字典；未知 y。
        let bad_q = Node::dict(vec![("t", Node::bytes("a")), ("y", Node::bytes("q"))]).encode();
        assert!(parse_message(&bad_q).is_err());
        let bad_a = Node::dict(vec![
            ("t", Node::bytes("a")),
            ("y", Node::bytes("q")),
            ("q", Node::bytes("ping")),
            ("a", Node::integer(1)),
        ])
        .encode();
        assert!(parse_message(&bad_a).is_err());
        let bad_r = Node::dict(vec![
            ("t", Node::bytes("a")),
            ("y", Node::bytes("r")),
            ("r", Node::integer(1)),
        ])
        .encode();
        assert!(parse_message(&bad_r).is_err());
        let bad_y = Node::dict(vec![("t", Node::bytes("a")), ("y", Node::bytes("x"))]).encode();
        assert!(parse_message(&bad_y).is_err());
    }

    // ---------- compact ----------

    #[test]
    fn compact_nodes_roundtrip_and_invalid_length() {
        let nodes = vec![(id_from_byte(1), addr(6881)), (id_from_byte(2), addr(6969))];
        let encoded = encode_nodes(&nodes);
        assert_eq!(encoded.len(), 52);
        assert_eq!(decode_nodes(&encoded).expect("应解码成功"), nodes);
        assert!(decode_nodes(&[0u8; 25]).is_err());
        assert!(decode_nodes(&[0u8; 27]).is_err());
        assert_eq!(decode_nodes(&[]).expect("空应成功"), vec![]);
    }

    #[test]
    fn compact_peer_roundtrip() {
        let peer: SocketAddr = "1.2.3.4:8080".parse().expect("地址");
        let bytes = encode_peer(peer).expect("IPv4 应可编码");
        assert_eq!(bytes, [1, 2, 3, 4, 0x1F, 0x90]);
        assert_eq!(decode_peer(&bytes), Some(peer));
        assert_eq!(decode_peer(&bytes[..5]), None);
        assert_eq!(decode_peer(&[0u8; 7]), None);
        let v6: SocketAddr = "[::1]:6881".parse().expect("地址");
        assert!(encode_peer(v6).is_none());
    }

    // ---------- 路由表 ----------

    #[test]
    fn routing_table_closest_by_xor_distance() {
        let local = [0u8; 20];
        let mut table = RoutingTable::new(local);
        // 桶 0（最高位不同）：0x80.. 开头的 id。
        let mut a = [0u8; 20];
        a[0] = 0x80;
        let mut b = [0u8; 20];
        b[0] = 0x40;
        let mut c = [0u8; 20];
        c[0] = 0x01;
        table.insert(a, addr(1001));
        table.insert(b, addr(1002));
        table.insert(c, addr(1003));
        assert_eq!(table.len(), 3);
        // 与 target = 自身（全 0）的距离：0x01 (最近) < 0x40 < 0x80。
        let closest = table.closest(&local, 2);
        assert_eq!(closest.len(), 2);
        assert_eq!(closest[0].id, c);
        assert_eq!(closest[1].id, b);
        // 按 target 变化排序：target 最高位为 1 时 0x80 最近。
        let mut target = [0u8; 20];
        target[0] = 0x80;
        let closest = table.closest(&target, 1);
        assert_eq!(closest[0].id, a);
        // 与本地同 id 忽略。
        table.insert(local, addr(1004));
        assert_eq!(table.len(), 3);
    }

    #[test]
    fn routing_table_bucket_cap_and_refresh() {
        let local = [0u8; 20];
        let mut table = RoutingTable::new(local);
        // 9 个节点都落在桶 0（首字节最高位为 1）。
        let ids: Vec<NodeId> = (0..9u8)
            .map(|i| {
                let mut id = [0u8; 20];
                id[0] = 0x80 | i;
                id
            })
            .collect();
        for (i, id) in ids.iter().enumerate() {
            table.insert(*id, addr(2000 + i as u16));
        }
        assert_eq!(table.len(), K_BUCKET, "桶满后应忽略新节点");
        // 刷新已有节点地址不增加数量。
        table.insert(ids[0], addr(9999));
        assert_eq!(table.len(), K_BUCKET);
        let found = table.closest(&ids[0], 1);
        assert_eq!(found[0].addr, addr(9999), "已有节点的地址应被刷新");
        // 未被接受的 ids[8] 不在表中：对它的最近节点是 ids[0]（刷新后的地址）。
        let all = table.closest(&ids[8], K_BUCKET);
        assert!(
            all.iter().all(|node| node.id != ids[8]),
            "ids[8] 不应被插入"
        );
        assert_eq!(all[0].id, ids[0]);
        assert_eq!(all[0].addr, addr(9999));
    }

    // ---------- token 与 peer store ----------

    #[test]
    fn token_bound_to_ip_and_supports_one_rotation() {
        let mut secrets = TokenSecrets::new();
        let ip: IpAddr = "127.0.0.1".parse().expect("IP");
        let other_ip: IpAddr = "127.0.0.2".parse().expect("IP");
        let token = make_token(&secrets.current, ip);
        assert_eq!(token.len(), 8);
        assert!(token_valid(&secrets, ip, &token));
        assert!(
            !token_valid(&secrets, other_ip, &token),
            "token 应绑定来源 IP"
        );
        assert!(!token_valid(&secrets, ip, b"forged!!"));

        // 轮换一次后旧 token（上一代 secret）仍有效。
        secrets.rotate();
        assert!(token_valid(&secrets, ip, &token));
        // 再轮换一次后旧 token 失效。
        secrets.rotate();
        assert!(!token_valid(&secrets, ip, &token));
    }

    #[test]
    fn peer_store_expires_entries() {
        let mut store = PeerStore::default();
        let hash = [7u8; 20];
        let now = Instant::now();
        store.store(hash, addr(6001), now, Duration::from_secs(10));
        store.store(hash, addr(6002), now, Duration::from_secs(10));
        assert_eq!(
            store.get(&hash, now + Duration::from_secs(5)),
            vec![addr(6001), addr(6002)]
        );
        assert!(store.get(&hash, now + Duration::from_secs(11)).is_empty());
        assert!(store.get(&[8u8; 20], now).is_empty());
    }

    // ---------- DHT 节点集成（本地 UDP） ----------

    /// 用原始 UDP 发送一条 KRPC 查询并解析响应。
    async fn raw_query(socket: &UdpSocket, target: SocketAddr, packet: &[u8]) -> KrpcMessage {
        socket.send_to(packet, target).await.expect("发送失败");
        let mut buf = [0u8; 2048];
        let (n, _) = tokio::time::timeout(Duration::from_secs(2), socket.recv_from(&mut buf))
            .await
            .expect("等待响应超时")
            .expect("接收失败");
        parse_message(&buf[..n]).expect("响应应可解析")
    }

    #[tokio::test]
    async fn dht_node_answers_ping_find_node_get_peers_and_announce_peer() {
        let info_hash = [0xABu8; 20];
        let announced_peer = addr(6001);
        let cancel = CancellationToken::new();
        let (peers_tx, _peers_rx) = mpsc::unbounded_channel();
        let handle = spawn_dht(
            DhtConfig::new(0),
            info_hash,
            announced_peer,
            peers_tx,
            cancel.clone(),
        )
        .await
        .expect("启动 DHT 失败");
        let target = SocketAddr::from(([127, 0, 0, 1], handle.local_addr.port()));

        let client = UdpSocket::bind("127.0.0.1:0").await.expect("绑定失败");
        let client_id = [0x11u8; 20];

        // ping：响应含 20 字节 id，事务 id 原样回显。
        let msg = raw_query(
            &client,
            target,
            &build_query(b"p1", "ping", vec![("id", Node::bytes(client_id))]),
        )
        .await;
        match msg {
            KrpcMessage::Response {
                transaction,
                values,
            } => {
                assert_eq!(transaction, b"p1");
                assert_eq!(
                    values.get(b"id").and_then(bytes20).map(|id| id.len()),
                    Some(20)
                );
            }
            other => panic!("期望 Response，实际：{other:?}"),
        }

        // get_peers：返回 token 与 values（包含本地登记的 announce_peer）。
        let deadline = Instant::now() + Duration::from_secs(2);
        let token: Vec<u8> = loop {
            let msg = raw_query(
                &client,
                target,
                &build_query(
                    b"g1",
                    "get_peers",
                    vec![
                        ("id", Node::bytes(client_id)),
                        ("info_hash", Node::bytes(info_hash)),
                    ],
                ),
            )
            .await;
            if let KrpcMessage::Response { values, .. } = msg {
                let found_token = values
                    .get(b"token")
                    .and_then(Node::as_bytes)
                    .unwrap_or(&[])
                    .to_vec();
                if let Some(list) = values.get(b"values").and_then(Node::as_list) {
                    let peers: Vec<SocketAddr> = list
                        .iter()
                        .filter_map(|n| n.as_bytes().and_then(decode_peer))
                        .collect();
                    if peers.contains(&announced_peer) {
                        break found_token;
                    }
                }
            }
            assert!(Instant::now() < deadline, "等待本地 announce_peer 登记超时");
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert_eq!(token.len(), 8);

        // find_node：返回 nodes 字段（compact 节点信息）。
        let msg = raw_query(
            &client,
            target,
            &build_query(
                b"f1",
                "find_node",
                vec![
                    ("id", Node::bytes(client_id)),
                    ("target", Node::bytes([0u8; 20])),
                ],
            ),
        )
        .await;
        match msg {
            KrpcMessage::Response { values, .. } => {
                let nodes = values
                    .get(b"nodes")
                    .and_then(Node::as_bytes)
                    .expect("应有 nodes");
                assert_eq!(nodes.len() % 26, 0);
                assert!(decode_nodes(nodes).is_ok());
            }
            other => panic!("期望 Response，实际：{other:?}"),
        }

        // announce_peer：错误 token 被拒绝（错误码 203）。
        let msg = raw_query(
            &client,
            target,
            &build_query(
                b"a1",
                "announce_peer",
                vec![
                    ("id", Node::bytes(client_id)),
                    ("info_hash", Node::bytes(info_hash)),
                    ("port", Node::integer(7001)),
                    ("token", Node::bytes("bad-token")),
                    ("implied_port", Node::integer(0)),
                ],
            ),
        )
        .await;
        match msg {
            KrpcMessage::Error { code, .. } => assert_eq!(code, 203),
            other => panic!("期望 Error，实际：{other:?}"),
        }

        // announce_peer：有效 token（来自 get_peers）可登记新 peer。
        let msg = raw_query(
            &client,
            target,
            &build_query(
                b"a2",
                "announce_peer",
                vec![
                    ("id", Node::bytes(client_id)),
                    ("info_hash", Node::bytes(info_hash)),
                    ("port", Node::integer(7001)),
                    ("token", Node::bytes(token)),
                    ("implied_port", Node::integer(0)),
                ],
            ),
        )
        .await;
        assert!(matches!(msg, KrpcMessage::Response { .. }));
        let msg = raw_query(
            &client,
            target,
            &build_query(
                b"g2",
                "get_peers",
                vec![
                    ("id", Node::bytes(client_id)),
                    ("info_hash", Node::bytes(info_hash)),
                ],
            ),
        )
        .await;
        match msg {
            KrpcMessage::Response { values, .. } => {
                let list = values
                    .get(b"values")
                    .and_then(Node::as_list)
                    .expect("应有 values");
                let peers: Vec<SocketAddr> = list
                    .iter()
                    .filter_map(|n| n.as_bytes().and_then(decode_peer))
                    .collect();
                assert!(
                    peers.contains(&addr(7001)),
                    "新通告的 peer 应可被查询到：{peers:?}"
                );
            }
            other => panic!("期望 Response，实际：{other:?}"),
        }

        // 未知方法 → 错误码 204。
        let msg = raw_query(
            &client,
            target,
            &build_query(b"u1", "bogus_method", vec![("id", Node::bytes(client_id))]),
        )
        .await;
        match msg {
            KrpcMessage::Error { code, .. } => assert_eq!(code, 204),
            other => panic!("期望 Error，实际：{other:?}"),
        }

        cancel.cancel();
        let _ = handle.server.await;
        let _ = handle.client.await;
    }

    #[tokio::test]
    async fn second_node_discovers_peer_through_bootstrap() {
        let info_hash = [0xCDu8; 20];
        let peer_a = addr(6002);
        let cancel_a = CancellationToken::new();
        let (peers_tx_a, _peers_rx_a) = mpsc::unbounded_channel();
        let node_a = spawn_dht(
            DhtConfig::new(0),
            info_hash,
            peer_a,
            peers_tx_a,
            cancel_a.clone(),
        )
        .await
        .expect("启动 A 失败");
        // 等 A 的客户端任务完成首轮本地登记。
        tokio::time::sleep(Duration::from_millis(50)).await;

        // B 以 A 为 bootstrap，仅靠 DHT 发现 A 通告的 peer。
        let mut config_b = DhtConfig::new(0);
        config_b.bootstrap = vec![SocketAddr::from(([127, 0, 0, 1], node_a.local_addr.port()))];
        config_b.lookup_interval = Duration::from_millis(100);
        config_b.request_timeout = Duration::from_millis(500);
        let cancel_b = CancellationToken::new();
        let (peers_tx_b, mut peers_rx_b) = mpsc::unbounded_channel();
        let node_b = spawn_dht(
            config_b,
            info_hash,
            addr(6003),
            peers_tx_b,
            cancel_b.clone(),
        )
        .await
        .expect("启动 B 失败");

        let discovered = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if let Some(peers) = peers_rx_b.recv().await {
                    if peers.contains(&peer_a) {
                        return peers;
                    }
                }
            }
        })
        .await
        .expect("B 应通过 DHT 发现 peer");
        assert!(discovered.contains(&peer_a), "发现的 peers：{discovered:?}");

        cancel_a.cancel();
        cancel_b.cancel();
        let _ = node_a.server.await;
        let _ = node_a.client.await;
        let _ = node_b.server.await;
        let _ = node_b.client.await;
    }

    #[tokio::test]
    async fn lookup_peers_finds_announced_peer_via_bootstrap() {
        // 常驻节点 A：首轮 lookup（无 bootstrap/路由）在本地 peer store 登记 announce_peer。
        let info_hash = [0x42u8; 20];
        let announced = addr(6881);
        let (peers_tx, _peers_rx) = mpsc::unbounded_channel();
        let cancel_a = CancellationToken::new();
        let handle_a = spawn_dht(
            DhtConfig::new(0),
            info_hash,
            announced,
            peers_tx,
            cancel_a.clone(),
        )
        .await
        .expect("启动节点 A 失败");
        tokio::time::sleep(Duration::from_millis(50)).await;

        // 一次性查询：bootstrap = 节点 A（绑定 0.0.0.0，回环测试用 127.0.0.1 端口），
        // 向 A get_peers 应得到 A 本地登记的 announce_peer。
        let mut config_b = DhtConfig::new(0);
        config_b.bootstrap = vec![addr(handle_a.local_addr.port())];
        config_b.request_timeout = Duration::from_millis(500);
        let peers = lookup_peers(&config_b, info_hash, addr(6882), Duration::from_secs(2)).await;
        assert_eq!(peers, vec![announced]);

        cancel_a.cancel();
        let _ = handle_a.server.await;
        let _ = handle_a.client.await;
    }

    #[tokio::test]
    async fn lookup_peers_without_bootstrap_returns_empty() {
        let config = DhtConfig::new(0);
        let peers = lookup_peers(&config, [0x11u8; 20], addr(6882), Duration::from_secs(1)).await;
        assert!(peers.is_empty());
    }
}
