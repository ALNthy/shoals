//! peer 连接统计注册表（M28，见 `docs/plan.md` §6 M28）。
//!
//! 每个活跃连接（出站下载与入站做种）在 BitTorrent 握手成功后向 [`PeerRegistry`] 注册一个
//! 条目并取得 RAII 计数句柄 [`PeerHandle`]；收发被接受的 `Piece` 块时通过句柄累加字节；
//! 连接任务结束（或任务被取消/中止）时 `PeerHandle` drop 自动注销。
//!
//! [`crate::engine::Progress`] 内嵌一个共享 registry 并暴露 [`crate::engine::Progress::peer_snapshots`]，
//! serve 每秒读取快照并与上次累计字节差分计算每 peer 速率，填充详情 DTO 的 `peers` 列表。

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// peer 连接方向。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerDirection {
    /// 本端发起的出站下载连接。
    Outbound,
    /// 对端发起的入站做种连接。
    Inbound,
}

impl PeerDirection {
    /// API/DTO 字符串形式（`outbound` / `inbound`）。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Outbound => "outbound",
            Self::Inbound => "inbound",
        }
    }
}

/// peer 传输类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerTransport {
    /// TCP（直连、SOCKS5 隧道、MSE 加密流或 uTP 不可用时的回退）。
    Tcp,
    /// uTP（M25，BEP 29）。
    Utp,
}

impl PeerTransport {
    /// API/DTO 字符串形式（`tcp` / `utp`）。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Tcp => "tcp",
            Self::Utp => "utp",
        }
    }
}

/// 单个 peer 连接的累计计数快照（不含速率；速率由调用方按采样间隔差分计算）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerSnapshot {
    /// 对端地址。
    pub addr: SocketAddr,
    /// 连接方向。
    pub direction: PeerDirection,
    /// 传输类型。
    pub transport: PeerTransport,
    /// 消息流是否经 MSE/RC4 加密（`CryptoMode::Rc4`；明文或 MSE 明文选择为 `false`）。
    pub encrypted: bool,
    /// 本连接接受的 `Piece` 块字节数（出站下载；入站连接为 0）。
    pub down_bytes: u64,
    /// 本连接发出的 `Piece` 块字节数（入站做种；出站连接为 0）。
    pub up_bytes: u64,
}

/// 注册表内部条目：连接元数据 + 原子字节计数。
#[derive(Debug)]
struct Entry {
    addr: SocketAddr,
    direction: PeerDirection,
    transport: PeerTransport,
    encrypted: bool,
    down_bytes: AtomicU64,
    up_bytes: AtomicU64,
}

/// 共享的活跃 peer 统计注册表（`Clone` 共享同一份内部状态）。
#[derive(Debug, Clone, Default)]
pub struct PeerRegistry {
    inner: Arc<RegistryInner>,
}

/// 注册表内部状态：自增 id 与条目表。
#[derive(Debug, Default)]
struct RegistryInner {
    next_id: AtomicU64,
    entries: Mutex<HashMap<u64, Arc<Entry>>>,
}

impl PeerRegistry {
    /// 创建空注册表。
    pub fn new() -> Self {
        Self::default()
    }

    /// 注册一个已握手的连接并返回 RAII 计数句柄（drop 时自动注销）。
    pub fn register(
        &self,
        addr: SocketAddr,
        direction: PeerDirection,
        transport: PeerTransport,
        encrypted: bool,
    ) -> PeerHandle {
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let entry = Arc::new(Entry {
            addr,
            direction,
            transport,
            encrypted,
            down_bytes: AtomicU64::new(0),
            up_bytes: AtomicU64::new(0),
        });
        self.inner
            .entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(id, Arc::clone(&entry));
        PeerHandle {
            registry: self.clone(),
            id,
            entry,
        }
    }

    /// 当前所有活跃连接的快照（按注册顺序的 id 升序，保证输出稳定）。
    pub fn snapshots(&self) -> Vec<PeerSnapshot> {
        let mut entries: Vec<(u64, Arc<Entry>)> = self
            .inner
            .entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .map(|(id, entry)| (*id, Arc::clone(entry)))
            .collect();
        entries.sort_by_key(|(id, _)| *id);
        entries
            .into_iter()
            .map(|(_, entry)| PeerSnapshot {
                addr: entry.addr,
                direction: entry.direction,
                transport: entry.transport,
                encrypted: entry.encrypted,
                down_bytes: entry.down_bytes.load(Ordering::Relaxed),
                up_bytes: entry.up_bytes.load(Ordering::Relaxed),
            })
            .collect()
    }

    /// 从注册表移除指定 id（由 [`PeerHandle`] 的 `Drop` 调用）。
    fn remove(&self, id: u64) {
        self.inner
            .entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&id);
    }
}

/// 单个连接的计数句柄（RAII）：累加块字节，drop 时从注册表注销。
#[derive(Debug)]
pub struct PeerHandle {
    /// 所属注册表（drop 时用于注销）。
    registry: PeerRegistry,
    /// 注册时分配的条目 id。
    id: u64,
    /// 该条目（共享元数据 + 原子计数）。
    entry: Arc<Entry>,
}

impl PeerHandle {
    /// 累加接受的下载块字节数（出站连接收到被接受的 `Piece` 块时调用）。
    pub fn add_down(&self, bytes: u64) {
        self.entry.down_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    /// 累加发出的上传块字节数（入站连接发出 `Piece` 块时调用）。
    pub fn add_up(&self, bytes: u64) {
        self.entry.up_bytes.fetch_add(bytes, Ordering::Relaxed);
    }
}

impl Drop for PeerHandle {
    fn drop(&mut self) {
        self.registry.remove(self.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    #[test]
    fn register_accumulate_snapshot_and_drop_unregisters() {
        let registry = PeerRegistry::new();
        assert!(registry.snapshots().is_empty());

        let outbound = registry.register(
            addr(1001),
            PeerDirection::Outbound,
            PeerTransport::Tcp,
            false,
        );
        let inbound =
            registry.register(addr(1002), PeerDirection::Inbound, PeerTransport::Utp, true);
        outbound.add_down(16_384);
        outbound.add_down(16_384);
        inbound.add_up(32_768);

        let snapshots = registry.snapshots();
        assert_eq!(snapshots.len(), 2, "注册顺序输出两个快照");
        assert_eq!(
            snapshots[0],
            PeerSnapshot {
                addr: addr(1001),
                direction: PeerDirection::Outbound,
                transport: PeerTransport::Tcp,
                encrypted: false,
                down_bytes: 32_768,
                up_bytes: 0,
            }
        );
        assert_eq!(
            snapshots[1],
            PeerSnapshot {
                addr: addr(1002),
                direction: PeerDirection::Inbound,
                transport: PeerTransport::Utp,
                encrypted: true,
                down_bytes: 0,
                up_bytes: 32_768,
            }
        );

        // 克隆共享同一注册表；drop 句柄后对应条目消失。
        let clone = registry.clone();
        drop(outbound);
        let snapshots = clone.snapshots();
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0].addr, addr(1002));
        drop(inbound);
        assert!(clone.snapshots().is_empty());
    }

    #[test]
    fn direction_and_transport_strings() {
        assert_eq!(PeerDirection::Outbound.as_str(), "outbound");
        assert_eq!(PeerDirection::Inbound.as_str(), "inbound");
        assert_eq!(PeerTransport::Tcp.as_str(), "tcp");
        assert_eq!(PeerTransport::Utp.as_str(), "utp");
    }
}
