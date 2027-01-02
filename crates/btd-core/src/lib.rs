//! `btd-core`：BitTorrent 协议与引擎库。
//!
//! 本 crate 只做协议解析与下载引擎，不包含 CLI，也不持有全局状态。
//! 规范与里程碑计划见 `docs/plan.md`。

#![forbid(unsafe_code)]

pub mod bencode;
pub mod dht;
pub mod engine;
pub mod error;
pub mod lsd;
pub mod magnet;
pub mod metainfo;
pub mod mse;
pub mod peer;
pub mod pex;
pub mod piece;
pub mod portmap;
pub mod rate;
pub mod resume;
pub mod socks5;
pub mod storage;
pub mod tracker;
pub mod udp_tracker;
pub mod utp;
pub mod v2;
pub mod webseed;

pub use error::{Error, Result};

/// `.torrent` 输入的最大字节数（10 MiB，见 `docs/plan.md` §3.3）。
pub const MAX_TORRENT_SIZE: usize = 10 * 1024 * 1024;

/// bencode 嵌套深度上限（顶层容器算第 1 层，见 `docs/plan.md` §3.3）。
pub const MAX_BENCODE_DEPTH: usize = 64;

/// piece 长度上限（256 MiB，见 `docs/plan.md` §3.3）。
pub const MAX_PIECE_LENGTH: u64 = 256 * 1024 * 1024;

/// TCP 连接超时（10 s，见 `docs/plan.md` §3.3）。
pub const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// 握手超时（10 s，见 `docs/plan.md` §3.3）。
pub const HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// 消息空闲超时：超过该时长未收到任何消息即认为连接失效（180 s，见 `docs/plan.md` §3.3）。
pub const MESSAGE_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(180);

/// keepalive 发送间隔（100 s，见 `docs/plan.md` §3.3）。
pub const KEEPALIVE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(100);

/// 单个块请求的超时（30 s，见 `docs/plan.md` §3.3）。
pub const REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// 块大小（16 KiB，见 `docs/plan.md` §3.3）。
pub const BLOCK_SIZE: u32 = 16384;

/// 单条 peer 消息的帧长度上限（1 MiB，见 `docs/plan.md` §3.3）。
pub const MAX_MESSAGE_SIZE: usize = 1024 * 1024;
