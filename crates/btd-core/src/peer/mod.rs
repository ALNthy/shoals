//! peer 协议层：握手、消息编解码、bitfield、连接、peer 管理与探测。
//!
//! 已实现：
//! - `handshake`（BEP 3 握手）、`message`（消息帧编解码）、`bitfield`（位图）——M3；
//! - `conn::probe` 单连接探测最小实现——M3；
//! - `manager::PeerManager` 候选表、并发上限、退避与坏 peer 计分——M5；
//! - `stats::PeerRegistry` 活跃 peer 连接统计（方向/传输/加密/块字节计数）——M28。
//!
//! 完整连接状态机在 M4/M5 由 `crate::engine` 的每连接任务驱动（见 `docs/plan.md` §6）。

pub mod bitfield;
pub mod conn;
pub mod handshake;
pub mod manager;
pub mod message;
pub mod stats;
