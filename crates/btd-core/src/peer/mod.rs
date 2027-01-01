//! peer 协议层：握手、消息编解码、bitfield、连接与 peer 管理。
//!
//! M3 已实现：`handshake`（BEP 3 握手）、`message`（消息帧编解码）、`bitfield`（位图）、
//! `conn` 中的 `probe` 单连接探测最小实现（见 `docs/plan.md` §6 M3）。
//! 连接状态机（M4）与 peer 管理（M5）在后续里程碑加入。

pub mod bitfield;
pub mod conn;
pub mod handshake;
pub mod message;
