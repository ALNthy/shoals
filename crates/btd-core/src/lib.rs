//! `btd-core`：BitTorrent 协议与引擎库。
//!
//! 本 crate 只做协议解析与下载引擎，不包含 CLI，也不持有全局状态。
//! 规范与里程碑计划见 `docs/plan.md`。

#![forbid(unsafe_code)]

pub mod bencode;
pub mod error;
pub mod metainfo;
pub mod peer;
pub mod piece;
pub mod storage;
pub mod tracker;

pub use error::{Error, Result};
