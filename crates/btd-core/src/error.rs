//! 库的统一错误类型。
//!
//! 规范见 `docs/plan.md` §4 第 2 条：`btd-core` 使用 `thiserror` 枚举，
//! 解析错误尽量携带字节偏移。各模块的专用错误（[`bencode::Error`]、[`metainfo::Error`]）
//! 通过 [`Error`] 统一对外暴露。

use crate::bencode;
use crate::metainfo;

/// `btd-core` 对外返回的错误枚举。
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// bencode 语法错误（解析错误带字节偏移）。
    #[error(transparent)]
    Bencode(#[from] bencode::Error),
    /// `.torrent` 语义校验错误（每条校验规则对应一个独立变体）。
    #[error(transparent)]
    Metainfo(#[from] metainfo::Error),
    /// 输入超过 [`crate::MAX_TORRENT_SIZE`] 上限。
    #[error("torrent 输入过大：{size} 字节（上限 {max} 字节）")]
    TorrentTooLarge {
        /// 实际输入字节数。
        size: usize,
        /// 允许的最大字节数。
        max: usize,
    },
}

/// 库统一使用的 `Result` 别名。
pub type Result<T> = std::result::Result<T, Error>;
