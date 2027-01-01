//! 库的统一错误类型框架。
//!
//! 规范见 `docs/plan.md` §4 第 2 条：`btd-core` 使用 `thiserror` 枚举，
//! 解析错误尽量携带字节偏移。M0 只建立类型框架，具体变体随里程碑（M1 起）逐步加入。

/// `btd-core` 对外返回的错误枚举。
///
/// 各里程碑按需补充变体（例如 M1 的 bencode/metainfo 解析错误）。
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {}

/// 库统一使用的 `Result` 别名。
pub type Result<T> = std::result::Result<T, Error>;
