//! bencode 编解码（M1 实现，见 `docs/plan.md` §6 M1）。
//!
//! 计划要点：自写解析器，不引 bencode 库；每个节点携带原始字节区间，
//! 以便对 `info` 原始字节做 SHA-1 得到 `info_hash`；解析前检查深度与输入上限。
