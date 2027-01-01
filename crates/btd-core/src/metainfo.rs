//! `.torrent` 元数据解析（M1 实现，见 `docs/plan.md` §6 M1）。
//!
//! 计划要点：解析出 `info_hash`、名称、piece 信息、文件偏移表与 tracker 列表，
//! 并按 Unix/Windows 双平台规则校验路径安全（`docs/plan.md` §3.7）。
