//! 存储层：全局偏移与文件的映射、整 piece 写盘、重校验与跨平台定位 I/O（M4/M5 实现）。
//!
//! 计划要点：阻塞定位读写经 `spawn_blocking` 执行；Unix 用 `read_at`/`write_at`，
//! Windows 用 `seek_read`/`seek_write`（`docs/plan.md` §3.7）。
