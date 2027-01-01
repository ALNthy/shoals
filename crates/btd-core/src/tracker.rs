//! HTTP(S) tracker 交互（M2 实现，见 `docs/plan.md` §6 M2）。
//!
//! 计划要点：构造 announce URL、按 BEP 3 + compact（BEP 23）解析响应；
//! 不支持 UDP tracker 与周期刷新（后续里程碑再做）。
