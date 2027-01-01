//! PieceManager：位图、租约、picker、piece 组装与 SHA-1 校验（M4/M5 实现）。
//!
//! 计划要点：PieceManager 是位图、在途请求与 piece 缓冲的唯一拥有者，
//! 只有 SHA-1 通过的 piece 才会落盘、标记已拥有并广播 have（`docs/plan.md` §3.3、§3.4）。
