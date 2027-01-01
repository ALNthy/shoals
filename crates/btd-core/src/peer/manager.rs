//! Peer 候选管理（M5，见 `docs/plan.md` §6 M5）：候选表、并发上限、超时退避、坏 peer 计分。
//!
//! 本结构是纯状态机（不含 I/O、不依赖时钟），所有时间由调用方传入 `now`，便于单测；
//! 引擎主循环在拨号与收到连接事件时调用对应方法。
//!
//! 规则：
//! - 同时连接（拨号中 + 已连接）的 peer 不超过并发上限（默认 30，plan §6 M5）；
//! - 连接/握手失败后按指数退避重试（默认 1 s 起步，翻倍，封顶 60 s）；
//!   同一个地址累计失败达到 `max_connect_failures`（默认 3）次后拉黑，不再拨号；
//! - 坏 peer 计分：每出现一次可归责于该 peer 的坏块/协议错误加 1 分，
//!   达到 `max_bad_score`（默认 3）后拉黑，引擎据此断开当前连接；
//! - 已连接成功会把失败计数清零（恢复健康）。

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

/// 同时连接（拨号中 + 已连接）的 peer 数量上限（`docs/plan.md` §6 M5：并发上限 30）。
pub const MAX_CONCURRENT_PEERS: usize = 30;

/// 坏 peer 计分达到该值后拉黑（`docs/plan.md` §6 M5：坏 peer 计分）。
pub const MAX_BAD_SCORE: u32 = 3;

/// 同一地址连续连接失败达到该次数后不再拨号。
pub const MAX_CONNECT_FAILURES: u32 = 3;

/// 连接失败后的首次退避时长。
pub const INITIAL_BACKOFF: Duration = Duration::from_secs(1);

/// 退避上限。
pub const MAX_BACKOFF: Duration = Duration::from_secs(60);

/// 单个候选地址的状态。
#[derive(Debug, Clone)]
struct Candidate {
    /// 正在拨号或已连接（占用并发名额）。
    active: bool,
    /// 连续连接失败次数（连接成功后清零）。
    failures: u32,
    /// 下次允许拨号的时刻；`None` 表示立即可拨。
    next_attempt: Option<Instant>,
    /// 坏块/协议错误计分。
    bad_score: u32,
    /// 是否已拉黑（不再拨号）。
    banned: bool,
}

impl Candidate {
    /// 新候选：不活跃、无失败、可立即尝试、未拉黑。
    fn new() -> Self {
        Self {
            active: false,
            failures: 0,
            next_attempt: None,
            bad_score: 0,
            banned: false,
        }
    }
}

/// Peer 候选管理状态机。
#[derive(Debug)]
pub struct PeerManager {
    /// 候选表（按地址排序，保证 `next_dial` 选择的确定性）。
    candidates: BTreeMap<SocketAddr, Candidate>,
    /// 当前占用并发名额的数量（拨号中 + 已连接）。
    active_count: usize,
    /// 并发上限。
    max_concurrent: usize,
    /// 拉黑阈值（坏 peer 计分）。
    max_bad_score: u32,
    /// 拉黑阈值（连续连接失败次数）。
    max_connect_failures: u32,
    /// 首次退避时长。
    initial_backoff: Duration,
    /// 退避上限。
    max_backoff: Duration,
}

impl Default for PeerManager {
    fn default() -> Self {
        Self::new()
    }
}

impl PeerManager {
    /// 用默认参数构造：并发 30、坏 peer 3 分拉黑、失败 3 次拉黑、退避 1 s→60 s。
    pub fn new() -> Self {
        Self::with_limits(
            MAX_CONCURRENT_PEERS,
            MAX_BAD_SCORE,
            MAX_CONNECT_FAILURES,
            INITIAL_BACKOFF,
            MAX_BACKOFF,
        )
    }

    /// 自定义参数构造（测试用小参数）。
    pub fn with_limits(
        max_concurrent: usize,
        max_bad_score: u32,
        max_connect_failures: u32,
        initial_backoff: Duration,
        max_backoff: Duration,
    ) -> Self {
        Self {
            candidates: BTreeMap::new(),
            active_count: 0,
            max_concurrent,
            max_bad_score,
            max_connect_failures,
            initial_backoff,
            max_backoff,
        }
    }

    /// 加入候选地址（已存在或已拉黑的忽略；重复地址只保留一份）。
    pub fn add_peers(&mut self, addrs: impl IntoIterator<Item = SocketAddr>) {
        for addr in addrs {
            self.candidates.entry(addr).or_insert_with(Candidate::new);
        }
    }

    /// 当前占用并发名额的连接数（拨号中 + 已连接）。
    pub fn active_count(&self) -> usize {
        self.active_count
    }

    /// 是否还有可预见的候选：未被拉黑且（正在连接或之后可以重试）的地址。
    ///
    /// 返回 `false` 表示引擎在没有任何 tracker 的情况下已无法再连到新 peer。
    pub fn has_future_candidates(&self) -> bool {
        self.candidates.values().any(|candidate| !candidate.banned)
    }

    /// 该地址是否已被拉黑（测试与引擎判断用）。
    pub fn is_banned(&self, addr: &SocketAddr) -> bool {
        self.candidates
            .get(addr)
            .is_some_and(|candidate| candidate.banned)
    }

    /// 已知的候选地址（未拉黑；供 PEX 分享给对端）。
    pub fn known_addresses(&self) -> Vec<SocketAddr> {
        self.candidates
            .iter()
            .filter(|(_, candidate)| !candidate.banned)
            .map(|(addr, _)| *addr)
            .collect()
    }

    /// 选出下一个可以拨号的候选：未拉黑、未活跃、退避到期且有空余名额。
    ///
    /// 选中后立即标记为活跃并占用一个并发名额；若之后连接失败需调用
    /// [`PeerManager::on_connect_failed`] 归还名额，成功则调用 [`PeerManager::on_connected`]。
    pub fn next_dial(&mut self, now: Instant) -> Option<SocketAddr> {
        if self.active_count >= self.max_concurrent {
            return None;
        }
        let chosen = self
            .candidates
            .iter()
            .find(|(_, candidate)| {
                !candidate.active
                    && !candidate.banned
                    && candidate.next_attempt.is_none_or(|at| at <= now)
            })
            .map(|(addr, _)| *addr)?;
        if let Some(candidate) = self.candidates.get_mut(&chosen) {
            candidate.active = true;
            candidate.next_attempt = None;
        }
        self.active_count += 1;
        Some(chosen)
    }

    /// 连接并握手成功：清零连续失败计数（保留坏块计分）。
    ///
    /// 若该地址在拨号期间已被拉黑，调用方应随即断开（返回 `false` 表示已被拉黑）。
    pub fn on_connected(&mut self, addr: &SocketAddr) -> bool {
        match self.candidates.get_mut(addr) {
            Some(candidate) => {
                candidate.failures = 0;
                !candidate.banned
            }
            None => true,
        }
    }

    /// 连接或握手失败：归还并发名额，累计失败次数并按指数退避安排下次尝试；
    /// 失败次数达到阈值后拉黑。
    pub fn on_connect_failed(&mut self, addr: &SocketAddr, now: Instant) {
        let max_failures = self.max_connect_failures;
        let (was_active, retry_failures) = {
            let Some(candidate) = self.candidates.get_mut(addr) else {
                return;
            };
            let was_active = candidate.active;
            candidate.active = false;
            candidate.failures = candidate.failures.saturating_add(1);
            if candidate.failures >= max_failures {
                candidate.banned = true;
                candidate.next_attempt = None;
                (was_active, None)
            } else {
                (was_active, Some(candidate.failures))
            }
        };
        if was_active {
            self.active_count = self.active_count.saturating_sub(1);
        }
        if let Some(failures) = retry_failures {
            let backoff = self.backoff_for(failures);
            if let Some(candidate) = self.candidates.get_mut(addr) {
                candidate.next_attempt = Some(now + backoff);
            }
        }
    }

    /// 已连接的 peer 断开（非拉黑原因）：归还名额，按退避安排重新尝试。
    pub fn on_disconnected(&mut self, addr: &SocketAddr, now: Instant) {
        let max_failures = self.max_connect_failures;
        let (was_active, retry_failures) = {
            let Some(candidate) = self.candidates.get_mut(addr) else {
                return;
            };
            let was_active = candidate.active;
            candidate.active = false;
            if candidate.banned {
                (was_active, None)
            } else {
                candidate.failures = candidate.failures.saturating_add(1);
                if candidate.failures >= max_failures {
                    candidate.banned = true;
                    candidate.next_attempt = None;
                    (was_active, None)
                } else {
                    (was_active, Some(candidate.failures))
                }
            }
        };
        if was_active {
            self.active_count = self.active_count.saturating_sub(1);
        }
        if let Some(failures) = retry_failures {
            let backoff = self.backoff_for(failures);
            if let Some(candidate) = self.candidates.get_mut(addr) {
                candidate.next_attempt = Some(now + backoff);
            }
        }
    }

    /// 记录一次坏块/协议错误（计分）。
    ///
    /// 返回 `true` 表示本次计分使该 peer 达到拉黑阈值：调用方应立即断开它。
    pub fn record_bad(&mut self, addr: &SocketAddr) -> bool {
        let Some(candidate) = self.candidates.get_mut(addr) else {
            return false;
        };
        candidate.bad_score = candidate.bad_score.saturating_add(1);
        if candidate.bad_score >= self.max_bad_score {
            candidate.banned = true;
            candidate.next_attempt = None;
            return true;
        }
        false
    }

    /// 第 `failures` 次连续失败对应的退避时长：`initial * 2^(failures-1)`，封顶 `max_backoff`。
    fn backoff_for(&self, failures: u32) -> Duration {
        let exponent = failures.saturating_sub(1).min(16);
        let factor = 1u32 << exponent;
        self.initial_backoff
            .saturating_mul(factor)
            .min(self.max_backoff)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 构造测试地址：`127.0.0.1:base+offset`。
    fn addr(last: u8) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], 6000 + u16::from(last)))
    }

    /// 小参数 PeerManager：并发 2、坏分 2、失败 2 次拉黑、退避 10 ms→40 ms。
    fn small_manager() -> PeerManager {
        PeerManager::with_limits(
            2,
            2,
            2,
            Duration::from_millis(10),
            Duration::from_millis(40),
        )
    }

    #[test]
    fn respects_concurrent_limit_and_returns_slots() {
        let now = Instant::now();
        let mut manager = small_manager();
        manager.add_peers([addr(1), addr(2), addr(3)]);
        assert_eq!(manager.next_dial(now), Some(addr(1)));
        assert_eq!(manager.next_dial(now), Some(addr(2)));
        assert_eq!(manager.next_dial(now), None, "并发上限 2 已满");
        assert_eq!(manager.active_count(), 2);

        // 连接成功后名额不释放（仍在连接中）。
        assert!(manager.on_connected(&addr(1)));
        assert_eq!(manager.next_dial(now), None);

        // 连接失败释放名额，但该地址进入退避。
        manager.on_connect_failed(&addr(2), now);
        assert_eq!(manager.active_count(), 1);
        assert_eq!(
            manager.next_dial(now),
            Some(addr(3)),
            "退避中的地址不应被选中，应选择下一个可用候选"
        );
    }

    #[test]
    fn failed_peer_backs_off_exponentially_then_is_banned() {
        // 独立构造：失败阈值 3、退避 10ms 翻倍。
        let now = Instant::now();
        let mut manager = PeerManager::with_limits(
            5,
            5,
            3,
            Duration::from_millis(10),
            Duration::from_millis(40),
        );
        manager.add_peers([addr(1)]);

        // 第 1 次失败：退避 10 ms。
        assert_eq!(manager.next_dial(now), Some(addr(1)));
        manager.on_connect_failed(&addr(1), now);
        assert_eq!(manager.next_dial(now), None, "退避期未到");
        assert_eq!(
            manager.next_dial(now + Duration::from_millis(10)),
            Some(addr(1))
        );

        // 第 2 次失败：退避 20 ms。
        manager.on_connect_failed(&addr(1), now);
        assert_eq!(manager.next_dial(now + Duration::from_millis(15)), None);
        assert_eq!(
            manager.next_dial(now + Duration::from_millis(30)),
            Some(addr(1))
        );

        // 第 3 次失败：达到阈值，拉黑，不再返回该地址。
        manager.on_connect_failed(&addr(1), now);
        assert!(manager.is_banned(&addr(1)));
        assert_eq!(
            manager.next_dial(now + Duration::from_secs(3600)),
            None,
            "拉黑后不再拨号"
        );
        assert!(!manager.has_future_candidates());
        assert_eq!(manager.active_count(), 0);
    }

    #[test]
    fn backoff_is_capped_and_reset_after_connect() {
        let manager = PeerManager::with_limits(
            5,
            5,
            100,
            Duration::from_millis(10),
            Duration::from_millis(40),
        );
        assert_eq!(manager.backoff_for(1), Duration::from_millis(10));
        assert_eq!(manager.backoff_for(2), Duration::from_millis(20));
        assert_eq!(manager.backoff_for(3), Duration::from_millis(40));
        assert_eq!(manager.backoff_for(4), Duration::from_millis(40), "封顶");
        assert_eq!(manager.backoff_for(100), Duration::from_millis(40));

        // 连接成功后失败计数清零：下次失败重新从 10 ms 起步。
        let now = Instant::now();
        let mut manager = PeerManager::with_limits(
            5,
            5,
            100,
            Duration::from_millis(10),
            Duration::from_millis(40),
        );
        manager.add_peers([addr(1)]);
        manager.next_dial(now);
        manager.on_connect_failed(&addr(1), now); // failures = 1
        let retry_at = now + Duration::from_millis(10);
        assert_eq!(manager.next_dial(retry_at), Some(addr(1)));
        assert!(manager.on_connected(&addr(1))); // failures = 0
        manager.on_disconnected(&addr(1), retry_at); // failures = 1 → 退避 10 ms
        assert_eq!(manager.next_dial(retry_at), None);
        assert_eq!(
            manager.next_dial(retry_at + Duration::from_millis(10)),
            Some(addr(1))
        );
    }

    #[test]
    fn disconnection_returns_slot_and_schedules_retry() {
        let now = Instant::now();
        let mut manager = small_manager();
        manager.add_peers([addr(1)]);
        assert_eq!(manager.next_dial(now), Some(addr(1)));
        assert!(manager.on_connected(&addr(1)));
        assert_eq!(manager.active_count(), 1);

        manager.on_disconnected(&addr(1), now);
        assert_eq!(manager.active_count(), 0);
        assert_eq!(manager.next_dial(now), None, "断线后进入退避");
        assert_eq!(
            manager.next_dial(now + Duration::from_millis(10)),
            Some(addr(1)),
            "退避到期后重连"
        );
    }

    #[test]
    fn bad_peer_scoring_bans_after_threshold() {
        let now = Instant::now();
        let mut manager = small_manager(); // 坏分阈值 2
        manager.add_peers([addr(1), addr(2)]);
        assert_eq!(manager.next_dial(now), Some(addr(1)));
        assert_eq!(manager.next_dial(now), Some(addr(2)));
        assert!(manager.on_connected(&addr(1)));
        assert!(manager.on_connected(&addr(2)));

        // 第一次坏块：不拉黑。
        assert!(!manager.record_bad(&addr(1)));
        // 第二次坏块：达到阈值 → 应断开并拉黑。
        assert!(manager.record_bad(&addr(1)));
        manager.on_disconnected(&addr(1), now);
        assert!(manager.is_banned(&addr(1)));
        assert_eq!(manager.active_count(), 1, "只归还被拉黑 peer 的名额");
        // 拉黑地址永远不会再被拨号。
        assert_eq!(manager.next_dial(now + Duration::from_secs(3600)), None);
        // 另一个健康 peer 不受影响。
        assert!(!manager.is_banned(&addr(2)));
    }

    #[test]
    fn add_peers_is_idempotent_and_keeps_banned_state() {
        let now = Instant::now();
        let mut manager = small_manager();
        manager.add_peers([addr(1), addr(1)]);
        manager.next_dial(now);
        manager.on_connect_failed(&addr(1), now);
        manager.next_dial(now + Duration::from_millis(10));
        manager.on_connect_failed(&addr(1), now + Duration::from_millis(10));
        assert!(manager.is_banned(&addr(1)));

        // 再次加入同一地址不会解除拉黑。
        manager.add_peers([addr(1), addr(2)]);
        assert!(manager.is_banned(&addr(1)));
        assert!(
            manager.has_future_candidates(),
            "未被拉黑的 addr(2) 仍应可拨号"
        );
    }
}
