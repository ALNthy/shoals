//! 令牌桶限速器（M14，见 `docs/plan.md` §6 M14）。
//!
//! - 速率单位为字节/秒；`0` 表示不限速（`acquire` 立即返回 `true`）。
//! - 初始令牌为 0（避免启动瞬间的突发），空闲累积上限为 1 秒速率。
//! - `set_rate` 动态调整速率：正在等待的 `acquire` 最多 50ms 重新计算一次，调低时把桶内
//!   令牌截到新速率 1 秒的容量。
//! - `acquire` 按额度分片等待（先消耗桶内可用令牌，再等到下一批令牌），取消令牌触发时立即
//!   返回 `false`，便于暂停/删除/退出时不被限速拖住。
//! - [`RateLimitHandles`] 组合每 torrent 与全局两级限速器：下载/上传前依次向两级申请，
//!   两级都受限时有效速率取较慢者；申请顺序固定（先每 torrent 后全局），不会死锁。

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// 等待期间重新检查速率的轮询上限（`set_rate` 的动态调整在此时延内生效）。
const MAX_WAIT_SLICE: Duration = Duration::from_millis(50);
/// 单次等待的下限，避免极高速率下忙等。
const MIN_WAIT_SLICE: Duration = Duration::from_micros(100);

/// 令牌桶内部状态。
struct State {
    /// 当前速率（字节/秒；0 = 不限速）。
    rate: u64,
    /// 当前可用令牌数（字节；允许小数以保证速率准确）。
    tokens: f64,
    /// 上次补充令牌的时刻。
    last: Instant,
}

/// 线程安全的令牌桶限速器（可跨引擎/连接共享）。
pub struct RateLimiter {
    state: Mutex<State>,
    /// 最近一次设置的速率（字节/秒），与 `state.rate` 同步，供无锁读取。
    rate_cache: AtomicU64,
}

impl std::fmt::Debug for RateLimiter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RateLimiter")
            .field("rate", &self.rate())
            .finish()
    }
}

impl RateLimiter {
    /// 创建限速器：`bytes_per_second` 为 0 表示不限速。
    pub fn new(bytes_per_second: u64) -> Self {
        Self {
            state: Mutex::new(State {
                rate: bytes_per_second,
                tokens: 0.0,
                last: Instant::now(),
            }),
            rate_cache: AtomicU64::new(bytes_per_second),
        }
    }

    /// 当前速率（字节/秒；0 = 不限速）。
    pub fn rate(&self) -> u64 {
        self.rate_cache.load(Ordering::Relaxed)
    }

    /// 动态设置速率（字节/秒；0 = 不限速）。
    ///
    /// 先按旧速率补充令牌，再切换速率；调低时把桶内令牌截到新速率 1 秒的容量。
    /// 正在等待的 `acquire` 最多 50ms 内按新速率重新计算。
    pub fn set_rate(&self, bytes_per_second: u64) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let now = Instant::now();
        refill(&mut state, now);
        state.rate = bytes_per_second;
        state.tokens = state.tokens.min(bytes_per_second as f64);
        self.rate_cache.store(bytes_per_second, Ordering::Relaxed);
    }

    /// 申请 `bytes` 字节的配额；满足后返回 `true`，被 `cancel` 取消时返回 `false`。
    ///
    /// 不限速（速率 0）时立即返回。限速时分片消耗令牌并等待补充；速率动态调整会在下一次
    /// 轮询（≤50ms）生效。
    pub async fn acquire(&self, bytes: u64, cancel: &CancellationToken) -> bool {
        let mut remaining = bytes as f64;
        if remaining <= 0.0 {
            return true;
        }
        loop {
            let wait = {
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let now = Instant::now();
                refill(&mut state, now);
                let rate = state.rate;
                if rate == 0 {
                    // 不限速：清空桶计数，立即放行。
                    state.tokens = 0.0;
                    return true;
                }
                if state.tokens > 0.0 {
                    let take = remaining.min(state.tokens);
                    state.tokens -= take;
                    remaining -= take;
                    if remaining <= 0.0 {
                        return true;
                    }
                }
                // 剩余不足：估算等到下一批令牌（至多 1 秒容量）可用所需时间。
                let need = remaining.min(rate as f64).max(1.0);
                let deficit = (need - state.tokens).max(0.0);
                Duration::from_secs_f64(deficit / rate as f64)
            };
            let slice = wait.clamp(MIN_WAIT_SLICE, MAX_WAIT_SLICE);
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return false,
                _ = tokio::time::sleep(slice) => {}
            }
        }
    }
}

/// 按经过的时间补充令牌（上限为 1 秒速率），并更新 `last`。
fn refill(state: &mut State, now: Instant) {
    let elapsed = now.duration_since(state.last).as_secs_f64();
    state.last = now;
    if state.rate == 0 {
        state.tokens = 0.0;
        return;
    }
    let refilled = state.tokens + elapsed * state.rate as f64;
    state.tokens = refilled.min(state.rate as f64);
}

/// 引擎使用的限速器句柄（M14）。所有字段 `None` 表示不限速。
#[derive(Debug, Clone, Default)]
pub struct RateLimitHandles {
    /// 每 torrent 下载限速器。
    pub download: Option<Arc<RateLimiter>>,
    /// 每 torrent 上传限速器。
    pub upload: Option<Arc<RateLimiter>>,
    /// 进程级（全局）下载限速器（serve 多 torrent 共享）。
    pub global_download: Option<Arc<RateLimiter>>,
    /// 进程级（全局）上传限速器。
    pub global_upload: Option<Arc<RateLimiter>>,
}

impl RateLimitHandles {
    /// 下载 `bytes` 字节前申请配额（先每 torrent 桶，后全局桶）；被取消时返回 `false`。
    pub async fn acquire_download(&self, bytes: u64, cancel: &CancellationToken) -> bool {
        acquire_pair(
            self.download.as_deref(),
            self.global_download.as_deref(),
            bytes,
            cancel,
        )
        .await
    }

    /// 上传 `bytes` 字节前申请配额（先每 torrent 桶，后全局桶）；被取消时返回 `false`。
    pub async fn acquire_upload(&self, bytes: u64, cancel: &CancellationToken) -> bool {
        acquire_pair(
            self.upload.as_deref(),
            self.global_upload.as_deref(),
            bytes,
            cancel,
        )
        .await
    }
}

/// 依次向每 torrent 桶与全局桶申请配额；任一为 `None` 则跳过该级。
pub async fn acquire_pair(
    local: Option<&RateLimiter>,
    global: Option<&RateLimiter>,
    bytes: u64,
    cancel: &CancellationToken,
) -> bool {
    if let Some(local) = local {
        if !local.acquire(bytes, cancel).await {
            return false;
        }
    }
    if let Some(global) = global {
        if !global.acquire(bytes, cancel).await {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unlimited_returns_immediately() {
        let limiter = RateLimiter::new(0);
        let cancel = CancellationToken::new();
        let start = Instant::now();
        assert!(limiter.acquire(10_000_000, &cancel).await);
        assert!(start.elapsed() < Duration::from_millis(100));
        assert_eq!(limiter.rate(), 0);
    }

    #[tokio::test]
    async fn limited_paces_bytes_at_rate() {
        let limiter = RateLimiter::new(100_000); // 100 KB/s → 20 KB 约 0.2s
        let cancel = CancellationToken::new();
        let start = Instant::now();
        assert!(limiter.acquire(20_000, &cancel).await);
        let elapsed = start.elapsed();
        assert!(elapsed >= Duration::from_millis(150), "过快：{elapsed:?}");
        assert!(elapsed <= Duration::from_millis(700), "过慢：{elapsed:?}");
    }

    #[tokio::test]
    async fn set_rate_changes_pacing() {
        // 初始 10 KB/s：20 KB 需约 2s；调高到 10 MB/s 后应很快满足。
        let limiter = Arc::new(RateLimiter::new(10_000));
        let cancel = CancellationToken::new();
        let task = {
            let limiter = Arc::clone(&limiter);
            let cancel = cancel.clone();
            tokio::spawn(async move { limiter.acquire(20_000, &cancel).await })
        };
        tokio::time::sleep(Duration::from_millis(60)).await;
        limiter.set_rate(10_000_000);
        assert_eq!(limiter.rate(), 10_000_000);
        let result = tokio::time::timeout(Duration::from_millis(600), task)
            .await
            .expect("调高速率后应很快完成")
            .expect("任务不应 panic");
        assert!(result, "调高速率后申请应满足");
    }

    #[tokio::test]
    async fn cancel_interrupts_waiting() {
        let limiter = RateLimiter::new(1_000); // 1 KB/s：10 KB 需 10s
        let cancel = CancellationToken::new();
        let task = {
            let cancel = cancel.clone();
            tokio::spawn(async move { limiter.acquire(10_000, &cancel).await })
        };
        tokio::time::sleep(Duration::from_millis(80)).await;
        cancel.cancel();
        let result = tokio::time::timeout(Duration::from_millis(600), task)
            .await
            .expect("取消后应很快返回")
            .expect("任务不应 panic");
        assert!(!result, "被取消的申请应返回 false");
    }

    #[tokio::test]
    async fn local_and_global_limits_both_apply() {
        let local = RateLimiter::new(1_000_000); // 1 MB/s → 50 KB 约 0.05s
        let global = RateLimiter::new(100_000); // 100 KB/s → 50 KB 约 0.5s（瓶颈）
        let cancel = CancellationToken::new();
        let start = Instant::now();
        assert!(acquire_pair(Some(&local), Some(&global), 50_000, &cancel).await);
        let elapsed = start.elapsed();
        assert!(
            elapsed >= Duration::from_millis(450),
            "应受全局桶限制：{elapsed:?}"
        );
        assert!(elapsed <= Duration::from_millis(1_200), "过慢：{elapsed:?}");
    }
}
