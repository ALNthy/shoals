//! web seed（BEP 19，M21，见 `docs/plan.md` §6 M21）。
//!
//! - web seed 作为 PieceManager 的一个**伪 peer**（固定 [`WEB_SEED_PEER_ID`]，位图全 1）加入：
//!   与真实 peer 共享 picker、租约、endgame 与 SHA-1 校验/落盘/广播 have 不变量，因此同一
//!   piece 不会在正常模式下被重复下载（租约只租给一个 peer）。
//! - 通过 HTTP Range（`Range: bytes=start-end`）按 16 KiB 块拉取；块跨文件时拆成每个文件
//!   的子区间分别请求；`206` 必须返回恰好请求长度，`200`（源忽略 Range）按整文件切片。
//! - 多源按顺序轮换尝试；单源失败按连续失败次数退避（200ms 起、5s 封顶），连续失败
//!   [`WEB_SEED_MAX_SOURCE_FAILURES`] 次后禁用；全部源禁用后注销伪 peer 退出（租约/在途块
//!   被释放，真实 peer 可立即接手，引擎在无其他候选时按 NoPeers 失败）——失败不影响下载。
//! - 每块请求受 `timeout` 限制（截断/慢速/错误源均按失败处理）；同时在途请求上限 4。
//! - 已知限制：仅使用 `http://`/`https://` 源；不校验 `Content-Range`/ETag/If-Range；`200`
//!   整文件切片会读取整个响应体；所有源共享一个伪 peer 身份（不区分各源并发上限）。

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::engine::PieceCommand;
use crate::metainfo::Metainfo;
use crate::peer::bitfield::Bitfield;
use crate::piece::{BlockRequest, PeerId};
use crate::tracker::percent_encode;

/// web seed 伪 peer 的固定 PeerId（真实 peer 从 1 开始递增，不会冲突）。
pub const WEB_SEED_PEER_ID: PeerId = u64::MAX;
/// web seed 同时在途的块请求上限。
pub const WEB_SEED_MAX_INFLIGHT: usize = 4;
/// 单个源连续失败达到该次数后禁用。
pub const WEB_SEED_MAX_SOURCE_FAILURES: u32 = 3;
/// 失败退避基数（按失败次数指数增长，封顶 5s）。
const RETRY_BASE: Duration = Duration::from_millis(200);
/// 失败退避上限。
const RETRY_MAX: Duration = Duration::from_secs(5);

/// 单个块的拉取结果：成功返回（数据, 使用的源下标）；失败返回尝试失败过的源下标列表。
type FetchOutcome = Result<(Vec<u8>, usize), Vec<usize>>;

/// 单个 web seed 源的运行状态。
#[derive(Debug, Clone)]
struct SeedSource {
    /// 基础 URL（可带或不带结尾 `/`）。
    base: String,
    /// 连续失败次数（成功后清零）。
    failures: u32,
    /// 退避结束、允许再次尝试的时刻。
    next_allowed: Instant,
    /// 连续失败过多被禁用（不再尝试）。
    disabled: bool,
}

/// web seed 后台任务入口（由引擎在 `url_list` 非空且启用时启动）。
///
/// `piece_cmd_tx` 为与真实 peer 共享的 PieceManager 命令通道；`have_rx` 用于在有新 piece
/// 完成时唤醒空闲等待；`cancel` 取消时注销伪 peer 并退出。
pub(crate) async fn run_web_seed(
    metainfo: Arc<Metainfo>,
    urls: Vec<String>,
    piece_cmd_tx: mpsc::Sender<PieceCommand>,
    mut have_rx: broadcast::Receiver<u32>,
    timeout: Duration,
    socks5: Option<crate::socks5::Socks5Proxy>,
    cancel: CancellationToken,
) {
    let mut sources: Vec<SeedSource> = urls
        .into_iter()
        .filter(|url| {
            let lower = url.to_ascii_lowercase();
            lower.starts_with("http://") || lower.starts_with("https://")
        })
        .map(|base| SeedSource {
            base,
            failures: 0,
            next_allowed: Instant::now(),
            disabled: false,
        })
        .collect();
    if sources.is_empty() {
        return;
    }
    let Ok(client) =
        crate::tracker::build_http_client_with_proxy(crate::CONNECT_TIMEOUT, socks5.as_ref())
    else {
        return;
    };
    let peer = WEB_SEED_PEER_ID;
    let mut registered = false;
    let mut rotation = 0usize;
    let mut inflight: JoinSet<(BlockRequest, FetchOutcome)> = JoinSet::new();

    loop {
        if cancel.is_cancelled() || sources.iter().all(|source| source.disabled) {
            break;
        }
        // 需要时注册伪 peer（位图全 1；PieceManager 仍按 needed 过滤）。
        if !registered {
            if usable_sources(&sources).is_empty() {
                // 全部源在退避中：等待退避到期、新 have 或取消。
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    _ = have_rx.recv() => {}
                    _ = tokio::time::sleep(Duration::from_millis(50)) => {}
                }
                continue;
            }
            if piece_cmd_tx
                .send(PieceCommand::RegisterPeer { peer })
                .await
                .is_err()
            {
                break;
            }
            let mut full = Bitfield::empty(metainfo.piece_count);
            for index in 0..metainfo.piece_count {
                full.set(index);
            }
            if piece_cmd_tx
                .send(PieceCommand::PeerBitfield {
                    peer,
                    bitfield: full,
                })
                .await
                .is_err()
            {
                break;
            }
            registered = true;
        }

        // 填满流水线（只从当前可用源拉取）。
        let usable = usable_sources(&sources);
        if !usable.is_empty() {
            while inflight.len() < WEB_SEED_MAX_INFLIGHT {
                let (reply_tx, reply_rx) = oneshot::channel();
                if piece_cmd_tx
                    .send(PieceCommand::RequestWork {
                        peer,
                        reply: reply_tx,
                    })
                    .await
                    .is_err()
                {
                    break;
                }
                let work = match reply_rx.await {
                    Ok(work) => work,
                    Err(_) => break,
                };
                let Some(request) = work else {
                    break;
                };
                let ordered = rotate_sources(&usable, rotation);
                rotation = rotation.wrapping_add(1);
                let metainfo = Arc::clone(&metainfo);
                let client = client.clone();
                inflight.spawn(async move {
                    let outcome = fetch_block(&client, &metainfo, request, &ordered, timeout).await;
                    (request, outcome)
                });
            }
        }

        if inflight.is_empty() {
            // 没有可分配的块（所有 piece 已被租出/已完成）或源都在退避：等待唤醒。
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                _ = have_rx.recv() => {}
                _ = tokio::time::sleep(Duration::from_millis(50)) => {}
            }
            continue;
        }

        tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            joined = inflight.join_next() => {
                let Some(Ok((request, outcome))) = joined else {
                    continue;
                };
                match outcome {
                    Ok((bytes, used_index)) => {
                        if let Some(source) = sources.get_mut(used_index) {
                            source.failures = 0;
                            source.next_allowed = Instant::now();
                        }
                        if piece_cmd_tx
                            .send(PieceCommand::BlockReceived {
                                peer,
                                request,
                                data: bytes,
                            })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Err(failed_indices) => {
                        let now = Instant::now();
                        for index in failed_indices {
                            if let Some(source) = sources.get_mut(index) {
                                source.failures = source.failures.saturating_add(1);
                                if source.failures >= WEB_SEED_MAX_SOURCE_FAILURES {
                                    source.disabled = true;
                                    tracing::debug!(
                                        url = %source.base,
                                        "web seed 源连续失败过多，已禁用"
                                    );
                                } else {
                                    source.next_allowed = now + retry_delay(source.failures);
                                }
                            }
                        }
                        // 把该块退回 Pending（租约仍在本伪 peer；源退避后可重试；全部源禁用
                        // 时退出并注销，租约释放给真实 peer）。
                        if piece_cmd_tx
                            .send(PieceCommand::BlockTimeout { peer, request })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                }
            }
            _ = have_rx.recv() => {}
        }
    }

    if registered {
        let _ = piece_cmd_tx
            .send(PieceCommand::UnregisterPeer { peer })
            .await;
    }
}

/// 收集当前可用（未禁用且不在退避期）的源：`(下标, base URL)`。
fn usable_sources(sources: &[SeedSource]) -> Vec<(usize, String)> {
    let now = Instant::now();
    sources
        .iter()
        .enumerate()
        .filter(|(_, source)| !source.disabled && now >= source.next_allowed)
        .map(|(index, source)| (index, source.base.clone()))
        .collect()
}

/// 按轮换起点重排可用源（多源时避免总是首选同一源）。
fn rotate_sources(usable: &[(usize, String)], rotation: usize) -> Vec<(usize, String)> {
    let len = usable.len();
    if len == 0 {
        return Vec::new();
    }
    let start = rotation % len;
    usable[start..]
        .iter()
        .chain(usable[..start].iter())
        .cloned()
        .collect()
}

/// 第 `failures` 次连续失败后的退避时长（200ms 起指数增长，封顶 5s）。
fn retry_delay(failures: u32) -> Duration {
    let shift = failures.saturating_sub(1).min(16);
    let factor = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
    RETRY_BASE.saturating_mul(factor).min(RETRY_MAX)
}

/// 构造某个文件的 web seed URL：单文件 `base/<name>`；多文件 `base/<name>/<路径...>`
/// （各路径组件按 RFC 3986 percent-encode）。
fn file_url(base: &str, metainfo: &Metainfo, file_index: usize) -> String {
    let mut path = String::new();
    if !metainfo.is_single_file {
        path.push_str(&percent_encode(metainfo.name.as_bytes()));
        path.push('/');
    }
    if let Some(file) = metainfo.files.get(file_index) {
        let components: Vec<String> = file
            .path
            .iter()
            .map(|component| percent_encode(component.as_bytes()))
            .collect();
        path.push_str(&components.join("/"));
    }
    format!("{}/{}", base.trim_end_matches('/'), path)
}

/// 依次尝试各可用源拉取一个块；成功返回 `(数据, 源下标)`，失败返回尝试过的源下标列表。
async fn fetch_block(
    client: &reqwest::Client,
    metainfo: &Metainfo,
    request: BlockRequest,
    sources: &[(usize, String)],
    timeout: Duration,
) -> FetchOutcome {
    let mut failed = Vec::new();
    for (index, base) in sources {
        match fetch_from_source(client, metainfo, request, base, timeout).await {
            Ok(bytes) => return Ok((bytes, *index)),
            Err(()) => failed.push(*index),
        }
    }
    Err(failed)
}

/// 从单个源拉取一个块（按 piece 分段拆分跨文件部分，逐段 Range 请求并拼接）。
async fn fetch_from_source(
    client: &reqwest::Client,
    metainfo: &Metainfo,
    request: BlockRequest,
    base: &str,
    timeout: Duration,
) -> Result<Vec<u8>, ()> {
    // 以下偏移都相对 piece 起点计算 segment 的 piece_offset，兼容 v1 跨文件 piece、
    // hybrid padding 与 v2 按文件对齐的 piece（M23）。
    let block_start = u64::from(request.begin);
    let block_end = block_start + u64::from(request.length);
    let mut out = Vec::with_capacity(request.length as usize);
    for segment in metainfo.segments_for_piece(request.index) {
        let seg_piece_start = u64::from(segment.piece_offset);
        let seg_piece_end = seg_piece_start + u64::from(segment.len);
        let overlap_start = block_start.max(seg_piece_start);
        let overlap_end = block_end.min(seg_piece_end);
        if overlap_start >= overlap_end {
            continue;
        }
        let file_offset = segment.file_offset + (overlap_start - seg_piece_start);
        let len = overlap_end - overlap_start;
        let url = file_url(base, metainfo, segment.file_index);
        let bytes = fetch_range(client, &url, file_offset, file_offset + len - 1, timeout).await?;
        if bytes.len() as u64 != len {
            return Err(());
        }
        out.extend_from_slice(&bytes);
    }
    if out.len() == request.length as usize {
        Ok(out)
    } else {
        Err(())
    }
}

/// 发起一次 HTTP Range 请求并返回恰好请求长度的字节。
///
/// - `206 Partial Content`：响应体长度必须等于请求长度；
/// - `200 OK`（源忽略 Range 返回完整文件）：按 `[start, end]` 切片，长度不足视为截断失败；
/// - 其它状态、超时、网络错误、长度不符：返回 `Err(())`。
async fn fetch_range(
    client: &reqwest::Client,
    url: &str,
    start: u64,
    end_inclusive: u64,
    timeout: Duration,
) -> Result<Vec<u8>, ()> {
    let response = client
        .get(url)
        .header(
            reqwest::header::RANGE,
            format!("bytes={start}-{end_inclusive}"),
        )
        .timeout(timeout)
        .send()
        .await
        .map_err(|_| ())?;
    let status = response.status();
    if !status.is_success() {
        return Err(());
    }
    let expected = usize::try_from(end_inclusive - start + 1).map_err(|_| ())?;
    let body = response.bytes().await.map_err(|_| ())?;
    if status == reqwest::StatusCode::PARTIAL_CONTENT {
        if body.len() != expected {
            return Err(());
        }
        return Ok(body.to_vec());
    }
    let start_index = usize::try_from(start).map_err(|_| ())?;
    let end_index = usize::try_from(end_inclusive).map_err(|_| ())?;
    if body.len() <= end_index {
        return Err(());
    }
    let slice = &body[start_index..=end_index];
    if slice.len() != expected {
        return Err(());
    }
    Ok(slice.to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::FileEntry;

    fn sample_metainfo() -> Metainfo {
        Metainfo {
            info_hash: [0x11; 20],
            name: "bundle".to_string(),
            piece_length: 16384,
            piece_count: 2,
            piece_hashes: vec![[0; 20]; 2],
            total_length: 25000,
            is_single_file: false,
            files: vec![
                FileEntry {
                    path: vec!["a file.txt".to_string()],
                    length: 20000,
                    offset: 0,
                },
                FileEntry {
                    path: vec!["sub".to_string(), "b.bin".to_string()],
                    length: 5000,
                    offset: 20000,
                },
            ],
            trackers: Vec::new(),
            tracker_tiers: Vec::new(),
            url_list: Vec::new(),
            private: false,
            version: crate::metainfo::TorrentVersion::V1,
            v2: None,
        }
    }

    #[test]
    fn web_seed_file_urls_percent_encode_paths() {
        let meta = sample_metainfo();
        assert_eq!(
            file_url("http://seed.example/dir/", &meta, 0),
            "http://seed.example/dir/bundle/a%20file.txt"
        );
        assert_eq!(
            file_url("http://seed.example/dir", &meta, 1),
            "http://seed.example/dir/bundle/sub/b.bin"
        );
        // 单文件用文件名本身，不再加目录名。
        let mut single = meta;
        single.is_single_file = true;
        single.name = "movie file.mkv".to_string();
        single.files = vec![FileEntry {
            path: vec!["movie file.mkv".to_string()],
            length: 1000,
            offset: 0,
        }];
        assert_eq!(
            file_url("https://seed.example/", &single, 0),
            "https://seed.example/movie%20file.mkv"
        );
    }

    #[test]
    fn retry_delay_grows_and_caps() {
        assert_eq!(retry_delay(1), Duration::from_millis(200));
        assert_eq!(retry_delay(2), Duration::from_millis(400));
        assert_eq!(retry_delay(10), Duration::from_secs(5));
    }

    #[test]
    fn rotate_sources_cycles_start() {
        let usable = vec![
            (0, "http://a/".to_string()),
            (1, "http://b/".to_string()),
            (2, "http://c/".to_string()),
        ];
        assert_eq!(
            rotate_sources(&usable, 1)
                .iter()
                .map(|(index, _)| *index)
                .collect::<Vec<_>>(),
            vec![1, 2, 0]
        );
        assert_eq!(
            rotate_sources(&usable, 4)
                .iter()
                .map(|(index, _)| *index)
                .collect::<Vec<_>>(),
            vec![1, 2, 0]
        );
    }
}
