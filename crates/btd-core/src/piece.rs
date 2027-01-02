//! PieceManager：位图、租约、picker、组装与 SHA-1 校验（M4/M5）。
//!
//! M5 版本支持多 peer：
//! - 维护每个 peer 的可用 piece 位图（availability），picker 采用 **rarest-first**
//!   （可选 piece 中拥有者最少的优先，相同时取 index 最小的）；
//! - 未完成 piece 以**租约**方式只租给一个 peer（租约随该 peer 的进展续期，到期或 peer 断开时归还）；
//! - 同时组装的 piece 不超过 [`MAX_ACTIVE_PIECES`]（4，`docs/plan.md` §3.3 内存上界）；
//! - **endgame**：当所有未拥有的 piece 都已租出且全部块都已在途时，允许把在途块向其它拥有该 piece
//!   的 peer 重复请求（去重）；某副本到达后对其余请求者返回 [`CancelNotice`]；
//! - M26 两阶段校验：收齐的 piece 不再在主循环里计算哈希，而是移入 `verifying` 并返回
//!   [`BlockOutcome::PieceReady`]（数据交给调用方在阻塞线程池校验）；`verifying` 中的 piece
//!   与正在组装的 piece 合计占用 [`MAX_ACTIVE_PIECES`] 配额（内存上界不变），期间不进入候选、
//!   不被重选；校验失败调用 [`PieceManager::on_piece_verified`]（归责收齐最后一块的 peer，
//!   计数/重试/耗尽语义与原同步校验一致），校验通过并写盘成功后调用
//!   [`PieceManager::on_piece_written`] 释放配额，再由调用方 [`PieceManager::mark_owned`]。
//! - 只有校验通过的 piece 才会落盘、标记已拥有、广播 have（顺序由调用方保证）。
//!
//! 本结构是纯状态机：不含 I/O、不依赖时钟（时间由调用方传入），由 engine 的 actor 任务串行调用，
//! 状态由本结构唯一拥有（无共享锁）。关键不变量见 `docs/plan.md` §3.4：
//! - 只有校验通过的 piece 才落盘、标记已拥有、广播 have（顺序由调用方保证）；
//! - 请求块满足 `index < piece_count`、`begin < piece_len`、`begin + len ≤ piece_len`、`len ≤ BLOCK_SIZE`；
//! - 一个未完成 piece 同时只租给一个 peer（endgame 例外）；
//! - 每个 piece 的校验失败次数达到 [`MAX_PIECE_ATTEMPTS`] 后不再重试。
//!
//! M13 下载计划：只有 `needed` 位图中的 piece 进入候选与完成判定；非顺序模式下候选按
//! `(优先级档 High 先于 Normal, availability, index)` 排序（优先级优先于 rarest-first，同档
//! rarest-first）；`sequential` 时改为选该 peer 拥有的最小 index（忽略优先级与 rarest-first）。

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::{Duration, Instant};

use crate::BLOCK_SIZE;
use crate::metainfo::{FilePriority, Metainfo};
use crate::peer::bitfield::Bitfield;

/// peer 在引擎内部的数字标识（每条连接唯一）。
pub type PeerId = u64;

/// 同时在组装的 piece 数量上限（`docs/plan.md` §3.3：同时在组装的 piece ≤ 4）。
pub const MAX_ACTIVE_PIECES: usize = 4;

/// 单个 piece 允许的最大失败次数（SHA-1 不匹配或块长度错误）。
pub const MAX_PIECE_ATTEMPTS: u8 = 5;

/// 默认租约空闲超时：租约持有者在此期间没有任何进展（未续租）则归还 piece。
pub const DEFAULT_LEASE_TIMEOUT: Duration = Duration::from_secs(60);

/// 一个块请求：属于哪个 piece、起点与长度。
///
/// 同一 `(index, begin, length)` 在非 endgame 情况下同时只有一个请求者；
/// endgame 情况下可能有多个（见 [`CancelNotice`]）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockRequest {
    /// piece 索引。
    pub index: u32,
    /// piece 内的起始偏移（`BLOCK_SIZE` 的整数倍）。
    pub begin: u32,
    /// 请求的字节数（≤ `BLOCK_SIZE`，最后一块按实际大小）。
    pub length: u32,
}

/// 需要向某个 peer 发送 cancel 的通知（endgame 去重或租约到期）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CancelNotice {
    /// 应收到 cancel 的 peer。
    pub peer: PeerId,
    /// 要取消的块请求。
    pub request: BlockRequest,
}

/// [`PieceManager::on_block_received`] 的处理结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BlockOutcome {
    /// 块已写入缓冲，piece 尚未收齐。
    Accepted {
        /// 需要向其它请求者发送的 cancel（endgame 去重时非空）。
        cancels: Vec<CancelNotice>,
    },
    /// 块被忽略（未请求、重复、已过期或不属于当前组装的 piece）。
    Ignored,
    /// piece 已收齐（M26 起**未校验**）：数据交给调用方在阻塞线程池校验（`verify_piece`），
    /// piece 进入 `verifying` 并占用组装配额；校验通过后写盘成功再调用
    /// [`PieceManager::on_piece_written`] 与 [`PieceManager::mark_owned`]，校验失败调用
    /// [`PieceManager::on_piece_verified`]`(index, false)` 并按返回的 [`PieceFailure`] 重试/耗尽。
    PieceReady {
        /// piece 索引。
        index: u32,
        /// 完整的 piece 数据（长度等于该 piece 的期望长度）。
        data: Vec<u8>,
        /// 需要向其它请求者发送的 cancel（endgame 去重时非空）。
        cancels: Vec<CancelNotice>,
    },
    /// piece 在处理块时同步失败（块长度错误等），已重置等待重试。
    ///
    /// 哈希校验失败改由 [`PieceManager::on_piece_verified`] 返回 [`PieceFailure`]。
    PieceFailed {
        /// piece 索引。
        index: u32,
        /// 累计失败次数（含本次）。
        attempts: u8,
        /// 是否已达到 [`MAX_PIECE_ATTEMPTS`]，为 `true` 时调用方应终止下载。
        exhausted: bool,
        /// 需要向其它请求者发送的 cancel（该 piece 上残留的在途请求）。
        cancels: Vec<CancelNotice>,
    },
}

/// 异步校验失败的处理结果（M26，两阶段校验）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PieceFailure {
    /// piece 索引。
    pub index: u32,
    /// 归责 peer（收齐该 piece 最后一块的发送者；与原先同步校验失败时调用方使用的 peer 一致）。
    pub peer: PeerId,
    /// 累计失败次数（含本次）。
    pub attempts: u8,
    /// 是否已达到 [`MAX_PIECE_ATTEMPTS`]，为 `true` 时调用方应终止下载。
    pub exhausted: bool,
}

/// 单个块在组装中的状态。
#[derive(Debug, Clone, PartialEq, Eq)]
enum BlockState {
    /// 尚未请求，可分配给 peer。
    Pending,
    /// 已发出请求，等待数据或超时；记录所有请求者（非 endgame 时只有一个，endgame 时可能多个）。
    InFlight(Vec<PeerId>),
    /// 已收到数据并写入缓冲。
    Received,
}

/// piece 租约：记录租给哪个 peer 以及何时到期（无进展则不再续期）。
#[derive(Debug, Clone, Copy)]
struct Lease {
    peer: PeerId,
    deadline: Instant,
}

/// 正在组装的 piece。
#[derive(Debug)]
struct ActivePiece {
    /// 整 piece 缓冲（长度等于该 piece 的期望长度）。
    buffer: Vec<u8>,
    /// 各块的状态（按块顺序）。
    blocks: Vec<BlockState>,
    /// 当前租约；`None` 表示无主（等待任意拥有该 piece 的 peer 接手）。
    lease: Option<Lease>,
}

/// 某个 piece 的期望长度（最后一个 piece 可能不足 `piece_length`）。
fn piece_len(total_length: u64, piece_length: u32, index: u32) -> u32 {
    let offset = u64::from(index) * u64::from(piece_length);
    let remaining = total_length.saturating_sub(offset);
    remaining.min(u64::from(piece_length)) as u32
}

/// 默认下载计划：所有 piece 都需要下载（M13 之前的等价行为）。
fn all_pieces(piece_count: u32) -> Bitfield {
    let mut needed = Bitfield::empty(piece_count);
    for index in 0..piece_count {
        needed.set(index);
    }
    needed
}

/// 第 `index` 个 piece 的期望长度（最后一个 piece 可能不足 `piece_length`）。
///
/// 供做种端校验入站请求（`docs/plan.md` §3.4）与引擎内部使用。
pub fn piece_len_at(total_length: u64, piece_length: u32, index: u32) -> u32 {
    piece_len(total_length, piece_length, index)
}

/// piece 内从 `begin` 开始的块应有的长度；`begin >= piece_len` 时返回 `None`。
fn block_length(piece_len: u32, begin: u32) -> Option<u32> {
    if begin >= piece_len {
        return None;
    }
    Some((piece_len - begin).min(BLOCK_SIZE))
}

/// 校验请求是否指向该 piece 的合法块，返回块下标；不合法返回 `None`。
fn block_index_of(piece_len: u32, request: BlockRequest) -> Option<usize> {
    if request.begin % BLOCK_SIZE != 0 {
        return None;
    }
    let expected_len = block_length(piece_len, request.begin)?;
    if request.length != expected_len {
        return None;
    }
    Some((request.begin / BLOCK_SIZE) as usize)
}

/// 把 `piece` 中第一个 `Pending` 块标记为 `InFlight([peer])` 并返回请求；无 `Pending` 块返回 `None`。
fn assign_pending(
    index: u32,
    piece: &mut ActivePiece,
    plen: u32,
    peer: PeerId,
    rejected: &HashSet<BlockRequest>,
) -> Option<BlockRequest> {
    // M19：跳过该 peer 拒绝过的块，避免 reject 后立刻重复请求形成死循环。
    let block_index = (0..piece.blocks.len()).find(|&block_index| {
        if !matches!(piece.blocks[block_index], BlockState::Pending) {
            return false;
        }
        let begin = (block_index as u32) * BLOCK_SIZE;
        let length = (plen - begin).min(BLOCK_SIZE);
        !rejected.contains(&BlockRequest {
            index,
            begin,
            length,
        })
    })?;
    piece.blocks[block_index] = BlockState::InFlight(vec![peer]);
    let begin = (block_index as u32) * BLOCK_SIZE;
    let length = (plen - begin).min(BLOCK_SIZE);
    Some(BlockRequest {
        index,
        begin,
        length,
    })
}

/// 多 peer 的 PieceManager 状态机（M5）。
#[derive(Debug)]
pub struct PieceManager {
    /// piece 总数。
    piece_count: u32,
    /// 每个 piece 的实际字节长度（v1 为线性布局；v2 为各自文件内长度）。
    piece_lengths: Vec<u32>,
    /// 已收齐、等待哈希校验/落盘的 piece（M26）：值为收齐该 piece 最后一块的 peer（失败归责）。
    /// 与 `active` 合计占用 [`MAX_ACTIVE_PIECES`] 配额（内存上界不变）。
    verifying: HashMap<u32, PeerId>,
    /// 已拥有（已校验通过并落盘；含续传重校验的结果）的 piece 位图。
    owned: Bitfield,
    /// 每个已注册 peer 的可用 piece 位图。
    peers: BTreeMap<PeerId, Bitfield>,
    /// 每个 piece 的拥有者数量（由 `peers` 维护，供 rarest-first 快速比较）。
    availability: Vec<u32>,
    /// 未拥有、未在组装、needed 且 availability > 0 的 piece 候选集合，
    /// 按 `(优先级档, availability, index)` 升序（M13：High 档 = 0 先选，其余 = 1）。
    candidates: BTreeSet<(u8, u32, u32)>,
    /// 需要下载的 piece 位图（M13）；候选、完成判定与 endgame 统计均以它为准。
    needed: Bitfield,
    /// 每个 piece 的优先级（M13，长度 = `piece_count`）：只用于候选排序。
    piece_priorities: Vec<FilePriority>,
    /// 顺序下载（M13）：按 piece index 升序挑选，忽略优先级与 rarest-first。
    sequential: bool,
    /// 正在组装的 piece（最多 [`MAX_ACTIVE_PIECES`] 个）。
    active: BTreeMap<u32, ActivePiece>,
    /// 每个 piece 的失败次数。
    attempts: Vec<u8>,
    /// 每个 peer 拒绝过的块（M19 fast reject）；租约到期后清除。
    rejected: HashMap<PeerId, HashSet<BlockRequest>>,
    /// 租约空闲超时。
    lease_timeout: Duration,
}

impl PieceManager {
    /// 为给定 torrent 创建管理器。
    ///
    /// `initial_owned` 是启动重校验得到的已拥有位图（续传）；全新下载时传全 0 位图
    /// （可用 [`Bitfield::empty`]）。`lease_timeout` 为租约空闲超时。
    /// 默认计划为下载全部 piece、全部 `Normal` 优先级、非顺序下载（可用 [`with_plan`](Self::with_plan) 覆盖）。
    pub fn new(metainfo: &Metainfo, initial_owned: Bitfield, lease_timeout: Duration) -> Self {
        let piece_lengths: Vec<u32> = (0..metainfo.piece_count)
            .map(|index| metainfo.piece_len(index))
            .collect();
        Self {
            piece_count: metainfo.piece_count,
            piece_lengths,
            verifying: HashMap::new(),
            owned: initial_owned,
            peers: BTreeMap::new(),
            availability: vec![0u32; metainfo.piece_count as usize],
            candidates: BTreeSet::new(),
            needed: all_pieces(metainfo.piece_count),
            piece_priorities: vec![FilePriority::Normal; metainfo.piece_count as usize],
            sequential: false,
            active: BTreeMap::new(),
            attempts: vec![0u8; metainfo.piece_count as usize],
            rejected: HashMap::new(),
            lease_timeout,
        }
    }

    /// 设置下载计划（M13）：需要的 piece 位图、每个 piece 的优先级、是否顺序下载。
    ///
    /// `needed` 的 piece 数须与当前 torrent 一致（否则忽略）；`piece_priorities` 长度不足时
    /// 按 `Normal` 补齐。应在注册 peer 之前调用（构造后立即设置）。
    pub fn with_plan(
        mut self,
        needed: Bitfield,
        piece_priorities: Vec<FilePriority>,
        sequential: bool,
    ) -> Self {
        if needed.piece_count() == self.piece_count {
            self.needed = needed;
        }
        let mut priorities = piece_priorities;
        priorities.resize(self.piece_count as usize, FilePriority::Normal);
        self.piece_priorities = priorities;
        self.sequential = sequential;
        self
    }

    /// 已拥有的 piece 位图。
    pub fn owned(&self) -> &Bitfield {
        &self.owned
    }

    /// 当前正在组装的 piece 数量（不含 `verifying` 中已收齐待校验/写盘的 piece）。
    pub fn active_count(&self) -> usize {
        self.active.len()
    }

    /// 当前处于 `verifying`（已收齐、等待校验或写盘完成）的 piece 数量（M26）。
    pub fn verifying_count(&self) -> usize {
        self.verifying.len()
    }

    /// 全部 needed piece 是否都已拥有（`mark_owned` 之后才计入；M13 起忽略不需要的 piece）。
    pub fn is_complete(&self) -> bool {
        self.owned.count() == self.needed.count()
    }

    /// 注册一个 peer（初始可用位图为空，等待其 bitfield / have 更新）。
    pub fn register_peer(&mut self, peer: PeerId) {
        self.peers
            .entry(peer)
            .or_insert_with(|| Bitfield::empty(self.piece_count));
    }

    /// 注销一个 peer：释放其租约与在途请求，并更新 availability。
    ///
    /// 被释放的 piece 留在组装集合中（已收到的块保留），等待其它拥有它的 peer 接手。
    pub fn unregister_peer(&mut self, peer: PeerId) {
        if self.peers.remove(&peer).is_none() {
            return;
        }
        for piece in self.active.values_mut() {
            if piece.lease.as_ref().map(|lease| lease.peer) == Some(peer) {
                piece.lease = None;
            }
            for state in piece.blocks.iter_mut() {
                if let BlockState::InFlight(requesters) = state {
                    requesters.retain(|p| *p != peer);
                    if requesters.is_empty() {
                        *state = BlockState::Pending;
                    }
                }
            }
        }
        self.rejected.remove(&peer);
        self.recompute_availability();
        self.rebuild_candidates();
    }

    /// 设置某 peer 的完整可用位图（通常来自对端的 bitfield 消息）。
    ///
    /// 位图的 `piece_count` 与当前 torrent 不一致时忽略。
    pub fn set_peer_bitfield(&mut self, peer: PeerId, bitfield: &Bitfield) {
        if !self.peers.contains_key(&peer) || bitfield.piece_count() != self.piece_count {
            return;
        }
        self.peers.insert(peer, bitfield.clone());
        self.recompute_availability();
        self.rebuild_candidates();
    }

    /// 处理对端的 have 消息：peer `index` 新增拥有一个 piece。
    pub fn on_peer_have(&mut self, peer: PeerId, index: u32) {
        if index >= self.piece_count {
            return;
        }
        let Some(bf) = self.peers.get_mut(&peer) else {
            return;
        };
        if bf.has(index) {
            return;
        }
        bf.set(index);
        let old = self.availability[index as usize];
        let new = old.saturating_add(1);
        self.availability[index as usize] = new;
        if self.needed.has(index)
            && !self.owned.has(index)
            && !self.active.contains_key(&index)
            && !self.verifying.contains_key(&index)
        {
            let rank = self.priority_rank(index);
            if old > 0 {
                self.candidates.remove(&(rank, old, index));
            }
            self.candidates.insert((rank, new, index));
        }
    }

    /// 为 `peer` 分配下一块要请求的块；没有可分配的块时返回 `None`。
    ///
    /// 决策顺序：
    /// 1. 该 peer 已持有租约的 piece 中的 `Pending` 块（按 piece index 升序）——分配并续租；
    /// 2. 无主（租约已到期/持有者断开）的组装中 piece，若该 peer 拥有它且有 `Pending` 块——租给该 peer；
    /// 3. 新 piece：按 rarest-first 从未拥有、未组装的候选中选该 peer 拥有的 piece（同时在组装 ≤ 4）；
    /// 4. endgame：所有剩余块均已 `InFlight` 时，把其它 peer 在途的块追加给该 peer（若其拥有该 piece）。
    pub fn request_work(&mut self, peer: PeerId, now: Instant) -> Option<BlockRequest> {
        if !self.peers.contains_key(&peer) {
            return None;
        }
        let lease_timeout = self.lease_timeout;
        let rejected = self.rejected.get(&peer).cloned().unwrap_or_default();

        // 1) 已持有租约的 piece 中的 Pending 块。
        let mut assignment = None;
        for (&index, piece) in self.active.iter_mut() {
            if piece.lease.as_ref().map(|lease| lease.peer) == Some(peer) {
                let plen = self.piece_lengths[index as usize];
                if let Some(request) = assign_pending(index, piece, plen, peer, &rejected) {
                    if let Some(lease) = piece.lease.as_mut() {
                        lease.deadline = now + lease_timeout;
                    }
                    assignment = Some(request);
                    break;
                }
            }
        }
        if assignment.is_some() {
            return assignment;
        }

        // 2) 无主的组装中 piece：若该 peer 拥有它，租给它。
        for (&index, piece) in self.active.iter_mut() {
            if piece.lease.is_some() {
                continue;
            }
            let peer_has_piece = self
                .peers
                .get(&peer)
                .is_some_and(|bitfield| bitfield.has(index));
            if !peer_has_piece {
                continue;
            }
            let plen = self.piece_lengths[index as usize];
            if let Some(request) = assign_pending(index, piece, plen, peer, &rejected) {
                piece.lease = Some(Lease {
                    peer,
                    deadline: now + lease_timeout,
                });
                return Some(request);
            }
        }

        // 3) 新 piece：rarest-first（受同时组装上限约束；M26：verifying 中的 piece 同样计入配额，
        // 保持「同时在组装/校验/待写盘的 piece ≤ MAX_ACTIVE_PIECES」的内存上界，§3.3 不变）。
        if self.active.len() + self.verifying.len() < MAX_ACTIVE_PIECES {
            if let Some(index) = self.pick_new_piece(peer) {
                let plen = self.piece_lengths[index as usize];
                let block_count = plen.div_ceil(BLOCK_SIZE) as usize;
                let mut piece = ActivePiece {
                    buffer: vec![0u8; plen as usize],
                    blocks: vec![BlockState::Pending; block_count],
                    lease: Some(Lease {
                        peer,
                        deadline: now + lease_timeout,
                    }),
                };
                let request = assign_pending(index, &mut piece, plen, peer, &rejected);
                self.active.insert(index, piece);
                if request.is_some() {
                    return request;
                }
            }
        }

        // 4) endgame：把其它 peer 的在途块追加给该 peer（去重）。
        if self.endgame_active() {
            if let Some(bitfield) = self.peers.get(&peer) {
                for (&index, piece) in self.active.iter_mut() {
                    if !bitfield.has(index) {
                        continue;
                    }
                    let plen = self.piece_lengths[index as usize];
                    for (block_index, state) in piece.blocks.iter_mut().enumerate() {
                        if let BlockState::InFlight(requesters) = state {
                            if !requesters.contains(&peer) {
                                let begin = (block_index as u32) * BLOCK_SIZE;
                                let length = (plen - begin).min(BLOCK_SIZE);
                                let request = BlockRequest {
                                    index,
                                    begin,
                                    length,
                                };
                                // M19：不向该 peer 重复请求它已拒绝过的块。
                                if rejected.contains(&request) {
                                    continue;
                                }
                                requesters.push(peer);
                                return Some(request);
                            }
                        }
                    }
                }
            }
        }
        None
    }

    /// 处理 `peer` 收到的块数据。
    ///
    /// - 未在组装、块不在 `InFlight`、或 `peer` 不是该块的请求者 → [`BlockOutcome::Ignored`]
    ///   （未请求/重复/过期/租约已归还后迟到的块）；
    /// - 数据长度与请求不一致 → 该 piece 同步失败并重置（[`BlockOutcome::PieceFailed`]）；
    /// - 收齐后**不再计算哈希**（M26）：piece 从 `active` 移入 `verifying`（占用组装配额），
    ///   返回 [`BlockOutcome::PieceReady`] 交给调用方在阻塞线程池校验；校验结果经
    ///   [`PieceManager::on_piece_verified`] 回调，写盘成功经 [`PieceManager::on_piece_written`]
    ///   释放配额后再 [`PieceManager::mark_owned`]；
    /// - 块在 endgame 下被多个 peer 请求时，返回给其它请求者的 [`CancelNotice`]。
    pub fn on_block_received(
        &mut self,
        peer: PeerId,
        request: BlockRequest,
        data: &[u8],
        now: Instant,
    ) -> BlockOutcome {
        if request.index >= self.piece_count {
            return BlockOutcome::Ignored;
        }
        let plen = self.piece_len_at_index(request.index);
        let Some(block_index) = block_index_of(plen, request) else {
            return BlockOutcome::Ignored;
        };
        let is_requester = match self.active.get(&request.index) {
            Some(piece) => match &piece.blocks[block_index] {
                BlockState::InFlight(requesters) => requesters.contains(&peer),
                _ => false,
            },
            None => false,
        };
        if !is_requester {
            return BlockOutcome::Ignored;
        }
        // 长度不符视作坏块：重置整个 piece 等待重试，并取消该 piece 上残留的在途请求。
        if data.len() != request.length as usize {
            return self.fail_piece(request.index);
        }

        let lease_timeout = self.lease_timeout;
        let cancels = {
            let Some(piece) = self.active.get_mut(&request.index) else {
                return BlockOutcome::Ignored;
            };
            let previous = std::mem::replace(&mut piece.blocks[block_index], BlockState::Received);
            let requesters = match previous {
                BlockState::InFlight(requesters) => requesters,
                _ => Vec::new(),
            };
            let begin = request.begin as usize;
            piece.buffer[begin..begin + data.len()].copy_from_slice(data);
            // 租约持有者的进展：续租；非持有者（endgame 重复请求者）不续租。
            if let Some(lease) = piece.lease.as_mut() {
                if lease.peer == peer {
                    lease.deadline = now + lease_timeout;
                }
            }
            requesters
                .into_iter()
                .filter(|other| *other != peer)
                .map(|other| CancelNotice {
                    peer: other,
                    request,
                })
                .collect::<Vec<_>>()
        };

        let complete = self.active.get(&request.index).is_some_and(|piece| {
            piece
                .blocks
                .iter()
                .all(|state| matches!(state, BlockState::Received))
        });
        if !complete {
            return BlockOutcome::Accepted { cancels };
        }

        let index = request.index;
        let Some(piece) = self.active.remove(&index) else {
            return BlockOutcome::Ignored;
        };
        // M26：哈希校验移出主循环。piece 进入 verifying 占用组装配额（内存上界不变），
        // 记录收齐最后一块的 peer 用于校验失败时归责；数据交给调用方在阻塞线程池校验。
        self.verifying.insert(index, peer);
        BlockOutcome::PieceReady {
            index,
            data: piece.buffer,
            cancels,
        }
    }

    /// 异步哈希校验结果回调（M26 两阶段校验）：调用方在阻塞线程池调用
    /// [`Metainfo::verify_piece`](crate::metainfo::Metainfo::verify_piece) 后回调本方法。
    ///
    /// - `ok == true`：piece 保持在 `verifying` 中占用内存配额，直到写盘成功调用
    ///   [`PieceManager::on_piece_written`]（随后由调用方 [`PieceManager::mark_owned`]）；返回 `None`。
    /// - `ok == false`：piece 失败并重置——从 `verifying` 移除（释放配额）、累计失败次数并重新
    ///   放入候选，返回 [`PieceFailure`]（归责 peer 为收齐该 piece 最后一块的发送者）。
    /// - `index` 不在 `verifying` 中时返回 `None`（无操作，不 panic）。
    pub fn on_piece_verified(&mut self, index: u32, ok: bool) -> Option<PieceFailure> {
        if ok {
            return None;
        }
        let peer = self.verifying.remove(&index)?;
        let attempts = self.note_failure(index);
        self.reinsert_candidate(index);
        Some(PieceFailure {
            index,
            peer,
            attempts,
            exhausted: attempts >= MAX_PIECE_ATTEMPTS,
        })
    }

    /// 写盘成功后释放 `verifying` 中 piece 的配额（M26）；调用方随后应
    /// [`PieceManager::mark_owned`] 并广播 have。
    ///
    /// `index` 不在 `verifying` 中时为无操作。
    pub fn on_piece_written(&mut self, index: u32) {
        self.verifying.remove(&index);
    }

    /// 处理 `peer` 的 reject（M19 fast 扩展）：把该块退回 `Pending`，并记录该 peer 拒绝过它，
    /// 租约到期前不再把同一块分配给该 peer（避免死循环）；租约到期由 `expire_leases` 清除记录。
    pub fn on_block_rejected(&mut self, peer: PeerId, request: BlockRequest) {
        if request.index >= self.piece_count {
            return;
        }
        self.rejected.entry(peer).or_default().insert(request);
        let plen = self.piece_len_at_index(request.index);
        let Some(block_index) = block_index_of(plen, request) else {
            return;
        };
        let Some(piece) = self.active.get_mut(&request.index) else {
            return;
        };
        let became_pending = match &mut piece.blocks[block_index] {
            BlockState::InFlight(requesters) => {
                requesters.retain(|p| *p != peer);
                requesters.is_empty()
            }
            _ => false,
        };
        if became_pending {
            piece.blocks[block_index] = BlockState::Pending;
        }
    }

    /// 处理 `peer` 的块请求超时：把该 peer 从块的请求者中移除；
    /// 没有其它请求者时让块退回 `Pending`，允许之后重新分配。
    pub fn on_block_timeout(&mut self, peer: PeerId, request: BlockRequest) {
        if request.index >= self.piece_count {
            return;
        }
        let plen = self.piece_len_at_index(request.index);
        let Some(block_index) = block_index_of(plen, request) else {
            return;
        };
        let Some(piece) = self.active.get_mut(&request.index) else {
            return;
        };
        let became_pending = match &mut piece.blocks[block_index] {
            BlockState::InFlight(requesters) => {
                requesters.retain(|p| *p != peer);
                requesters.is_empty()
            }
            _ => false,
        };
        if became_pending {
            piece.blocks[block_index] = BlockState::Pending;
        }
    }

    /// 处理租约到期：归还无进展的租约，把原持有者的在途请求退回 `Pending`，
    /// 并返回需要向原持有者发送的 cancel 通知。
    pub fn expire_leases(&mut self, now: Instant) -> Vec<CancelNotice> {
        let mut cancels = Vec::new();
        for (&index, piece) in self.active.iter_mut() {
            let expired_owner = match piece.lease.as_ref() {
                Some(lease) if lease.deadline <= now => Some(lease.peer),
                _ => None,
            };
            let Some(owner) = expired_owner else {
                continue;
            };
            piece.lease = None;
            // M19：租约到期视为该 peer 的拒绝记录过期，允许之后重试此前被拒绝的块。
            self.rejected.remove(&owner);
            let plen = self.piece_lengths[index as usize];
            for (block_index, state) in piece.blocks.iter_mut().enumerate() {
                let (removed_owner, became_pending) = match state {
                    BlockState::InFlight(requesters) => {
                        let before = requesters.len();
                        requesters.retain(|p| *p != owner);
                        let removed = requesters.len() != before;
                        (removed, requesters.is_empty())
                    }
                    _ => (false, false),
                };
                if removed_owner {
                    let begin = (block_index as u32) * BLOCK_SIZE;
                    let length = (plen - begin).min(BLOCK_SIZE);
                    cancels.push(CancelNotice {
                        peer: owner,
                        request: BlockRequest {
                            index,
                            begin,
                            length,
                        },
                    });
                }
                if became_pending {
                    *state = BlockState::Pending;
                }
            }
        }
        cancels
    }

    /// 第 `index` 个 piece 的实际字节长度（越界时为 0）。
    fn piece_len_at_index(&self, index: u32) -> u32 {
        self.piece_lengths.get(index as usize).copied().unwrap_or(0)
    }

    /// 落盘成功后标记 piece 已拥有（调用方必须在写盘成功之后、广播 have 之前调用）。
    pub fn mark_owned(&mut self, index: u32) {
        if index < self.piece_count {
            self.owned.set(index);
        }
    }

    /// 全部未拥有的 needed piece 是否都已租出且没有 `Pending` 块（endgame 条件）。
    fn endgame_active(&self) -> bool {
        let remaining = self.needed.count().saturating_sub(self.owned.count());
        if remaining == 0 || self.active.len() as u32 != remaining {
            return false;
        }
        self.active.values().all(|piece| {
            piece
                .blocks
                .iter()
                .all(|state| !matches!(state, BlockState::Pending))
        })
    }

    /// 候选排序用的优先级档：`High` = 0（先选），其余 = 1（`Skip` 不会进入候选）。
    fn priority_rank(&self, index: u32) -> u8 {
        match self.piece_priorities.get(index as usize) {
            Some(FilePriority::High) => 0,
            _ => 1,
        }
    }

    /// 从候选集合中选该 peer 拥有的 piece 并从候选集合移除。
    ///
    /// - 非顺序模式：取候选集合中第一个该 peer 拥有的（High 档优先，同档 rarest-first、
    ///   再按 index 最小）；
    /// - 顺序下载（M13）：取该 peer 拥有的候选里 index 最小的（忽略优先级与 rarest-first）。
    fn pick_new_piece(&mut self, peer: PeerId) -> Option<u32> {
        let chosen = {
            let bitfield = self.peers.get(&peer)?;
            if self.sequential {
                self.candidates
                    .iter()
                    .filter(|(_, _, index)| bitfield.has(*index))
                    .min_by_key(|(_, _, index)| *index)
                    .copied()
            } else {
                self.candidates
                    .iter()
                    .find(|(_, _, index)| bitfield.has(*index))
                    .copied()
            }
        }?;
        self.candidates.remove(&chosen);
        Some(chosen.2)
    }

    /// 记录一次失败并返回累计次数。
    fn note_failure(&mut self, index: u32) -> u8 {
        let slot = &mut self.attempts[index as usize];
        *slot = slot.saturating_add(1);
        *slot
    }

    /// 把重新可用的 piece 放回候选集合（若它仍为 needed 且未被拥有/组装/校验且有 peer 拥有）。
    fn reinsert_candidate(&mut self, index: u32) {
        if !self.needed.has(index)
            || self.owned.has(index)
            || self.active.contains_key(&index)
            || self.verifying.contains_key(&index)
        {
            return;
        }
        let availability = self.availability[index as usize];
        if availability > 0 {
            let rank = self.priority_rank(index);
            self.candidates.insert((rank, availability, index));
        }
    }

    /// 重置并移除一个失败的 piece，取消其所有在途请求者。
    fn fail_piece(&mut self, index: u32) -> BlockOutcome {
        let Some(piece) = self.active.remove(&index) else {
            return BlockOutcome::Ignored;
        };
        let mut cancels = Vec::new();
        let plen = self.piece_len_at_index(index);
        for (block_index, state) in piece.blocks.into_iter().enumerate() {
            if let BlockState::InFlight(requesters) = state {
                let begin = (block_index as u32) * BLOCK_SIZE;
                let length = (plen - begin).min(BLOCK_SIZE);
                let request = BlockRequest {
                    index,
                    begin,
                    length,
                };
                for requester in requesters {
                    cancels.push(CancelNotice {
                        peer: requester,
                        request,
                    });
                }
            }
        }
        let attempts = self.note_failure(index);
        self.reinsert_candidate(index);
        BlockOutcome::PieceFailed {
            index,
            attempts,
            exhausted: attempts >= MAX_PIECE_ATTEMPTS,
            cancels,
        }
    }

    /// 根据当前 `peers` 重算每个 piece 的拥有者数量。
    fn recompute_availability(&mut self) {
        self.availability.clear();
        self.availability.resize(self.piece_count as usize, 0);
        for bitfield in self.peers.values() {
            for index in 0..self.piece_count {
                if bitfield.has(index) {
                    self.availability[index as usize] += 1;
                }
            }
        }
    }

    /// 根据当前状态重建候选集合（仅 needed piece；按优先级档 + rarest-first 排序）。
    fn rebuild_candidates(&mut self) {
        self.candidates.clear();
        for index in 0..self.piece_count {
            let availability = self.availability[index as usize];
            if !self.needed.has(index)
                || availability == 0
                || self.owned.has(index)
                || self.active.contains_key(&index)
                || self.verifying.contains_key(&index)
            {
                continue;
            }
            let rank = self.priority_rank(index);
            self.candidates.insert((rank, availability, index));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::FileEntry;
    use sha1::{Digest, Sha1};

    /// 生成确定性源数据。
    fn sample_data(len: usize) -> Vec<u8> {
        (0..len)
            .map(|index| ((index as u64 * 31 + 7) % 256) as u8)
            .collect()
    }

    /// 由源数据构造 Metainfo（真实 piece 哈希、单文件 `file.bin`）。
    fn make_metainfo(piece_length: u32, data: &[u8]) -> Metainfo {
        let piece_hashes: Vec<[u8; 20]> = data
            .chunks(piece_length as usize)
            .map(|chunk| Sha1::digest(chunk).into())
            .collect();
        Metainfo {
            info_hash: [0x5A; 20],
            name: "file.bin".to_string(),
            piece_length,
            piece_count: piece_hashes.len() as u32,
            piece_hashes,
            total_length: data.len() as u64,
            is_single_file: true,
            files: vec![FileEntry {
                path: vec!["file.bin".to_string()],
                length: data.len() as u64,
                offset: 0,
            }],
            trackers: Vec::new(),
            tracker_tiers: Vec::new(),
            url_list: Vec::new(),
            private: false,
            version: crate::metainfo::TorrentVersion::V1,
            v2: None,
        }
    }

    /// 源数据中第 `index` 个 piece 的字节。
    fn piece_slice(data: &[u8], piece_length: u32, index: u32) -> &[u8] {
        let start = index as usize * piece_length as usize;
        let end = (start + piece_length as usize).min(data.len());
        &data[start..end]
    }

    /// 构造「拥有指定 piece」的位图。
    fn bitfield_with(piece_count: u32, indices: &[u32]) -> Bitfield {
        let mut bf = Bitfield::empty(piece_count);
        for &index in indices {
            bf.set(index);
        }
        bf
    }

    /// 拥有全部 piece 的位图。
    fn full_bitfield(piece_count: u32) -> Bitfield {
        let indices: Vec<u32> = (0..piece_count).collect();
        bitfield_with(piece_count, &indices)
    }

    /// 创建管理器并注册一个拥有全部 piece 的 peer（`peer = 1`）。
    fn manager_with_peer1(meta: &Metainfo) -> (PieceManager, Instant) {
        let now = Instant::now();
        let mut pm = PieceManager::new(
            meta,
            Bitfield::empty(meta.piece_count),
            Duration::from_secs(60),
        );
        pm.register_peer(1);
        pm.set_peer_bitfield(1, &full_bitfield(meta.piece_count));
        (pm, now)
    }

    // ---------- 构造与续传位图 ----------

    #[test]
    fn new_manager_starts_empty() {
        let data = sample_data(40000);
        let meta = make_metainfo(16384, &data);
        let pm = PieceManager::new(
            &meta,
            Bitfield::empty(meta.piece_count),
            DEFAULT_LEASE_TIMEOUT,
        );
        assert_eq!(pm.owned().count(), 0);
        assert!(!pm.is_complete());
        assert_eq!(pm.active_count(), 0);
    }

    #[test]
    fn initial_owned_pieces_are_skipped_and_may_complete_immediately() {
        let data = sample_data(40000); // 3 个 piece
        let meta = make_metainfo(16384, &data);
        // 续传：piece 0 与 2 已拥有。
        let owned = bitfield_with(3, &[0, 2]);
        let mut pm = PieceManager::new(&meta, owned, DEFAULT_LEASE_TIMEOUT);
        pm.register_peer(1);
        pm.set_peer_bitfield(1, &full_bitfield(3));
        assert_eq!(pm.owned().count(), 2);
        assert!(!pm.is_complete());
        let request = pm
            .request_work(1, Instant::now())
            .expect("应分配缺少的 piece");
        assert_eq!(request.index, 1, "已拥有的 piece 不应再被分配");

        // 全部拥有 → 立即完成。
        let all = PieceManager::new(&meta, full_bitfield(3), DEFAULT_LEASE_TIMEOUT);
        assert!(all.is_complete());
    }

    #[test]
    fn request_work_without_registered_peer_returns_none() {
        let data = sample_data(1000);
        let meta = make_metainfo(16384, &data);
        let mut pm = PieceManager::new(&meta, Bitfield::empty(1), DEFAULT_LEASE_TIMEOUT);
        assert_eq!(pm.request_work(99, Instant::now()), None);
    }

    // ---------- 连接与可用性 ----------

    #[test]
    fn peer_availability_comes_from_bitfield_and_have() {
        let data = sample_data(40000); // 3 个 piece
        let meta = make_metainfo(16384, &data);
        let mut pm = PieceManager::new(&meta, Bitfield::empty(3), DEFAULT_LEASE_TIMEOUT);
        let now = Instant::now();
        pm.register_peer(1);
        // 尚未收到 bitfield/have：没有任何可用 piece。
        assert_eq!(pm.request_work(1, now), None);

        // have 消息逐个到达。
        pm.on_peer_have(1, 2);
        assert_eq!(pm.request_work(1, now).map(|r| r.index), Some(2));

        // bitfield 消息覆盖整个可用集合。
        pm.register_peer(2);
        pm.set_peer_bitfield(2, &bitfield_with(3, &[0, 1]));
        assert_eq!(pm.request_work(2, now).map(|r| r.index), Some(0));

        // 越界 have 被忽略；未注册 peer 的 bitfield 被忽略。
        pm.on_peer_have(1, 99);
        pm.set_peer_bitfield(99, &full_bitfield(3));
        assert_eq!(pm.request_work(99, now), None);
        // piece_count 不匹配的位图被忽略。
        pm.set_peer_bitfield(2, &full_bitfield(5));
        assert_eq!(pm.request_work(2, now).map(|r| r.index), Some(1));
    }

    // ---------- rarest-first ----------

    #[test]
    fn rarest_first_prefers_rarest_piece_over_lower_index() {
        // piece 0 被 3 个 peer 拥有（rarity 3），piece 1 只被 A 拥有（rarity 1）。
        // A 拥有全部：应优先选更稀有的 piece 1，而不是 index 更小的 piece 0。
        let data = sample_data(2 * 16384);
        let meta = make_metainfo(16384, &data);
        let mut pm = PieceManager::new(&meta, Bitfield::empty(2), DEFAULT_LEASE_TIMEOUT);
        let now = Instant::now();
        for peer in [1u64, 2, 3] {
            pm.register_peer(peer);
        }
        pm.set_peer_bitfield(1, &full_bitfield(2));
        pm.set_peer_bitfield(2, &bitfield_with(2, &[0]));
        pm.set_peer_bitfield(3, &bitfield_with(2, &[0]));

        let request = pm.request_work(1, now).expect("应分配 piece");
        assert_eq!(request.index, 1, "rarest-first 应选拥有者最少的 piece 1");

        // 另一位只剩 piece 0 可选的 peer 拿到 piece 0。
        let request = pm.request_work(2, now).expect("应分配 piece");
        assert_eq!(request.index, 0);
    }

    #[test]
    fn rarest_first_tie_breaks_by_index() {
        let data = sample_data(3 * 16384);
        let meta = make_metainfo(16384, &data);
        let (mut pm, now) = manager_with_peer1(&meta);
        // 所有候选 rarity 相同 → 按 index 升序。
        for expected in 0..3u32 {
            let request = pm.request_work(1, now).expect("应分配 piece");
            assert_eq!(request.index, expected);
        }
    }

    #[test]
    fn peer_only_gets_pieces_it_has() {
        let data = sample_data(2 * 16384);
        let meta = make_metainfo(16384, &data);
        let mut pm = PieceManager::new(&meta, Bitfield::empty(2), DEFAULT_LEASE_TIMEOUT);
        let now = Instant::now();
        pm.register_peer(1);
        pm.register_peer(2);
        pm.set_peer_bitfield(1, &bitfield_with(2, &[1]));
        pm.set_peer_bitfield(2, &bitfield_with(2, &[0, 1]));

        let request = pm.request_work(1, now).expect("应分配 piece");
        assert_eq!(request.index, 1, "peer 1 只有 piece 1，不能分配 piece 0");
        let request = pm.request_work(2, now).expect("应分配 piece");
        assert_eq!(request.index, 0, "剩余 piece 0 只有 peer 2 能下载");
    }

    // ---------- 顺序与流水线 ----------

    #[test]
    fn single_peer_pipelines_pieces_in_order() {
        let data = sample_data(40000); // 3 个 piece，每 piece 1 块
        let meta = make_metainfo(16384, &data);
        let (mut pm, now) = manager_with_peer1(&meta);
        assert_eq!(
            pm.request_work(1, now).map(|r| (r.index, r.length)),
            Some((0, 16384))
        );
        assert_eq!(
            pm.request_work(1, now).map(|r| (r.index, r.length)),
            Some((1, 16384))
        );
        assert_eq!(
            pm.request_work(1, now).map(|r| (r.index, r.length)),
            Some((2, 7232))
        );
        assert_eq!(pm.request_work(1, now), None);
        assert_eq!(pm.active_count(), 3);
    }

    #[test]
    fn multi_block_piece_requests_all_blocks_with_small_last_block() {
        // piece_length 40000，整文件一个 piece：块为 16384、16384、7232。
        let data = sample_data(40000);
        let meta = make_metainfo(40000, &data);
        let (mut pm, now) = manager_with_peer1(&meta);
        let requests: Vec<BlockRequest> = std::iter::from_fn(|| pm.request_work(1, now)).collect();
        assert_eq!(
            requests,
            vec![
                BlockRequest {
                    index: 0,
                    begin: 0,
                    length: 16384
                },
                BlockRequest {
                    index: 0,
                    begin: 16384,
                    length: 16384
                },
                BlockRequest {
                    index: 0,
                    begin: 32768,
                    length: 7232
                },
            ]
        );
        assert_eq!(pm.request_work(1, now), None);
    }

    #[test]
    fn active_pieces_are_capped_at_four() {
        let data = sample_data(10 * 16384);
        let meta = make_metainfo(16384, &data);
        let (mut pm, now) = manager_with_peer1(&meta);
        for index in 0..4u32 {
            let request = pm.request_work(1, now).expect("应能分配到块");
            assert_eq!(request.index, index);
        }
        assert_eq!(
            pm.request_work(1, now),
            None,
            "组装中的 piece 已达上限 4 且不能进入 endgame"
        );
        assert_eq!(pm.active_count(), 4);
    }

    #[test]
    fn completing_a_piece_frees_an_active_slot() {
        let data = sample_data(10 * 16384);
        let meta = make_metainfo(16384, &data);
        let (mut pm, now) = manager_with_peer1(&meta);
        for _ in 0..4 {
            pm.request_work(1, now).expect("前 4 个 piece 应可分配");
        }
        let request = BlockRequest {
            index: 0,
            begin: 0,
            length: 16384,
        };
        match pm.on_block_received(1, request, piece_slice(&data, 16384, 0), now) {
            BlockOutcome::PieceReady {
                index,
                data: ready,
                cancels,
            } => {
                assert_eq!(index, 0);
                assert_eq!(ready, piece_slice(&data, 16384, 0));
                assert!(cancels.is_empty());
            }
            other => panic!("期望 PieceReady，实际：{other:?}"),
        }
        // M26 两阶段校验：收齐后进入 verifying，仍占用组装配额（内存上界 ≤ 4 不变）。
        assert_eq!(pm.active_count(), 3);
        assert_eq!(pm.verifying_count(), 1);
        assert_eq!(
            pm.request_work(1, now),
            None,
            "校验中/待写盘的 piece 仍占用配额"
        );
        // 校验通过后仍需写盘成功（on_piece_written）才释放配额。
        assert_eq!(pm.on_piece_verified(0, true), None);
        assert_eq!(pm.verifying_count(), 1);
        assert_eq!(pm.request_work(1, now), None);
        pm.on_piece_written(0);
        pm.mark_owned(0);
        assert_eq!(pm.verifying_count(), 0);
        assert_eq!(pm.active_count(), 3);
        let next = pm
            .request_work(1, now)
            .expect("空出槽位后应开启下一个 piece");
        assert_eq!(next.index, 4);
    }

    #[test]
    fn assembles_piece_from_out_of_order_blocks() {
        let data = sample_data(70000); // piece_length 65536 → 65536（4 块）+ 4464（1 块）
        let meta = make_metainfo(65536, &data);
        let (mut pm, now) = manager_with_peer1(&meta);
        let mut requests = Vec::new();
        while let Some(request) = pm.request_work(1, now) {
            requests.push(request);
        }
        assert_eq!(requests.len(), 5, "piece0 4 块 + piece1 1 块");
        assert_eq!(
            requests[4],
            BlockRequest {
                index: 1,
                begin: 0,
                length: 4464
            }
        );

        let piece0 = piece_slice(&data, 65536, 0);
        for request in [requests[0], requests[2], requests[1], requests[3]] {
            let begin = request.begin as usize;
            let block = &piece0[begin..begin + request.length as usize];
            let outcome = pm.on_block_received(1, request, block, now);
            if request.begin == 49152 {
                match outcome {
                    BlockOutcome::PieceReady {
                        index, data: ready, ..
                    } => {
                        assert_eq!(index, 0);
                        assert_eq!(ready, piece0);
                    }
                    other => panic!("最后一块应触发 PieceReady，实际：{other:?}"),
                }
            } else {
                assert!(matches!(outcome, BlockOutcome::Accepted { .. }));
            }
        }
        // 两阶段校验：收齐后留在 verifying，校验通过并写盘完成才释放配额。
        assert_eq!(pm.on_piece_verified(0, true), None);
        pm.on_piece_written(0);
        pm.mark_owned(0);
        assert!(!pm.is_complete());

        match pm.on_block_received(1, requests[4], piece_slice(&data, 65536, 1), now) {
            BlockOutcome::PieceReady { index, .. } => assert_eq!(index, 1),
            other => panic!("期望 PieceReady，实际：{other:?}"),
        }
        assert_eq!(pm.on_piece_verified(1, true), None);
        pm.on_piece_written(1);
        pm.mark_owned(1);
        assert!(pm.is_complete());
        assert_eq!(pm.owned().count(), 2);
        assert_eq!(pm.active_count(), 0);
    }

    // ---------- 坏块与重试 ----------

    fn corrupt(piece: &[u8]) -> Vec<u8> {
        let mut out = piece.to_vec();
        out[0] ^= 0xFF;
        out
    }

    #[test]
    fn bad_piece_is_detected_and_retried() {
        let data = sample_data(40000); // 3 个 piece，各 1 块
        let meta = make_metainfo(16384, &data);
        let (mut pm, now) = manager_with_peer1(&meta);
        let request = pm.request_work(1, now).expect("应分配到 piece 0");
        assert_eq!(request.index, 0);

        // M26：收齐后返回 PieceReady（不做哈希），由调用方校验后回调 on_piece_verified。
        let outcome = pm.on_block_received(1, request, &corrupt(piece_slice(&data, 16384, 0)), now);
        match outcome {
            BlockOutcome::PieceReady {
                index,
                data: ready,
                cancels,
            } => {
                assert_eq!(index, 0);
                assert_eq!(ready, corrupt(piece_slice(&data, 16384, 0)));
                assert!(cancels.is_empty());
            }
            other => panic!("期望 PieceReady，实际：{other:?}"),
        }
        assert_eq!(pm.verifying_count(), 1, "收齐后应进入 verifying");
        // 调用方校验不通过：归责收齐该 piece 的 peer，失败计数 +1，放回候选。
        let failure = pm
            .on_piece_verified(0, false)
            .expect("校验失败应返回 PieceFailure");
        assert_eq!(failure.index, 0);
        assert_eq!(failure.peer, 1, "归责收齐最后一块的 peer");
        assert_eq!(failure.attempts, 1);
        assert!(!failure.exhausted);
        assert_eq!(pm.active_count(), 0, "失败的 piece 应被移除");
        assert_eq!(pm.verifying_count(), 0, "失败后释放 verifying 配额");

        // 重试：rarest-first 重新选中 piece 0（index 最小）。
        let retry = pm.request_work(1, now).expect("应重新分配到 piece 0");
        assert_eq!(retry, request);
        match pm.on_block_received(1, retry, piece_slice(&data, 16384, 0), now) {
            BlockOutcome::PieceReady { index, .. } => assert_eq!(index, 0),
            other => panic!("重试成功后应为 PieceReady，实际：{other:?}"),
        }
        assert_eq!(pm.on_piece_verified(0, true), None);
        pm.on_piece_written(0);
        pm.mark_owned(0);
        assert!(pm.owned().has(0));
        assert_eq!(pm.verifying_count(), 0);
    }

    #[test]
    fn bad_piece_fails_after_max_attempts() {
        let data = sample_data(1000);
        let meta = make_metainfo(16384, &data);
        let (mut pm, now) = manager_with_peer1(&meta);
        let bad = corrupt(piece_slice(&data, 16384, 0));
        for attempt in 1..=MAX_PIECE_ATTEMPTS {
            let request = pm.request_work(1, now).expect("应重新分配到唯一 piece");
            match pm.on_block_received(1, request, &bad, now) {
                BlockOutcome::PieceReady { index, .. } => assert_eq!(index, 0),
                other => panic!("期望 PieceReady，实际：{other:?}"),
            }
            let failure = pm
                .on_piece_verified(0, false)
                .expect("校验失败应返回 PieceFailure");
            assert_eq!(failure.attempts, attempt);
            assert_eq!(failure.exhausted, attempt == MAX_PIECE_ATTEMPTS);
        }
        assert_eq!(pm.owned().count(), 0);
    }

    #[test]
    fn verifying_pieces_occupy_active_limit_and_release_after_write() {
        let data = sample_data(10 * 16384);
        let meta = make_metainfo(16384, &data);
        let (mut pm, now) = manager_with_peer1(&meta);
        // 收齐前 4 个 piece：每次收齐后从 active 移入 verifying。
        for index in 0..4u32 {
            let request = pm.request_work(1, now).expect("应分配到块");
            assert_eq!(request.index, index);
            match pm.on_block_received(1, request, piece_slice(&data, 16384, index), now) {
                BlockOutcome::PieceReady { index: ready, .. } => assert_eq!(ready, index),
                other => panic!("期望 PieceReady，实际：{other:?}"),
            }
        }
        assert_eq!(pm.active_count(), 0);
        assert_eq!(pm.verifying_count(), 4);
        assert_eq!(
            pm.request_work(1, now),
            None,
            "4 个 verifying piece 占满配额，不能再开新 piece"
        );
        // 校验通过本身不释放配额，写盘完成（on_piece_written）才释放。
        assert_eq!(pm.on_piece_verified(2, true), None);
        assert_eq!(pm.request_work(1, now), None);
        pm.on_piece_written(2);
        pm.mark_owned(2);
        assert_eq!(pm.verifying_count(), 3);
        let next = pm
            .request_work(1, now)
            .expect("写盘完成释放配额后应开启下一个 piece");
        assert_eq!(next.index, 4);
    }

    #[test]
    fn verifying_piece_is_not_reselected_after_candidate_rebuild() {
        let data = sample_data(2 * 16384);
        let meta = make_metainfo(16384, &data);
        let (mut pm, now) = manager_with_peer1(&meta);
        let request = pm.request_work(1, now).expect("应分配到 piece 0");
        assert_eq!(request.index, 0);
        match pm.on_block_received(1, request, piece_slice(&data, 16384, 0), now) {
            BlockOutcome::PieceReady { index, .. } => assert_eq!(index, 0),
            other => panic!("期望 PieceReady，实际：{other:?}"),
        }
        // 触发候选重建（新 peer 位图）后，verifying 中的 piece 0 不应回到候选。
        pm.register_peer(2);
        pm.set_peer_bitfield(2, &full_bitfield(2));
        let work = pm.request_work(2, now).expect("应分配到另一个 piece");
        assert_eq!(work.index, 1, "verifying 中的 piece 不应被重新租出");
        assert_eq!(pm.pick_new_piece(2), None, "候选不应再包含 verifying piece");
    }

    #[test]
    fn verifying_callbacks_ignore_unknown_indices_and_failure_blames_completing_peer() {
        let data = sample_data(2 * 16384);
        let meta = make_metainfo(16384, &data);
        let mut pm = PieceManager::new(&meta, Bitfield::empty(2), DEFAULT_LEASE_TIMEOUT);
        // 未知 index 的回调均为无操作。
        assert_eq!(pm.on_piece_verified(99, false), None);
        assert_eq!(pm.on_piece_verified(0, true), None);
        pm.on_piece_written(0);
        pm.on_piece_written(99);
        assert_eq!(pm.verifying_count(), 0);

        // 校验失败的归责 peer = 收齐该 piece 最后一块的发送者。
        let now = Instant::now();
        let mut pm2 = PieceManager::new(&meta, Bitfield::empty(2), DEFAULT_LEASE_TIMEOUT);
        pm2.register_peer(7);
        pm2.set_peer_bitfield(7, &full_bitfield(2));
        let request = pm2.request_work(7, now).expect("应分配到块");
        assert_eq!(request.index, 0);
        match pm2.on_block_received(7, request, piece_slice(&data, 16384, 0), now) {
            BlockOutcome::PieceReady { index, .. } => assert_eq!(index, 0),
            other => panic!("期望 PieceReady，实际：{other:?}"),
        }
        let failure = pm2
            .on_piece_verified(0, false)
            .expect("校验失败应返回 PieceFailure");
        assert_eq!(failure.peer, 7, "应归责收齐该 piece 最后一块的 peer");
    }

    #[test]
    fn wrong_block_length_fails_piece_and_cancels_inflight_requests() {
        let data = sample_data(65536); // 单 piece 4 块
        let meta = make_metainfo(65536, &data);
        let (mut pm, now) = manager_with_peer1(&meta);
        let first = pm.request_work(1, now).expect("块 0");
        let _second = pm.request_work(1, now).expect("块 1");
        let third = pm.request_work(1, now).expect("块 2");

        // 块 0 长度比请求短 → 整个 piece 失败，仍在途的块 1、块 2 收到 cancel。
        match pm.on_block_received(1, first, &[0u8; 100], now) {
            BlockOutcome::PieceFailed {
                index,
                attempts,
                cancels,
                ..
            } => {
                assert_eq!(index, 0);
                assert_eq!(attempts, 1);
                assert_eq!(
                    cancels.len(),
                    3,
                    "所有在途请求都应被取消（含发送者自己的块 0）"
                );
                assert!(cancels.contains(&CancelNotice {
                    peer: 1,
                    request: first
                }));
                assert!(cancels.contains(&CancelNotice {
                    peer: 1,
                    request: third
                }));
            }
            other => panic!("期望 PieceFailed，实际：{other:?}"),
        }
        assert_eq!(pm.active_count(), 0);

        // 迟到的块 1 数据被忽略。
        let second_req = pm.request_work(1, now).expect("重试重新分配");
        assert_eq!(second_req.begin, 0, "重置后从块 0 重新开始");
        let stale = BlockRequest {
            index: 0,
            begin: 16384,
            length: 16384,
        };
        assert_eq!(
            pm.on_block_received(1, stale, &[0u8; 16384], now),
            BlockOutcome::Ignored
        );
    }

    #[test]
    fn duplicate_and_unrequested_blocks_are_ignored() {
        let data = sample_data(40000);
        let meta = make_metainfo(16384, &data);
        let (mut pm, now) = manager_with_peer1(&meta);
        pm.register_peer(2);
        pm.set_peer_bitfield(2, &full_bitfield(3));
        let request = pm.request_work(1, now).expect("应分配到 piece 0");

        // 未请求过的块（piece 1 尚未分配）→ 忽略。
        let unrequested = BlockRequest {
            index: 1,
            begin: 0,
            length: 16384,
        };
        assert_eq!(
            pm.on_block_received(1, unrequested, piece_slice(&data, 16384, 1), now),
            BlockOutcome::Ignored
        );
        // 非请求者（peer 2）发来的块 → 忽略。
        assert_eq!(
            pm.on_block_received(2, request, piece_slice(&data, 16384, 0), now),
            BlockOutcome::Ignored
        );
        // 第一次合法。
        assert!(matches!(
            pm.on_block_received(1, request, piece_slice(&data, 16384, 0), now),
            BlockOutcome::PieceReady { .. }
        ));
        // 重复块 → 忽略。
        assert_eq!(
            pm.on_block_received(1, request, piece_slice(&data, 16384, 0), now),
            BlockOutcome::Ignored
        );
    }

    #[test]
    fn timeout_returns_block_to_pending_for_retry() {
        let data = sample_data(40000);
        let meta = make_metainfo(16384, &data);
        let (mut pm, now) = manager_with_peer1(&meta);
        let request = pm.request_work(1, now).expect("应分配到 piece 0");

        pm.on_block_timeout(1, request);
        assert_eq!(pm.active_count(), 1, "piece 仍在组装中");
        // 重新分配到同一块。
        assert_eq!(pm.request_work(1, now), Some(request));
        // 非请求者/未知块的超时是无操作。
        pm.on_block_timeout(2, request);
        pm.on_block_timeout(
            1,
            BlockRequest {
                index: 9,
                begin: 0,
                length: 16384,
            },
        );
        // 块仍可由 peer 1 收到并完成。
        assert!(matches!(
            pm.on_block_received(1, request, piece_slice(&data, 16384, 0), now),
            BlockOutcome::PieceReady { .. }
        ));
    }

    // ---------- 租约 ----------

    #[test]
    fn lease_prevents_other_peer_from_taking_the_piece() {
        let data = sample_data(2 * 16384);
        let meta = make_metainfo(16384, &data);
        let mut pm = PieceManager::new(&meta, Bitfield::empty(2), Duration::from_secs(60));
        let now = Instant::now();
        for peer in [1u64, 2] {
            pm.register_peer(peer);
            pm.set_peer_bitfield(peer, &full_bitfield(2));
        }
        // peer 1 租走 piece 0 且不完成。
        let request = pm.request_work(1, now).expect("peer 1 应租到 piece 0");
        assert_eq!(request.index, 0);

        // peer 2 只能拿到另一个 piece，不能抢 peer 1 的租约。
        let request = pm.request_work(2, now).expect("peer 2 应租到 piece 1");
        assert_eq!(request.index, 1);
        // 所有剩余块都已在途（都只有 1 块且均 InFlight）→ 进入 endgame：
        // peer 2 只能拿到 piece 0 块的重复请求，而不是重新租下整个 piece。
        let duplicate = pm.request_work(2, now).expect("endgame 允许重复请求");
        assert_eq!(duplicate.index, 0);
        assert_eq!(duplicate.begin, 0);
    }

    #[test]
    fn lease_expiry_returns_piece_and_emits_cancel() {
        let data = sample_data(2 * 16384);
        let meta = make_metainfo(16384, &data);
        let lease = Duration::from_secs(30);
        let mut pm = PieceManager::new(&meta, Bitfield::empty(2), lease);
        let now = Instant::now();
        for peer in [1u64, 2] {
            pm.register_peer(peer);
            pm.set_peer_bitfield(peer, &full_bitfield(2));
        }
        let request = pm.request_work(1, now).expect("peer 1 租 piece 0");
        assert_eq!(request.index, 0);

        // 租约未到期：不释放。
        assert!(pm.expire_leases(now + Duration::from_secs(29)).is_empty());

        // 到期：释放 peer 1 的租约并返回针对 peer 1 的 cancel。
        let cancels = pm.expire_leases(now + Duration::from_secs(31));
        assert_eq!(
            cancels,
            vec![CancelNotice { peer: 1, request }],
            "应取消 peer 1 在途的块"
        );

        // 无主且块退回 Pending：peer 2 接手同一块。
        let after = now + Duration::from_secs(31);
        let taken = pm.request_work(2, after).expect("peer 2 应接手无主 piece");
        assert_eq!(taken, request);
    }

    #[test]
    fn lease_is_renewed_by_progress() {
        let data = sample_data(65536);
        let meta = make_metainfo(65536, &data); // 单 piece 4 块
        let lease = Duration::from_secs(30);
        let mut pm = PieceManager::new(&meta, Bitfield::empty(1), lease);
        let now = Instant::now();
        pm.register_peer(1);
        pm.set_peer_bitfield(1, &full_bitfield(1));
        pm.register_peer(2);
        pm.set_peer_bitfield(2, &full_bitfield(1));

        let block0 = pm.request_work(1, now).expect("块 0");
        let block1 = pm.request_work(1, now).expect("块 1");
        assert_ne!(block0, block1);
        // 在 t+20s 收到块 0：续租到 t+50s。
        let t20 = now + Duration::from_secs(20);
        let block = &piece_slice(&data, 65536, 0)[..16384];
        assert!(matches!(
            pm.on_block_received(1, block0, block, t20),
            BlockOutcome::Accepted { .. }
        ));
        // t+40s 时原租约时间（t+30s）已过，但续租到 t+50s，不应过期。
        assert!(pm.expire_leases(now + Duration::from_secs(40)).is_empty());
        // t+51s 才过期。
        let cancels = pm.expire_leases(now + Duration::from_secs(51));
        assert_eq!(cancels.len(), 1);
        assert_eq!(cancels[0].peer, 1);
        assert_eq!(cancels[0].request, block1);
    }

    #[test]
    fn unregister_peer_releases_lease_and_inflight_blocks() {
        let data = sample_data(2 * 16384);
        let meta = make_metainfo(16384, &data);
        let mut pm = PieceManager::new(&meta, Bitfield::empty(2), Duration::from_secs(60));
        let now = Instant::now();
        for peer in [1u64, 2] {
            pm.register_peer(peer);
            pm.set_peer_bitfield(peer, &full_bitfield(2));
        }
        let request = pm.request_work(1, now).expect("peer 1 租 piece 0");
        assert_eq!(request.index, 0);

        // peer 1 断开：租约释放，在途块退回 Pending；availability 重新计算（piece 只剩 peer 2）。
        pm.unregister_peer(1);
        let request2 = pm.request_work(2, now).expect("peer 2 应接手 piece 0");
        assert_eq!(request2, request);
        // peer 1 迟到的块被忽略。
        assert_eq!(
            pm.on_block_received(1, request, piece_slice(&data, 16384, 0), now),
            BlockOutcome::Ignored
        );
    }

    // ---------- endgame ----------

    #[test]
    fn endgame_is_not_active_while_pending_blocks_remain() {
        let data = sample_data(65536);
        let meta = make_metainfo(65536, &data); // 单 piece 4 块
        let mut pm = PieceManager::new(&meta, Bitfield::empty(1), Duration::from_secs(60));
        let now = Instant::now();
        for peer in [1u64, 2] {
            pm.register_peer(peer);
            pm.set_peer_bitfield(peer, &full_bitfield(1));
        }
        // peer 1 只拿了第一块，其余块仍 Pending。
        let first = pm.request_work(1, now).expect("块 0");
        assert_eq!(first.begin, 0);
        // 还有 Pending 块 → 不是 endgame，peer 2 无法拿到任何重复请求。
        assert_eq!(pm.request_work(2, now), None);
    }

    #[test]
    fn endgame_duplicates_inflight_requests_and_cancels_others() {
        let data = sample_data(65536);
        let meta = make_metainfo(65536, &data); // 单 piece 4 块
        let mut pm = PieceManager::new(&meta, Bitfield::empty(1), Duration::from_secs(60));
        let now = Instant::now();
        for peer in [1u64, 2] {
            pm.register_peer(peer);
            pm.set_peer_bitfield(peer, &full_bitfield(1));
        }
        // peer 1 把 4 块全部发出 → 所有剩余块均 InFlight → 进入 endgame。
        let mut peer1_requests = Vec::new();
        while let Some(request) = pm.request_work(1, now) {
            peer1_requests.push(request);
            if peer1_requests.len() == 4 {
                break;
            }
        }
        assert_eq!(peer1_requests.len(), 4);

        // peer 2 得到重复请求（块 0 的副本），且每个块只会给 peer 2 一次。
        let duplicate0 = pm
            .request_work(2, now)
            .expect("endgame 应能给 peer 2 分配重复块");
        assert_eq!(duplicate0, peer1_requests[0]);
        let duplicate1 = pm
            .request_work(2, now)
            .expect("endgame 应能给 peer 2 分配下一块");
        assert_eq!(duplicate1, peer1_requests[1]);

        // peer 1 先送来块 0 → Accepted，返回给 peer 2 的 cancel；peer 2 的副本被忽略。
        let piece = piece_slice(&data, 65536, 0);
        let block0 = &piece[..16384];
        let outcome = pm.on_block_received(1, peer1_requests[0], block0, now);
        match outcome {
            BlockOutcome::Accepted { cancels } => {
                assert_eq!(
                    cancels,
                    vec![CancelNotice {
                        peer: 2,
                        request: duplicate0
                    }],
                    "应取消 peer 2 对块 0 的重复请求"
                );
            }
            other => panic!("期望 Accepted，实际：{other:?}"),
        }
        assert_eq!(
            pm.on_block_received(2, duplicate0, block0, now),
            BlockOutcome::Ignored,
            "块已收到后，副本应被忽略"
        );
        // peer 2 之前被分配了块 1 的副本：它的块 1 到达时仍可被接受（它是请求者），
        // 并取消 peer 1 的块 1 请求。
        let piece = piece_slice(&data, 65536, 0);
        let block1 = &piece[16384..32768];
        match pm.on_block_received(2, duplicate1, block1, now) {
            BlockOutcome::Accepted { cancels } => {
                assert_eq!(
                    cancels,
                    vec![CancelNotice {
                        peer: 1,
                        request: peer1_requests[1]
                    }]
                );
            }
            other => panic!("期望 Accepted，实际：{other:?}"),
        }

        // 其余两块由 peer 1 送达 → 完成并校验通过。
        let block2 = &piece[32768..49152];
        let block3 = &piece[49152..65536];
        assert!(matches!(
            pm.on_block_received(1, peer1_requests[2], block2, now),
            BlockOutcome::Accepted { .. }
        ));
        match pm.on_block_received(1, peer1_requests[3], block3, now) {
            BlockOutcome::PieceReady {
                index, data: ready, ..
            } => {
                assert_eq!(index, 0);
                assert_eq!(ready, piece);
            }
            other => panic!("期望 PieceReady，实际：{other:?}"),
        }
    }

    // ---------- 组合场景 ----------

    #[test]
    fn two_peers_split_pieces_and_complete() {
        // 2 个 piece（每个 65536 = 4 块）；两个 peer 都拥有全部：各自拿到不同 piece 并并行完成。
        let data = sample_data(131072);
        let meta = make_metainfo(65536, &data);
        let mut pm = PieceManager::new(&meta, Bitfield::empty(2), Duration::from_secs(60));
        let now = Instant::now();
        for peer in [1u64, 2] {
            pm.register_peer(peer);
            pm.set_peer_bitfield(peer, &full_bitfield(2));
        }

        // peer 1 拿走 piece 0 的全部 4 块。
        let mut peer1_blocks = Vec::new();
        for _ in 0..4 {
            let request = pm.request_work(1, now).expect("peer 1 请求块");
            assert_eq!(request.index, 0);
            peer1_blocks.push(request);
        }
        // peer 2 拿到 piece 1 的 4 块（piece 0 已租给 peer 1）。
        let mut peer2_blocks = Vec::new();
        for _ in 0..4 {
            let request = pm.request_work(2, now).expect("peer 2 请求块");
            assert_eq!(request.index, 1);
            peer2_blocks.push(request);
        }

        let piece0 = piece_slice(&data, 65536, 0);
        let piece1 = piece_slice(&data, 65536, 1);
        let mut ready_pieces = Vec::new();
        // 交错喂入双方各自的块。
        for step in 0..4 {
            for (peer, requests, piece, index) in [
                (1u64, &peer1_blocks, piece0, 0u32),
                (2u64, &peer2_blocks, piece1, 1u32),
            ] {
                let request = requests[step];
                let begin = request.begin as usize;
                let block = &piece[begin..begin + request.length as usize];
                match pm.on_block_received(peer, request, block, now) {
                    BlockOutcome::Accepted { .. } => {}
                    BlockOutcome::PieceReady {
                        index: ready_index, ..
                    } => {
                        assert_eq!(ready_index, index);
                        assert_eq!(pm.on_piece_verified(index, true), None);
                        pm.on_piece_written(index);
                        pm.mark_owned(index);
                        ready_pieces.push(ready_index);
                    }
                    other => panic!("意外结果：{other:?}"),
                }
            }
        }
        ready_pieces.sort_unstable();
        assert_eq!(ready_pieces, vec![0, 1]);
        assert!(pm.is_complete());
    }

    // ---------- M13 选择、优先级与顺序调度 ----------

    #[test]
    fn high_priority_pieces_are_picked_before_normal() {
        let data = sample_data(3 * 16384);
        let meta = make_metainfo(16384, &data);
        let mut pm = PieceManager::new(
            &meta,
            Bitfield::empty(meta.piece_count),
            DEFAULT_LEASE_TIMEOUT,
        )
        .with_plan(
            full_bitfield(3),
            vec![
                FilePriority::Normal,
                FilePriority::Normal,
                FilePriority::High,
            ],
            false,
        );
        pm.register_peer(1);
        pm.set_peer_bitfield(1, &full_bitfield(3));
        assert_eq!(
            pm.pick_new_piece(1),
            Some(2),
            "High 档 piece 应先于 Normal 被选"
        );
        assert_eq!(pm.pick_new_piece(1), Some(0), "同档按 index 升序");
        assert_eq!(pm.pick_new_piece(1), Some(1));
        assert_eq!(pm.pick_new_piece(1), None);
    }

    #[test]
    fn rarest_first_within_same_priority() {
        let data = sample_data(2 * 16384);
        let meta = make_metainfo(16384, &data);
        let mut pm = PieceManager::new(
            &meta,
            Bitfield::empty(meta.piece_count),
            DEFAULT_LEASE_TIMEOUT,
        )
        .with_plan(
            full_bitfield(2),
            vec![FilePriority::High, FilePriority::High],
            false,
        );
        pm.register_peer(1);
        pm.register_peer(2);
        // peer1 拥有全部；peer2 只拥有 piece0 → piece0 availability 2，piece1 availability 1。
        pm.set_peer_bitfield(1, &full_bitfield(2));
        pm.set_peer_bitfield(2, &bitfield_with(2, &[0]));
        assert_eq!(pm.pick_new_piece(1), Some(1), "同优先级档内 rarest-first");
        assert_eq!(pm.pick_new_piece(1), Some(0));
    }

    #[test]
    fn skipped_pieces_never_picked_and_do_not_block_completion() {
        let data = sample_data(3 * 16384);
        let meta = make_metainfo(16384, &data);
        let mut pm = PieceManager::new(
            &meta,
            Bitfield::empty(meta.piece_count),
            DEFAULT_LEASE_TIMEOUT,
        )
        .with_plan(
            bitfield_with(3, &[0, 2]),
            vec![
                FilePriority::Normal,
                FilePriority::Skip,
                FilePriority::Normal,
            ],
            false,
        );
        pm.register_peer(1);
        pm.set_peer_bitfield(1, &full_bitfield(3));
        assert_eq!(pm.pick_new_piece(1), Some(0));
        assert_eq!(pm.pick_new_piece(1), Some(2), "Skip piece 1 不应被挑选");
        assert_eq!(pm.pick_new_piece(1), None);
        assert!(!pm.is_complete());
        pm.mark_owned(0);
        assert!(!pm.is_complete());
        pm.mark_owned(2);
        assert!(
            pm.is_complete(),
            "needed piece 全部拥有即完成（忽略 Skip piece）"
        );
    }

    #[test]
    fn sequential_picks_lowest_index_ignoring_priority() {
        let data = sample_data(3 * 16384);
        let meta = make_metainfo(16384, &data);
        let mut pm = PieceManager::new(
            &meta,
            Bitfield::empty(meta.piece_count),
            DEFAULT_LEASE_TIMEOUT,
        )
        .with_plan(
            full_bitfield(3),
            vec![
                FilePriority::Normal,
                FilePriority::Normal,
                FilePriority::High,
            ],
            true,
        );
        pm.register_peer(1);
        pm.set_peer_bitfield(1, &full_bitfield(3));
        assert_eq!(pm.pick_new_piece(1), Some(0));
        assert_eq!(pm.pick_new_piece(1), Some(1));
        assert_eq!(pm.pick_new_piece(1), Some(2));
    }

    #[test]
    fn rejected_block_requeued_and_not_immediately_reassigned() {
        let data = sample_data(16384);
        let meta = make_metainfo(16384, &data);
        let mut pm = PieceManager::new(&meta, Bitfield::empty(1), Duration::from_secs(60));
        pm.register_peer(1);
        pm.register_peer(2);
        pm.set_peer_bitfield(1, &full_bitfield(1));
        pm.set_peer_bitfield(2, &full_bitfield(1));
        let now = Instant::now();
        let request = pm.request_work(1, now).expect("应分配到块");
        pm.on_block_rejected(1, request);
        assert_eq!(
            pm.request_work(1, now),
            None,
            "刚拒绝过的 peer 不应立即重试同一块"
        );
        let later = now + Duration::from_secs(61);
        let _ = pm.expire_leases(later);
        let work2 = pm
            .request_work(2, later)
            .expect("租约到期后应可分配给 peer2");
        assert_eq!(work2, request);
    }
}
