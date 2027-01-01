//! PieceManager：位图、在途请求、顺序 picker、piece 组装与 SHA-1 校验（M4/M5）。
//!
//! M4 版本面向单 peer 下载，状态由本结构唯一拥有（不共享锁）；M5 会把调用方换成 actor。
//!
//! 关键不变量（`docs/plan.md` §3.4）：
//! - 只有 SHA-1 通过的 piece 才以 [`BlockOutcome::PieceReady`] 交给调用方落盘；
//!   落盘 → 标记拥有 → 广播 have 的顺序由调用方保证；
//! - 请求块必须满足 `index < piece_count`、`begin < piece_len`、`begin + len ≤ piece_len`、
//!   `len ≤ BLOCK_SIZE`（最后一块按实际大小）；
//! - 一个未完成 piece 同时只租给一个 peer（M4 单 peer：块状态由本管理器独占）；
//! - 同时在组装的 piece ≤ [`MAX_ACTIVE_PIECES`]（4，plan §3.3 的内存上界）；
//! - 每个 piece 的 SHA-1 失败次数达到 [`MAX_PIECE_ATTEMPTS`] 后不再重试，由调用方终止下载。

use std::collections::BTreeMap;

use sha1::{Digest, Sha1};

use crate::BLOCK_SIZE;
use crate::metainfo::Metainfo;
use crate::peer::bitfield::Bitfield;

/// 同时在组装的 piece 数量上限（`docs/plan.md` §3.3：同时在组装的 piece ≤ 4）。
pub const MAX_ACTIVE_PIECES: usize = 4;

/// 单个 piece 允许的最大尝试次数：SHA-1 失败次数达到该值后判定该 piece 无法下载。
pub const MAX_PIECE_ATTEMPTS: u8 = 5;

/// 一个块请求：属于哪个 piece、起点与长度。
///
/// 同一 `(index, begin, length)` 在同一时刻只对应一个在途请求。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockRequest {
    /// piece 索引。
    pub index: u32,
    /// piece 内的起始偏移（`BLOCK_SIZE` 的整数倍）。
    pub begin: u32,
    /// 请求的字节数（≤ `BLOCK_SIZE`，最后一块按实际大小）。
    pub length: u32,
}

/// [`PieceManager::on_block_received`] 的处理结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BlockOutcome {
    /// 块已写入缓冲，piece 尚未收齐。
    Accepted,
    /// 块被忽略（重复、未请求、已过期或不属于当前组装的 piece）。
    Ignored,
    /// piece 已收齐且 SHA-1 校验通过：调用方需要落盘（`spawn_blocking`），
    /// 成功后调用 [`PieceManager::mark_owned`] 再广播 have。
    PieceReady {
        /// piece 索引。
        index: u32,
        /// 完整的 piece 数据（长度等于该 piece 的期望长度）。
        data: Vec<u8>,
    },
    /// piece 校验失败（SHA-1 不匹配或块长度错误），已重置等待重试。
    PieceFailed {
        /// piece 索引。
        index: u32,
        /// 累计失败次数（含本次）。
        attempts: u8,
        /// 是否已达到 [`MAX_PIECE_ATTEMPTS`]，为 `true` 时调用方应终止下载。
        exhausted: bool,
    },
}

/// 单个块在组装中的状态。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BlockState {
    /// 尚未请求，可分配给 peer。
    Pending,
    /// 已发出请求，等待数据或超时。
    InFlight,
    /// 已收到数据并写入缓冲。
    Received,
}

/// 正在组装的 piece。
#[derive(Debug)]
struct ActivePiece {
    /// 整 piece 缓冲（长度等于该 piece 的期望长度）。
    buffer: Vec<u8>,
    /// 各块的状态（按块顺序）。
    blocks: Vec<BlockState>,
}

/// 某个 piece 的期望长度（最后一个 piece 可能不足 `piece_length`）。
fn piece_len(total_length: u64, piece_length: u32, index: u32) -> u32 {
    let offset = u64::from(index) * u64::from(piece_length);
    let remaining = total_length.saturating_sub(offset);
    remaining.min(u64::from(piece_length)) as u32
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

/// 顺序 picker 的 PieceManager（M4 单 peer 版本）。
#[derive(Debug)]
pub struct PieceManager {
    /// piece 总数。
    piece_count: u32,
    /// 每个 piece 的字节长度。
    piece_length: u32,
    /// 数据流总字节数。
    total_length: u64,
    /// 各 piece 的期望 SHA-1。
    piece_hashes: Vec<[u8; 20]>,
    /// 已拥有（已校验通过并落盘）的 piece 位图。
    owned: Bitfield,
    /// 正在组装的 piece（按 index 升序；最多 [`MAX_ACTIVE_PIECES`] 个）。
    active: BTreeMap<u32, ActivePiece>,
    /// 每个 piece 的失败次数。
    attempts: Vec<u8>,
    /// 顺序 picker 的游标：下一个待开启的最小 piece 索引（失败重试会回退）。
    cursor: u32,
    /// 当前在途块数量（与各 piece 中 `InFlight` 状态数一致）。
    in_flight: usize,
}

impl PieceManager {
    /// 为给定 torrent 创建管理器：位图为空，按顺序从 piece 0 开始。
    pub fn new(metainfo: &Metainfo) -> Self {
        Self {
            piece_count: metainfo.piece_count,
            piece_length: metainfo.piece_length,
            total_length: metainfo.total_length,
            piece_hashes: metainfo.piece_hashes.clone(),
            owned: Bitfield::empty(metainfo.piece_count),
            active: BTreeMap::new(),
            attempts: vec![0u8; metainfo.piece_count as usize],
            cursor: 0,
            in_flight: 0,
        }
    }

    /// 已拥有的 piece 位图。
    pub fn owned(&self) -> &Bitfield {
        &self.owned
    }

    /// 当前在途块数量。
    pub fn in_flight(&self) -> usize {
        self.in_flight
    }

    /// 当前正在组装的 piece 数量。
    pub fn active_count(&self) -> usize {
        self.active.len()
    }

    /// 全部 piece 是否都已拥有（`mark_owned` 之后才计入）。
    pub fn is_complete(&self) -> bool {
        self.owned.count() == self.piece_count
    }

    /// 顺序 picker：分配下一个要请求的块；没有可分配的块或已达在途上限时返回 `None`。
    ///
    /// 分配规则：
    /// 1. 在已组装的 piece 中按 index 升序找第一个 `Pending` 块并标记为 `InFlight`；
    /// 2. 若已组装的 piece 都没有待请求的块，则按顺序开启下一个未拥有的 piece
    ///    （同时组装的 piece 数不超过 [`MAX_ACTIVE_PIECES`]），分配其第一块；
    /// 3. 在途块数达到 `max_in_flight` 时直接返回 `None`。
    pub fn next_request(&mut self, max_in_flight: usize) -> Option<BlockRequest> {
        if self.in_flight >= max_in_flight {
            return None;
        }
        let total_length = self.total_length;
        let piece_length = self.piece_length;

        // 1) 已组装的 piece 中按 index 升序找第一个待请求块。
        let mut assignment: Option<BlockRequest> = None;
        for (&index, piece) in self.active.iter_mut() {
            if let Some(block_index) = piece
                .blocks
                .iter()
                .position(|state| *state == BlockState::Pending)
            {
                piece.blocks[block_index] = BlockState::InFlight;
                let begin = (block_index as u32) * BLOCK_SIZE;
                // block_index 由 blocks 长度得来，begin 必小于该 piece 的实际长度。
                let length = (piece_len(total_length, piece_length, index) - begin).min(BLOCK_SIZE);
                assignment = Some(BlockRequest {
                    index,
                    begin,
                    length,
                });
                break;
            }
        }
        if let Some(request) = assignment {
            self.in_flight += 1;
            return Some(request);
        }

        // 2) 按顺序开启新的 piece。
        while self.active.len() < MAX_ACTIVE_PIECES && self.cursor < self.piece_count {
            let index = self.cursor;
            self.cursor += 1;
            if self.owned.has(index) {
                continue;
            }
            let plen = piece_len(total_length, piece_length, index);
            let block_count = plen.div_ceil(BLOCK_SIZE) as usize;
            if block_count == 0 {
                continue;
            }
            let mut blocks = vec![BlockState::Pending; block_count];
            blocks[0] = BlockState::InFlight;
            let length = plen.min(BLOCK_SIZE);
            self.active.insert(
                index,
                ActivePiece {
                    buffer: vec![0u8; plen as usize],
                    blocks,
                },
            );
            self.in_flight += 1;
            return Some(BlockRequest {
                index,
                begin: 0,
                length,
            });
        }
        None
    }

    /// 处理收到的块。
    ///
    /// - 未在组装、块未处于 `InFlight` 或请求不合法 → [`BlockOutcome::Ignored`]（重复/过期块）；
    /// - 数据长度与请求不一致 → 该 piece 失败并重置（[`BlockOutcome::PieceFailed`]）；
    /// - 收齐后计算整 piece 的 SHA-1：匹配 → [`BlockOutcome::PieceReady`]（此时该 piece 已从组装集合移除，
    ///   调用方落盘成功后再 `mark_owned`）；不匹配 → 重置该 piece 并累计失败次数。
    pub fn on_block_received(&mut self, request: BlockRequest, data: &[u8]) -> BlockOutcome {
        if request.index >= self.piece_count {
            return BlockOutcome::Ignored;
        }
        let plen = piece_len(self.total_length, self.piece_length, request.index);
        let Some(block_index) = block_index_of(plen, request) else {
            return BlockOutcome::Ignored;
        };
        let Some(piece) = self.active.get(&request.index) else {
            return BlockOutcome::Ignored;
        };
        if piece.blocks[block_index] != BlockState::InFlight {
            return BlockOutcome::Ignored;
        }
        // 长度不符视作坏块：重置整个 piece 等待重试。
        if data.len() != request.length as usize {
            return self.fail_piece(request.index);
        }

        let begin = request.begin as usize;
        {
            let Some(piece) = self.active.get_mut(&request.index) else {
                return BlockOutcome::Ignored;
            };
            piece.blocks[block_index] = BlockState::Received;
            piece.buffer[begin..begin + data.len()].copy_from_slice(data);
        }
        self.in_flight -= 1;

        let complete = self
            .active
            .get(&request.index)
            .is_some_and(|piece| piece.blocks.iter().all(|s| *s == BlockState::Received));
        if !complete {
            return BlockOutcome::Accepted;
        }

        // 收齐：移除组装缓冲并做 SHA-1 校验（只有通过才交给调用方落盘）。
        let Some(piece) = self.active.remove(&request.index) else {
            return BlockOutcome::Ignored;
        };
        let digest: [u8; 20] = Sha1::digest(&piece.buffer).into();
        if self.piece_hashes.get(request.index as usize) == Some(&digest) {
            BlockOutcome::PieceReady {
                index: request.index,
                data: piece.buffer,
            }
        } else {
            let attempts = self.record_failure(request.index);
            BlockOutcome::PieceFailed {
                index: request.index,
                attempts,
                exhausted: attempts >= MAX_PIECE_ATTEMPTS,
            }
        }
    }

    /// 处理块请求超时：把该块从 `InFlight` 退回 `Pending`，允许之后重新分配。
    ///
    /// 对已不在组装中的 piece 或非 `InFlight` 的块无效果。
    pub fn on_block_timeout(&mut self, request: BlockRequest) {
        if request.index >= self.piece_count {
            return;
        }
        let plen = piece_len(self.total_length, self.piece_length, request.index);
        let Some(block_index) = block_index_of(plen, request) else {
            return;
        };
        let Some(piece) = self.active.get_mut(&request.index) else {
            return;
        };
        if piece.blocks[block_index] == BlockState::InFlight {
            piece.blocks[block_index] = BlockState::Pending;
            self.in_flight = self.in_flight.saturating_sub(1);
        }
    }

    /// 落盘成功后标记 piece 已拥有（调用方必须在写盘成功之后、广播 have 之前调用）。
    pub fn mark_owned(&mut self, index: u32) {
        if index < self.piece_count {
            self.owned.set(index);
        }
    }

    /// 把 `index` 移出组装集合并重置（丢弃已收块）：该 piece 之后会按顺序重新分配。
    ///
    /// 该 piece 中仍在途的块不再计入在途数（它们迟到的数据会被当作 [`BlockOutcome::Ignored`]）。
    fn fail_piece(&mut self, index: u32) -> BlockOutcome {
        let Some(piece) = self.active.remove(&index) else {
            return BlockOutcome::Ignored;
        };
        let dropped_in_flight = piece
            .blocks
            .iter()
            .filter(|state| **state == BlockState::InFlight)
            .count();
        self.in_flight = self.in_flight.saturating_sub(dropped_in_flight);
        let attempts = self.record_failure(index);
        BlockOutcome::PieceFailed {
            index,
            attempts,
            exhausted: attempts >= MAX_PIECE_ATTEMPTS,
        }
    }

    /// 记录一次失败并回退顺序游标；返回累计失败次数。
    fn record_failure(&mut self, index: u32) -> u8 {
        self.cursor = self.cursor.min(index);
        let slot = &mut self.attempts[index as usize];
        *slot = slot.saturating_add(1);
        *slot
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::FileEntry;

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
            private: false,
        }
    }

    /// 源数据中第 `index` 个 piece 的字节。
    fn piece_slice(data: &[u8], piece_length: u32, index: u32) -> &[u8] {
        let start = index as usize * piece_length as usize;
        let end = (start + piece_length as usize).min(data.len());
        &data[start..end]
    }

    #[test]
    fn new_manager_starts_empty() {
        let data = sample_data(40000);
        let meta = make_metainfo(16384, &data);
        let pm = PieceManager::new(&meta);
        assert_eq!(pm.owned().count(), 0);
        assert!(!pm.is_complete());
        assert_eq!(pm.in_flight(), 0);
        assert_eq!(pm.active_count(), 0);
    }

    #[test]
    fn sequential_picker_assigns_pieces_in_order() {
        let data = sample_data(40000); // 3 个 piece（16384、16384、7232），每 piece 1 块
        let meta = make_metainfo(16384, &data);
        let mut pm = PieceManager::new(&meta);
        assert_eq!(
            pm.next_request(8),
            Some(BlockRequest {
                index: 0,
                begin: 0,
                length: 16384
            })
        );
        assert_eq!(
            pm.next_request(8),
            Some(BlockRequest {
                index: 1,
                begin: 0,
                length: 16384
            })
        );
        assert_eq!(
            pm.next_request(8),
            Some(BlockRequest {
                index: 2,
                begin: 0,
                length: 7232
            })
        );
        // 3 个 piece 都在组装且块都已发出 → 没有更多可分配的块。
        assert_eq!(pm.next_request(8), None);
        assert_eq!(pm.active_count(), 3);
        assert_eq!(pm.in_flight(), 3);
    }

    #[test]
    fn multi_block_piece_splits_into_block_size_requests_with_small_last_block() {
        // piece_length 40000，整文件即一个 piece：块为 16384、16384、7232。
        let data = sample_data(40000);
        let meta = make_metainfo(40000, &data);
        let mut pm = PieceManager::new(&meta);
        assert_eq!(
            pm.next_request(8),
            Some(BlockRequest {
                index: 0,
                begin: 0,
                length: 16384
            })
        );
        assert_eq!(
            pm.next_request(8),
            Some(BlockRequest {
                index: 0,
                begin: 16384,
                length: 16384
            })
        );
        assert_eq!(
            pm.next_request(8),
            Some(BlockRequest {
                index: 0,
                begin: 32768,
                length: 7232
            })
        );
        assert_eq!(pm.next_request(8), None);
        assert_eq!(pm.in_flight(), 3);
    }

    #[test]
    fn in_flight_limit_is_respected() {
        let data = sample_data(40000);
        let meta = make_metainfo(16384, &data);
        let mut pm = PieceManager::new(&meta);
        assert!(pm.next_request(2).is_some());
        assert!(pm.next_request(2).is_some());
        assert_eq!(pm.next_request(2), None, "达到在途上限后不应再分配");
        assert_eq!(pm.in_flight(), 2);
    }

    #[test]
    fn active_pieces_are_capped_at_four() {
        // 10 个 piece，每 piece 1 块：在途上限 8，但同时在组装最多 4 个 piece。
        let data = sample_data(10 * 16384);
        let meta = make_metainfo(16384, &data);
        let mut pm = PieceManager::new(&meta);
        for index in 0..4u32 {
            let request = pm.next_request(8).expect("应能分配到块");
            assert_eq!(request.index, index);
            assert_eq!(request.length, 16384);
        }
        assert_eq!(pm.next_request(8), None, "组装中的 piece 已达上限 4");
        assert_eq!(pm.active_count(), 4);
        assert_eq!(pm.in_flight(), 4);
    }

    #[test]
    fn completing_a_piece_frees_an_active_slot() {
        let data = sample_data(10 * 16384);
        let meta = make_metainfo(16384, &data);
        let mut pm = PieceManager::new(&meta);
        for _ in 0..4 {
            pm.next_request(8).expect("前 4 个 piece 应可分配");
        }
        let request = BlockRequest {
            index: 0,
            begin: 0,
            length: 16384,
        };
        match pm.on_block_received(request, piece_slice(&data, 16384, 0)) {
            BlockOutcome::PieceReady { index, data: ready } => {
                assert_eq!(index, 0);
                assert_eq!(ready, piece_slice(&data, 16384, 0));
            }
            other => panic!("期望 PieceReady，实际：{other:?}"),
        }
        pm.mark_owned(0);
        assert_eq!(pm.active_count(), 3);
        let next = pm.next_request(8).expect("空出槽位后应开启下一个 piece");
        assert_eq!(next.index, 4, "顺序 picker 应取下一个未拥有 piece");
    }

    #[test]
    fn assembles_piece_from_out_of_order_blocks() {
        // piece_length 65536 = 4 块；文件 70000 字节 → 2 个 piece（65536、4464）。
        let data = sample_data(70000);
        let meta = make_metainfo(65536, &data);
        let mut pm = PieceManager::new(&meta);

        let mut requests = Vec::new();
        while let Some(request) = pm.next_request(8) {
            requests.push(request);
        }
        assert_eq!(requests.len(), 5, "piece0 4 块 + piece1 1 块");

        let piece0 = piece_slice(&data, 65536, 0);
        // 乱序接收 piece 0 的 4 个块。
        for request in [requests[0], requests[2], requests[1], requests[3]] {
            let begin = request.begin as usize;
            let block = &piece0[begin..begin + request.length as usize];
            let outcome = pm.on_block_received(request, block);
            if request.begin == 49152 {
                match outcome {
                    BlockOutcome::PieceReady { index, data: ready } => {
                        assert_eq!(index, 0);
                        assert_eq!(ready, piece0);
                    }
                    other => panic!("最后一块应触发 PieceReady，实际：{other:?}"),
                }
            } else {
                assert_eq!(outcome, BlockOutcome::Accepted);
            }
        }
        pm.mark_owned(0);
        assert!(!pm.is_complete());

        // piece 1（最后一块 4464 字节）。
        let request = requests[4];
        assert_eq!(
            request,
            BlockRequest {
                index: 1,
                begin: 0,
                length: 4464
            }
        );
        match pm.on_block_received(request, piece_slice(&data, 65536, 1)) {
            BlockOutcome::PieceReady { index, .. } => assert_eq!(index, 1),
            other => panic!("期望 PieceReady，实际：{other:?}"),
        }
        pm.mark_owned(1);
        assert!(pm.is_complete());
        assert_eq!(pm.owned().count(), 2);
        assert_eq!(pm.active_count(), 0);
        assert_eq!(pm.in_flight(), 0);
    }

    #[test]
    fn bad_piece_is_detected_and_retried() {
        let data = sample_data(40000); // 3 个 piece，各 1 块
        let meta = make_metainfo(16384, &data);
        let mut pm = PieceManager::new(&meta);

        let request = pm.next_request(8).expect("应分配到 piece 0");
        assert_eq!(request.index, 0);
        let mut corrupted = piece_slice(&data, 16384, 0).to_vec();
        corrupted[0] ^= 0xFF;
        match pm.on_block_received(request, &corrupted) {
            BlockOutcome::PieceFailed {
                index,
                attempts,
                exhausted,
            } => {
                assert_eq!(index, 0);
                assert_eq!(attempts, 1);
                assert!(!exhausted);
            }
            other => panic!("期望 PieceFailed，实际：{other:?}"),
        }
        assert_eq!(pm.active_count(), 0, "失败的 piece 应被移除");
        assert_eq!(pm.in_flight(), 0, "该 piece 的在途块应清零");

        // 重试：顺序 picker 回到 piece 0。
        let retry = pm.next_request(8).expect("应重新分配到 piece 0");
        assert_eq!(retry, request);
        match pm.on_block_received(retry, piece_slice(&data, 16384, 0)) {
            BlockOutcome::PieceReady { index, .. } => assert_eq!(index, 0),
            other => panic!("重试成功后应为 PieceReady，实际：{other:?}"),
        }
        pm.mark_owned(0);
        assert!(pm.owned().has(0));
    }

    #[test]
    fn bad_piece_fails_after_max_attempts() {
        let data = sample_data(1000);
        let meta = make_metainfo(16384, &data);
        let mut pm = PieceManager::new(&meta);
        let mut corrupted = piece_slice(&data, 16384, 0).to_vec();
        corrupted[0] ^= 0xFF;

        for attempt in 1..=MAX_PIECE_ATTEMPTS {
            let request = pm.next_request(8).expect("应重新分配到唯一 piece");
            match pm.on_block_received(request, &corrupted) {
                BlockOutcome::PieceFailed {
                    attempts,
                    exhausted,
                    ..
                } => {
                    assert_eq!(attempts, attempt);
                    assert_eq!(exhausted, attempt == MAX_PIECE_ATTEMPTS);
                }
                other => panic!("期望 PieceFailed，实际：{other:?}"),
            }
        }
        assert_eq!(pm.owned().count(), 0);
    }

    #[test]
    fn wrong_block_length_fails_piece_and_releases_in_flight_blocks() {
        // piece_length 65536 = 4 块；同一 piece 有多个在途块。
        let data = sample_data(65536);
        let meta = make_metainfo(65536, &data);
        let mut pm = PieceManager::new(&meta);
        let first = pm.next_request(8).expect("块 0");
        let second = pm.next_request(8).expect("块 1");
        assert_eq!(pm.in_flight(), 2);

        // 块 0 的长度比请求的短 → 整个 piece 失败重置。
        match pm.on_block_received(first, &[0u8; 100]) {
            BlockOutcome::PieceFailed {
                index, attempts, ..
            } => {
                assert_eq!(index, 0);
                assert_eq!(attempts, 1);
            }
            other => panic!("期望 PieceFailed，实际：{other:?}"),
        }
        assert_eq!(pm.in_flight(), 0, "仍在途的块 1 也应从在途计数中移除");
        assert_eq!(pm.active_count(), 0);

        // 迟到的块 1 数据被忽略。
        let begin = second.begin as usize;
        let block = &piece_slice(&data, 65536, 0)[begin..begin + second.length as usize];
        assert_eq!(pm.on_block_received(second, block), BlockOutcome::Ignored);
    }

    #[test]
    fn duplicate_and_unrequested_blocks_are_ignored() {
        let data = sample_data(40000);
        let meta = make_metainfo(16384, &data);
        let mut pm = PieceManager::new(&meta);
        let request = pm.next_request(8).expect("应分配到 piece 0");

        // 未请求过的块（piece 1 尚未分配）。
        let unrequested = BlockRequest {
            index: 1,
            begin: 0,
            length: 16384,
        };
        assert_eq!(
            pm.on_block_received(unrequested, piece_slice(&data, 16384, 1)),
            BlockOutcome::Ignored
        );

        // 第一次合法。
        assert_eq!(
            pm.on_block_received(request, piece_slice(&data, 16384, 0)),
            BlockOutcome::PieceReady {
                index: 0,
                data: piece_slice(&data, 16384, 0).to_vec()
            }
        );
        // 同一个块再发一次（重复块）→ 忽略。
        assert_eq!(
            pm.on_block_received(request, piece_slice(&data, 16384, 0)),
            BlockOutcome::Ignored
        );
        assert_eq!(pm.in_flight(), 0);
    }

    #[test]
    fn timeout_returns_block_to_pending_for_retry() {
        let data = sample_data(40000);
        let meta = make_metainfo(16384, &data);
        let mut pm = PieceManager::new(&meta);
        let request = pm.next_request(8).expect("应分配到 piece 0");
        assert_eq!(pm.in_flight(), 1);

        pm.on_block_timeout(request);
        assert_eq!(pm.in_flight(), 0);
        assert_eq!(pm.active_count(), 1, "piece 仍在组装中");

        // 重新分配到同一块。
        assert_eq!(pm.next_request(8), Some(request));
        assert_eq!(pm.in_flight(), 1);

        // 重复的超时通知不改变状态。
        pm.on_block_timeout(request);
        pm.on_block_timeout(request);
        assert_eq!(pm.in_flight(), 0);
    }

    #[test]
    fn timeout_for_unknown_block_is_noop() {
        let data = sample_data(1000);
        let meta = make_metainfo(16384, &data);
        let mut pm = PieceManager::new(&meta);
        pm.on_block_timeout(BlockRequest {
            index: 7,
            begin: 0,
            length: 16384,
        });
        assert_eq!(pm.in_flight(), 0);
    }
}
