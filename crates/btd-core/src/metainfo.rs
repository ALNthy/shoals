//! `.torrent` 元数据解析（M1，见 `docs/plan.md` §6 M1）。
//!
//! 负责把 bencode 解析结果映射为 [`Metainfo`] 并执行全部元数据校验：
//! - `info_hash` 取自 `info` 节点的原始字节区间的 SHA-1；
//! - 单文件 / 多文件布局互斥，长度与 piece 数量一致；
//! - 路径安全（Unix + Windows 规则，`docs/plan.md` §3.7），多文件完整路径大小写不敏感查重；
//! - tracker 字段（`announce` 与 `announce-list`）展平、去重、保留首次出现顺序。
//!
//! 每条校验规则对应 [`Error`] 的一个独立变体；对任意输入不 panic。

use std::collections::{HashMap, HashSet};

use sha1::{Digest, Sha1};
use sha2::Sha256;

use crate::bencode::{self, Node};
use crate::peer::bitfield::Bitfield;
use crate::{MAX_PIECE_LENGTH, MAX_TORRENT_SIZE};

/// 单个文件条目。`offset` 为它在整个 torrent 数据流中的全局起始偏移。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileEntry {
    /// 相对 torrent 根目录的路径组件（单文件时只有一个组件且等于 `name`）。
    pub path: Vec<String>,
    /// 文件字节数（允许为 0）。
    pub length: u64,
    /// 文件在整个数据流中的起始偏移（按文件顺序累计）。
    pub offset: u64,
}

/// 文件优先级（M13，见 `docs/plan.md` §6 M13）。
///
/// 数值顺序即优先级（`Skip < Normal < High`）：一个 piece 覆盖多个文件时，
/// 其优先级取覆盖它的文件中最高者；只有优先级非 `Skip` 的 piece 才需要下载。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub enum FilePriority {
    /// 跳过：不请求、不校验、不写盘（跨文件边界 piece 的边界字节除外）。
    Skip,
    /// 正常优先级。
    #[default]
    Normal,
    /// 高优先级：优先于 `Normal` piece 被挑选。
    High,
}

/// 一个 piece 在某一个文件中的分段。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Segment {
    /// 所属文件在 [`Metainfo::files`] 中的下标。
    pub file_index: usize,
    /// 该分段在文件内的起始偏移。
    pub file_offset: u64,
    /// 该分段在 piece 内的起始偏移。
    pub piece_offset: u32,
    /// 该分段的字节长度。
    pub len: u32,
}

/// torrent 元数据版本（M23，BEP 52）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TorrentVersion {
    /// v1（`pieces` + `length`/`files`，SHA-1 校验，线性 piece 布局）。
    #[default]
    V1,
    /// 纯 v2（`meta version = 2` + `file tree` + `piece layers`，SHA-256 校验，
    /// 每个非空文件在 piece 地址空间中按 piece 边界对齐）。
    V2,
    /// hybrid（同时含 v1 与 v2 元数据；M23 下载走 v1 层，同时解析并校验 v2 字段，
    /// 下载时两种哈希都校验，见 [`Metainfo::verify_piece`]）。
    Hybrid,
}

/// v2 元数据（BEP 52，M23）：`meta version = 2` 时解析出的 file tree 与 piece layers 信息。
///
/// 纯 v2 与 hybrid 都会填充本结构（hybrid 也保留完整的 v2 piece 哈希，供双格式校验与
/// `hash request` 响应使用）；是否采用 v2 piece 布局由 [`Metainfo::version`] 决定。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct V2Meta {
    /// v2 info hash：对 `info` 原始字节做 SHA-256 得到的完整 32 字节。
    pub info_hash: [u8; 32],
    /// 按全局 piece 索引排列的 v2 期望哈希（长度 = `piece_count`）：
    /// 单 piece 文件（`length <= piece_length`）为 `pieces root`，多 piece 文件为
    /// `piece layers` 中对应 piece 层的哈希。
    pub piece_hashes: Vec<[u8; 32]>,
    /// 每个全局 piece 所属的文件下标（长度 = `piece_count`；零长度文件没有 piece）。
    pub piece_files: Vec<u32>,
    /// 每个文件的首个全局 piece 下标（长度 = `files.len() + 1`，前缀和）。
    pub file_first_piece: Vec<u32>,
    /// 每个文件的 `pieces root`（零长度文件为 `None`，与 `files` 一一对应）。
    pub file_roots: Vec<Option<[u8; 32]>>,
}

/// magnet v2 元数据解析出的 piece layer 请求（供 `hash request` 拉取完整 piece 层）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct V2LayerRequest {
    /// 文件的 `pieces root`（同时是 `piece layers` 字典的键）。
    pub pieces_root: [u8; 32],
    /// piece 长度（2 的幂，≥ 16 KiB）。
    pub piece_length: u32,
    /// piece 层相对叶子层的高度 `log2(piece_length / 16 KiB)`（`hash request` 的 base layer）。
    pub height: u32,
    /// 实际 piece 数 `ceil(length / piece_length)`（`piece layers` 中存储的哈希个数）。
    pub num_pieces: u32,
    /// piece 层完整节点数 `next_power_of_two(num_pieces)`（含被省略的纯填充哈希）。
    pub num_nodes: u32,
}

/// 解析并校验通过的 `.torrent` 元数据。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Metainfo {
    /// 对 `info` 节点原始字节做 SHA-1 得到的 20 字节标识。
    pub info_hash: [u8; 20],
    /// torrent 名称（单文件为文件名，多文件为根目录名），非空且已通过路径组件校验。
    pub name: String,
    /// 每个 piece 的字节长度（正整数，≤ [`MAX_PIECE_LENGTH`]）。
    pub piece_length: u32,
    /// 各 piece 的 SHA-1 哈希（由 `pieces` 按 20 字节切分）。
    pub piece_hashes: Vec<[u8; 20]>,
    /// piece 数量（由 `pieces` 推导）。
    pub piece_count: u32,
    /// 所有文件的总字节数（必须大于 0）。
    pub total_length: u64,
    /// 是否为单文件 torrent。
    pub is_single_file: bool,
    /// 文件列表（单文件时只有一项，`path == [name]`）。
    pub files: Vec<FileEntry>,
    /// 展平、去重、保留首次出现顺序的 tracker URL 列表；可为空。
    pub trackers: Vec<String>,
    /// 保留 BEP 12 的 `announce-list` 层级结构（M16）：外层按尝试顺序，内层为同层轮换的
    /// tracker 列表；`announce` 总位于第一层最前，同一 URL 只保留首次出现的层。
    /// 无 tracker 时为空。
    pub tracker_tiers: Vec<Vec<String>>,
    /// web seed URL 列表（BEP 19 `url-list`，M21）：`url-list` 可为单个字节串或字节串列表；
    /// 保留原始顺序；仅 `http://`/`https://` 源会在下载时使用。无该字段时为空。
    pub url_list: Vec<String>,
    /// 是否私有 torrent（`info.private == 1`）。
    pub private: bool,
    /// 元数据版本：v1 / 纯 v2 / hybrid（M23）。
    pub version: TorrentVersion,
    /// v2 元数据（`meta version = 2` 时为 `Some`；v1 为 `None`）。
    pub v2: Option<V2Meta>,
}

impl Metainfo {
    /// 计算第 `index` 个 piece 在各文件中的分段。
    ///
    /// piece 的全局区间为 `[index * piece_length, min((index + 1) * piece_length, total_length))`，
    /// 与每个文件的 `[offset, offset + length)` 求交；结果按文件顺序排列、无重叠、完整覆盖该 piece。
    /// 空文件不产生分段。`index >= piece_count` 时返回空 `Vec`（不 panic）。
    pub fn segments_for_piece(&self, index: u32) -> Vec<Segment> {
        if self.version == TorrentVersion::V2 {
            // 纯 v2：每个非空文件在 piece 地址空间中按 piece 边界对齐，piece 不跨文件；
            // 只有对应文件的一段（disk 偏移为文件内局部偏移）。
            let Some(v2) = &self.v2 else {
                return Vec::new();
            };
            let Some(&file_index) = v2.piece_files.get(index as usize) else {
                return Vec::new();
            };
            let Some(&first_piece) = v2.file_first_piece.get(file_index as usize) else {
                return Vec::new();
            };
            let Some(file) = self.files.get(file_index as usize) else {
                return Vec::new();
            };
            let local = u64::from(index.saturating_sub(first_piece));
            let file_offset = local.saturating_mul(u64::from(self.piece_length));
            let remaining = file.length.saturating_sub(file_offset);
            let len = remaining.min(u64::from(self.piece_length)) as u32;
            if len == 0 {
                return Vec::new();
            }
            return vec![Segment {
                file_index: file_index as usize,
                file_offset,
                piece_offset: 0,
                len,
            }];
        }
        let piece_length = u64::from(self.piece_length);
        let start = u64::from(index) * piece_length;
        if start >= self.total_length {
            return Vec::new();
        }
        let end = (start + piece_length).min(self.total_length);
        let mut segments = Vec::new();
        for (file_index, file) in self.files.iter().enumerate() {
            let file_start = file.offset;
            // offset + length 不超过 total_length（由解析阶段保证），不会溢出。
            let file_end = file.offset + file.length;
            let overlap_start = start.max(file_start);
            let overlap_end = end.min(file_end);
            if overlap_start < overlap_end {
                // 分段长度与 piece 内偏移都不超过 piece_length（≤ 256 MiB），可安全转 u32。
                segments.push(Segment {
                    file_index,
                    file_offset: overlap_start - file_start,
                    piece_offset: (overlap_start - start) as u32,
                    len: (overlap_end - overlap_start) as u32,
                });
            }
        }
        segments
    }

    /// 第 `index` 个 piece 的实际字节长度（越界返回 0）。
    ///
    /// v1/hybrid 为线性全局布局（`min(piece_length, total_length - index * piece_length)`；
    /// hybrid 的 padding 区按数据流计入）；v2 为对应文件内该 piece 的实际长度
    /// （每个文件最后一个 piece 可以短于 `piece_length`）。
    pub fn piece_len(&self, index: u32) -> u32 {
        if index >= self.piece_count {
            return 0;
        }
        if self.version == TorrentVersion::V2 {
            let Some(v2) = &self.v2 else {
                return 0;
            };
            let Some(&file_index) = v2.piece_files.get(index as usize) else {
                return 0;
            };
            let Some(&first_piece) = v2.file_first_piece.get(file_index as usize) else {
                return 0;
            };
            let Some(file) = self.files.get(file_index as usize) else {
                return 0;
            };
            let local = u64::from(index.saturating_sub(first_piece));
            let file_offset = local.saturating_mul(u64::from(self.piece_length));
            let remaining = file.length.saturating_sub(file_offset);
            remaining.min(u64::from(self.piece_length)) as u32
        } else {
            let offset = u64::from(index) * u64::from(self.piece_length);
            let remaining = self.total_length.saturating_sub(offset);
            remaining.min(u64::from(self.piece_length)) as u32
        }
    }

    /// 校验 `index` 号 piece 的数据是否与元数据中的期望哈希一致（M23：支持 v1 与 v2）。
    ///
    /// - v1：`SHA-1(data)` 等于 `pieces[index]`；
    /// - 纯 v2：`length <= piece_length` 的单 piece 文件按 16 KiB 块哈希归约到
    ///   `pieces root`；多 piece 文件按 piece 层高度 `log2(piece_length / 16 KiB)`
    ///   计算本 piece 的节点哈希，与 `piece layers` 对应哈希比较；
    /// - hybrid：同时校验 v1 SHA-1 与 v2 哈希（v1 piece 末尾的 padding 字节不参与 v2 哈希）。
    ///
    /// 数据长度不等于 [`Metainfo::piece_len`] 时返回 `false`。
    pub fn verify_piece(&self, index: u32, data: &[u8]) -> bool {
        // 期望长度按各自布局：v2 为文件内实际 piece 长度；v1/hybrid 为线性 piece 长度
        // （hybrid 的 v1 piece 末尾可含 padding 字节，v2 哈希只取文件实际字节部分）。
        if data.len() != self.piece_len(index) as usize {
            return false;
        }
        match self.version {
            TorrentVersion::V1 => {
                let digest: [u8; 20] = Sha1::digest(data).into();
                self.piece_hashes.get(index as usize) == Some(&digest)
            }
            TorrentVersion::V2 => self.verify_v2_piece(index, data),
            TorrentVersion::Hybrid => {
                let digest: [u8; 20] = Sha1::digest(data).into();
                self.piece_hashes.get(index as usize) == Some(&digest)
                    && self.verify_v2_piece(index, data)
            }
        }
    }

    /// 校验 v2 哈希（纯 v2 与 hybrid 共用）；hybrid 传入的 `data` 可能带 v1 padding。
    fn verify_v2_piece(&self, index: u32, data: &[u8]) -> bool {
        let Some(v2) = &self.v2 else {
            return false;
        };
        let Some(expected) = v2.piece_hashes.get(index as usize) else {
            return false;
        };
        let Some(&file_index) = v2.piece_files.get(index as usize) else {
            return false;
        };
        let Some(&first_piece) = v2.file_first_piece.get(file_index as usize) else {
            return false;
        };
        let Some(file) = self.files.get(file_index as usize) else {
            return false;
        };
        let local = u64::from(index.saturating_sub(first_piece));
        let file_offset = local.saturating_mul(u64::from(self.piece_length));
        let remaining = file.length.saturating_sub(file_offset);
        let expected_len = remaining.min(u64::from(self.piece_length)) as usize;
        let Some(slice) = data.get(..expected_len) else {
            return false;
        };
        let computed = if file.length <= u64::from(self.piece_length) {
            crate::v2::file_root(slice)
        } else {
            crate::v2::piece_hash_at_layer(slice, self.piece_length)
        };
        computed.as_ref() == Some(expected)
    }

    /// 为入站 `hash request`（BEP 52）生成 base layer 区间的哈希字节；不支持时返回 `None`。
    ///
    /// M23 仅支持 `base layer = piece layer`（高度 `log2(piece_length / 16 KiB)`）、
    /// `proof layers = 0`、长度 2..=512 且为 2 的幂、`index` 为 `length` 的倍数，且仅对
    /// `length > piece_length` 的文件（有 piece layer）提供；返回值是请求区间内
    /// `length` 个 32 字节哈希的拼接（纯填充节点用 `zero_hash_at_height` 补齐）。
    pub fn v2_hash_response(
        &self,
        pieces_root: &[u8; 32],
        base_layer: u32,
        index: u32,
        length: u32,
        proof_layers: u32,
    ) -> Option<Vec<u8>> {
        if proof_layers != 0 {
            return None;
        }
        let v2 = self.v2.as_ref()?;
        let height = crate::v2::piece_layer_height(self.piece_length)?;
        if base_layer != height
            || !(2..=512).contains(&length)
            || !length.is_power_of_two()
            || index % length != 0
        {
            return None;
        }
        let file_index = v2
            .file_roots
            .iter()
            .position(|root| root.as_ref() == Some(pieces_root))?;
        let file = self.files.get(file_index)?;
        if file.length <= u64::from(self.piece_length) {
            return None;
        }
        let start = *v2.file_first_piece.get(file_index)? as usize;
        let end = *v2.file_first_piece.get(file_index + 1)? as usize;
        let stored_count = end.checked_sub(start)?;
        if stored_count == 0 {
            return None;
        }
        let num_nodes = stored_count.next_power_of_two();
        let begin = index as usize;
        let end_index = begin.checked_add(length as usize)?;
        if end_index > num_nodes {
            return None;
        }
        let pad = crate::v2::zero_hash_at_height(height);
        let mut out = Vec::with_capacity(length as usize * 32);
        for position in begin..end_index {
            if let Some(hash) = v2.piece_hashes.get(start + position) {
                out.extend_from_slice(hash);
            } else {
                out.extend_from_slice(&pad);
            }
        }
        Some(out)
    }

    /// 第 `index` 个 piece 在给定文件优先级下的优先级（覆盖它的文件中最高者）。
    ///
    /// 越界 piece、空文件或 `priorities` 缺少对应条目时按 `Skip` 处理；调用方负责校验
    /// `priorities` 长度与 [`Metainfo::files`] 一致。
    pub fn piece_priority(&self, priorities: &[FilePriority], index: u32) -> FilePriority {
        self.segments_for_piece(index)
            .iter()
            .filter_map(|segment| priorities.get(segment.file_index).copied())
            .max()
            .unwrap_or(FilePriority::Skip)
    }

    /// 每个 piece 在给定文件优先级下的优先级（长度 = `piece_count`）。
    pub fn piece_priorities(&self, priorities: &[FilePriority]) -> Vec<FilePriority> {
        (0..self.piece_count)
            .map(|index| self.piece_priority(priorities, index))
            .collect()
    }

    /// 计算需要下载的 piece 位图：piece 优先级非 `Skip` 即需要（覆盖至少一个非 `Skip` 文件）。
    pub fn needed_pieces(&self, priorities: &[FilePriority]) -> Bitfield {
        let mut needed = Bitfield::empty(self.piece_count);
        for index in 0..self.piece_count {
            if self.piece_priority(priorities, index) != FilePriority::Skip {
                needed.set(index);
            }
        }
        needed
    }
}

/// `.torrent` 元数据的语义校验错误；每条校验规则一个独立变体。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// 顶层节点不是字典。
    #[error("顶层节点必须是字典")]
    TopLevelNotDict,
    /// 顶层字典缺少 `info`。
    #[error("缺少 info 字典")]
    MissingInfo,
    /// `info` 存在但不是字典。
    #[error("info 必须是字典")]
    InfoNotDict,
    /// `info` 节点的原始字节区间无效（正常解析输入不会出现）。
    #[error("info 节点的原始字节区间无效")]
    InvalidInfoSpan,
    /// `name` 缺失、类型错误或为空。
    #[error("name 无效：{reason}")]
    InvalidName {
        /// 具体原因。
        reason: &'static str,
    },
    /// `piece length` 缺失、类型错误、非正或超过上限。
    #[error("piece length 无效：{reason}")]
    InvalidPieceLength {
        /// 具体原因。
        reason: &'static str,
    },
    /// `pieces` 缺失、类型错误、为空或长度不是 20 的倍数。
    #[error("pieces 无效：{reason}")]
    InvalidPieces {
        /// 具体原因。
        reason: &'static str,
    },
    /// 单文件 / 多文件布局不合法（`length` 与 `files` 互斥、字段类型或取值错误、长度溢出等）。
    #[error("文件布局无效：{reason}")]
    InvalidLayout {
        /// 具体原因。
        reason: &'static str,
    },
    /// 总长度为 0（不支持）。
    #[error("总长度为 0：不支持")]
    ZeroLength,
    /// `pieces` 蕴含的 piece 数量与按总长度算出的期望值不一致。
    #[error("piece 数量不匹配：期望 {expected}，实际 {actual}")]
    PieceCountMismatch {
        /// 由 `ceil(total_length / piece_length)` 算出的期望数量。
        expected: u64,
        /// `pieces` 实际包含的数量。
        actual: u64,
    },
    /// 名称或路径组件不是合法 UTF-8（v0.1 不支持 `encoding` 字段）。
    #[error("{context} 不是合法 UTF-8（v0.1 不支持 encoding）")]
    NonUtf8 {
        /// 出错的字段位置（如 `info.name`、`info.files[0].path[1]`）。
        context: String,
    },
    /// 路径组件不安全（空、`.`/`..`、分隔符、NUL、Windows 禁用字符、保留设备名等）。
    #[error("路径不安全：{path}（{reason}）")]
    UnsafePath {
        /// 出错的完整路径。
        path: String,
        /// 具体原因。
        reason: &'static str,
    },
    /// 多文件完整路径大小写不敏感重复。
    #[error("路径重复（大小写不敏感）：{path}")]
    DuplicatePath {
        /// 与先前条目重复的完整路径。
        path: String,
    },
    /// tracker 字段无效（空字符串、非 UTF-8、`announce-list` 结构错误等）。
    #[error("tracker 无效：{reason}")]
    InvalidTracker {
        /// 具体原因。
        reason: &'static str,
    },
    /// `url-list`（web seed，BEP 19）字段无效（类型错误、空字符串或非 UTF-8）。
    #[error("url-list 无效：{reason}")]
    InvalidUrlList {
        /// 具体原因。
        reason: &'static str,
    },
    /// `meta version` 字段无效（类型错误，或存在 `file tree` 却缺少该字段）。
    #[error("meta version 无效：{reason}")]
    InvalidMetaVersion {
        /// 具体原因。
        reason: &'static str,
    },
    /// `meta version` 是不支持的值（M23 仅支持 2；v1 torrent 不应带该字段）。
    #[error("不支持的 meta version：{version}")]
    UnsupportedMetaVersion {
        /// 元数据中声明的版本号。
        version: i64,
    },
    /// `file tree`（BEP 52 v2）结构或字段无效。
    #[error("file tree 无效：{reason}")]
    InvalidFileTree {
        /// 具体原因（含文件路径等上下文）。
        reason: String,
    },
    /// `piece layers`（BEP 52 v2）缺失、类型错误、长度不符或条目不合法。
    #[error("piece layers 无效：{reason}")]
    InvalidPieceLayers {
        /// 具体原因。
        reason: String,
    },
    /// 文件的 `piece layers` 哈希重建出的 merkle root 与 `pieces root` 不一致。
    #[error("文件 {path} 的 merkle root 不匹配")]
    MerkleRootMismatch {
        /// 出错的完整文件路径（以 `/` 连接）。
        path: String,
    },
    /// hybrid torrent 的 v1 与 v2 布局不一致（文件列表、顺序、对齐或 piece 数不同）。
    #[error("hybrid 的 v1/v2 布局不一致：{reason}")]
    HybridMismatch {
        /// 具体原因。
        reason: &'static str,
    },
}

/// 解析 `.torrent` 文件的原始字节，得到校验通过的 [`Metainfo`]。
///
/// 支持 v1（`docs/plan.md` §6 M1）、纯 v2 与 hybrid（§6 M23，BEP 52）：
/// - 先检查 `info.meta version`：缺省按 v1 解析；`2` 按 v2/hybrid 解析；其它值报
///   [`Error::UnsupportedMetaVersion`]；
/// - `meta version = 2` 时解析 `file tree` 与顶层 `piece layers`，校验每个多 piece 文件的
///   `piece layers` 哈希能重建出对应 `pieces root`；
/// - hybrid（同时含 v1 `pieces` 与 v1 文件布局）额外校验 v1/v2 文件列表、顺序与 piece
///   对齐一致，下载走 v1 层（`info_hash` 为 v1 SHA-1），但保留 v2 哈希用于双格式校验。
///
/// # 错误
/// - 输入超过 [`MAX_TORRENT_SIZE`]：`Error::TorrentTooLarge`；
/// - bencode 语法错误：`Error::Bencode`；
/// - 元数据校验失败：`Error::Metainfo`，具体变体见 [`Error`]。
///
/// 对任意输入不 panic。
pub fn from_bytes(input: &[u8]) -> crate::Result<Metainfo> {
    if input.len() > MAX_TORRENT_SIZE {
        return Err(crate::Error::TorrentTooLarge {
            size: input.len(),
            max: MAX_TORRENT_SIZE,
        });
    }
    let root = bencode::parse(input)?;
    if root.as_dict().is_none() {
        return Err(Error::TopLevelNotDict.into());
    }
    let info = root.get(b"info").ok_or(Error::MissingInfo)?;
    if info.as_dict().is_none() {
        return Err(Error::InfoNotDict.into());
    }
    // info_hash 必须对 info 节点的原始字节（而不是重新编码的结果）做哈希。
    let info_raw = info.raw(input).ok_or(Error::InvalidInfoSpan)?;

    // BEP 52 要求 meta version 最先检查：2 → v2/hybrid；缺省 → v1；其它值不支持。
    let meta_version = match info.get(b"meta version") {
        Some(node) => Some(node.as_integer().ok_or(Error::InvalidMetaVersion {
            reason: "meta version 必须是整数",
        })?),
        None => None,
    };
    if let Some(version) = meta_version {
        if version != 2 {
            return Err(Error::UnsupportedMetaVersion { version }.into());
        }
    } else if info.get(b"file tree").is_some() {
        return Err(Error::InvalidMetaVersion {
            reason: "包含 file tree 但缺少 meta version",
        }
        .into());
    }

    let parsed = if meta_version == Some(2) {
        parse_v2_metadata(&root, info, info_raw)?
    } else {
        parse_v1_metadata(info, info_raw)?
    };

    let (trackers, tracker_tiers) = parse_trackers(&root)?;
    let url_list = parse_url_list(&root)?;
    // 仅当 info.private 是整数 1 时视为私有；其它取值（含缺失、非整数）一律为 false。
    let private = matches!(info.get(b"private"), Some(node) if node.as_integer() == Some(1));

    Ok(Metainfo {
        info_hash: parsed.info_hash,
        name: parsed.name,
        piece_length: parsed.piece_length,
        piece_hashes: parsed.piece_hashes,
        piece_count: parsed.piece_count,
        total_length: parsed.total_length,
        is_single_file: parsed.is_single_file,
        files: parsed.files,
        trackers,
        tracker_tiers,
        url_list,
        private,
        version: parsed.version,
        v2: parsed.v2,
    })
}

/// 解析中间结果（v1 与 v2/hybrid 共用最终 [`Metainfo`] 组装）。
struct ParsedMetadata {
    info_hash: [u8; 20],
    name: String,
    piece_length: u32,
    piece_hashes: Vec<[u8; 20]>,
    piece_count: u32,
    total_length: u64,
    is_single_file: bool,
    files: Vec<FileEntry>,
    version: TorrentVersion,
    v2: Option<V2Meta>,
}

/// 解析 v1 metadata（M1 路径，行为与 M23 之前一致）。
fn parse_v1_metadata(info: &Node, info_raw: &[u8]) -> Result<ParsedMetadata, Error> {
    let info_hash: [u8; 20] = Sha1::digest(info_raw).into();
    let name = parse_name(info)?;
    let piece_length = parse_piece_length(info)?;
    let (piece_hashes, piece_count) = parse_pieces(info)?;
    let (is_single_file, files, total_length) = parse_layout(info, &name)?;
    if total_length == 0 {
        return Err(Error::ZeroLength);
    }
    let expected_piece_count = total_length.div_ceil(u64::from(piece_length));
    if expected_piece_count != u64::from(piece_count) {
        return Err(Error::PieceCountMismatch {
            expected: expected_piece_count,
            actual: u64::from(piece_count),
        });
    }
    Ok(ParsedMetadata {
        info_hash,
        name,
        piece_length,
        piece_hashes,
        piece_count,
        total_length,
        is_single_file,
        files,
        version: TorrentVersion::V1,
        v2: None,
    })
}

/// `meta version = 2` 的解析入口：按是否存在 v1 字段分派到 hybrid 或纯 v2。
fn parse_v2_metadata(root: &Node, info: &Node, info_raw: &[u8]) -> Result<ParsedMetadata, Error> {
    let name = parse_name(info)?;
    let piece_length = parse_piece_length(info)?;
    if !crate::v2::is_valid_piece_length(piece_length) {
        return Err(Error::InvalidPieceLength {
            reason: "v2 piece length 必须是 2 的幂且至少 16 KiB",
        });
    }
    let has_v1_fields = info.get(b"pieces").is_some()
        || info.get(b"files").is_some()
        || info.get(b"length").is_some();
    if !has_v1_fields {
        return parse_v2_only(root, info, info_raw, name, piece_length);
    }

    // hybrid：v1 字段与 v2 字段同时存在，下载走 v1 层，但两者都必须合法且一致。
    let (v1_piece_hashes, v1_piece_count) = parse_pieces(info)?;
    let (is_single_file, v1_files, v1_total_length) = parse_layout(info, &name)?;
    if v1_total_length == 0 {
        return Err(Error::ZeroLength);
    }
    let expected_piece_count = v1_total_length.div_ceil(u64::from(piece_length));
    if expected_piece_count != u64::from(v1_piece_count) {
        return Err(Error::PieceCountMismatch {
            expected: expected_piece_count,
            actual: u64::from(v1_piece_count),
        });
    }
    let (v2_files, v2_total_length) = parse_file_tree(info)?;
    if v2_total_length == 0 {
        return Err(Error::ZeroLength);
    }
    let layers = validate_piece_layers(root, &v2_files, piece_length)?;
    let v2_hash: [u8; 32] = Sha256::digest(info_raw).into();
    let v2 = build_v2_meta(&v2_files, &layers, piece_length, v2_hash)?;
    validate_hybrid_layout(&v1_files, &v2_files, &v2, piece_length, v1_piece_count)?;
    let info_hash: [u8; 20] = Sha1::digest(info_raw).into();
    Ok(ParsedMetadata {
        info_hash,
        name,
        piece_length,
        piece_hashes: v1_piece_hashes,
        piece_count: v1_piece_count,
        total_length: v1_total_length,
        is_single_file,
        files: v1_files,
        version: TorrentVersion::Hybrid,
        v2: Some(v2),
    })
}

/// 纯 v2（无 v1 字段）解析：文件在 piece 地址空间中按文件顺序对齐全，piece 不跨文件。
fn parse_v2_only(
    root: &Node,
    info: &Node,
    info_raw: &[u8],
    name: String,
    piece_length: u32,
) -> Result<ParsedMetadata, Error> {
    let (v2_files, v2_total_length) = parse_file_tree(info)?;
    if v2_total_length == 0 {
        return Err(Error::ZeroLength);
    }
    let layers = validate_piece_layers(root, &v2_files, piece_length)?;
    let v2_hash: [u8; 32] = Sha256::digest(info_raw).into();
    let v2 = build_v2_meta(&v2_files, &layers, piece_length, v2_hash)?;
    let piece_count = u32::try_from(v2.piece_hashes.len()).map_err(|_| Error::InvalidFileTree {
        reason: "piece 数量超出 u32 范围".to_string(),
    })?;
    let mut info_hash = [0u8; 20];
    info_hash.copy_from_slice(&v2_hash[..20]);
    let mut files = Vec::with_capacity(v2_files.len());
    let mut offset = 0u64;
    for file in &v2_files {
        files.push(FileEntry {
            path: file.path.clone(),
            length: file.length,
            offset,
        });
        offset = offset
            .checked_add(file.length)
            .ok_or_else(|| Error::InvalidFileTree {
                reason: "文件总长度溢出 u64".to_string(),
            })?;
    }
    // BEP 52：file tree 只有一个根级文件时是单文件 torrent（输出到 out_dir/<文件名>）。
    let is_single_file = files.len() == 1 && files[0].path.len() == 1;
    Ok(ParsedMetadata {
        info_hash,
        name,
        piece_length,
        piece_hashes: Vec::new(),
        piece_count,
        total_length: v2_total_length,
        is_single_file,
        files,
        version: TorrentVersion::V2,
        v2: Some(v2),
    })
}

/// 从 `info` 字典的原始字节（例如 BEP 9 `ut_metadata` 获取并校验过的数据）构造 [`Metainfo`]。
///
/// 把原始 `info` 字节原样嵌入一个最小 `.torrent` 顶层字典（`trackers` 非空时写成
/// `announce-list`，每个 tracker 单独一层），再复用 [`from_bytes`] 的全部校验——
/// `info_hash` 仍按这些原始字节计算（v1 为 SHA-1，v2-only 为截断 SHA-256）。
/// 对含多 piece 文件的 v2/hybrid 元数据，需要改用 [`from_info_bytes_with_layers`] 提供
/// 顶层 `piece layers`。
///
/// # 错误
/// 与 [`from_bytes`] 相同。
pub fn from_info_bytes(info_bytes: &[u8], trackers: &[String]) -> crate::Result<Metainfo> {
    from_bytes(&wrap_torrent_bytes(info_bytes, trackers))
}

/// 与 [`from_info_bytes`] 相同，但附加顶层 `piece layers` 条目（v2/hybrid magnet 用）。
///
/// `piece_layers` 为 `(pieces_root, 拼接的 32 字节 piece 层哈希)` 列表；即使为空也会写出
/// `piece layers` 空字典（纯 v2 单 piece 文件 torrent 需要该字段存在）。
pub fn from_info_bytes_with_layers(
    info_bytes: &[u8],
    trackers: &[String],
    piece_layers: &[([u8; 32], Vec<u8>)],
) -> crate::Result<Metainfo> {
    from_bytes(&wrap_torrent_bytes_with_layers(
        info_bytes,
        trackers,
        Some(piece_layers),
    ))
}

/// 把 `info` 字典原始字节与 tracker 列表包装成一个完整 `.torrent` 文件的字节。
///
/// `info` 字节原样嵌入（不重新编码，保证 `info_hash` 不变）；`trackers` 非空时写成
/// `announce-list`（每个 tracker 单独一层）。也可用于 magnet 元数据解析后保存 `.torrent`。
pub fn wrap_torrent_bytes(info_bytes: &[u8], trackers: &[String]) -> Vec<u8> {
    wrap_torrent_bytes_with_layers(info_bytes, trackers, None)
}

/// 在 [`wrap_torrent_bytes`] 基础上可选写入顶层 `piece layers` 字典（M23）。
///
/// `piece_layers` 为 `None` 时不写该字段（v1 torrent）；为 `Some` 时即使为空也写出空字典
/// （纯 v2 单 piece 文件 torrent 要求该字段存在）。字典键为 32 字节 `pieces root`，
/// 按 bencode 规范以原始字节序排序。
pub fn wrap_torrent_bytes_with_layers(
    info_bytes: &[u8],
    trackers: &[String],
    piece_layers: Option<&[([u8; 32], Vec<u8>)]>,
) -> Vec<u8> {
    // 键序按原始字节排序：`announce-list` < `info` < `piece layers`。
    // `info` 的值必须原样嵌入 info_bytes（不能作为字节串节点编码，否则 info 变成 string）。
    let mut torrent = Vec::with_capacity(info_bytes.len() + 64);
    torrent.push(b'd');
    if !trackers.is_empty() {
        let tiers: Vec<Node> = trackers
            .iter()
            .map(|url| Node::list(vec![Node::bytes(url.as_bytes())]))
            .collect();
        torrent.extend_from_slice(b"13:announce-list");
        torrent.extend_from_slice(&Node::list(tiers).encode());
    }
    torrent.extend_from_slice(b"4:info");
    torrent.extend_from_slice(info_bytes);
    if let Some(layers) = piece_layers {
        let layer_entries: Vec<(Vec<u8>, Node)> = layers
            .iter()
            .map(|(root, bytes)| (root.to_vec(), Node::bytes(bytes.clone())))
            .collect();
        torrent.extend_from_slice(b"12:piece layers");
        torrent.extend_from_slice(&Node::dict(layer_entries).encode());
    }
    torrent.push(b'e');
    torrent
}

/// 解析 magnet 取回的 v2/hybrid info 字节，列出需要从 peer 拉取的 piece layer。
///
/// - v1 info（无 `meta version = 2`）：返回 `Ok(None)`；
/// - `meta version = 2`（纯 v2 或 hybrid）：解析 `file tree` 与 `piece length`，对每个
///   `length > piece_length` 的文件返回一个 [`V2LayerRequest`]；所有文件都不超过
///   `piece_length` 时返回 `Ok(Some(vec![]))`（不需要 `hash request`）。
///
/// 为防止恶意 metadata 触发海量请求，要求所有大文件的 piece 数之和不超过
/// `MAX_TORRENT_SIZE / 32`（与 `.torrent` 中 piece layers 数据的大小上限一致）。
pub fn v2_layer_requests(info_bytes: &[u8]) -> crate::Result<Option<Vec<V2LayerRequest>>> {
    let info = bencode::parse(info_bytes)?;
    if info.as_dict().is_none() {
        return Err(Error::InfoNotDict.into());
    }
    let meta_version = match info.get(b"meta version") {
        Some(node) => Some(node.as_integer().ok_or(Error::InvalidMetaVersion {
            reason: "meta version 必须是整数",
        })?),
        None => None,
    };
    match meta_version {
        Some(2) => {}
        Some(version) => return Err(Error::UnsupportedMetaVersion { version }.into()),
        None => {
            if info.get(b"file tree").is_some() {
                return Err(Error::InvalidMetaVersion {
                    reason: "包含 file tree 但缺少 meta version",
                }
                .into());
            }
            return Ok(None);
        }
    }
    let piece_length = parse_piece_length(&info)?;
    let Some(height) = crate::v2::piece_layer_height(piece_length) else {
        return Err(Error::InvalidPieceLength {
            reason: "v2 piece length 必须是 2 的幂且至少 16 KiB",
        }
        .into());
    };
    let (files, _total_length) = parse_file_tree(&info)?;
    let max_pieces = (MAX_TORRENT_SIZE / 32) as u64;
    let mut total_pieces = 0u64;
    let mut requests = Vec::new();
    for file in &files {
        if file.length <= u64::from(piece_length) {
            continue;
        }
        let Some(root) = file.root else {
            return Err(Error::InvalidFileTree {
                reason: "非空文件缺少 pieces root".to_string(),
            }
            .into());
        };
        let num = file.length.div_ceil(u64::from(piece_length));
        total_pieces = total_pieces
            .checked_add(num)
            .ok_or_else(|| Error::InvalidPieceLayers {
                reason: "piece layer 总大小超过 .torrent 上限".to_string(),
            })?;
        if total_pieces > max_pieces {
            return Err(Error::InvalidPieceLayers {
                reason: "piece layer 总大小超过 .torrent 上限".to_string(),
            }
            .into());
        }
        let num_pieces = u32::try_from(num).map_err(|_| Error::InvalidPieceLayers {
            reason: "piece 数量超出范围".to_string(),
        })?;
        requests.push(V2LayerRequest {
            pieces_root: root,
            piece_length,
            height,
            num_pieces,
            num_nodes: num_pieces.next_power_of_two(),
        });
    }
    Ok(Some(requests))
}

/// file tree 中单个文件的解析结果（在构造 [`FileEntry`] 前的内部表示）。
struct V2FileEntry {
    path: Vec<String>,
    length: u64,
    root: Option<[u8; 32]>,
}

/// 解析 `info["file tree"]`（BEP 52），按路径字节序深度优先展平文件列表。
///
/// 校验：根/目录节点不能含空 key（根不能是文件）；目录 key 与文件 key 必须是合法 UTF-8
/// 且通过路径安全校验；文件节点只能有 `""` 一个 key（不能有兄弟条目）；非空文件必须有
/// 32 字节 `pieces root`，零长度文件不能有 `pieces root`；完整路径大小写不敏感查重。
fn parse_file_tree(info: &Node) -> Result<(Vec<V2FileEntry>, u64), Error> {
    let node = info
        .get(b"file tree")
        .ok_or_else(|| Error::InvalidFileTree {
            reason: "缺少 file tree".to_string(),
        })?;
    let mut files = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut prefix = Vec::new();
    walk_file_tree(node, &mut prefix, &mut files, &mut seen)?;
    let mut total = 0u64;
    for file in &files {
        total = total
            .checked_add(file.length)
            .ok_or_else(|| Error::InvalidFileTree {
                reason: "文件总长度溢出 u64".to_string(),
            })?;
    }
    Ok((files, total))
}

/// 递归遍历 file tree 的一个目录节点（按 key 原始字节序深度优先）。
fn walk_file_tree(
    node: &Node,
    prefix: &mut [String],
    files: &mut Vec<V2FileEntry>,
    seen: &mut HashSet<String>,
) -> Result<(), Error> {
    let entries = node.as_dict().ok_or_else(|| Error::InvalidFileTree {
        reason: "目录节点必须是字典".to_string(),
    })?;
    let mut sorted: Vec<&(Vec<u8>, Node)> = entries.iter().collect();
    sorted.sort_by(|a, b| a.0.cmp(&b.0));
    for (key, value) in sorted {
        if key.is_empty() {
            return Err(Error::InvalidFileTree {
                reason: "根节点或目录节点不能直接包含空路径文件".to_string(),
            });
        }
        let component = std::str::from_utf8(key).map_err(|_| Error::NonUtf8 {
            context: "info.file tree".to_string(),
        })?;
        let mut path = prefix.to_vec();
        path.push(component.to_string());
        let full_path = path.join("/");
        validate_component(component, &full_path)?;
        let child = value.as_dict().ok_or_else(|| Error::InvalidFileTree {
            reason: "文件或目录节点必须是字典".to_string(),
        })?;
        if let Some((_, props_node)) = child.iter().find(|(k, _)| k.is_empty()) {
            if child.len() != 1 {
                return Err(Error::InvalidFileTree {
                    reason: format!("文件节点 {full_path} 不能包含其他条目"),
                });
            }
            let props = props_node.as_dict().ok_or_else(|| Error::InvalidFileTree {
                reason: format!("文件 {full_path} 的属性必须是字典"),
            })?;
            let length_raw = props
                .iter()
                .find(|(k, _)| k.as_slice() == b"length")
                .and_then(|(_, value)| value.as_integer())
                .ok_or_else(|| Error::InvalidFileTree {
                    reason: format!("文件 {full_path} 缺少 length 或不是整数"),
                })?;
            if length_raw < 0 {
                return Err(Error::InvalidFileTree {
                    reason: format!("文件 {full_path} 的 length 为负"),
                });
            }
            let length = length_raw as u64;
            let root_node = props.iter().find(|(k, _)| k.as_slice() == b"pieces root");
            let root = match (length, root_node) {
                (0, None) => None,
                (0, Some(_)) => {
                    return Err(Error::InvalidFileTree {
                        reason: format!("零长度文件 {full_path} 不能有 pieces root"),
                    });
                }
                (_, None) => {
                    return Err(Error::InvalidFileTree {
                        reason: format!("非空文件 {full_path} 缺少 pieces root"),
                    });
                }
                (_, Some((_, node))) => {
                    let bytes = node.as_bytes().ok_or_else(|| Error::InvalidFileTree {
                        reason: format!("文件 {full_path} 的 pieces root 必须是字节串"),
                    })?;
                    let hash: [u8; 32] = bytes.try_into().map_err(|_| Error::InvalidFileTree {
                        reason: format!("文件 {full_path} 的 pieces root 长度必须为 32 字节"),
                    })?;
                    Some(hash)
                }
            };
            if !seen.insert(full_path.to_lowercase()) {
                return Err(Error::DuplicatePath { path: full_path });
            }
            files.push(V2FileEntry { path, length, root });
        } else {
            walk_file_tree(value, &mut path, files, seen)?;
        }
    }
    Ok(())
}

/// 校验顶层 `piece layers` 并返回与 `files` 对齐的每个文件的 piece 层哈希。
///
/// - `piece layers` 必须存在且为字典（BEP 52：缺失即非法）；
/// - 零长度文件没有 `pieces root`，不需要也不允许有条目；
/// - `length <= piece_length` 的单 piece 文件没有 piece layer，其 `pieces root` 不允许出现在
///   `piece layers` 中；
/// - `length > piece_length` 的文件：对应 `pieces root` 条目必须存在，值必须是
///   `ceil(length / piece_length)` 个 32 字节哈希拼接（恰好覆盖实际数据的 piece 层，
///   不含纯填充哈希），且重建的 merkle root 必须等于 `pieces root`。
///
/// 返回的 `Vec` 与 `files` 一一对应（单 piece / 零长度文件为空 `Vec`）。
fn validate_piece_layers(
    root: &Node,
    files: &[V2FileEntry],
    piece_length: u32,
) -> Result<Vec<Vec<[u8; 32]>>, Error> {
    let node = root
        .get(b"piece layers")
        .ok_or_else(|| Error::InvalidPieceLayers {
            reason: "缺少 piece layers 字段".to_string(),
        })?;
    let entries = node.as_dict().ok_or_else(|| Error::InvalidPieceLayers {
        reason: "piece layers 必须是字典".to_string(),
    })?;
    let layer_map: HashMap<&[u8], &Node> = entries
        .iter()
        .map(|(key, value)| (key.as_slice(), value))
        .collect();
    let mut result = Vec::with_capacity(files.len());
    let mut used_roots: HashSet<[u8; 32]> = HashSet::new();
    for file in files {
        let Some(root_hash) = file.root else {
            result.push(Vec::new());
            continue;
        };
        let full_path = file.path.join("/");
        if file.length <= u64::from(piece_length) {
            if layer_map.contains_key(root_hash.as_slice()) {
                return Err(Error::InvalidPieceLayers {
                    reason: format!("单 piece 文件 {full_path} 不应有 piece layer 条目"),
                });
            }
            result.push(Vec::new());
            continue;
        }
        let expected_pieces_u64 = file.length.div_ceil(u64::from(piece_length));
        let expected_pieces =
            usize::try_from(expected_pieces_u64).map_err(|_| Error::InvalidPieceLayers {
                reason: format!("文件 {full_path} 的 piece 数量超出范围"),
            })?;
        let expected_bytes =
            expected_pieces
                .checked_mul(32)
                .ok_or_else(|| Error::InvalidPieceLayers {
                    reason: format!("文件 {full_path} 的 piece layer 长度溢出"),
                })?;
        let layer_node =
            layer_map
                .get(root_hash.as_slice())
                .ok_or_else(|| Error::InvalidPieceLayers {
                    reason: format!("缺少文件 {full_path} 的 piece layer"),
                })?;
        let bytes = layer_node
            .as_bytes()
            .ok_or_else(|| Error::InvalidPieceLayers {
                reason: format!("文件 {full_path} 的 piece layer 必须是字节串"),
            })?;
        if bytes.len() != expected_bytes {
            return Err(Error::InvalidPieceLayers {
                reason: format!(
                    "文件 {full_path} 的 piece layer 长度不符：期望 {expected_bytes} 字节，实际 {} 字节",
                    bytes.len()
                ),
            });
        }
        let mut hashes = Vec::with_capacity(expected_pieces);
        for chunk in bytes.chunks_exact(32) {
            let mut hash = [0u8; 32];
            hash.copy_from_slice(chunk);
            hashes.push(hash);
        }
        let computed_root =
            crate::v2::root_from_piece_layer(&hashes, piece_length).ok_or_else(|| {
                Error::InvalidPieceLayers {
                    reason: format!("文件 {full_path} 的 piece layer 无法重建 merkle root"),
                }
            })?;
        if computed_root != root_hash {
            return Err(Error::MerkleRootMismatch { path: full_path });
        }
        used_roots.insert(root_hash);
        result.push(hashes);
    }
    // BEP 52：piece layers 只应包含 file tree 中大于 piece_length 的文件的条目。
    for (key, _) in entries {
        let Some(root) = <[u8; 32]>::try_from(key.as_slice()).ok() else {
            return Err(Error::InvalidPieceLayers {
                reason: "piece layers 的键必须是 32 字节 pieces root".to_string(),
            });
        };
        if !used_roots.contains(&root) {
            return Err(Error::InvalidPieceLayers {
                reason: "piece layers 包含未被 file tree 引用的条目".to_string(),
            });
        }
    }
    Ok(result)
}

/// 把 file tree 文件列表与各自 piece 层哈希整理为 [`V2Meta`]（全局 piece 顺序）。
fn build_v2_meta(
    files: &[V2FileEntry],
    layers: &[Vec<[u8; 32]>],
    piece_length: u32,
    info_hash: [u8; 32],
) -> Result<V2Meta, Error> {
    let mut piece_hashes: Vec<[u8; 32]> = Vec::new();
    let mut piece_files: Vec<u32> = Vec::new();
    let mut file_first_piece: Vec<u32> = Vec::with_capacity(files.len() + 1);
    let mut file_roots: Vec<Option<[u8; 32]>> = Vec::with_capacity(files.len());
    for (file_index, file) in files.iter().enumerate() {
        let first = u32::try_from(piece_hashes.len()).map_err(|_| Error::InvalidFileTree {
            reason: "piece 数量超出 u32 范围".to_string(),
        })?;
        file_first_piece.push(first);
        file_roots.push(file.root);
        if file.length == 0 {
            continue;
        }
        let file_index_u32 = u32::try_from(file_index).map_err(|_| Error::InvalidFileTree {
            reason: "文件数量超出 u32 范围".to_string(),
        })?;
        if file.length <= u64::from(piece_length) {
            let Some(root) = file.root else {
                return Err(Error::InvalidFileTree {
                    reason: format!("非空文件 {} 缺少 pieces root", file.path.join("/")),
                });
            };
            piece_hashes.push(root);
            piece_files.push(file_index_u32);
        } else {
            let layer = layers
                .get(file_index)
                .ok_or_else(|| Error::InvalidPieceLayers {
                    reason: format!("缺少文件 {} 的 piece layer", file.path.join("/")),
                })?;
            for &hash in layer {
                piece_hashes.push(hash);
                piece_files.push(file_index_u32);
            }
        }
    }
    let end = u32::try_from(piece_hashes.len()).map_err(|_| Error::InvalidFileTree {
        reason: "piece 数量超出 u32 范围".to_string(),
    })?;
    file_first_piece.push(end);
    Ok(V2Meta {
        info_hash,
        piece_hashes,
        piece_files,
        file_first_piece,
        file_roots,
    })
}

/// 校验 hybrid 的 v1 文件列表与 v2 file tree 一致：
/// 真实文件（排除 BEP 47 padding 文件）的数量、路径、长度与顺序相同；
/// 每个真实文件在 v1 数据流中的起始偏移对齐到 piece 边界且对应 v2 的首个 piece 下标；
/// 两种格式的 piece 总数相同。
fn validate_hybrid_layout(
    v1_files: &[FileEntry],
    v2_files: &[V2FileEntry],
    v2: &V2Meta,
    piece_length: u32,
    v1_piece_count: u32,
) -> Result<(), Error> {
    if v1_files.len() != v2_files.len() {
        return Err(Error::HybridMismatch {
            reason: "文件数量不一致",
        });
    }
    if v2.piece_hashes.len() != v1_piece_count as usize {
        return Err(Error::HybridMismatch {
            reason: "piece 数量不一致",
        });
    }
    let piece_length_u64 = u64::from(piece_length);
    for (index, (v1, v2_file)) in v1_files.iter().zip(v2_files.iter()).enumerate() {
        if v1.path != v2_file.path || v1.length != v2_file.length {
            return Err(Error::HybridMismatch {
                reason: "文件名或长度不一致",
            });
        }
        let Some(&expected_first_piece) = v2.file_first_piece.get(index) else {
            return Err(Error::HybridMismatch {
                reason: "piece 映射不一致",
            });
        };
        if v1.offset % piece_length_u64 != 0
            || v1.offset / piece_length_u64 != u64::from(expected_first_piece)
        {
            return Err(Error::HybridMismatch {
                reason: "piece 对齐不一致",
            });
        }
    }
    Ok(())
}

/// 解析并校验 `info.name`：必须是合法 UTF-8、非空，且作为单个路径组件安全。
fn parse_name(info: &Node) -> Result<String, Error> {
    let bytes = info
        .get(b"name")
        .and_then(Node::as_bytes)
        .ok_or(Error::InvalidName {
            reason: "缺少 name 或不是字节串",
        })?;
    let name = std::str::from_utf8(bytes).map_err(|_| Error::NonUtf8 {
        context: "info.name".to_string(),
    })?;
    if name.is_empty() {
        return Err(Error::InvalidName {
            reason: "name 为空",
        });
    }
    // 单文件的 name 是文件名，多文件的 name 是根目录名，两者都按同一组件规则校验。
    validate_component(name, name)?;
    Ok(name.to_string())
}

/// 解析并校验 `info["piece length"]`：正整数且不超过 [`MAX_PIECE_LENGTH`]。
fn parse_piece_length(info: &Node) -> Result<u32, Error> {
    let value =
        info.get(b"piece length")
            .and_then(Node::as_integer)
            .ok_or(Error::InvalidPieceLength {
                reason: "缺少 piece length 或不是整数",
            })?;
    if value <= 0 {
        return Err(Error::InvalidPieceLength {
            reason: "piece length 必须为正整数",
        });
    }
    let value = value as u64;
    if value > MAX_PIECE_LENGTH {
        return Err(Error::InvalidPieceLength {
            reason: "piece length 超过上限 256 MiB",
        });
    }
    u32::try_from(value).map_err(|_| Error::InvalidPieceLength {
        reason: "piece length 超出 u32 范围",
    })
}

/// 解析 `info.pieces`：非空字节串，长度为 20 的倍数，按 20 字节切分为 piece 哈希。
fn parse_pieces(info: &Node) -> Result<(Vec<[u8; 20]>, u32), Error> {
    let bytes = info
        .get(b"pieces")
        .and_then(Node::as_bytes)
        .ok_or(Error::InvalidPieces {
            reason: "缺少 pieces 或不是字节串",
        })?;
    if bytes.is_empty() {
        return Err(Error::InvalidPieces {
            reason: "pieces 为空",
        });
    }
    if bytes.len() % 20 != 0 {
        return Err(Error::InvalidPieces {
            reason: "pieces 长度不是 20 的倍数",
        });
    }
    let hashes: Vec<[u8; 20]> = bytes
        .chunks_exact(20)
        .map(|chunk| {
            let mut hash = [0u8; 20];
            hash.copy_from_slice(chunk);
            hash
        })
        .collect();
    let count = u32::try_from(hashes.len()).map_err(|_| Error::InvalidPieces {
        reason: "piece 数量超出 u32 范围",
    })?;
    Ok((hashes, count))
}

/// 解析并校验单文件 / 多文件布局，返回 `(is_single_file, files, total_length)`。
///
/// `length` 与 `files` 必须恰好存在其一（互斥）。多文件逐项读取 `length` 与 `path`，
/// 校验路径安全与大小写不敏感查重，并按顺序累计全局偏移。
fn parse_layout(info: &Node, name: &str) -> Result<(bool, Vec<FileEntry>, u64), Error> {
    match (info.get(b"length"), info.get(b"files")) {
        (Some(_), Some(_)) => Err(Error::InvalidLayout {
            reason: "length 与 files 同时存在",
        }),
        (None, None) => Err(Error::InvalidLayout {
            reason: "缺少 length 或 files",
        }),
        (Some(length_node), None) => {
            let raw = length_node.as_integer().ok_or(Error::InvalidLayout {
                reason: "length 不是整数",
            })?;
            if raw < 0 {
                return Err(Error::InvalidLayout {
                    reason: "length 为负",
                });
            }
            let length = raw as u64;
            let files = vec![FileEntry {
                path: vec![name.to_string()],
                length,
                offset: 0,
            }];
            Ok((true, files, length))
        }
        (None, Some(files_node)) => {
            let list = files_node.as_list().ok_or(Error::InvalidLayout {
                reason: "files 不是列表",
            })?;
            if list.is_empty() {
                return Err(Error::InvalidLayout {
                    reason: "files 为空",
                });
            }
            let mut files = Vec::with_capacity(list.len());
            let mut offset: u64 = 0;
            let mut seen_paths: HashSet<String> = HashSet::new();
            for (index, item) in list.iter().enumerate() {
                if item.as_dict().is_none() {
                    return Err(Error::InvalidLayout {
                        reason: "文件项不是字典",
                    });
                }
                // BEP 47 padding 文件：attr 含 'p'。它的字节计入数据流（piece 校验时为全 0），
                // 但不会写盘、也不进入 files（M23 hybrid 的 v1 兼容层依赖它们对齐文件）。
                let is_padding = item
                    .get(b"attr")
                    .and_then(Node::as_bytes)
                    .is_some_and(|attr| attr.contains(&b'p'));
                let length_node = item.get(b"length").ok_or(Error::InvalidLayout {
                    reason: "文件项缺少 length",
                })?;
                let raw = length_node.as_integer().ok_or(Error::InvalidLayout {
                    reason: "文件 length 不是整数",
                })?;
                if raw < 0 {
                    return Err(Error::InvalidLayout {
                        reason: "文件 length 为负",
                    });
                }
                let length = raw as u64;

                let mut components = Vec::new();
                match item.get(b"path") {
                    None if is_padding => {
                        // BEP 47 允许将来省略 padding 文件的 path；缺失时按无路径处理。
                    }
                    None => {
                        return Err(Error::InvalidLayout {
                            reason: "文件项缺少 path",
                        });
                    }
                    Some(path_node) => {
                        let path_list = path_node.as_list().ok_or(Error::InvalidLayout {
                            reason: "文件 path 不是列表",
                        })?;
                        if path_list.is_empty() && !is_padding {
                            return Err(Error::InvalidLayout {
                                reason: "文件 path 为空",
                            });
                        }
                        components.reserve(path_list.len());
                        for (component_index, component) in path_list.iter().enumerate() {
                            let component_bytes =
                                component.as_bytes().ok_or(Error::InvalidLayout {
                                    reason: "path 组件不是字节串",
                                })?;
                            let component_str =
                                std::str::from_utf8(component_bytes).map_err(|_| {
                                    Error::NonUtf8 {
                                        context: format!(
                                            "info.files[{index}].path[{component_index}]"
                                        ),
                                    }
                                })?;
                            components.push(component_str.to_string());
                        }
                    }
                }
                let full_path = components.join("/");
                if !components.is_empty() {
                    for component in &components {
                        validate_component(component, &full_path)?;
                    }
                }
                if !is_padding {
                    // 完整路径大小写不敏感查重（Windows 文件系统语义）。
                    // padding 文件不写盘，允许同名（BEP 47 约定路径 [".pad", "<length>"]）。
                    if !seen_paths.insert(full_path.to_lowercase()) {
                        return Err(Error::DuplicatePath { path: full_path });
                    }
                    files.push(FileEntry {
                        path: components,
                        length,
                        offset,
                    });
                }
                offset = offset.checked_add(length).ok_or(Error::InvalidLayout {
                    reason: "文件总长度溢出 u64",
                })?;
            }
            if files.is_empty() {
                return Err(Error::InvalidLayout {
                    reason: "files 中没有真实文件",
                });
            }
            Ok((false, files, offset))
        }
    }
}

/// 解析 tracker：返回（展平去重的列表，BEP 12 保留层级的 `tracker_tiers`）。
///
/// 展平列表保持原顺序（`announce` 在前，随后是 `announce-list`）；层级结构外层按尝试顺序，
/// 内层为同层列表，同一 URL 只保留首次出现的层；`announce` 总在第一层最前（M16）。
fn parse_trackers(root: &Node) -> Result<(Vec<String>, Vec<Vec<String>>), Error> {
    let mut trackers: Vec<String> = Vec::new();
    let mut tiers: Vec<Vec<String>> = Vec::new();
    let mut seen_in_tiers: HashSet<String> = HashSet::new();
    let mut announce: Option<String> = None;
    if let Some(node) = root.get(b"announce") {
        let url = tracker_string(node)?;
        announce = Some(url.to_string());
        push_unique(&mut trackers, url);
    }
    if let Some(node) = root.get(b"announce-list") {
        let list = node.as_list().ok_or(Error::InvalidTracker {
            reason: "announce-list 必须是列表",
        })?;
        for tier_node in list {
            let tier = tier_node.as_list().ok_or(Error::InvalidTracker {
                reason: "announce-list 的每一项必须是列表",
            })?;
            let mut tier_urls = Vec::new();
            for item in tier {
                let url = tracker_string(item)?;
                push_unique(&mut trackers, url);
                if seen_in_tiers.insert(url.to_string()) {
                    tier_urls.push(url.to_string());
                }
            }
            if !tier_urls.is_empty() {
                tiers.push(tier_urls);
            }
        }
    }
    // `announce` 作为第一层的第一项（若已在其它层则移到第一层最前）。
    if let Some(announce) = announce {
        for tier in &mut tiers {
            tier.retain(|url| *url != announce);
        }
        tiers.retain(|tier| !tier.is_empty());
        if let Some(first) = tiers.first_mut() {
            first.insert(0, announce);
        } else {
            tiers.push(vec![announce]);
        }
    }
    Ok((trackers, tiers))
}

/// 解析 `url-list`（BEP 19 web seed，M21）：支持单个字节串或字节串列表；校验非空与 UTF-8。
fn parse_url_list(root: &Node) -> Result<Vec<String>, Error> {
    let Some(node) = root.get(b"url-list") else {
        return Ok(Vec::new());
    };
    if let Some(bytes) = node.as_bytes() {
        return Ok(vec![url_list_string(bytes)?]);
    }
    let Some(list) = node.as_list() else {
        return Err(Error::InvalidUrlList {
            reason: "url-list 必须是字节串或列表",
        });
    };
    let mut urls = Vec::with_capacity(list.len());
    for item in list {
        let bytes = item.as_bytes().ok_or(Error::InvalidUrlList {
            reason: "url-list 的每一项必须是字节串",
        })?;
        urls.push(url_list_string(bytes)?);
    }
    Ok(urls)
}

/// 校验单个 web seed URL 字节串：非空且合法 UTF-8。
fn url_list_string(bytes: &[u8]) -> Result<String, Error> {
    let text = std::str::from_utf8(bytes).map_err(|_| Error::InvalidUrlList {
        reason: "url-list 不是合法 UTF-8",
    })?;
    if text.is_empty() {
        return Err(Error::InvalidUrlList {
            reason: "url-list 不能为空",
        });
    }
    Ok(text.to_string())
}

/// 校验单个 tracker 节点：必须是合法 UTF-8 的非空字节串。
fn tracker_string(node: &Node) -> Result<&str, Error> {
    let bytes = node.as_bytes().ok_or(Error::InvalidTracker {
        reason: "tracker 必须是字节串",
    })?;
    let text = std::str::from_utf8(bytes).map_err(|_| Error::InvalidTracker {
        reason: "tracker 不是合法 UTF-8",
    })?;
    if text.is_empty() {
        return Err(Error::InvalidTracker {
            reason: "tracker 不能为空",
        });
    }
    Ok(text)
}

/// 若 `url` 尚未出现过，则追加到 `trackers` 末尾（保留首次出现顺序）。
fn push_unique(trackers: &mut Vec<String>, url: &str) {
    if !trackers.iter().any(|existing| existing == url) {
        trackers.push(url.to_string());
    }
}

/// 校验单个路径组件是否可安全用作本地文件名（Unix + Windows 规则，`docs/plan.md` §3.7）。
///
/// 规则：非空；不是 `.` / `..`；不含 `/`、`\`、NUL；不含 Windows 禁用字符 `<>:"|?*`；
/// 不以空格或点结尾；不是 Windows 保留设备名（忽略大小写，带扩展名也算）。
/// `full_path` 仅用于错误信息中的完整路径展示。
fn validate_component(component: &str, full_path: &str) -> Result<(), Error> {
    let reason = if component.is_empty() {
        Some("路径组件为空")
    } else if component == "." || component == ".." {
        Some("路径组件不能是 . 或 ..")
    } else if component.contains('/') || component.contains('\\') {
        Some("路径组件含路径分隔符")
    } else if component.contains('\0') {
        Some("路径组件含 NUL 字符")
    } else if component
        .chars()
        .any(|c| matches!(c, '<' | '>' | ':' | '"' | '|' | '?' | '*'))
    {
        Some("路径组件含 Windows 禁用字符")
    } else if component.ends_with(' ') || component.ends_with('.') {
        Some("路径组件以空格或点结尾")
    } else if is_reserved_device_name(component) {
        Some("路径组件是 Windows 保留设备名")
    } else {
        None
    };
    match reason {
        Some(reason) => Err(Error::UnsafePath {
            path: full_path.to_string(),
            reason,
        }),
        None => Ok(()),
    }
}

/// 判断组件是否为 Windows 保留设备名（CON、PRN、AUX、NUL、COM1–9、LPT1–9）。
///
/// 忽略大小写；只看第一个 `.` 之前的部分，因此 `CON.txt`、`nul.tar.gz` 也算保留名。
fn is_reserved_device_name(component: &str) -> bool {
    let stem = component.split('.').next().unwrap_or(component);
    let upper = stem.to_ascii_uppercase();
    if matches!(upper.as_str(), "CON" | "PRN" | "AUX" | "NUL") {
        return true;
    }
    let bytes = upper.as_bytes();
    bytes.len() == 4
        && (bytes.starts_with(b"COM") || bytes.starts_with(b"LPT"))
        && matches!(bytes[3], b'1'..=b'9')
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Error as CoreError;
    use crate::bencode::Value;
    use sha1::{Digest, Sha1};

    const SINGLE_ONE_PIECE_BYTES: &[u8] =
        include_bytes!("../../../fixtures/single-one-piece.torrent");
    const SINGLE_EXACT_BYTES: &[u8] = include_bytes!("../../../fixtures/single-exact.torrent");
    const MULTI_MIXED_BYTES: &[u8] = include_bytes!("../../../fixtures/multi-mixed.torrent");

    /// 断言 `from_bytes` 返回元数据层面的错误，并取出该错误。
    fn expect_err(bytes: &[u8]) -> Error {
        match from_bytes(bytes) {
            Err(CoreError::Metainfo(err)) => err,
            other => panic!("期望 Metainfo 错误，实际：{other:?}"),
        }
    }

    /// 构造单文件 info 字典。
    fn single_info(name: &str, length: i64, piece_length: i64, piece_count: usize) -> Node {
        Node::dict(vec![
            ("length", Node::integer(length)),
            ("name", Node::bytes(name)),
            ("piece length", Node::integer(piece_length)),
            ("pieces", Node::bytes(vec![0u8; 20 * piece_count])),
        ])
    }

    /// 构造多文件 info 字典；`files` 为 `(length, path 组件)` 列表。
    fn multi_info(
        name: &str,
        files: Vec<(i64, Vec<&str>)>,
        piece_length: i64,
        piece_count: usize,
    ) -> Node {
        let file_nodes = files
            .into_iter()
            .map(|(length, path)| {
                Node::dict(vec![
                    ("length", Node::integer(length)),
                    (
                        "path",
                        Node::list(path.into_iter().map(Node::bytes).collect()),
                    ),
                ])
            })
            .collect();
        Node::dict(vec![
            ("files", Node::list(file_nodes)),
            ("name", Node::bytes(name)),
            ("piece length", Node::integer(piece_length)),
            ("pieces", Node::bytes(vec![0u8; 20 * piece_count])),
        ])
    }

    /// 把 info 包成带 announce 的顶层 torrent 字节。
    fn torrent(info: Node) -> Vec<u8> {
        Node::dict(vec![
            ("announce", Node::bytes("http://tracker.invalid/announce")),
            ("info", info),
        ])
        .encode()
    }

    /// 在字典节点中替换或删除一个 key，返回新节点（用于从合法样例派生畸形样例）。
    fn set_key(node: Node, key: &str, value: Option<Node>) -> Node {
        let Value::Dict(mut entries) = node.value else {
            panic!("测试辅助函数 set_key 只能用于字典节点");
        };
        entries.retain(|(k, _)| k.as_slice() != key.as_bytes());
        if let Some(value) = value {
            entries.push((key.as_bytes().to_vec(), value));
        }
        Node {
            value: Value::Dict(entries),
            span: node.span,
        }
    }

    // ---------- 夹具期望值 ----------

    #[test]
    fn fixture_single_one_piece() {
        let m = from_bytes(SINGLE_ONE_PIECE_BYTES).expect("单 piece 夹具应解析成功");
        assert_eq!(
            hex::encode(m.info_hash),
            "1ac5c18b7e7f335d65230283fa7182f8fe1ceba0"
        );
        assert_eq!(m.name, "hello.bin");
        assert!(m.is_single_file);
        assert_eq!(m.total_length, 1000);
        assert_eq!(m.piece_length, 16384);
        assert_eq!(m.piece_count, 1);
        assert_eq!(m.piece_hashes.len(), 1);
        assert!(!m.private);
        assert_eq!(
            m.trackers,
            vec!["http://tracker.invalid/announce".to_string()]
        );
        assert_eq!(
            m.files,
            vec![FileEntry {
                path: vec!["hello.bin".to_string()],
                length: 1000,
                offset: 0,
            }]
        );
        assert_eq!(
            m.segments_for_piece(0),
            vec![Segment {
                file_index: 0,
                file_offset: 0,
                piece_offset: 0,
                len: 1000,
            }]
        );
        assert!(m.segments_for_piece(1).is_empty());
    }

    #[test]
    fn fixture_single_exact() {
        let m = from_bytes(SINGLE_EXACT_BYTES).expect("single-exact 夹具应解析成功");
        assert_eq!(
            hex::encode(m.info_hash),
            "e7d445c641467485a109bfaa0cfca4e49c2aeecc"
        );
        assert_eq!(m.name, "exact.bin");
        assert!(m.is_single_file);
        assert_eq!(m.total_length, 32768);
        assert_eq!(m.piece_length, 16384);
        assert_eq!(m.piece_count, 2);
        assert_eq!(m.piece_hashes.len(), 2);
        assert_eq!(
            m.files,
            vec![FileEntry {
                path: vec!["exact.bin".to_string()],
                length: 32768,
                offset: 0,
            }]
        );
        assert_eq!(
            m.segments_for_piece(0),
            vec![Segment {
                file_index: 0,
                file_offset: 0,
                piece_offset: 0,
                len: 16384,
            }]
        );
        assert_eq!(
            m.segments_for_piece(1),
            vec![Segment {
                file_index: 0,
                file_offset: 16384,
                piece_offset: 0,
                len: 16384,
            }]
        );
        assert!(m.segments_for_piece(2).is_empty());
    }

    #[test]
    fn fixture_multi_mixed() {
        let m = from_bytes(MULTI_MIXED_BYTES).expect("multi-mixed 夹具应解析成功");
        assert_eq!(
            hex::encode(m.info_hash),
            "ebb52f02007b82724de5afe975c60a8974a29750"
        );
        assert_eq!(m.name, "multi-mixed");
        assert!(!m.is_single_file);
        assert_eq!(m.total_length, 25000);
        assert_eq!(m.piece_length, 16384);
        assert_eq!(m.piece_count, 2);
        assert_eq!(m.piece_hashes.len(), 2);
        assert!(!m.private);
        assert_eq!(
            m.trackers,
            vec!["http://tracker.invalid/announce".to_string()]
        );
        assert_eq!(
            m.files,
            vec![
                FileEntry {
                    path: vec!["a.txt".to_string()],
                    length: 20000,
                    offset: 0,
                },
                FileEntry {
                    path: vec!["sub".to_string(), "b.bin".to_string()],
                    length: 5000,
                    offset: 20000,
                },
                FileEntry {
                    path: vec!["empty.txt".to_string()],
                    length: 0,
                    offset: 25000,
                },
            ]
        );
        // piece 0 完全落在 a.txt 内。
        assert_eq!(
            m.segments_for_piece(0),
            vec![Segment {
                file_index: 0,
                file_offset: 0,
                piece_offset: 0,
                len: 16384,
            }]
        );
        // piece 1 跨 a.txt 与 sub/b.bin，empty.txt 长度为 0 不产生分段。
        assert_eq!(
            m.segments_for_piece(1),
            vec![
                Segment {
                    file_index: 0,
                    file_offset: 16384,
                    piece_offset: 0,
                    len: 3616,
                },
                Segment {
                    file_index: 1,
                    file_offset: 0,
                    piece_offset: 3616,
                    len: 5000,
                },
            ]
        );
        assert!(m.segments_for_piece(2).is_empty());
    }

    // ---------- info_hash ----------

    #[test]
    fn info_hash_is_sha1_of_info_raw_bytes() {
        let m = from_bytes(SINGLE_EXACT_BYTES).expect("夹具应解析成功");
        let root = bencode::parse(SINGLE_EXACT_BYTES).expect("夹具应可 bencode 解析");
        let raw_info = root
            .get(b"info")
            .and_then(|node| node.raw(SINGLE_EXACT_BYTES))
            .expect("应有 info 原始字节");
        let expected: [u8; 20] = Sha1::digest(raw_info).into();
        assert_eq!(m.info_hash, expected);
    }

    #[test]
    fn info_hash_depends_only_on_info_bytes() {
        let baseline = from_bytes(SINGLE_EXACT_BYTES).expect("夹具应解析成功");
        let root = bencode::parse(SINGLE_EXACT_BYTES).expect("夹具应可 bencode 解析");

        // 只改 info 之外的字段（announce）：info 原始字节不变 → info_hash 不变。
        let replaced = set_key(
            root.clone(),
            "announce",
            Some(Node::bytes("http://other.invalid/announce")),
        );
        let changed = from_bytes(&replaced.encode()).expect("应解析成功");
        assert_eq!(changed.info_hash, baseline.info_hash);
        assert_eq!(
            changed.trackers,
            vec!["http://other.invalid/announce".to_string()]
        );

        // 改 info 内部字段（name）→ info 原始字节改变 → info_hash 改变。
        let info = root.get(b"info").expect("应有 info").clone();
        let modified_info = set_key(info, "name", Some(Node::bytes("other.bin")));
        let modified = set_key(root, "info", Some(modified_info));
        let changed = from_bytes(&modified.encode()).expect("应解析成功");
        assert_ne!(changed.info_hash, baseline.info_hash);
        assert_eq!(changed.name, "other.bin");
    }

    #[test]
    fn from_info_bytes_wraps_raw_info_and_keeps_info_hash() {
        use crate::bencode::Node;
        let info = Node::dict(vec![
            ("length", Node::integer(1000)),
            ("name", Node::bytes("magnet.bin")),
            ("piece length", Node::integer(16384)),
            ("pieces", Node::bytes(vec![0xAB; 20])),
        ]);
        let info_bytes = info.encode();
        let expected_hash: [u8; 20] = Sha1::digest(&info_bytes).into();
        let trackers = vec![
            "http://a.invalid/announce".to_string(),
            "udp://b.invalid:6969".to_string(),
        ];
        let meta = from_info_bytes(&info_bytes, &trackers).expect("应解析成功");
        assert_eq!(meta.info_hash, expected_hash);
        assert_eq!(meta.name, "magnet.bin");
        assert_eq!(meta.total_length, 1000);
        assert_eq!(meta.piece_count, 1);
        assert!(meta.is_single_file);
        assert_eq!(meta.trackers, trackers);

        // 无 tracker 也可以。
        let meta = from_info_bytes(&info_bytes, &[]).expect("应解析成功");
        assert!(meta.trackers.is_empty());

        // 非法 info 字节被拒绝（校验规则复用 from_bytes）。
        assert!(from_info_bytes(b"i1e", &[]).is_err());
        assert!(from_info_bytes(&info_bytes, &["".to_string()]).is_err());
    }

    // ---------- 顶层与 info ----------

    #[test]
    fn top_level_must_be_dict() {
        assert_eq!(expect_err(b"i1e"), Error::TopLevelNotDict);
        assert_eq!(expect_err(b"le"), Error::TopLevelNotDict);
        assert_eq!(expect_err(b"1:a"), Error::TopLevelNotDict);
    }

    #[test]
    fn missing_or_non_dict_info() {
        let no_info = Node::dict(vec![("announce", Node::bytes("http://t.invalid/a"))]).encode();
        assert_eq!(expect_err(&no_info), Error::MissingInfo);

        let info_integer = Node::dict(vec![("info", Node::integer(1))]).encode();
        assert_eq!(expect_err(&info_integer), Error::InfoNotDict);

        let info_list = Node::dict(vec![("info", Node::list(vec![]))]).encode();
        assert_eq!(expect_err(&info_list), Error::InfoNotDict);
    }

    #[test]
    fn bencode_errors_are_propagated() {
        // 截断的输入在解析阶段失败，应映射为 Bencode 错误而不是 panic。
        match from_bytes(b"d4:info") {
            Err(CoreError::Bencode(_)) => {}
            other => panic!("期望 Bencode 错误，实际：{other:?}"),
        }
        // 尾随字节。
        match from_bytes(b"de1:x") {
            Err(CoreError::Bencode(_)) => {}
            other => panic!("期望 Bencode 错误，实际：{other:?}"),
        }
    }

    // ---------- 字段校验 ----------

    #[test]
    fn name_invalid_cases() {
        assert!(from_bytes(&torrent(single_info("a.bin", 1000, 16384, 1))).is_ok());

        let missing = set_key(single_info("a.bin", 1000, 16384, 1), "name", None);
        assert_eq!(
            expect_err(&torrent(missing)),
            Error::InvalidName {
                reason: "缺少 name 或不是字节串"
            }
        );

        let empty = set_key(
            single_info("a.bin", 1000, 16384, 1),
            "name",
            Some(Node::bytes("")),
        );
        assert_eq!(
            expect_err(&torrent(empty)),
            Error::InvalidName {
                reason: "name 为空"
            }
        );

        let wrong_type = set_key(
            single_info("a.bin", 1000, 16384, 1),
            "name",
            Some(Node::integer(1)),
        );
        assert_eq!(
            expect_err(&torrent(wrong_type)),
            Error::InvalidName {
                reason: "缺少 name 或不是字节串"
            }
        );

        let not_utf8 = set_key(
            single_info("a.bin", 1000, 16384, 1),
            "name",
            Some(Node::bytes(vec![0xff, 0xfe])),
        );
        assert_eq!(
            expect_err(&torrent(not_utf8)),
            Error::NonUtf8 {
                context: "info.name".to_string()
            }
        );
    }

    #[test]
    fn piece_length_invalid_cases() {
        assert!(from_bytes(&torrent(single_info("a.bin", 1000, 16384, 1))).is_ok());

        let missing = set_key(single_info("a.bin", 1000, 16384, 1), "piece length", None);
        assert!(matches!(
            expect_err(&torrent(missing)),
            Error::InvalidPieceLength { .. }
        ));

        for value in [Node::integer(0), Node::integer(-1), Node::bytes("16384")] {
            let info = set_key(
                single_info("a.bin", 1000, 16384, 1),
                "piece length",
                Some(value),
            );
            assert!(
                matches!(expect_err(&torrent(info)), Error::InvalidPieceLength { .. }),
                "应拒绝非法 piece length"
            );
        }

        // 上限 + 1 被拒绝。
        let too_big = set_key(
            single_info("a.bin", 1000, 16384, 1),
            "piece length",
            Some(Node::integer(MAX_PIECE_LENGTH as i64 + 1)),
        );
        assert!(matches!(
            expect_err(&torrent(too_big)),
            Error::InvalidPieceLength { .. }
        ));

        // 恰好等于上限是合法边界。
        let at_max = single_info("a.bin", 1000, MAX_PIECE_LENGTH as i64, 1);
        let m = from_bytes(&torrent(at_max)).expect("piece length 等于上限应合法");
        assert_eq!(u64::from(m.piece_length), MAX_PIECE_LENGTH);
    }

    #[test]
    fn pieces_invalid_cases() {
        assert!(from_bytes(&torrent(single_info("a.bin", 1000, 16384, 1))).is_ok());

        let missing = set_key(single_info("a.bin", 1000, 16384, 1), "pieces", None);
        assert!(matches!(
            expect_err(&torrent(missing)),
            Error::InvalidPieces { .. }
        ));

        for value in [
            Node::bytes(Vec::new()),
            Node::bytes(vec![0u8; 19]),
            Node::bytes(vec![0u8; 21]),
            Node::integer(1),
        ] {
            let info = set_key(single_info("a.bin", 1000, 16384, 1), "pieces", Some(value));
            assert!(
                matches!(expect_err(&torrent(info)), Error::InvalidPieces { .. }),
                "应拒绝非法 pieces"
            );
        }
    }

    #[test]
    fn layout_requires_exactly_one_of_length_and_files() {
        // 同时存在 length 与 files。
        let files = Node::list(vec![Node::dict(vec![
            ("length", Node::integer(1000)),
            ("path", Node::list(vec![Node::bytes("a.bin")])),
        ])]);
        let both = set_key(single_info("a.bin", 1000, 16384, 1), "files", Some(files));
        assert!(matches!(
            expect_err(&torrent(both)),
            Error::InvalidLayout { .. }
        ));

        // 两者都不存在。
        let neither = set_key(single_info("a.bin", 1000, 16384, 1), "length", None);
        assert!(matches!(
            expect_err(&torrent(neither)),
            Error::InvalidLayout { .. }
        ));
    }

    #[test]
    fn single_file_length_invalid_cases() {
        for value in [Node::integer(-1), Node::bytes("1000")] {
            let info = set_key(single_info("a.bin", 1000, 16384, 1), "length", Some(value));
            assert!(matches!(
                expect_err(&torrent(info)),
                Error::InvalidLayout { .. }
            ));
        }
    }

    #[test]
    fn multi_file_layout_invalid_cases() {
        assert!(
            from_bytes(&torrent(multi_info(
                "multi",
                vec![(1000, vec!["a.txt"])],
                16384,
                1
            )))
            .is_ok()
        );

        // files 为空列表。
        let empty = set_key(
            multi_info("multi", vec![(1000, vec!["a.txt"])], 16384, 1),
            "files",
            Some(Node::list(vec![])),
        );
        assert!(matches!(
            expect_err(&torrent(empty)),
            Error::InvalidLayout { .. }
        ));

        // 文件项缺 length。
        let missing_length = set_key(
            multi_info("multi", vec![(1000, vec!["a.txt"])], 16384, 1),
            "files",
            Some(Node::list(vec![Node::dict(vec![(
                "path",
                Node::list(vec![Node::bytes("a.txt")]),
            )])])),
        );
        assert!(matches!(
            expect_err(&torrent(missing_length)),
            Error::InvalidLayout { .. }
        ));

        // 文件项缺 path。
        let missing_path = set_key(
            multi_info("multi", vec![(1000, vec!["a.txt"])], 16384, 1),
            "files",
            Some(Node::list(vec![Node::dict(vec![(
                "length",
                Node::integer(1000),
            )])])),
        );
        assert!(matches!(
            expect_err(&torrent(missing_path)),
            Error::InvalidLayout { .. }
        ));

        // path 为空列表。
        let empty_path = set_key(
            multi_info("multi", vec![(1000, vec!["a.txt"])], 16384, 1),
            "files",
            Some(Node::list(vec![Node::dict(vec![
                ("length", Node::integer(1000)),
                ("path", Node::list(vec![])),
            ])])),
        );
        assert!(matches!(
            expect_err(&torrent(empty_path)),
            Error::InvalidLayout { .. }
        ));

        // path 组件不是字节串。
        let bad_component = set_key(
            multi_info("multi", vec![(1000, vec!["a.txt"])], 16384, 1),
            "files",
            Some(Node::list(vec![Node::dict(vec![
                ("length", Node::integer(1000)),
                ("path", Node::list(vec![Node::integer(1)])),
            ])])),
        );
        assert!(matches!(
            expect_err(&torrent(bad_component)),
            Error::InvalidLayout { .. }
        ));

        // 文件项不是字典。
        let not_dict = set_key(
            multi_info("multi", vec![(1000, vec!["a.txt"])], 16384, 1),
            "files",
            Some(Node::list(vec![Node::integer(1)])),
        );
        assert!(matches!(
            expect_err(&torrent(not_dict)),
            Error::InvalidLayout { .. }
        ));
    }

    #[test]
    fn zero_total_length_is_rejected() {
        let single_zero = single_info("empty.bin", 0, 16384, 1);
        assert_eq!(expect_err(&torrent(single_zero)), Error::ZeroLength);

        let multi_zero = multi_info(
            "multi",
            vec![(0, vec!["a.txt"]), (0, vec!["b.txt"])],
            16384,
            1,
        );
        assert_eq!(expect_err(&torrent(multi_zero)), Error::ZeroLength);
    }

    #[test]
    fn piece_count_mismatch_is_rejected() {
        // 1000 B / 16384 → 期望 1 个 piece，实际给 2 个。
        let too_many = single_info("a.bin", 1000, 16384, 2);
        assert_eq!(
            expect_err(&torrent(too_many)),
            Error::PieceCountMismatch {
                expected: 1,
                actual: 2
            }
        );

        // 32768 B / 16384 → 期望 2 个，实际只给 1 个。
        let too_few = single_info("a.bin", 32768, 16384, 1);
        assert_eq!(
            expect_err(&torrent(too_few)),
            Error::PieceCountMismatch {
                expected: 2,
                actual: 1
            }
        );
    }

    #[test]
    fn total_length_overflow_is_rejected() {
        // 3 × i64::MAX 超出 u64 范围。
        let big_file = |name: &str| {
            Node::dict(vec![
                ("length", Node::integer(i64::MAX)),
                ("path", Node::list(vec![Node::bytes(name)])),
            ])
        };
        let info = Node::dict(vec![
            (
                "files",
                Node::list(vec![big_file("a"), big_file("b"), big_file("c")]),
            ),
            ("name", Node::bytes("multi")),
            ("piece length", Node::integer(16384)),
            ("pieces", Node::bytes(vec![0u8; 20])),
        ]);
        assert!(matches!(
            expect_err(&torrent(info)),
            Error::InvalidLayout { .. }
        ));
    }

    // ---------- 路径安全 ----------

    #[test]
    fn path_safety_table_for_single_file_name() {
        let valid = [
            "normal.txt",
            "中文名.bin",
            "a b.txt",
            ".hidden",
            "COM0",
            "COM10",
            "LPT0",
            "console",
            "CONSOLE",
        ];
        for name in valid {
            let bytes = torrent(single_info(name, 1000, 16384, 1));
            assert!(
                from_bytes(&bytes).is_ok(),
                "name {name:?} 应判为合法，实际：{:?}",
                from_bytes(&bytes)
            );
        }

        let invalid = [
            ".",
            "..",
            "a/b",
            "a\\b",
            "a\0b",
            "a<b",
            "a>b",
            "a:b",
            "a\"b",
            "a|b",
            "a?b",
            "a*b",
            "trailing ",
            "trailing.",
            "CON",
            "con",
            "CON.txt",
            "CON.tar.gz",
            "NUL",
            "PRN",
            "AUX",
            "COM1",
            "COM9",
            "LPT1",
            "lpt9.txt",
        ];
        for name in invalid {
            let bytes = torrent(single_info(name, 1000, 16384, 1));
            match expect_err(&bytes) {
                Error::UnsafePath { path, .. } => assert_eq!(path, name, "name {name:?}"),
                other => panic!("name {name:?} 应判为不安全路径，实际：{other:?}"),
            }
        }
    }

    #[test]
    fn path_safety_table_for_multi_file_components() {
        // 合法的嵌套路径。
        let valid = multi_info("multi", vec![(1000, vec!["sub", "normal.bin"])], 16384, 1);
        assert!(from_bytes(&torrent(valid)).is_ok());

        let invalid_components = [
            "..", ".", "a/b", "a\\b", "a\0b", "bad:name", "trail ", "NUL", "con.txt", "COM1",
        ];
        for component in invalid_components {
            let info = multi_info("multi", vec![(1000, vec!["sub", component])], 16384, 1);
            match expect_err(&torrent(info)) {
                Error::UnsafePath { path, .. } => {
                    assert_eq!(path, format!("sub/{component}"), "组件 {component:?}");
                }
                other => panic!("组件 {component:?} 应判为不安全路径，实际：{other:?}"),
            }
        }

        // 多文件的顶层 name（根目录名）同样按组件规则校验。
        let bad_root = multi_info("con", vec![(1000, vec!["a.txt"])], 16384, 1);
        assert!(matches!(
            expect_err(&torrent(bad_root)),
            Error::UnsafePath { .. }
        ));
    }

    #[test]
    fn duplicate_paths_are_case_insensitive() {
        let info = multi_info(
            "multi",
            vec![(1000, vec!["a.txt"]), (1000, vec!["A.TXT"])],
            16384,
            1,
        );
        assert_eq!(
            expect_err(&torrent(info)),
            Error::DuplicatePath {
                path: "A.TXT".to_string()
            }
        );

        let nested = multi_info(
            "multi",
            vec![(1000, vec!["sub", "x.bin"]), (1000, vec!["SUB", "X.BIN"])],
            16384,
            1,
        );
        assert_eq!(
            expect_err(&torrent(nested)),
            Error::DuplicatePath {
                path: "SUB/X.BIN".to_string()
            }
        );
    }

    // ---------- trackers ----------

    #[test]
    fn trackers_flatten_dedupe_and_preserve_order() {
        let root = Node::dict(vec![
            ("announce", Node::bytes("http://a.invalid/announce")),
            (
                "announce-list",
                Node::list(vec![
                    Node::list(vec![
                        Node::bytes("http://b.invalid/announce"),
                        Node::bytes("http://c.invalid/announce"),
                    ]),
                    Node::list(vec![
                        Node::bytes("http://a.invalid/announce"),
                        Node::bytes("http://b.invalid/announce"),
                    ]),
                ]),
            ),
            ("info", single_info("a.bin", 1000, 16384, 1)),
        ]);
        let m = from_bytes(&root.encode()).expect("应解析成功");
        assert_eq!(
            m.trackers,
            vec![
                "http://a.invalid/announce".to_string(),
                "http://b.invalid/announce".to_string(),
                "http://c.invalid/announce".to_string(),
            ]
        );
    }

    #[test]
    fn tracker_tiers_preserve_announce_list_structure() {
        let root = Node::dict(vec![
            ("announce", Node::bytes("http://a.invalid/announce")),
            (
                "announce-list",
                Node::list(vec![
                    Node::list(vec![
                        Node::bytes("http://b.invalid/announce"),
                        Node::bytes("http://c.invalid/announce"),
                    ]),
                    Node::list(vec![
                        Node::bytes("http://a.invalid/announce"),
                        Node::bytes("http://b.invalid/announce"),
                        Node::bytes("http://d.invalid/announce"),
                    ]),
                ]),
            ),
            ("info", single_info("a.bin", 1000, 16384, 1)),
        ]);
        let m = from_bytes(&root.encode()).expect("应解析成功");
        // announce 移到第一层最前；同 URL 只保留首次出现的层；空层忽略。
        assert_eq!(
            m.tracker_tiers,
            vec![
                vec![
                    "http://a.invalid/announce".to_string(),
                    "http://b.invalid/announce".to_string(),
                    "http://c.invalid/announce".to_string(),
                ],
                vec!["http://d.invalid/announce".to_string()],
            ]
        );
        let single = Node::dict(vec![
            ("announce", Node::bytes("http://x.invalid/announce")),
            ("info", single_info("a.bin", 1000, 16384, 1)),
        ]);
        assert_eq!(
            from_bytes(&single.encode()).expect("解析").tracker_tiers,
            vec![vec!["http://x.invalid/announce".to_string()]]
        );
        let none = Node::dict(vec![("info", single_info("a.bin", 1000, 16384, 1))]);
        assert!(
            from_bytes(&none.encode())
                .expect("解析")
                .tracker_tiers
                .is_empty()
        );
    }

    #[test]
    fn no_trackers_is_allowed() {
        let bytes = Node::dict(vec![("info", single_info("a.bin", 1000, 16384, 1))]).encode();
        let m = from_bytes(&bytes).expect("无 tracker 应允许");
        assert!(m.trackers.is_empty());
    }

    #[test]
    fn announce_list_without_announce_is_allowed() {
        let root = Node::dict(vec![
            (
                "announce-list",
                Node::list(vec![Node::list(vec![Node::bytes(
                    "http://b.invalid/announce",
                )])]),
            ),
            ("info", single_info("a.bin", 1000, 16384, 1)),
        ]);
        let m = from_bytes(&root.encode()).expect("仅有 announce-list 应允许");
        assert_eq!(m.trackers, vec!["http://b.invalid/announce".to_string()]);
    }

    #[test]
    fn tracker_invalid_cases() {
        let info = || single_info("a.bin", 1000, 16384, 1);
        let build = |entries: Vec<(&str, Node)>| {
            let mut all = entries;
            all.push(("info", info()));
            Node::dict(all).encode()
        };

        let cases: Vec<Vec<(&str, Node)>> = vec![
            // announce 为空字符串 / 非字节串 / 非 UTF-8。
            vec![("announce", Node::bytes(""))],
            vec![("announce", Node::integer(1))],
            vec![("announce", Node::bytes(vec![0xff]))],
            // announce-list 不是列表。
            vec![("announce-list", Node::bytes("http://x.invalid/a"))],
            // announce-list 的项不是列表。
            vec![(
                "announce-list",
                Node::list(vec![Node::bytes("http://x.invalid/a")]),
            )],
            // 内层 tracker 为空字符串 / 非字节串 / 非 UTF-8。
            vec![(
                "announce-list",
                Node::list(vec![Node::list(vec![Node::bytes("")])]),
            )],
            vec![(
                "announce-list",
                Node::list(vec![Node::list(vec![Node::integer(1)])]),
            )],
            vec![(
                "announce-list",
                Node::list(vec![Node::list(vec![Node::bytes(vec![0xff])])]),
            )],
        ];
        for entries in cases {
            let bytes = build(entries);
            assert!(
                matches!(expect_err(&bytes), Error::InvalidTracker { .. }),
                "应拒绝非法 tracker 字段"
            );
        }
    }

    // ---------- private 与键序 ----------

    #[test]
    fn private_flag_only_true_for_integer_one() {
        let cases = [
            (Some(Node::integer(1)), true),
            (Some(Node::integer(0)), false),
            (Some(Node::integer(2)), false),
            (Some(Node::bytes("1")), false),
            (None, false),
        ];
        for (value, expected) in cases {
            let info = set_key(single_info("a.bin", 1000, 16384, 1), "private", value);
            let m = from_bytes(&torrent(info)).expect("private 任意取值都应可解析");
            assert_eq!(m.private, expected);
        }
    }

    #[test]
    fn accepts_unordered_keys_and_duplicate_info_last_wins() {
        // 手工拼接：只有 info 且重复出现两次（非规范编码），后者应覆盖前者。
        let info_a = single_info("first.bin", 1000, 16384, 1).encode();
        let info_b = single_info("second.bin", 1000, 16384, 1).encode();
        let mut bytes = Vec::new();
        bytes.extend_from_slice(b"d");
        bytes.extend_from_slice(b"4:info");
        bytes.extend_from_slice(&info_a);
        bytes.extend_from_slice(b"4:info");
        bytes.extend_from_slice(&info_b);
        bytes.extend_from_slice(b"e");

        let m = from_bytes(&bytes).expect("重复 key 应后者覆盖");
        assert_eq!(m.name, "second.bin");
        let expected: [u8; 20] = Sha1::digest(&info_b).into();
        assert_eq!(m.info_hash, expected);
    }

    // ---------- segments_for_piece ----------

    #[test]
    fn segments_cover_piece_across_three_files() {
        // 三个 1000 B 文件，piece 512：共 6 个 piece（3000 / 512 向上取整）。
        let info = multi_info(
            "multi",
            vec![
                (1000, vec!["a.bin"]),
                (1000, vec!["b.bin"]),
                (1000, vec!["c.bin"]),
            ],
            512,
            6,
        );
        let m = from_bytes(&torrent(info)).expect("应解析成功");

        // piece 1 = 全局 [512, 1024)：跨文件 0 与 1。
        assert_eq!(
            m.segments_for_piece(1),
            vec![
                Segment {
                    file_index: 0,
                    file_offset: 512,
                    piece_offset: 0,
                    len: 488,
                },
                Segment {
                    file_index: 1,
                    file_offset: 0,
                    piece_offset: 488,
                    len: 24,
                },
            ]
        );
        // piece 3 = 全局 [1536, 2048)：跨文件 1 与 2。
        assert_eq!(
            m.segments_for_piece(3),
            vec![
                Segment {
                    file_index: 1,
                    file_offset: 536,
                    piece_offset: 0,
                    len: 464,
                },
                Segment {
                    file_index: 2,
                    file_offset: 0,
                    piece_offset: 464,
                    len: 48,
                },
            ]
        );

        // 每个 piece：piece_offset 从 0 连续、file_index 升序、总长等于该 piece 实际长度。
        for index in 0..m.piece_count {
            let segments = m.segments_for_piece(index);
            let mut expected_piece_offset = 0u32;
            let mut total_len = 0u64;
            let mut last_file = None;
            for segment in &segments {
                assert_eq!(segment.piece_offset, expected_piece_offset, "piece {index}");
                if let Some(previous) = last_file {
                    assert!(segment.file_index > previous, "piece {index} 文件顺序");
                }
                last_file = Some(segment.file_index);
                expected_piece_offset += segment.len;
                total_len += u64::from(segment.len);
            }
            let start = u64::from(index) * u64::from(m.piece_length);
            let expected_len = (m.total_length - start).min(u64::from(m.piece_length));
            assert_eq!(total_len, expected_len, "piece {index} 总长度");
        }
        assert!(m.segments_for_piece(m.piece_count).is_empty());
    }

    // ---------- 上限与模糊测试 ----------

    #[test]
    fn input_over_limit_is_rejected() {
        let input = vec![b'x'; MAX_TORRENT_SIZE + 1];
        match from_bytes(&input) {
            Err(CoreError::TorrentTooLarge { size, max }) => {
                assert_eq!(size, MAX_TORRENT_SIZE + 1);
                assert_eq!(max, MAX_TORRENT_SIZE);
            }
            other => panic!("期望 TorrentTooLarge，实际：{other:?}"),
        }
    }

    /// 用固定种子的 LCG 对夹具字节做随机变异并解析，验证任意输入都不 panic。
    fn mutate_and_parse(input: &[u8], seed: u64, rounds: usize) {
        let mut state = seed;
        let mut next = || {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            state
        };
        const ALPHABET: &[u8] = b"eid l0123456789:[";
        for _ in 0..rounds {
            let mut bytes = input.to_vec();
            if !bytes.is_empty() {
                let pos = (next() >> 33) as usize % bytes.len();
                match next() % 4 {
                    0 => bytes[pos] ^= (next() >> 32) as u8 | 1,
                    1 => bytes.truncate(pos),
                    2 => bytes.insert(pos, (next() >> 48) as u8),
                    _ => {
                        let alphabet_index = (next() >> 48) as usize % ALPHABET.len();
                        bytes[pos] = ALPHABET[alphabet_index];
                    }
                }
            }
            // 结果无论是 Ok 还是 Err 都可以，关键是不得 panic。
            let _ = from_bytes(&bytes);
        }
    }

    #[test]
    fn mutated_fixtures_never_panic() {
        mutate_and_parse(SINGLE_ONE_PIECE_BYTES, 0x1111, 500);
        mutate_and_parse(SINGLE_EXACT_BYTES, 0x2222, 500);
        mutate_and_parse(MULTI_MIXED_BYTES, 0x3333, 500);
    }

    #[test]
    fn piece_priority_and_needed_ignore_skipped_files() {
        // 夹具：a.txt(20000) + sub/b.bin(5000) + empty.txt(0)，piece 16384：
        // piece0 仅覆盖 a；piece1 覆盖 a 尾段 + b（跨文件边界 piece）。
        let m = from_bytes(MULTI_MIXED_BYTES).expect("夹具应可解析");
        assert_eq!(m.piece_count, 2);

        let all_normal = vec![FilePriority::Normal; m.files.len()];
        assert_eq!(
            m.piece_priorities(&all_normal),
            vec![FilePriority::Normal, FilePriority::Normal]
        );
        assert_eq!(m.needed_pieces(&all_normal).count(), 2);

        // 只选 a：piece0 与跨 a+b 的边界 piece1 都需要。
        let only_a = vec![FilePriority::Normal, FilePriority::Skip, FilePriority::Skip];
        assert_eq!(m.piece_priority(&only_a, 0), FilePriority::Normal);
        assert_eq!(m.piece_priority(&only_a, 1), FilePriority::Normal);
        let needed_a = m.needed_pieces(&only_a);
        assert!(needed_a.has(0) && needed_a.has(1));

        // 只选 b：piece0 只覆盖 Skip 的 a → 不需要；piece1 是边界 piece → 需要。
        let only_b = vec![FilePriority::Skip, FilePriority::Normal, FilePriority::Skip];
        assert_eq!(m.piece_priority(&only_b, 0), FilePriority::Skip);
        assert_eq!(m.piece_priority(&only_b, 1), FilePriority::Normal);
        let needed_b = m.needed_pieces(&only_b);
        assert!(!needed_b.has(0));
        assert!(needed_b.has(1));

        // 优先级取覆盖文件中的最高者；空文件不影响任何 piece。
        let high_b = vec![FilePriority::Skip, FilePriority::High, FilePriority::Skip];
        assert_eq!(m.piece_priority(&high_b, 1), FilePriority::High);

        // 全部 Skip：没有需要的 piece。
        let all_skip = vec![FilePriority::Skip; m.files.len()];
        assert_eq!(m.needed_pieces(&all_skip).count(), 0);
    }

    #[test]
    fn url_list_single_and_list_are_parsed() {
        let single = Node::dict(vec![
            ("info", single_info("a.bin", 1000, 16384, 1)),
            ("url-list", Node::bytes("http://seed.invalid/files/")),
        ]);
        assert_eq!(
            from_bytes(&single.encode()).expect("解析").url_list,
            vec!["http://seed.invalid/files/".to_string()]
        );
        let list = Node::dict(vec![
            ("info", single_info("a.bin", 1000, 16384, 1)),
            (
                "url-list",
                Node::list(vec![
                    Node::bytes("https://a.invalid/"),
                    Node::bytes("http://b.invalid/x/"),
                ]),
            ),
        ]);
        assert_eq!(
            from_bytes(&list.encode()).expect("解析").url_list,
            vec![
                "https://a.invalid/".to_string(),
                "http://b.invalid/x/".to_string()
            ]
        );
        let empty = Node::dict(vec![
            ("info", single_info("a.bin", 1000, 16384, 1)),
            ("url-list", Node::list(vec![Node::bytes("")])),
        ]);
        assert!(matches!(
            from_bytes(&empty.encode()),
            Err(crate::Error::Metainfo(Error::InvalidUrlList { .. }))
        ));
        let bad_type = Node::dict(vec![
            ("info", single_info("a.bin", 1000, 16384, 1)),
            ("url-list", Node::integer(1)),
        ]);
        assert!(matches!(
            from_bytes(&bad_type.encode()),
            Err(crate::Error::Metainfo(Error::InvalidUrlList { .. }))
        ));
    }

    // ---------- M23：v2 / hybrid（BEP 52） ----------

    fn v2_data(len: usize) -> Vec<u8> {
        (0..len)
            .map(|index| ((index as u64 * 31 + 7) % 256) as u8)
            .collect()
    }

    fn concat_hashes(hashes: &[[u8; 32]]) -> Vec<u8> {
        let mut out = Vec::with_capacity(hashes.len() * 32);
        for hash in hashes {
            out.extend_from_slice(hash);
        }
        out
    }

    fn v2_leaf(length: u64, root: Option<[u8; 32]>) -> Node {
        let mut props: Vec<(&str, Node)> = vec![("length", Node::integer(length as i64))];
        if let Some(root) = root {
            props.push(("pieces root", Node::bytes(root.to_vec())));
        }
        Node::dict(vec![("", Node::dict(props))])
    }

    fn v2_info(name: &str, piece_length: u32, file_tree: Node) -> Node {
        Node::dict(vec![
            ("file tree", file_tree),
            ("meta version", Node::integer(2)),
            ("name", Node::bytes(name)),
            ("piece length", Node::integer(i64::from(piece_length))),
        ])
    }

    fn v2_torrent(info: Node, layers: Vec<([u8; 32], Vec<u8>)>) -> Vec<u8> {
        let layer_entries: Vec<(Vec<u8>, Node)> = layers
            .into_iter()
            .map(|(root, bytes)| (root.to_vec(), Node::bytes(bytes)))
            .collect();
        Node::dict(vec![
            ("info", info),
            ("piece layers", Node::dict(layer_entries)),
        ])
        .encode()
    }

    /// 单文件 v2 torrent 与其 info 原始字节。
    fn single_v2_torrent(name: &str, data: &[u8], piece_length: u32) -> (Vec<u8>, Vec<u8>) {
        let root = crate::v2::file_root(data).expect("非空数据应有 root");
        let info = v2_info(
            name,
            piece_length,
            Node::dict(vec![(name, v2_leaf(data.len() as u64, Some(root)))]),
        );
        let info_bytes = info.encode();
        let layers = if data.len() as u64 > u64::from(piece_length) {
            let layer = crate::v2::piece_layer(data, piece_length);
            vec![(root, concat_hashes(&layer))]
        } else {
            Vec::new()
        };
        (v2_torrent(info, layers), info_bytes)
    }

    #[test]
    fn v2_single_file_single_piece_parses_and_verifies() {
        let data = v2_data(1000);
        let (torrent, info_bytes) = single_v2_torrent("hello.bin", &data, 16384);
        let m = from_bytes(&torrent).expect("v2 单 piece 应解析成功");
        let root = crate::v2::file_root(&data).expect("root");
        let expected_v2_hash: [u8; 32] = Sha256::digest(&info_bytes).into();
        assert_eq!(m.version, TorrentVersion::V2);
        assert_eq!(m.info_hash, expected_v2_hash[..20]);
        assert_eq!(m.name, "hello.bin");
        assert!(m.is_single_file);
        assert_eq!(m.piece_length, 16384);
        assert_eq!(m.piece_count, 1);
        assert_eq!(m.total_length, 1000);
        assert!(m.piece_hashes.is_empty());
        assert_eq!(
            m.files,
            vec![FileEntry {
                path: vec!["hello.bin".to_string()],
                length: 1000,
                offset: 0,
            }]
        );
        let v2 = m.v2.as_ref().expect("v2 元数据");
        assert_eq!(v2.info_hash, expected_v2_hash);
        assert_eq!(v2.piece_hashes, vec![root]);
        assert_eq!(v2.piece_files, vec![0]);
        assert_eq!(v2.file_first_piece, vec![0, 1]);
        assert_eq!(v2.file_roots, vec![Some(root)]);
        assert_eq!(m.piece_len(0), 1000);
        assert_eq!(
            m.segments_for_piece(0),
            vec![Segment {
                file_index: 0,
                file_offset: 0,
                piece_offset: 0,
                len: 1000,
            }]
        );
        assert!(m.verify_piece(0, &data));
        let mut bad = data.clone();
        bad[0] ^= 0xFF;
        assert!(!m.verify_piece(0, &bad));
        assert!(!m.verify_piece(0, &data[..999]));
        assert!(!m.verify_piece(1, &data));
        assert!(m.segments_for_piece(1).is_empty());
    }

    #[test]
    fn v2_single_file_multi_piece_hashes_layout() {
        let piece_length = 32768u32;
        let data = v2_data(5 * 16384); // 81920 字节 = 5 个 16 KiB 块
        let (torrent, _) = single_v2_torrent("five.bin", &data, piece_length);
        let m = from_bytes(&torrent).expect("v2 多 piece 应解析成功");
        let root = crate::v2::file_root(&data).expect("root");
        let layer = crate::v2::piece_layer(&data, piece_length);
        assert_eq!(layer.len(), 3);
        assert_eq!(m.version, TorrentVersion::V2);
        assert_eq!(m.piece_count, 3);
        assert_eq!(m.piece_hashes.len(), 0);
        let v2 = m.v2.as_ref().expect("v2");
        assert_eq!(v2.piece_hashes, layer);
        assert_eq!(v2.file_roots, vec![Some(root)]);
        assert_eq!(m.piece_len(0), 32768);
        assert_eq!(m.piece_len(1), 32768);
        assert_eq!(m.piece_len(2), 16384);
        assert_eq!(m.piece_len(3), 0);
        assert_eq!(
            m.segments_for_piece(2),
            vec![Segment {
                file_index: 0,
                file_offset: 65536,
                piece_offset: 0,
                len: 16384,
            }]
        );
        assert!(m.verify_piece(0, &data[..32768]));
        assert!(m.verify_piece(1, &data[32768..65536]));
        assert!(m.verify_piece(2, &data[65536..]));
        let mut bad = data[65536..].to_vec();
        *bad.last_mut().expect("非空") ^= 0x01;
        assert!(!m.verify_piece(2, &bad));
    }

    #[test]
    fn v2_multifile_piece_mapping_and_zero_length_file() {
        let piece_length = 16384u32;
        let a = v2_data(20000);
        let b: Vec<u8> = v2_data(40000).into_iter().map(|x| x ^ 0x55).collect();
        let root_a = crate::v2::file_root(&a).expect("root a");
        let root_b = crate::v2::file_root(&b).expect("root b");
        let tree = Node::dict(vec![
            ("a.bin", v2_leaf(a.len() as u64, Some(root_a))),
            ("empty.txt", v2_leaf(0, None)),
            (
                "sub",
                Node::dict(vec![("b.bin", v2_leaf(b.len() as u64, Some(root_b)))]),
            ),
        ]);
        let info = v2_info("bundle", piece_length, tree);
        let layer_a = crate::v2::piece_layer(&a, piece_length);
        let layer_b = crate::v2::piece_layer(&b, piece_length);
        let torrent = v2_torrent(
            info,
            vec![
                (root_a, concat_hashes(&layer_a)),
                (root_b, concat_hashes(&layer_b)),
            ],
        );
        let m = from_bytes(&torrent).expect("v2 多文件应解析成功");
        assert_eq!(m.version, TorrentVersion::V2);
        assert!(!m.is_single_file);
        assert_eq!(m.total_length, 60000);
        assert_eq!(m.piece_count, 5, "a: 2 piece, empty: 0, b: 3 piece");
        assert_eq!(
            m.files,
            vec![
                FileEntry {
                    path: vec!["a.bin".to_string()],
                    length: 20000,
                    offset: 0,
                },
                FileEntry {
                    path: vec!["empty.txt".to_string()],
                    length: 0,
                    offset: 20000,
                },
                FileEntry {
                    path: vec!["sub".to_string(), "b.bin".to_string()],
                    length: 40000,
                    offset: 20000,
                },
            ]
        );
        let v2 = m.v2.as_ref().expect("v2");
        assert_eq!(v2.file_first_piece, vec![0, 2, 2, 5]);
        assert_eq!(v2.piece_files, vec![0, 0, 2, 2, 2]);
        assert_eq!(v2.file_roots, vec![Some(root_a), None, Some(root_b)]);
        let mut expected_hashes = layer_a.clone();
        expected_hashes.extend_from_slice(&layer_b);
        assert_eq!(v2.piece_hashes, expected_hashes);
        assert_eq!(
            (0..5u32)
                .map(|index| m.piece_len(index))
                .collect::<Vec<_>>(),
            vec![16384, 3616, 16384, 16384, 7232]
        );
        assert_eq!(
            m.segments_for_piece(1),
            vec![Segment {
                file_index: 0,
                file_offset: 16384,
                piece_offset: 0,
                len: 3616,
            }]
        );
        assert_eq!(
            m.segments_for_piece(2),
            vec![Segment {
                file_index: 2,
                file_offset: 0,
                piece_offset: 0,
                len: 16384,
            }]
        );
        assert_eq!(
            m.segments_for_piece(4),
            vec![Segment {
                file_index: 2,
                file_offset: 32768,
                piece_offset: 0,
                len: 7232,
            }]
        );
        assert!(m.verify_piece(0, &a[..16384]));
        assert!(m.verify_piece(1, &a[16384..]));
        assert!(m.verify_piece(2, &b[..16384]));
        assert!(m.verify_piece(3, &b[16384..32768]));
        assert!(m.verify_piece(4, &b[32768..]));
        assert!(!m.verify_piece(2, &a[..16384]), "不同文件数据不应通过");
        // 文件优先级：v2 piece 只属于一个文件。
        let priorities = [FilePriority::Skip, FilePriority::Normal, FilePriority::High];
        assert_eq!(m.piece_priority(&priorities, 0), FilePriority::Skip);
        assert_eq!(m.piece_priority(&priorities, 2), FilePriority::High);
        assert_eq!(m.needed_pieces(&priorities).count(), 3);
    }

    #[test]
    fn v2_piece_layers_errors_are_reported() {
        let piece_length = 16384u32;
        let data = v2_data(40000);
        let root = crate::v2::file_root(&data).expect("root");
        let layer = crate::v2::piece_layer(&data, piece_length);
        let info = v2_info(
            "x.bin",
            piece_length,
            Node::dict(vec![("x.bin", v2_leaf(data.len() as u64, Some(root)))]),
        );

        // 1) merkle root 不匹配：篡改 piece layer 一个哈希。
        let mut bad_layer = layer.clone();
        bad_layer[1][0] ^= 0xFF;
        let bad = v2_torrent(info.clone(), vec![(root, concat_hashes(&bad_layer))]);
        assert!(matches!(
            expect_err(&bad),
            Error::MerkleRootMismatch { path } if path == "x.bin"
        ));

        // 2) piece layer 长度不符。
        let short = v2_torrent(info.clone(), vec![(root, concat_hashes(&layer[..2]))]);
        assert!(matches!(
            expect_err(&short),
            Error::InvalidPieceLayers { .. }
        ));

        // 3) 缺少 piece layers 顶层字段。
        let missing = Node::dict(vec![("info", info.clone())]).encode();
        assert!(matches!(
            expect_err(&missing),
            Error::InvalidPieceLayers { .. }
        ));

        // 4) 缺少大文件的 piece layer 条目。
        let missing_entry = v2_torrent(info.clone(), Vec::new());
        assert!(matches!(
            expect_err(&missing_entry),
            Error::InvalidPieceLayers { .. }
        ));

        // 4b) 未被 file tree 引用的多余条目 / 非 32 字节键。
        let extra_root = [0xEEu8; 32];
        let extra = v2_torrent(
            info.clone(),
            vec![(root, concat_hashes(&layer)), (extra_root, vec![0u8; 32])],
        );
        assert!(matches!(
            expect_err(&extra),
            Error::InvalidPieceLayers { .. }
        ));
        let bad_key = Node::dict(vec![
            ("info", info.clone()),
            (
                "piece layers",
                Node::dict(vec![
                    (root.to_vec(), Node::bytes(concat_hashes(&layer))),
                    (b"short".to_vec(), Node::bytes(vec![0u8; 32])),
                ]),
            ),
        ])
        .encode();
        assert!(matches!(
            expect_err(&bad_key),
            Error::InvalidPieceLayers { .. }
        ));

        // 5) 单 piece 文件不应在 piece layers 中出现条目。
        let small = v2_data(1000);
        let small_root = crate::v2::file_root(&small).expect("root");
        let small_info = v2_info(
            "small.bin",
            16384,
            Node::dict(vec![("small.bin", v2_leaf(1000, Some(small_root)))]),
        );
        let small_with_layer = v2_torrent(small_info, vec![(small_root, small_root.to_vec())]);
        assert!(matches!(
            expect_err(&small_with_layer),
            Error::InvalidPieceLayers { .. }
        ));
        let small_ok = v2_torrent(
            v2_info(
                "small.bin",
                16384,
                Node::dict(vec![("small.bin", v2_leaf(1000, Some(small_root)))]),
            ),
            Vec::new(),
        );
        assert_eq!(
            from_bytes(&small_ok)
                .expect("单 piece 空 piece layers 合法")
                .piece_count,
            1
        );
    }

    #[test]
    fn v2_file_tree_and_meta_version_errors() {
        let data = v2_data(1000);
        let root = crate::v2::file_root(&data).expect("root");
        let leaf = v2_leaf(data.len() as u64, Some(root));

        // 缺少 pieces root / 零长度文件不能带 root / root 长度错误。
        let missing_root = v2_torrent(
            v2_info(
                "a.bin",
                16384,
                Node::dict(vec![("a.bin", v2_leaf(1000, None))]),
            ),
            Vec::new(),
        );
        assert!(matches!(
            expect_err(&missing_root),
            Error::InvalidFileTree { .. }
        ));
        let zero_with_root = v2_torrent(
            v2_info(
                "a.bin",
                16384,
                Node::dict(vec![("a.bin", v2_leaf(0, Some(root)))]),
            ),
            Vec::new(),
        );
        assert!(matches!(
            expect_err(&zero_with_root),
            Error::InvalidFileTree { .. }
        ));
        let short_root = v2_torrent(
            Node::dict(vec![
                (
                    "file tree",
                    Node::dict(vec![(
                        "a.bin",
                        Node::dict(vec![(
                            "",
                            Node::dict(vec![
                                ("length", Node::integer(1000)),
                                ("pieces root", Node::bytes(vec![0u8; 31])),
                            ]),
                        )]),
                    )]),
                ),
                ("meta version", Node::integer(2)),
                ("name", Node::bytes("a.bin")),
                ("piece length", Node::integer(16384)),
            ]),
            Vec::new(),
        );
        assert!(matches!(
            expect_err(&short_root),
            Error::InvalidFileTree { .. }
        ));

        // 根不能是文件（根字典直接含 ""）。
        let root_is_file = v2_torrent(
            v2_info(
                "a.bin",
                16384,
                Node::dict(vec![("", v2_leaf(1000, Some(root)))]),
            ),
            Vec::new(),
        );
        assert!(matches!(
            expect_err(&root_is_file),
            Error::InvalidFileTree { .. }
        ));

        // 文件节点不能有兄弟条目。
        let sibling = v2_torrent(
            v2_info(
                "a.bin",
                16384,
                Node::dict(vec![(
                    "a.bin",
                    Node::dict(vec![
                        (
                            "",
                            Node::dict(vec![
                                ("length", Node::integer(1000)),
                                ("pieces root", Node::bytes(root.to_vec())),
                            ]),
                        ),
                        ("extra", Node::dict(Vec::<(&str, Node)>::new())),
                    ]),
                )]),
            ),
            Vec::new(),
        );
        assert!(matches!(
            expect_err(&sibling),
            Error::InvalidFileTree { .. }
        ));

        // 路径不安全。
        let unsafe_path = v2_torrent(
            v2_info("a.bin", 16384, Node::dict(vec![("..", leaf.clone())])),
            Vec::new(),
        );
        assert!(matches!(expect_err(&unsafe_path), Error::UnsafePath { .. }));

        // 大小写不敏感重复路径。
        let dup = v2_torrent(
            v2_info(
                "a.bin",
                16384,
                Node::dict(vec![("A.bin", leaf.clone()), ("a.bin", leaf)]),
            ),
            Vec::new(),
        );
        assert!(matches!(expect_err(&dup), Error::DuplicatePath { .. }));

        // meta version 不支持 / 缺少 / piece length 非法。
        let unsupported = Node::dict(vec![
            (
                "info",
                Node::dict(vec![
                    ("meta version", Node::integer(3)),
                    ("name", Node::bytes("a.bin")),
                    ("piece length", Node::integer(16384)),
                    (
                        "file tree",
                        Node::dict(vec![("a.bin", v2_leaf(1000, Some(root)))]),
                    ),
                ]),
            ),
            ("piece layers", Node::dict(Vec::<(&str, Node)>::new())),
        ])
        .encode();
        assert!(matches!(
            expect_err(&unsupported),
            Error::UnsupportedMetaVersion { version: 3 }
        ));
        let no_version = Node::dict(vec![
            (
                "info",
                Node::dict(vec![
                    ("name", Node::bytes("a.bin")),
                    ("piece length", Node::integer(16384)),
                    (
                        "file tree",
                        Node::dict(vec![("a.bin", v2_leaf(1000, Some(root)))]),
                    ),
                ]),
            ),
            ("piece layers", Node::dict(Vec::<(&str, Node)>::new())),
        ])
        .encode();
        assert!(matches!(
            expect_err(&no_version),
            Error::InvalidMetaVersion { .. }
        ));
        for bad_len in [8192i64, 20000, 24576] {
            let torrent = v2_torrent(
                v2_info(
                    "a.bin",
                    16384,
                    Node::dict(vec![("a.bin", v2_leaf(1000, Some(root)))]),
                ),
                Vec::new(),
            );
            // 替换 piece length 字段后重新编码。
            let parsed = bencode::parse(&torrent).expect("bencode");
            let mut info_dict = parsed.get(b"info").expect("info").clone();
            let Value::Dict(ref mut entries) = info_dict.value else {
                panic!()
            };
            for (key, value) in entries.iter_mut() {
                if key == b"piece length" {
                    *value = Node::integer(bad_len);
                }
            }
            let encoded = Node::dict(vec![
                ("info", info_dict),
                ("piece layers", Node::dict(Vec::<(&str, Node)>::new())),
            ])
            .encode();
            assert!(
                matches!(expect_err(&encoded), Error::InvalidPieceLength { .. }),
                "piece length {bad_len} 应被 v2 拒绝"
            );
        }
    }

    #[test]
    fn hybrid_single_file_uses_v1_layer_and_verifies_both_hashes() {
        let piece_length = 16384u32;
        let data = v2_data(40000);
        let v1_pieces: Vec<u8> = data
            .chunks(piece_length as usize)
            .flat_map(|chunk| <[u8; 20]>::from(Sha1::digest(chunk)))
            .collect();
        let root = crate::v2::file_root(&data).expect("root");
        let layer = crate::v2::piece_layer(&data, piece_length);
        let info = Node::dict(vec![
            (
                "file tree",
                Node::dict(vec![("h.bin", v2_leaf(data.len() as u64, Some(root)))]),
            ),
            ("length", Node::integer(data.len() as i64)),
            ("meta version", Node::integer(2)),
            ("name", Node::bytes("h.bin")),
            ("piece length", Node::integer(i64::from(piece_length))),
            ("pieces", Node::bytes(v1_pieces.clone())),
        ]);
        let info_bytes = info.encode();
        let torrent = v2_torrent(info.clone(), vec![(root, concat_hashes(&layer))]);
        let m = from_bytes(&torrent).expect("hybrid 应解析成功");
        let sha1: [u8; 20] = Sha1::digest(&info_bytes).into();
        let sha256: [u8; 32] = Sha256::digest(&info_bytes).into();
        assert_eq!(m.version, TorrentVersion::Hybrid);
        assert_eq!(m.info_hash, sha1, "hybrid 网络 hash 用 v1 SHA-1");
        assert_eq!(m.v2.as_ref().expect("v2").info_hash, sha256);
        assert_eq!(m.piece_count, 3);
        assert_eq!(m.piece_hashes.len(), 3);
        assert!(m.verify_piece(0, &data[..16384]));
        assert!(m.verify_piece(1, &data[16384..32768]));
        assert!(m.verify_piece(2, &data[32768..]));
        let mut bad = data[..16384].to_vec();
        bad[0] ^= 1;
        assert!(!m.verify_piece(0, &bad));

        // v2 piece layer 错误在解析阶段被拒。
        let mut broken = layer.clone();
        broken[0][0] ^= 1;
        let broken_torrent = v2_torrent(info.clone(), vec![(root, concat_hashes(&broken))]);
        assert!(matches!(
            expect_err(&broken_torrent),
            Error::MerkleRootMismatch { .. }
        ));

        // v1 哈希与 v2 不一致（这里把 v1 pieces 换成错误哈希）：解析通过但下载校验拒绝。
        let wrong_v1 = Node::dict(vec![
            (
                "file tree",
                Node::dict(vec![("h.bin", v2_leaf(data.len() as u64, Some(root)))]),
            ),
            ("length", Node::integer(data.len() as i64)),
            ("meta version", Node::integer(2)),
            ("name", Node::bytes("h.bin")),
            ("piece length", Node::integer(i64::from(piece_length))),
            ("pieces", Node::bytes(vec![0u8; 60])),
        ]);
        let wrong_torrent = v2_torrent(wrong_v1, vec![(root, concat_hashes(&layer))]);
        let wrong = from_bytes(&wrong_torrent).expect("v1 哈希不在解析阶段校验");
        assert!(!wrong.verify_piece(0, &data[..16384]));
    }

    #[test]
    fn hybrid_multifile_with_padding_files() {
        let piece_length = 16384u32;
        let a = v2_data(20000);
        let b: Vec<u8> = v2_data(40000).into_iter().map(|x| x ^ 0x33).collect();
        let root_a = crate::v2::file_root(&a).expect("root a");
        let root_b = crate::v2::file_root(&b).expect("root b");
        let pad_len = 16384 - (a.len() % 16384); // 12768
        assert_eq!(pad_len, 12768);
        // v1 数据流：a + 零填充 + b。
        let mut stream = a.clone();
        stream.extend(std::iter::repeat_n(0u8, pad_len));
        stream.extend_from_slice(&b);
        assert_eq!(stream.len(), 72768);
        let v1_pieces: Vec<u8> = stream
            .chunks(piece_length as usize)
            .flat_map(|chunk| <[u8; 20]>::from(Sha1::digest(chunk)))
            .collect();
        assert_eq!(v1_pieces.len() / 20, 5);
        let tree = Node::dict(vec![
            ("a.bin", v2_leaf(a.len() as u64, Some(root_a))),
            (
                "sub",
                Node::dict(vec![("b.bin", v2_leaf(b.len() as u64, Some(root_b)))]),
            ),
        ]);
        let pad_entry = Node::dict(vec![
            ("attr", Node::bytes("p")),
            ("length", Node::integer(pad_len as i64)),
            (
                "path",
                Node::list(vec![Node::bytes(".pad"), Node::bytes(pad_len.to_string())]),
            ),
        ]);
        let info = Node::dict(vec![
            ("file tree", tree),
            (
                "files",
                Node::list(vec![
                    Node::dict(vec![
                        ("length", Node::integer(a.len() as i64)),
                        ("path", Node::list(vec![Node::bytes("a.bin")])),
                    ]),
                    pad_entry,
                    Node::dict(vec![
                        ("length", Node::integer(b.len() as i64)),
                        (
                            "path",
                            Node::list(vec![Node::bytes("sub"), Node::bytes("b.bin")]),
                        ),
                    ]),
                ]),
            ),
            ("meta version", Node::integer(2)),
            ("name", Node::bytes("bundle")),
            ("piece length", Node::integer(i64::from(piece_length))),
            ("pieces", Node::bytes(v1_pieces)),
        ]);
        let layers = vec![
            (
                root_a,
                concat_hashes(&crate::v2::piece_layer(&a, piece_length)),
            ),
            (
                root_b,
                concat_hashes(&crate::v2::piece_layer(&b, piece_length)),
            ),
        ];
        let torrent = v2_torrent(info, layers);
        let m = from_bytes(&torrent).expect("带 padding 文件的 hybrid 应解析成功");
        assert_eq!(m.version, TorrentVersion::Hybrid);
        assert!(!m.is_single_file);
        assert_eq!(m.total_length, 72768);
        assert_eq!(m.piece_count, 5);
        assert_eq!(
            m.files,
            vec![
                FileEntry {
                    path: vec!["a.bin".to_string()],
                    length: 20000,
                    offset: 0,
                },
                FileEntry {
                    path: vec!["sub".to_string(), "b.bin".to_string()],
                    length: 40000,
                    offset: 32768,
                },
            ],
            "padding 文件不进入 files，但后面的真实文件偏移计入填充"
        );
        assert_eq!(
            m.segments_for_piece(1),
            vec![Segment {
                file_index: 0,
                file_offset: 16384,
                piece_offset: 0,
                len: 3616,
            }]
        );
        assert_eq!(m.piece_len(1), 16384);
        for index in 0..5u32 {
            let start = index as usize * 16384;
            let end = (start + 16384).min(stream.len());
            assert!(
                m.verify_piece(index, &stream[start..end]),
                "piece {index} 应同时通过 v1 SHA-1 与 v2 哈希"
            );
        }
        // padding 字节被篡改：v1 校验失败。
        let mut bad_piece = stream[16384..32768].to_vec();
        bad_piece[5000] ^= 0xFF; // 位于 padding 区
        assert!(!m.verify_piece(1, &bad_piece));

        // 缺少 padding 导致 b 的 v1 偏移未对齐 → 解析拒绝。
        let mut stream_no_pad = a.clone();
        stream_no_pad.extend_from_slice(&b);
        let v1_pieces_no_pad: Vec<u8> = stream_no_pad
            .chunks(piece_length as usize)
            .flat_map(|chunk| <[u8; 20]>::from(Sha1::digest(chunk)))
            .collect();
        let info_no_pad = Node::dict(vec![
            (
                "file tree",
                Node::dict(vec![
                    ("a.bin", v2_leaf(a.len() as u64, Some(root_a))),
                    (
                        "sub",
                        Node::dict(vec![("b.bin", v2_leaf(b.len() as u64, Some(root_b)))]),
                    ),
                ]),
            ),
            (
                "files",
                Node::list(vec![
                    Node::dict(vec![
                        ("length", Node::integer(a.len() as i64)),
                        ("path", Node::list(vec![Node::bytes("a.bin")])),
                    ]),
                    Node::dict(vec![
                        ("length", Node::integer(b.len() as i64)),
                        (
                            "path",
                            Node::list(vec![Node::bytes("sub"), Node::bytes("b.bin")]),
                        ),
                    ]),
                ]),
            ),
            ("meta version", Node::integer(2)),
            ("name", Node::bytes("bundle")),
            ("piece length", Node::integer(i64::from(piece_length))),
            ("pieces", Node::bytes(v1_pieces_no_pad)),
        ]);
        let no_pad_torrent = v2_torrent(
            info_no_pad,
            vec![
                (
                    root_a,
                    concat_hashes(&crate::v2::piece_layer(&a, piece_length)),
                ),
                (
                    root_b,
                    concat_hashes(&crate::v2::piece_layer(&b, piece_length)),
                ),
            ],
        );
        assert!(matches!(
            expect_err(&no_pad_torrent),
            Error::HybridMismatch { .. }
        ));
    }

    #[test]
    fn v2_layer_requests_and_hash_response() {
        // v1 info 返回 None。
        let v1 = single_info("v1.bin", 1000, 16384, 1).encode();
        assert!(v2_layer_requests(&v1).expect("v1 应成功").is_none());

        // 单 piece v2 返回 Some(空)。
        let small = v2_data(1000);
        let root_small = crate::v2::file_root(&small).expect("root");
        let small_info = v2_info(
            "s.bin",
            16384,
            Node::dict(vec![("s.bin", v2_leaf(1000, Some(root_small)))]),
        )
        .encode();
        assert_eq!(
            v2_layer_requests(&small_info).expect("应成功"),
            Some(Vec::new())
        );

        // 多 piece v2：5 个块、P=32768 → 3 piece，完整节点数 4。
        let data = v2_data(5 * 16384);
        let piece_length = 32768u32;
        let root = crate::v2::file_root(&data).expect("root");
        let layer = crate::v2::piece_layer(&data, piece_length);
        let info = v2_info(
            "big.bin",
            piece_length,
            Node::dict(vec![("big.bin", v2_leaf(data.len() as u64, Some(root)))]),
        );
        let info_bytes = info.encode();
        let requests = v2_layer_requests(&info_bytes)
            .expect("应成功")
            .expect("v2 应返回请求");
        assert_eq!(
            requests,
            vec![V2LayerRequest {
                pieces_root: root,
                piece_length,
                height: 1,
                num_pieces: 3,
                num_nodes: 4,
            }]
        );
        let torrent = v2_torrent(info, vec![(root, concat_hashes(&layer))]);
        let m = from_bytes(&torrent).expect("解析");
        // 请求整个基础层（index 0, length 4）→ 3 个实际哈希 + 1 个全零子树哈希。
        let full = m.v2_hash_response(&root, 1, 0, 4, 0).expect("应返回完整层");
        assert_eq!(full.len(), 4 * 32);
        let mut expected = concat_hashes(&layer);
        expected.extend_from_slice(&crate::v2::zero_hash_at_height(1));
        assert_eq!(full, expected);
        // 请求后半段（index 2, length 2）。
        let half = m.v2_hash_response(&root, 1, 2, 2, 0).expect("应返回后半段");
        assert_eq!(half.len(), 64);
        assert_eq!(&half[..32], &layer[2]);
        assert_eq!(&half[32..], &crate::v2::zero_hash_at_height(1));
        // 不支持的请求参数返回 None。
        assert!(
            m.v2_hash_response(&root, 0, 0, 4, 0).is_none(),
            "base layer 不符"
        );
        assert!(
            m.v2_hash_response(&root, 1, 0, 4, 1).is_none(),
            "proof layers 不支持"
        );
        assert!(
            m.v2_hash_response(&root, 1, 1, 2, 0).is_none(),
            "index 未对齐"
        );
        assert!(
            m.v2_hash_response(&root, 1, 0, 1, 0).is_none(),
            "length < 2"
        );
        assert!(m.v2_hash_response(&root, 1, 4, 2, 0).is_none(), "越界");
        assert!(
            m.v2_hash_response(&root_small, 0, 0, 2, 0).is_none(),
            "单 piece 无 layer"
        );
        let other = [0xAAu8; 32];
        assert!(
            m.v2_hash_response(&other, 1, 0, 4, 0).is_none(),
            "未知 root"
        );
    }

    #[test]
    fn wrap_with_layers_keeps_info_bytes_and_builds_torrent() {
        let data = v2_data(40000);
        let piece_length = 16384u32;
        let root = crate::v2::file_root(&data).expect("root");
        let layer = crate::v2::piece_layer(&data, piece_length);
        let info = v2_info(
            "w.bin",
            piece_length,
            Node::dict(vec![("w.bin", v2_leaf(data.len() as u64, Some(root)))]),
        )
        .encode();
        let trackers = vec!["http://tracker.invalid/announce".to_string()];
        let layers = vec![(root, concat_hashes(&layer))];
        let m = from_info_bytes_with_layers(&info, &trackers, &layers).expect("应构造成功");
        assert_eq!(m.version, TorrentVersion::V2);
        assert_eq!(m.trackers, trackers);
        let expected_v2: [u8; 32] = Sha256::digest(&info).into();
        assert_eq!(m.v2.as_ref().expect("v2").info_hash, expected_v2);
        assert_eq!(m.info_hash, expected_v2[..20]);
        // 未提供 layers 时 v2 多 piece 元数据缺少 piece layers → 拒绝。
        assert!(from_info_bytes(&info, &trackers).is_err());
    }

    #[test]
    fn v2_single_piece_file_with_large_piece_length_uses_root() {
        // 文件 40000 字节（3 个 16 KiB 块）但 piece_length = 64 KiB：单 piece 文件，
        // 期望哈希是整棵树的 root（高度 2），不是 piece 层高度 2 的填充节点。
        let data = v2_data(40000);
        let (torrent, _) = single_v2_torrent("large-piece.bin", &data, 64 * 1024);
        let m = from_bytes(&torrent).expect("应解析成功");
        assert_eq!(m.version, TorrentVersion::V2);
        assert_eq!(m.piece_count, 1);
        assert_eq!(m.piece_len(0), 40000);
        assert!(m.verify_piece(0, &data));
        let mut bad = data.clone();
        *bad.last_mut().expect("非空") ^= 1;
        assert!(!m.verify_piece(0, &bad));
    }
}
