//! `.torrent` 元数据解析（M1，见 `docs/plan.md` §6 M1）。
//!
//! 负责把 bencode 解析结果映射为 [`Metainfo`] 并执行全部元数据校验：
//! - `info_hash` 取自 `info` 节点的原始字节区间的 SHA-1；
//! - 单文件 / 多文件布局互斥，长度与 piece 数量一致；
//! - 路径安全（Unix + Windows 规则，`docs/plan.md` §3.7），多文件完整路径大小写不敏感查重；
//! - tracker 字段（`announce` 与 `announce-list`）展平、去重、保留首次出现顺序。
//!
//! 每条校验规则对应 [`Error`] 的一个独立变体；对任意输入不 panic。

use std::collections::HashSet;

use sha1::{Digest, Sha1};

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
}

impl Metainfo {
    /// 计算第 `index` 个 piece 在各文件中的分段。
    ///
    /// piece 的全局区间为 `[index * piece_length, min((index + 1) * piece_length, total_length))`，
    /// 与每个文件的 `[offset, offset + length)` 求交；结果按文件顺序排列、无重叠、完整覆盖该 piece。
    /// 空文件不产生分段。`index >= piece_count` 时返回空 `Vec`（不 panic）。
    pub fn segments_for_piece(&self, index: u32) -> Vec<Segment> {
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
}

/// 解析 `.torrent` 文件的原始字节，得到校验通过的 [`Metainfo`]。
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
    // info_hash 必须对 info 节点的原始字节（而不是重新编码的结果）做 SHA-1。
    let info_raw = info.raw(input).ok_or(Error::InvalidInfoSpan)?;
    let info_hash: [u8; 20] = Sha1::digest(info_raw).into();

    let name = parse_name(info)?;
    let piece_length = parse_piece_length(info)?;
    let (piece_hashes, piece_count) = parse_pieces(info)?;
    let (is_single_file, files, total_length) = parse_layout(info, &name)?;
    if total_length == 0 {
        return Err(Error::ZeroLength.into());
    }
    let expected_piece_count = total_length.div_ceil(u64::from(piece_length));
    if expected_piece_count != u64::from(piece_count) {
        return Err(Error::PieceCountMismatch {
            expected: expected_piece_count,
            actual: u64::from(piece_count),
        }
        .into());
    }
    let (trackers, tracker_tiers) = parse_trackers(&root)?;
    let url_list = parse_url_list(&root)?;
    // 仅当 info.private 是整数 1 时视为私有；其它取值（含缺失、非整数）一律为 false。
    let private = matches!(info.get(b"private"), Some(node) if node.as_integer() == Some(1));

    Ok(Metainfo {
        info_hash,
        name,
        piece_length,
        piece_hashes,
        piece_count,
        total_length,
        is_single_file,
        files,
        trackers,
        tracker_tiers,
        url_list,
        private,
    })
}

/// 从 `info` 字典的原始字节（例如 BEP 9 `ut_metadata` 获取并校验过的数据）构造 [`Metainfo`]。
///
/// 把原始 `info` 字节原样嵌入一个最小 `.torrent` 顶层字典（`trackers` 非空时写成
/// `announce-list`，每个 tracker 单独一层），再复用 [`from_bytes`] 的全部校验——
/// `info_hash` 仍按这些原始字节的 SHA-1 计算，与 magnet 的 `btih` 对应。
///
/// # 错误
/// 与 [`from_bytes`] 相同。
pub fn from_info_bytes(info_bytes: &[u8], trackers: &[String]) -> crate::Result<Metainfo> {
    from_bytes(&wrap_torrent_bytes(info_bytes, trackers))
}

/// 把 `info` 字典原始字节与 tracker 列表包装成一个完整 `.torrent` 文件的字节。
///
/// `info` 字节原样嵌入（不重新编码，保证 `info_hash` 不变）；`trackers` 非空时写成
/// `announce-list`（每个 tracker 单独一层）。也可用于 magnet 元数据解析后保存 `.torrent`。
pub fn wrap_torrent_bytes(info_bytes: &[u8], trackers: &[String]) -> Vec<u8> {
    let mut torrent = Vec::with_capacity(info_bytes.len() + 64);
    torrent.push(b'd');
    if !trackers.is_empty() {
        // 每个 tracker 单独一层；键序 announce-list < info 符合规范编码。
        let tiers: Vec<Node> = trackers
            .iter()
            .map(|url| Node::list(vec![Node::bytes(url.as_bytes())]))
            .collect();
        let list = Node::list(tiers).encode();
        torrent.extend_from_slice(b"13:announce-list");
        torrent.extend_from_slice(&list);
    }
    torrent.extend_from_slice(b"4:info");
    torrent.extend_from_slice(info_bytes);
    torrent.push(b'e');
    torrent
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

                let path_node = item.get(b"path").ok_or(Error::InvalidLayout {
                    reason: "文件项缺少 path",
                })?;
                let path_list = path_node.as_list().ok_or(Error::InvalidLayout {
                    reason: "文件 path 不是列表",
                })?;
                if path_list.is_empty() {
                    return Err(Error::InvalidLayout {
                        reason: "文件 path 为空",
                    });
                }
                let mut components = Vec::with_capacity(path_list.len());
                for (component_index, component) in path_list.iter().enumerate() {
                    let component_bytes = component.as_bytes().ok_or(Error::InvalidLayout {
                        reason: "path 组件不是字节串",
                    })?;
                    let component_str =
                        std::str::from_utf8(component_bytes).map_err(|_| Error::NonUtf8 {
                            context: format!("info.files[{index}].path[{component_index}]"),
                        })?;
                    components.push(component_str.to_string());
                }
                let full_path = components.join("/");
                for component in &components {
                    validate_component(component, &full_path)?;
                }
                // 完整路径大小写不敏感查重（Windows 文件系统语义）。
                if !seen_paths.insert(full_path.to_lowercase()) {
                    return Err(Error::DuplicatePath { path: full_path });
                }

                files.push(FileEntry {
                    path: components,
                    length,
                    offset,
                });
                offset = offset.checked_add(length).ok_or(Error::InvalidLayout {
                    reason: "文件总长度溢出 u64",
                })?;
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
}
