//! 存储层：把全局数据流按偏移写入 `out_dir` 下的各个文件（M4/M5）。
//!
//! - 关键不变量（`docs/plan.md` §3.4）：只有 SHA-1 校验通过的 piece 才会调用 [`Storage::write_piece`]；
//!   写盘 → 标记拥有 → 广播 have 的顺序由调用方保证。
//! - 定位写是阻塞 I/O：Unix 用 `FileExt::write_at`，Windows 用 `FileExt::seek_write`
//!   （`docs/plan.md` §3.7），调用方用 `tokio::task::spawn_blocking` 包裹。
//! - 句柄策略：不长期持有文件句柄（Windows 下打开的文件不能删除，`docs/plan.md` §3.7）；
//!   每次写 piece 时按需打开涉及的文件、写完立即关闭。
//! - 一个 piece 可以跨多个文件：按全局偏移与各文件的 `[offset, offset + length)` 求交后拆分写入。
//! - 输出布局：单文件 torrent 写到 `<out_dir>/<name>`；多文件 torrent 按标准约定
//!   （也是 `docs/plan.md` §6 M1「多文件的 `name`（目录名）」与 rqbit 的做法）写到
//!   `<out_dir>/<name>/<path 组件...>`，便于与其它客户端互相使用下载/做种目录。
//!
//! M26 磁盘 I/O 优化（见 `docs/plan.md` §6 M26）：
//! - [`Storage::write_pieces`] 批量写：按文件分组，每个涉及文件只打开一次（仍写完即关闭，不长期
//!   持有句柄）；所有条目先校验再写入，参数错误不写任何数据。
//! - [`Storage::verify_pieces`] 批量重校验：连续 needed piece 按 [`VERIFY_WINDOW_BYTES`] 划分窗口，
//!   窗口内每个文件只打开一次；非 needed piece 不读不校验。
//! - [`Storage::read_piece_cached`] 共享 LRU 读缓存（上限 [`READ_CACHE_MAX_BYTES`]），供入站做种
//!   读取复用；写盘成功后失效对应 index。缓存只是优化，不影响正确性。

use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

#[cfg(unix)]
use std::os::unix::fs::FileExt as _;
#[cfg(windows)]
use std::os::windows::fs::FileExt as _;

use crate::metainfo::{FilePriority, Metainfo, TorrentVersion};
use crate::peer::bitfield::Bitfield;

/// 读缓存上限（字节，M26）：每个 [`Storage`] 实例内做种读取共享的 LRU 缓存上限；
/// 超过上限时淘汰最久未使用的 piece，单 piece 大于上限则不缓存。
pub const READ_CACHE_MAX_BYTES: usize = 8 * 1024 * 1024;

/// 启动重校验的批量读窗口上限（字节，M26）：连续 needed piece 按该上限划分窗口
/// （每窗口至少 1 个 piece），窗口内每个涉及的文件只打开一次。
pub const VERIFY_WINDOW_BYTES: u64 = 4 * 1024 * 1024;

/// 有界 LRU 读缓存（M26）：按字节上限淘汰最久未使用的条目。
#[derive(Debug, Default)]
struct ReadCache {
    /// `(piece index, 数据)`：队首最久未用、队尾最近使用。
    entries: VecDeque<(u32, Arc<Vec<u8>>)>,
    /// 当前缓存数据的总字节数。
    bytes: usize,
}

impl ReadCache {
    /// 查询并标记为最近使用（命中时把条目移到队尾）。
    fn get(&mut self, index: u32) -> Option<Arc<Vec<u8>>> {
        let position = self.entries.iter().position(|(i, _)| *i == index)?;
        let entry = self.entries.remove(position)?;
        let data = Arc::clone(&entry.1);
        self.entries.push_back(entry);
        Some(data)
    }

    /// 插入（或替换）条目；超过字节上限时从队首淘汰最久未用的条目；
    /// 单条数据大于上限时不缓存。
    fn insert(&mut self, index: u32, data: Arc<Vec<u8>>) {
        let len = data.len();
        if len > READ_CACHE_MAX_BYTES {
            return;
        }
        self.invalidate(index);
        while self.bytes + len > READ_CACHE_MAX_BYTES {
            let Some((_, old)) = self.entries.pop_front() else {
                break;
            };
            self.bytes = self.bytes.saturating_sub(old.len());
        }
        self.entries.push_back((index, data));
        self.bytes += len;
    }

    /// 移除指定 index 的缓存条目（不存在时为无操作）。
    fn invalidate(&mut self, index: u32) {
        if let Some(position) = self.entries.iter().position(|(i, _)| *i == index) {
            if let Some((_, old)) = self.entries.remove(position) {
                self.bytes = self.bytes.saturating_sub(old.len());
            }
        }
    }
}

/// 校验窗口内的一次文件读取段（M26 批量重校验内部使用）。
struct WindowRead {
    /// 文件下标（[`Storage`] 内部文件表）。
    file_index: usize,
    /// 文件内起始偏移。
    file_offset: u64,
    /// 窗口缓冲内的起始偏移。
    buf_offset: usize,
    /// 读取字节数。
    len: usize,
}

/// 存储层错误。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StorageError {
    /// 创建输出目录或子目录失败。
    #[error("创建目录 {path} 失败：{detail}")]
    CreateDir {
        /// 出错的目录路径。
        path: String,
        /// 底层 IO 错误描述。
        detail: String,
    },
    /// 输出路径包含符号链接组件（M30 威胁用例：拒绝经 symlink 写出输出目录）。
    #[error("拒绝通过符号链接写入 {path}")]
    Symlink {
        /// 符号链接所在路径。
        path: String,
    },
    /// 准备输出文件失败（打开、创建或设置长度）。
    #[error("准备文件 {path} 失败：{detail}")]
    PrepareFile {
        /// 出错的文件路径。
        path: String,
        /// 底层 IO 错误描述。
        detail: String,
    },
    /// 定位写入文件失败。
    #[error("写入文件 {path} 失败：{detail}")]
    WriteFile {
        /// 出错的文件路径。
        path: String,
        /// 底层 IO 错误描述。
        detail: String,
    },
    /// 定位读取文件失败（含文件被截短导致读不满）。
    #[error("读取文件 {path} 失败：{detail}")]
    ReadFile {
        /// 出错的文件路径。
        path: String,
        /// 底层 IO 错误描述。
        detail: String,
    },
    /// piece 索引越界。
    #[error("piece 索引 {index} 越界（共 {piece_count} 个 piece）")]
    PieceOutOfRange {
        /// 传入的索引。
        index: u32,
        /// torrent 的 piece 总数。
        piece_count: u32,
    },
    /// piece 数据长度与该 piece 的期望长度不符。
    #[error("piece {index} 数据长度不符：期望 {expected} 字节，实际 {actual} 字节")]
    PieceLength {
        /// piece 索引。
        index: u32,
        /// 期望的字节数。
        expected: usize,
        /// 实际传入的字节数。
        actual: usize,
    },
}

/// 单个输出文件的位置信息。
#[derive(Debug, Clone)]
struct StoredFile {
    /// 完整输出路径。
    path: PathBuf,
    /// 在整个数据流中的起始偏移。
    offset: u64,
    /// 文件字节数。
    length: u64,
    /// 是否为 `Skip` 文件（M13）：不预先创建，仅在写跨文件边界 piece 时惰性创建；
    /// 读盘时缺失/截短的部分以 0 填充（校验自然失败 → 视为未拥有）。
    lazy: bool,
}

/// 输出文件集合：把整块 piece 数据按全局偏移写入对应文件。
#[derive(Debug)]
pub struct Storage {
    /// 每个 piece 的字节长度。
    piece_length: u32,
    /// 数据流总字节数（v1/hybrid 含 padding 字节；v2 为真实文件字节总和）。
    total_length: u64,
    /// piece 总数。
    piece_count: u32,
    /// 是否为纯 v2 布局（M23：piece 不跨文件，按文件内偏移定位）。
    v2: bool,
    /// v2：每个 piece 所属文件下标（长度 = piece_count；v1 为空）。
    piece_files: Vec<u32>,
    /// v2：每个文件的首个 piece 下标（长度 = files.len()+1；v1 为空）。
    file_first_piece: Vec<u32>,
    /// 各输出文件（按 metainfo 中的顺序）。
    files: Vec<StoredFile>,
    /// 输出根目录（M30：symlink 检查的基准路径）。
    out_dir: PathBuf,
    /// 做种读取共享 LRU 缓存（M26）；写盘成功后对应条目失效。
    read_cache: Mutex<ReadCache>,
}

impl Storage {
    /// 准备输出：创建 `out_dir` 及所有子目录与文件，并把每个文件的长度设为声明值。
    ///
    /// 输出布局：单文件写到 `<out_dir>/<name>`；多文件写到 `<out_dir>/<name>/<path 组件...>`
    /// （`name` 是目录名，与标准客户端/rqbit 一致，便于互通时互相使用对方的数据目录）。
    /// 已存在的文件不会被清空内容，只调整长度到声明值（`set_len`）——
    /// 这样 M5 的续传逻辑可以在已有数据上重校验，而 M4 的覆盖写也照常工作。
    ///
    /// 等价于所有文件均为 [`FilePriority::Normal`] 的
    /// [`Storage::prepare_with_priorities`]。
    ///
    /// # 错误
    /// - 目录创建失败：[`StorageError::CreateDir`]；
    /// - 文件打开或设置长度失败：[`StorageError::PrepareFile`]。
    pub fn prepare(out_dir: &Path, metainfo: &Metainfo) -> Result<Self, StorageError> {
        let priorities = vec![FilePriority::Normal; metainfo.files.len()];
        Self::prepare_with_priorities(out_dir, metainfo, &priorities)
    }

    /// 按文件优先级准备输出（M13）：选中的文件（`Normal`/`High`）照常创建并 `set_len`；
    /// `Skip` 文件不预先创建（仅当写入跨文件边界 piece 时由 [`Storage::write_piece`] 惰性创建）。
    ///
    /// `priorities` 长度应与 `metainfo.files` 一致；缺失项按 `Normal` 处理。
    ///
    /// # 错误
    /// - 目录创建失败：[`StorageError::CreateDir`]；
    /// - 选中文件打开或设置长度失败：[`StorageError::PrepareFile`]。
    pub fn prepare_with_priorities(
        out_dir: &Path,
        metainfo: &Metainfo,
        priorities: &[FilePriority],
    ) -> Result<Self, StorageError> {
        fs::create_dir_all(out_dir).map_err(|err| StorageError::CreateDir {
            path: out_dir.display().to_string(),
            detail: err.to_string(),
        })?;

        // 多文件 torrent 的文件放在以 info.name 命名的目录下；单文件的 entry.path 本身就是
        // [name]，因此直接用 out_dir 即可（见 storage 模块文档的输出布局说明）。
        let root = if metainfo.is_single_file {
            out_dir.to_path_buf()
        } else {
            out_dir.join(&metainfo.name)
        };

        let mut files = Vec::with_capacity(metainfo.files.len());
        for (index, entry) in metainfo.files.iter().enumerate() {
            // 路径组件已由 metainfo 校验（非空、无分隔符、无 .. 等），这里只做拼接。
            let mut path = root.clone();
            for component in &entry.path {
                path.push(component);
            }
            // M30：创建/打开前逐级确认路径不含符号链接（防预置 symlink 把写入定向到输出目录之外）。
            Self::ensure_no_symlink(out_dir, &path)?;
            let lazy = priorities
                .get(index)
                .copied()
                .unwrap_or(FilePriority::Normal)
                == FilePriority::Skip;
            if !lazy {
                if let Some(parent) = path.parent() {
                    fs::create_dir_all(parent).map_err(|err| StorageError::CreateDir {
                        path: parent.display().to_string(),
                        detail: err.to_string(),
                    })?;
                }
                let file = OpenOptions::new()
                    .write(true)
                    .create(true)
                    // 不清空已有内容：长度由后面的 set_len 统一调整（为 M5 续传保留已有数据）。
                    .truncate(false)
                    .open(&path)
                    .map_err(|err| StorageError::PrepareFile {
                        path: path.display().to_string(),
                        detail: err.to_string(),
                    })?;
                // 仅长度不符时 set_len：避免无谓修改文件 mtime（M17 断点缓存依赖 mtime 快照）。
                let current_len = file.metadata().map(|meta| meta.len()).unwrap_or(u64::MAX);
                if current_len != entry.length {
                    file.set_len(entry.length)
                        .map_err(|err| StorageError::PrepareFile {
                            path: path.display().to_string(),
                            detail: err.to_string(),
                        })?;
                }
            }
            files.push(StoredFile {
                path,
                offset: entry.offset,
                length: entry.length,
                lazy,
            });
        }

        let v2 = metainfo.version == TorrentVersion::V2;
        let (piece_files, file_first_piece) = if v2 {
            metainfo
                .v2
                .as_ref()
                .map(|meta| (meta.piece_files.clone(), meta.file_first_piece.clone()))
                .unwrap_or_default()
        } else {
            (Vec::new(), Vec::new())
        };
        Ok(Self {
            piece_length: metainfo.piece_length,
            total_length: metainfo.total_length,
            piece_count: metainfo.piece_count,
            v2,
            piece_files,
            file_first_piece,
            files,
            out_dir: out_dir.to_path_buf(),
            read_cache: Mutex::new(ReadCache::default()),
        })
    }

    /// 取得读缓存锁（std Mutex 中毒时取回内部数据，不 panic）。
    fn lock_cache(&self) -> MutexGuard<'_, ReadCache> {
        self.read_cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// 写入第 `index` 个 piece 的完整数据（阻塞定位写；调用方用 `spawn_blocking` 包裹）。
    ///
    /// 全局区间 `[index * piece_length, min((index + 1) * piece_length, total_length))`
    /// 与每个文件的 `[offset, offset + length)` 求交，按文件顺序拆分写入；支持跨文件 piece。
    /// 每个涉及的文件按需打开、写完立即关闭（不长期持有句柄）。
    ///
    /// 等价于单条目调用 [`Storage::write_pieces`]。
    ///
    /// # 错误
    /// - `index >= piece_count`：[`StorageError::PieceOutOfRange`]；
    /// - `data.len()` 不等于该 piece 的期望长度：[`StorageError::PieceLength`]；
    /// - 打开或写入失败：[`StorageError::WriteFile`]。
    pub fn write_piece(&self, index: u32, data: &[u8]) -> Result<(), StorageError> {
        self.write_pieces(&[(index, data)])
    }

    /// 批量写入多个 piece 的完整数据（阻塞定位写；M26，调用方用 `spawn_blocking` 包裹）。
    ///
    /// 与逐个调用 [`Storage::write_piece`] 等价，但按文件分组：每个涉及的文件只打开一次
    /// （写完立即关闭，仍不长期持有句柄，`docs/plan.md` §3.7）。
    /// 所有条目在任何写入之前完成越界与长度校验——参数错误不会写入任何字节；
    /// 任一条目的 I/O 失败即返回错误（已写入的片段不回滚，调用方按 fatal 处理）。
    /// 写盘成功后失效读缓存中对应的 index。
    ///
    /// # 错误
    /// - 任一 `index >= piece_count`：[`StorageError::PieceOutOfRange`]；
    /// - 任一数据长度与该 piece 的期望长度不符：[`StorageError::PieceLength`]；
    /// - 打开或写入失败：[`StorageError::WriteFile`]（lazy 文件创建目录失败为 CreateDir）。
    pub fn write_pieces(&self, pieces: &[(u32, &[u8])]) -> Result<(), StorageError> {
        // 第一遍：校验全部条目并生成 (文件下标, 文件内偏移, 数据片段) 写入计划；
        // 此阶段不打开任何文件，参数错误不会产生部分写入。
        struct PlannedWrite<'a> {
            file_index: usize,
            file_offset: u64,
            data: &'a [u8],
        }
        let mut planned: Vec<PlannedWrite<'_>> = Vec::new();
        for &(index, data) in pieces {
            if index >= self.piece_count {
                return Err(StorageError::PieceOutOfRange {
                    index,
                    piece_count: self.piece_count,
                });
            }
            if self.v2 {
                let (file_index, file_offset, expected_len) = self.v2_piece_location(index)?;
                if data.len() != expected_len {
                    return Err(StorageError::PieceLength {
                        index,
                        expected: expected_len,
                        actual: data.len(),
                    });
                }
                planned.push(PlannedWrite {
                    file_index,
                    file_offset,
                    data,
                });
                continue;
            }
            let start = u64::from(index) * u64::from(self.piece_length);
            let end = (start + u64::from(self.piece_length)).min(self.total_length);
            let expected_len = (end - start) as usize;
            if data.len() != expected_len {
                return Err(StorageError::PieceLength {
                    index,
                    expected: expected_len,
                    actual: data.len(),
                });
            }
            for (file_index, file) in self.files.iter().enumerate() {
                let file_end = file.offset + file.length;
                let overlap_start = start.max(file.offset);
                let overlap_end = end.min(file_end);
                if overlap_start >= overlap_end {
                    continue;
                }
                let file_offset = overlap_start - file.offset;
                let data_start = (overlap_start - start) as usize;
                let data_end = (overlap_end - start) as usize;
                planned.push(PlannedWrite {
                    file_index,
                    file_offset,
                    data: &data[data_start..data_end],
                });
            }
        }

        // 第二遍：按文件分组写入（文件顺序，同文件内按偏移升序），每文件只打开一次。
        planned.sort_by_key(|a| (a.file_index, a.file_offset));
        let mut cursor = 0usize;
        while cursor < planned.len() {
            let file_index = planned[cursor].file_index;
            let mut group_end = cursor + 1;
            while group_end < planned.len() && planned[group_end].file_index == file_index {
                group_end += 1;
            }
            let Some(file) = self.files.get(file_index) else {
                // `planned` 只由上方遍历自身文件表生成，理论上不会越界；防御处理避免 panic。
                return Err(StorageError::PieceOutOfRange {
                    index: 0,
                    piece_count: self.piece_count,
                });
            };
            let handle = self.open_for_write(file)?;
            for item in &planned[cursor..group_end] {
                write_all_at(&handle, item.file_offset, item.data).map_err(|err| {
                    StorageError::WriteFile {
                        path: file.path.display().to_string(),
                        detail: err.to_string(),
                    }
                })?;
            }
            // 句柄在此处 drop（关闭），不留到下一次写入。
            cursor = group_end;
        }

        // 写盘成功后失效读缓存中的对应 index（缓存只保存与磁盘一致的数据）。
        if !pieces.is_empty() {
            let mut cache = self.lock_cache();
            for &(index, _) in pieces {
                cache.invalidate(index);
            }
        }
        Ok(())
    }

    /// 定位 v2 piece 所属文件下标、文件内偏移与实际长度（M23）。
    fn v2_piece_location(&self, index: u32) -> Result<(usize, u64, usize), StorageError> {
        let out_of_range = || StorageError::PieceOutOfRange {
            index,
            piece_count: self.piece_count,
        };
        let file_index = *self
            .piece_files
            .get(index as usize)
            .ok_or_else(out_of_range)?;
        let first_piece = self
            .file_first_piece
            .get(file_index as usize)
            .copied()
            .ok_or_else(out_of_range)?;
        let file = self
            .files
            .get(file_index as usize)
            .ok_or_else(out_of_range)?;
        let local = u64::from(index.saturating_sub(first_piece));
        let file_offset = local * u64::from(self.piece_length);
        let remaining = file.length.saturating_sub(file_offset);
        let expected_len = remaining.min(u64::from(self.piece_length)) as usize;
        Ok((file_index as usize, file_offset, expected_len))
    }

    /// 确认 `path` 相对 `out_dir` 的每个组件（含最后一级）都不是符号链接（M30 威胁用例）。
    ///
    /// 只检查相对组件（`out_dir` 本身由用户提供）；尚不存在的组件视为安全（稍后创建）。
    fn ensure_no_symlink(out_dir: &Path, path: &Path) -> Result<(), StorageError> {
        let relative = path.strip_prefix(out_dir).unwrap_or(path);
        let mut current = out_dir.to_path_buf();
        for component in relative.components() {
            current.push(component);
            if let Ok(meta) = fs::symlink_metadata(&current) {
                if meta.file_type().is_symlink() {
                    return Err(StorageError::Symlink {
                        path: current.display().to_string(),
                    });
                }
            }
        }
        Ok(())
    }

    /// 打开单个文件用于写入（写完由调用方立即关闭）。
    ///
    /// `Skip` 文件（v1 跨文件边界 piece 的边界字节；M13）：按需创建父目录与文件；
    /// 选中文件仍要求已由 `prepare_with_priorities` 创建，缺失时报 WriteFile。
    fn open_for_write(&self, file: &StoredFile) -> Result<File, StorageError> {
        // M30：写入/惰性创建前再次检查（缩小 prepare 之后路径被替换为 symlink 的窗口）。
        Self::ensure_no_symlink(&self.out_dir, &file.path)?;
        if file.lazy {
            if let Some(parent) = file.path.parent() {
                fs::create_dir_all(parent).map_err(|err| StorageError::CreateDir {
                    path: parent.display().to_string(),
                    detail: err.to_string(),
                })?;
            }
            OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .open(&file.path)
        } else {
            OpenOptions::new().write(true).open(&file.path)
        }
        .map_err(|err| StorageError::WriteFile {
            path: file.path.display().to_string(),
            detail: err.to_string(),
        })
    }

    /// 从单个文件的 `file_offset` 读满 `buf`（`Skip` 文件缺失/截短时填 0）。
    fn read_file_range(
        &self,
        file: &StoredFile,
        file_offset: u64,
        buf: &mut [u8],
    ) -> Result<(), StorageError> {
        let handle = match OpenOptions::new().read(true).open(&file.path) {
            Ok(handle) => handle,
            // `Skip` 文件尚未创建（没有写过边界 piece）：该段保持 0（校验自然失败）。
            Err(err) if file.lazy && err.kind() == io::ErrorKind::NotFound => {
                buf.fill(0);
                return Ok(());
            }
            Err(err) => {
                return Err(StorageError::ReadFile {
                    path: file.path.display().to_string(),
                    detail: err.to_string(),
                });
            }
        };
        if let Err(err) = read_exact_at(&handle, file_offset, buf) {
            // `Skip` 文件被截短：整段填 0，保持结果确定（校验不通过 → 视为未拥有）。
            if file.lazy && err.kind() == io::ErrorKind::UnexpectedEof {
                buf.fill(0);
                return Ok(());
            }
            return Err(StorageError::ReadFile {
                path: file.path.display().to_string(),
                detail: err.to_string(),
            });
        }
        Ok(())
    }

    /// 读取第 `index` 个 piece 的完整数据（阻塞定位读；用于启动重校验）。
    ///
    /// 与 [`Storage::write_piece`] 对称：按全局偏移与各文件求交后分别读取。
    /// 每个涉及的文件按需打开、读完立即关闭。
    ///
    /// # 错误
    /// - `index >= piece_count`：[`StorageError::PieceOutOfRange`]；
    /// - 打开失败或文件被截短导致读不满：[`StorageError::ReadFile`]。
    pub fn read_piece(&self, index: u32) -> Result<Vec<u8>, StorageError> {
        if index >= self.piece_count {
            return Err(StorageError::PieceOutOfRange {
                index,
                piece_count: self.piece_count,
            });
        }
        if self.v2 {
            let (file_index, file_offset, len) = self.v2_piece_location(index)?;
            let Some(file) = self.files.get(file_index) else {
                return Err(StorageError::PieceOutOfRange {
                    index,
                    piece_count: self.piece_count,
                });
            };
            let mut data = vec![0u8; len];
            self.read_file_range(file, file_offset, &mut data)?;
            return Ok(data);
        }
        let start = u64::from(index) * u64::from(self.piece_length);
        let end = (start + u64::from(self.piece_length)).min(self.total_length);
        let len = (end - start) as usize;
        let mut data = vec![0u8; len];
        for file in &self.files {
            let file_end = file.offset + file.length;
            let overlap_start = start.max(file.offset);
            let overlap_end = end.min(file_end);
            if overlap_start >= overlap_end {
                continue;
            }
            let file_offset = overlap_start - file.offset;
            let data_start = (overlap_start - start) as usize;
            let data_end = (overlap_end - start) as usize;
            self.read_file_range(file, file_offset, &mut data[data_start..data_end])?;
        }
        Ok(data)
    }

    /// 读取第 `index` 个 piece 并经过共享读缓存（M26；阻塞，调用方用 `spawn_blocking` 包裹）。
    ///
    /// 命中缓存时直接返回 `Arc` 句柄（不读盘）；未命中则读取磁盘并把结果加入缓存
    /// （超过 [`READ_CACHE_MAX_BYTES`] 时淘汰最久未用的条目；单 piece 大于上限时不缓存）。
    /// 写盘成功后对应缓存条目被失效；缓存只是优化，不影响正确性。
    ///
    /// # 错误
    /// 与 [`Storage::read_piece`] 相同。
    pub fn read_piece_cached(&self, index: u32) -> Result<Arc<Vec<u8>>, StorageError> {
        if let Some(data) = self.lock_cache().get(index) {
            return Ok(data);
        }
        let data = Arc::new(self.read_piece(index)?);
        self.lock_cache().insert(index, Arc::clone(&data));
        Ok(data)
    }

    /// 启动重校验的批量读（M26）：对 `needed` 位图中的 piece 读取已有数据并校验哈希，
    /// 返回已拥有的 piece 位图。
    ///
    /// 把连续 needed piece 划分为不超过 [`VERIFY_WINDOW_BYTES`] 字节的窗口（每窗口至少 1 个
    /// piece），窗口内每个涉及的文件只打开一次、按偏移顺序读入窗口缓冲后再逐 piece 调用
    /// [`Metainfo::verify_piece`]。非 needed piece 不读不校验（保持 M13 语义）。
    /// 窗口段按 [`Metainfo::segments_for_piece`] 定位，因此 v1 线性布局、跨文件 piece 与 v2
    /// 文件对齐布局统一适用。
    ///
    /// `Skip` 文件缺失或截短时对应区段填 0（校验自然失败）；选中文件缺失/截短返回
    /// [`StorageError::ReadFile`]（与逐 piece [`Storage::read_piece`] 的行为一致）。
    ///
    /// 不经过读缓存（启动时缓存为空，且重校验是一次性顺序读）。
    ///
    /// # 错误
    /// - 打开失败或文件被截短导致读不满：[`StorageError::ReadFile`]。
    pub fn verify_pieces(
        &self,
        metainfo: &Metainfo,
        needed: &Bitfield,
    ) -> Result<Bitfield, StorageError> {
        let mut owned = Bitfield::empty(self.piece_count);
        let mut start = 0u32;
        while start < self.piece_count {
            if !needed.has(start) {
                start += 1;
                continue;
            }
            // 收集连续 needed piece，直到达到窗口字节上限（至少 1 个 piece）。
            let mut end = start;
            let mut window_bytes = 0u64;
            while end < self.piece_count && needed.has(end) {
                let len = u64::from(metainfo.piece_len(end));
                if end > start && window_bytes + len > VERIFY_WINDOW_BYTES {
                    break;
                }
                window_bytes += len;
                end += 1;
            }

            // 窗口缓冲：按 piece 顺序累积；收集各 piece 在窗口内的槽位与文件读取段。
            let mut buffer = vec![0u8; window_bytes as usize];
            let mut reads: Vec<WindowRead> = Vec::new();
            let mut piece_slots: Vec<(u32, usize, usize)> =
                Vec::with_capacity((end - start) as usize);
            let mut cursor = 0usize;
            for index in start..end {
                let slot_start = cursor;
                for segment in metainfo.segments_for_piece(index) {
                    if segment.file_index >= self.files.len() {
                        // 元数据与 Storage 不一致时防御性忽略（对应区域保持 0，校验失败）。
                        continue;
                    }
                    reads.push(WindowRead {
                        file_index: segment.file_index,
                        file_offset: segment.file_offset,
                        buf_offset: cursor + segment.piece_offset as usize,
                        len: segment.len as usize,
                    });
                }
                cursor += metainfo.piece_len(index) as usize;
                piece_slots.push((index, slot_start, cursor));
            }

            // 按文件分组（文件顺序、同文件内按偏移升序）读取，每文件只打开一次。
            reads.sort_by_key(|a| (a.file_index, a.file_offset));
            let mut i = 0usize;
            while i < reads.len() {
                let file_index = reads[i].file_index;
                let mut j = i + 1;
                while j < reads.len() && reads[j].file_index == file_index {
                    j += 1;
                }
                let Some(file) = self.files.get(file_index) else {
                    i = j;
                    continue;
                };
                let handle = match OpenOptions::new().read(true).open(&file.path) {
                    Ok(handle) => Some(handle),
                    // `Skip` 文件尚未创建：该段保持 0（校验自然失败）。
                    Err(err) if file.lazy && err.kind() == io::ErrorKind::NotFound => None,
                    Err(err) => {
                        return Err(StorageError::ReadFile {
                            path: file.path.display().to_string(),
                            detail: err.to_string(),
                        });
                    }
                };
                if let Some(handle) = handle {
                    for read in &reads[i..j] {
                        let slice = &mut buffer[read.buf_offset..read.buf_offset + read.len];
                        if let Err(err) = read_exact_at(&handle, read.file_offset, slice) {
                            // `Skip` 文件被截短：整段填 0，保持结果确定（校验不通过）。
                            if file.lazy && err.kind() == io::ErrorKind::UnexpectedEof {
                                slice.fill(0);
                                continue;
                            }
                            return Err(StorageError::ReadFile {
                                path: file.path.display().to_string(),
                                detail: err.to_string(),
                            });
                        }
                    }
                }
                // 句柄在此处 drop（关闭）。
                i = j;
            }

            for (index, slot_start, slot_end) in piece_slots {
                if metainfo.verify_piece(index, &buffer[slot_start..slot_end]) {
                    owned.set(index);
                }
            }
            start = end;
        }
        Ok(owned)
    }
}

/// 在 `offset` 处写入整个 `buf`（阻塞定位写；循环处理部分写入）。
///
/// Unix 使用 `write_at`，Windows 使用 `seek_write`（`docs/plan.md` §3.7）。
fn write_all_at(file: &File, mut offset: u64, mut buf: &[u8]) -> io::Result<()> {
    while !buf.is_empty() {
        #[cfg(unix)]
        let written = file.write_at(buf, offset)?;
        #[cfg(windows)]
        let written = file.seek_write(buf, offset)?;
        if written == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "定位写返回 0 字节",
            ));
        }
        offset += written as u64;
        buf = &buf[written..];
    }
    Ok(())
}

/// 从 `offset` 处读满 `buf`（阻塞定位读；循环处理部分读取）。
///
/// Unix 使用 `read_at`，Windows 使用 `seek_read`（`docs/plan.md` §3.7）。
/// 文件提前结束时返回 `UnexpectedEof`。
fn read_exact_at(file: &File, offset: u64, buf: &mut [u8]) -> io::Result<()> {
    let mut filled = 0usize;
    while filled < buf.len() {
        #[cfg(unix)]
        let read = file.read_at(&mut buf[filled..], offset + filled as u64)?;
        #[cfg(windows)]
        let read = file.seek_read(&mut buf[filled..], offset + filled as u64)?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "定位读提前到达文件末尾",
            ));
        }
        filled += read;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const SINGLE_ONE_PIECE: &[u8] = include_bytes!("../../../fixtures/single-one-piece.torrent");
    const SINGLE_EXACT: &[u8] = include_bytes!("../../../fixtures/single-exact.torrent");
    const MULTI_MIXED: &[u8] = include_bytes!("../../../fixtures/multi-mixed.torrent");

    /// 解析夹具得到 Metainfo。
    fn fixture_metainfo(bytes: &[u8]) -> Metainfo {
        crate::metainfo::from_bytes(bytes).expect("夹具应可解析")
    }

    /// 生成确定性字节序列。
    fn pattern(len: usize, seed: u8) -> Vec<u8> {
        (0..len)
            .map(|index| (index as u8).wrapping_mul(31).wrapping_add(seed))
            .collect()
    }

    #[test]
    fn prepare_creates_nested_out_dir_and_single_file() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let out = dir.path().join("nested").join("out");
        let metainfo = fixture_metainfo(SINGLE_ONE_PIECE);
        let storage = Storage::prepare(&out, &metainfo).expect("准备存储应成功");
        let path = out.join("hello.bin");
        assert!(path.is_file(), "应创建 hello.bin");
        assert_eq!(
            fs::metadata(&path).expect("metadata").len(),
            1000,
            "文件长度应被设置为声明长度"
        );
        // 占位：storage 在本次调用中没有被写入，只验证可用。
        let _ = storage;
    }

    #[test]
    fn writes_single_piece_file() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let metainfo = fixture_metainfo(SINGLE_ONE_PIECE);
        let storage = Storage::prepare(dir.path(), &metainfo).expect("准备存储应成功");
        let piece = pattern(1000, 0x5A);
        storage.write_piece(0, &piece).expect("写入 piece 应成功");
        let written = fs::read(dir.path().join("hello.bin")).expect("读回文件失败");
        assert_eq!(written, piece);
    }

    #[test]
    fn writes_pieces_at_global_offsets_in_any_order() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let metainfo = fixture_metainfo(SINGLE_EXACT);
        let storage = Storage::prepare(dir.path(), &metainfo).expect("准备存储应成功");
        let piece0 = pattern(16384, 0x11);
        let piece1 = pattern(16384, 0x22);
        // 先写第二块再写第一块：定位写应落在正确偏移。
        storage
            .write_piece(1, &piece1)
            .expect("写入 piece 1 应成功");
        storage
            .write_piece(0, &piece0)
            .expect("写入 piece 0 应成功");
        let written = fs::read(dir.path().join("exact.bin")).expect("读回文件失败");
        let mut expected = piece0;
        expected.extend_from_slice(&piece1);
        assert_eq!(written, expected);
    }

    #[test]
    fn writes_multi_file_piece_across_files() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let metainfo = fixture_metainfo(MULTI_MIXED);
        let storage = Storage::prepare(dir.path(), &metainfo).expect("准备存储应成功");

        // 多文件夹具：a.txt 20000 B、sub/b.bin 5000 B、empty.txt 0 B；piece 16384。
        let piece0 = pattern(16384, 0x01);
        let piece1 = pattern(3616 + 5000, 0x02);
        storage
            .write_piece(0, &piece0)
            .expect("写入 piece 0 应成功");
        storage
            .write_piece(1, &piece1)
            .expect("写入 piece 1 应成功");

        // 多文件输出在 <out>/<info.name>/ 目录下（与标准客户端一致）。
        let root = dir.path().join("multi-mixed");
        let a_txt = fs::read(root.join("a.txt")).expect("读回 a.txt 失败");
        let mut expected_a = piece0;
        expected_a.extend_from_slice(&piece1[..3616]);
        assert_eq!(a_txt, expected_a);

        let b_bin = fs::read(root.join("sub").join("b.bin")).expect("读回 sub/b.bin 失败");
        assert_eq!(b_bin, &piece1[3616..]);

        let empty = fs::read(root.join("empty.txt")).expect("读回 empty.txt 失败");
        assert!(empty.is_empty(), "空文件应存在且长度为 0");
        assert!(
            !dir.path().join("a.txt").exists(),
            "多文件不应直接写到输出目录根下"
        );
    }

    #[test]
    fn rejects_out_of_range_piece_index() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let metainfo = fixture_metainfo(SINGLE_ONE_PIECE);
        let storage = Storage::prepare(dir.path(), &metainfo).expect("准备存储应成功");
        match storage.write_piece(1, &[]) {
            Err(StorageError::PieceOutOfRange { index, piece_count }) => {
                assert_eq!(index, 1);
                assert_eq!(piece_count, 1);
            }
            other => panic!("期望 PieceOutOfRange，实际：{other:?}"),
        }
    }

    #[test]
    fn rejects_wrong_piece_data_length() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let metainfo = fixture_metainfo(SINGLE_ONE_PIECE);
        let storage = Storage::prepare(dir.path(), &metainfo).expect("准备存储应成功");
        match storage.write_piece(0, &[0u8; 999]) {
            Err(StorageError::PieceLength {
                index,
                expected,
                actual,
            }) => {
                assert_eq!(index, 0);
                assert_eq!(expected, 1000);
                assert_eq!(actual, 999);
            }
            other => panic!("期望 PieceLength，实际：{other:?}"),
        }
        // 最后一块不足 piece_length 的合法长度也不接受错误长度（多了 1 字节）。
        assert!(matches!(
            storage.write_piece(0, &[0u8; 1001]),
            Err(StorageError::PieceLength { .. })
        ));
    }

    #[test]
    fn prepare_resizes_existing_file_to_declared_length() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let path = dir.path().join("hello.bin");
        fs::write(&path, vec![0xEE; 5000]).expect("写入预置文件失败");
        let metainfo = fixture_metainfo(SINGLE_ONE_PIECE);
        Storage::prepare(dir.path(), &metainfo).expect("准备存储应成功");
        assert_eq!(
            fs::metadata(&path).expect("metadata").len(),
            1000,
            "已有文件应被调整到声明长度"
        );
    }

    #[test]
    fn write_piece_fails_when_file_missing() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let metainfo = fixture_metainfo(SINGLE_EXACT);
        let storage = Storage::prepare(dir.path(), &metainfo).expect("准备存储应成功");
        fs::remove_file(dir.path().join("exact.bin")).expect("删除文件失败");
        assert!(matches!(
            storage.write_piece(0, &pattern(16384, 0)),
            Err(StorageError::WriteFile { .. })
        ));
    }

    #[test]
    fn reads_pieces_back_at_global_offsets() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let metainfo = fixture_metainfo(SINGLE_EXACT);
        let storage = Storage::prepare(dir.path(), &metainfo).expect("准备存储应成功");
        let piece0 = pattern(16384, 0x11);
        let piece1 = pattern(16384, 0x22);
        storage
            .write_piece(0, &piece0)
            .expect("写入 piece 0 应成功");
        storage
            .write_piece(1, &piece1)
            .expect("写入 piece 1 应成功");
        assert_eq!(storage.read_piece(0).expect("读取 piece 0"), piece0);
        assert_eq!(storage.read_piece(1).expect("读取 piece 1"), piece1);
    }

    #[test]
    fn reads_multi_file_piece_across_files() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let metainfo = fixture_metainfo(MULTI_MIXED);
        let storage = Storage::prepare(dir.path(), &metainfo).expect("准备存储应成功");
        let piece0 = pattern(16384, 0x01);
        let piece1 = pattern(3616 + 5000, 0x02);
        storage
            .write_piece(0, &piece0)
            .expect("写入 piece 0 应成功");
        storage
            .write_piece(1, &piece1)
            .expect("写入 piece 1 应成功");
        // 跨文件 piece 1 读取时应还原为连续数据。
        assert_eq!(storage.read_piece(0).expect("读取 piece 0"), piece0);
        assert_eq!(storage.read_piece(1).expect("读取 piece 1"), piece1);
    }

    #[test]
    fn read_piece_rejects_out_of_range_index() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let metainfo = fixture_metainfo(SINGLE_ONE_PIECE);
        let storage = Storage::prepare(dir.path(), &metainfo).expect("准备存储应成功");
        assert!(matches!(
            storage.read_piece(1),
            Err(StorageError::PieceOutOfRange { .. })
        ));
    }

    #[test]
    fn read_piece_fails_when_file_truncated() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let metainfo = fixture_metainfo(SINGLE_EXACT);
        let storage = Storage::prepare(dir.path(), &metainfo).expect("准备存储应成功");
        // 外部把文件截短：piece 1 将读不满。
        let file = OpenOptions::new()
            .write(true)
            .open(dir.path().join("exact.bin"))
            .expect("打开失败");
        file.set_len(100).expect("截断失败");
        assert!(matches!(
            storage.read_piece(1),
            Err(StorageError::ReadFile { .. })
        ));
    }

    #[test]
    fn prepare_with_priorities_skips_unselected_and_writes_boundary_lazily() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        // 夹具：a.txt(20000) + sub/b.bin(5000) + empty.txt(0)，piece 16384；
        // piece0 仅 a，piece1 跨 a(尾 3616) + b(5000)。
        let metainfo = fixture_metainfo(MULTI_MIXED);
        let priorities = [FilePriority::Normal, FilePriority::Skip, FilePriority::Skip];
        let storage =
            Storage::prepare_with_priorities(dir.path(), &metainfo, &priorities).expect("准备失败");
        let root = dir.path().join("multi-mixed");
        assert!(root.join("a.txt").is_file(), "选中文件应创建");
        assert!(
            !root.join("sub").join("b.bin").exists(),
            "Skip 文件不应预先创建"
        );
        assert!(!root.join("empty.txt").exists(), "Skip 的空文件不应创建");

        let piece0 = pattern(16384, 0x01);
        let piece1 = pattern(3616 + 5000, 0x02);
        storage.write_piece(0, &piece0).expect("写 piece0 失败");
        storage.write_piece(1, &piece1).expect("写边界 piece1 失败");

        let mut expected_a = piece0.clone();
        expected_a.extend_from_slice(&piece1[..3616]);
        assert_eq!(
            fs::read(root.join("a.txt")).expect("读回 a.txt 失败"),
            expected_a
        );
        // 边界 Skip 文件被惰性创建，只包含跨文件 piece 的边界字节。
        assert_eq!(
            fs::read(root.join("sub").join("b.bin")).expect("读回边界 b.bin 失败"),
            &piece1[3616..]
        );
        // 边界 piece 可被完整读回（用于重启重校验）。
        assert_eq!(storage.read_piece(0).expect("读 piece0"), piece0);
        assert_eq!(storage.read_piece(1).expect("读 piece1"), piece1);
    }

    #[test]
    fn missing_skipped_file_reads_as_zeros() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let metainfo = fixture_metainfo(MULTI_MIXED);
        let priorities = [FilePriority::Normal, FilePriority::Skip, FilePriority::Skip];
        let storage =
            Storage::prepare_with_priorities(dir.path(), &metainfo, &priorities).expect("准备失败");
        storage
            .write_piece(0, &pattern(16384, 0x01))
            .expect("写 piece0 失败");
        // b 尚未创建：边界 piece1 中 b 段以 0 填充（a 段也尚未写入，同为 0）。
        let piece1 = storage.read_piece(1).expect("缺失 Skip 文件应以 0 填充");
        assert_eq!(piece1.len(), 3616 + 5000);
        assert!(piece1.iter().all(|byte| *byte == 0));
    }

    // ---------- M26：批量写 / 批量重校验 / 读缓存 ----------

    /// 构造单文件 Metainfo（真实 SHA-1 piece 哈希、V1 布局、文件名 `file.bin`）。
    fn single_file_metainfo(piece_length: u32, data: &[u8]) -> Metainfo {
        use sha1::{Digest, Sha1};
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
            files: vec![crate::metainfo::FileEntry {
                path: vec!["file.bin".to_string()],
                length: data.len() as u64,
                offset: 0,
            }],
            trackers: Vec::new(),
            tracker_tiers: Vec::new(),
            url_list: Vec::new(),
            private: false,
            version: TorrentVersion::V1,
            v2: None,
        }
    }

    /// 构造多文件 Metainfo（真实 SHA-1 piece 哈希）：a.txt(20000) + sub/b.bin(5000) +
    /// empty.txt(0)，piece 16384，piece1 跨 a/b 两文件（布局与 multi-mixed 夹具一致）。
    fn multifile_metainfo(stream: &[u8]) -> Metainfo {
        use sha1::{Digest, Sha1};
        let piece_hashes: Vec<[u8; 20]> = stream
            .chunks(16384)
            .map(|chunk| Sha1::digest(chunk).into())
            .collect();
        Metainfo {
            info_hash: [0x6B; 20],
            name: "multi".to_string(),
            piece_length: 16384,
            piece_count: piece_hashes.len() as u32,
            piece_hashes,
            total_length: stream.len() as u64,
            is_single_file: false,
            files: vec![
                crate::metainfo::FileEntry {
                    path: vec!["a.txt".to_string()],
                    length: 20000,
                    offset: 0,
                },
                crate::metainfo::FileEntry {
                    path: vec!["sub".to_string(), "b.bin".to_string()],
                    length: 5000,
                    offset: 20000,
                },
                crate::metainfo::FileEntry {
                    path: vec!["empty.txt".to_string()],
                    length: 0,
                    offset: 25000,
                },
            ],
            trackers: Vec::new(),
            tracker_tiers: Vec::new(),
            url_list: Vec::new(),
            private: false,
            version: TorrentVersion::V1,
            v2: None,
        }
    }

    /// 构造 v2 单文件 Metainfo（真实 merkle piece 层；复用 `v2` 与 bencode 节点）。
    fn v2_single_file_metainfo(name: &str, piece_length: u32, data: &[u8]) -> Metainfo {
        use crate::bencode::Node;
        let root = crate::v2::file_root(data).expect("v2 file root");
        let layer = crate::v2::piece_layer(data, piece_length);
        let mut leaf_fields = vec![("length", Node::integer(data.len() as i64))];
        leaf_fields.push(("pieces root", Node::bytes(root.to_vec())));
        let tree = Node::dict(vec![(
            name,
            Node::dict(vec![("", Node::dict(leaf_fields))]),
        )]);
        let info = Node::dict(vec![
            ("file tree", tree),
            ("meta version", Node::integer(2)),
            ("name", Node::bytes(name.as_bytes().to_vec())),
            ("piece length", Node::integer(i64::from(piece_length))),
        ]);
        let mut layer_entries = Vec::new();
        if !layer.is_empty() {
            let mut bytes = Vec::with_capacity(layer.len() * 32);
            for hash in &layer {
                bytes.extend_from_slice(hash);
            }
            layer_entries.push((root.to_vec(), Node::bytes(bytes)));
        }
        let torrent = Node::dict(vec![
            ("info", info),
            ("piece layers", Node::dict(layer_entries)),
        ]);
        crate::metainfo::from_bytes(&torrent.encode()).expect("v2 torrent 应合法")
    }

    /// 构造「全部 needed」位图。
    fn all_needed(piece_count: u32) -> crate::peer::bitfield::Bitfield {
        let mut bitfield = crate::peer::bitfield::Bitfield::empty(piece_count);
        for index in 0..piece_count {
            bitfield.set(index);
        }
        bitfield
    }

    /// 逐 piece 读盘校验（M26 之前的实现），用于与 [`Storage::verify_pieces`] 对照。
    fn verify_piece_by_piece(
        metainfo: &Metainfo,
        storage: &Storage,
        needed: &crate::peer::bitfield::Bitfield,
    ) -> Result<crate::peer::bitfield::Bitfield, StorageError> {
        let mut owned = crate::peer::bitfield::Bitfield::empty(metainfo.piece_count);
        for index in 0..metainfo.piece_count {
            if !needed.has(index) {
                continue;
            }
            let data = storage.read_piece(index)?;
            if metainfo.verify_piece(index, &data) {
                owned.set(index);
            }
        }
        Ok(owned)
    }

    #[test]
    fn write_pieces_batch_matches_individual_writes() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let metainfo = fixture_metainfo(MULTI_MIXED);
        let storage = Storage::prepare(dir.path(), &metainfo).expect("准备失败");
        let piece0 = pattern(16384, 0x01);
        let piece1 = pattern(3616 + 5000, 0x02);
        // 乱序批次：piece1（跨 a/b 两文件）与 piece0。
        storage
            .write_pieces(&[(1, &piece1), (0, &piece0)])
            .expect("批量写应成功");
        let root = dir.path().join("multi-mixed");
        let mut expected_a = piece0.clone();
        expected_a.extend_from_slice(&piece1[..3616]);
        assert_eq!(
            fs::read(root.join("a.txt")).expect("读 a.txt 失败"),
            expected_a
        );
        assert_eq!(
            fs::read(root.join("sub").join("b.bin")).expect("读 b.bin 失败"),
            &piece1[3616..]
        );
        assert_eq!(storage.read_piece(0).expect("读 piece0"), piece0);
        assert_eq!(storage.read_piece(1).expect("读 piece1"), piece1);
        // 空批次是合法的无操作。
        storage.write_pieces(&[]).expect("空批次应成功");
    }

    #[test]
    fn write_pieces_rejects_invalid_batch_without_writing() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let metainfo = fixture_metainfo(SINGLE_EXACT);
        let storage = Storage::prepare(dir.path(), &metainfo).expect("准备失败");
        let good = pattern(16384, 0x33);
        let bad = pattern(16383, 0x44);
        // 含越界 index：整批拒绝，不写任何数据。
        assert!(matches!(
            storage.write_pieces(&[(0, &good), (9, &good)]),
            Err(StorageError::PieceOutOfRange {
                index: 9,
                piece_count: 2
            })
        ));
        assert_eq!(
            fs::read(dir.path().join("exact.bin")).expect("读回失败"),
            vec![0u8; 32768],
            "越界批次不应写入任何字节"
        );
        // 含长度不符：整批拒绝。
        assert!(matches!(
            storage.write_pieces(&[(0, &good), (1, &bad)]),
            Err(StorageError::PieceLength {
                index: 1,
                expected: 16384,
                actual: 16383
            })
        ));
        assert_eq!(
            fs::read(dir.path().join("exact.bin")).expect("读回失败"),
            vec![0u8; 32768],
            "长度错误批次不应写入任何字节"
        );
    }

    #[test]
    fn write_pieces_batch_lazily_creates_skipped_boundary_file() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let metainfo = fixture_metainfo(MULTI_MIXED);
        let priorities = [FilePriority::Normal, FilePriority::Skip, FilePriority::Skip];
        let storage =
            Storage::prepare_with_priorities(dir.path(), &metainfo, &priorities).expect("准备失败");
        let piece0 = pattern(16384, 0x01);
        let piece1 = pattern(3616 + 5000, 0x02);
        storage
            .write_pieces(&[(0, &piece0), (1, &piece1)])
            .expect("批量写应成功");
        let root = dir.path().join("multi-mixed");
        let mut expected_a = piece0;
        expected_a.extend_from_slice(&piece1[..3616]);
        assert_eq!(
            fs::read(root.join("a.txt")).expect("读 a.txt 失败"),
            expected_a
        );
        assert_eq!(
            fs::read(root.join("sub").join("b.bin")).expect("读 b.bin 失败"),
            &piece1[3616..]
        );
    }

    #[test]
    fn write_pieces_batch_supports_v2_layout() {
        let piece_length = 32768u32;
        let data: Vec<u8> = (0..5 * 16384).map(|i| (i % 251) as u8).collect();
        let metainfo = v2_single_file_metainfo("file.bin", piece_length, &data);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let storage = Storage::prepare(dir.path(), &metainfo).expect("准备失败");
        // v2：piece 0/1 为 32768 字节，piece 2 为 16384 字节（短末 piece）。
        let piece0 = &data[..32768];
        let piece1 = &data[32768..65536];
        let piece2 = &data[65536..];
        storage
            .write_pieces(&[(2, piece2), (0, piece0), (1, piece1)])
            .expect("v2 批量写应成功");
        assert_eq!(
            fs::read(dir.path().join("file.bin")).expect("读回失败"),
            data
        );
        let needed = all_needed(3);
        let owned = storage
            .verify_pieces(&metainfo, &needed)
            .expect("v2 批量校验应成功");
        assert_eq!(
            owned,
            verify_piece_by_piece(&metainfo, &storage, &needed).expect("对照")
        );
        assert_eq!(owned.count(), 3);
    }

    #[test]
    fn verify_pieces_matches_per_piece_verification() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let stream: Vec<u8> = (0..25000usize)
            .map(|i| (i.wrapping_mul(31).wrapping_add(7) % 256) as u8)
            .collect();
        let metainfo = multifile_metainfo(&stream);
        let storage = Storage::prepare(dir.path(), &metainfo).expect("准备失败");
        let piece0 = stream[..16384].to_vec();
        let piece1 = stream[16384..].to_vec();
        storage.write_piece(0, &piece0).expect("写 piece0 失败");

        // piece1 未写（全 0 不匹配）：只拥有 piece0。
        let needed = all_needed(metainfo.piece_count);
        let owned = storage.verify_pieces(&metainfo, &needed).expect("校验失败");
        assert_eq!(
            owned,
            verify_piece_by_piece(&metainfo, &storage, &needed).expect("对照失败")
        );
        assert!(owned.has(0));
        assert!(!owned.has(1));

        // 写入正确的 piece1 后两者都通过。
        storage.write_piece(1, &piece1).expect("写 piece1 失败");
        let owned = storage.verify_pieces(&metainfo, &needed).expect("校验失败");
        assert_eq!(
            owned,
            verify_piece_by_piece(&metainfo, &storage, &needed).expect("对照失败")
        );
        assert!(owned.has(0) && owned.has(1));

        // 只 needed piece0：只校验 piece0（忽略 piece1）。
        let mut only0 = crate::peer::bitfield::Bitfield::empty(2);
        only0.set(0);
        let owned = storage.verify_pieces(&metainfo, &only0).expect("校验失败");
        assert!(owned.has(0));
        assert!(!owned.has(1));
    }

    #[test]
    fn verify_pieces_spans_multiple_windows_and_skips_missing_skip_files() {
        // 9 个 1 MiB piece：覆盖多个 4 MiB 校验窗口。
        let piece_length = 1024 * 1024u32;
        let piece_count = 9u32;
        let mut data = vec![0u8; piece_length as usize * piece_count as usize];
        for index in 0..piece_count {
            let start = index as usize * piece_length as usize;
            let end = start + piece_length as usize;
            for (offset, byte) in data[start..end].iter_mut().enumerate() {
                *byte = (offset as u32).wrapping_mul(31).wrapping_add(index * 7) as u8;
            }
        }
        let metainfo = single_file_metainfo(piece_length, &data);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let storage = Storage::prepare(dir.path(), &metainfo).expect("准备失败");
        // 写前 5 个正确；后 4 个保持 0（不匹配）。
        for index in 0..5u32 {
            let start = index as usize * piece_length as usize;
            let end = start + piece_length as usize;
            storage
                .write_piece(index, &data[start..end])
                .expect("写 piece 失败");
        }
        let needed = all_needed(piece_count);
        let owned = storage.verify_pieces(&metainfo, &needed).expect("校验失败");
        assert_eq!(owned.count(), 5, "跨窗口校验应只拥有前 5 个 piece");
        for index in 0..5u32 {
            assert!(owned.has(index));
        }
        for index in 5..piece_count {
            assert!(!owned.has(index));
        }
        let compared = verify_piece_by_piece(&metainfo, &storage, &needed).expect("对照失败");
        assert_eq!(owned, compared);

        // Skip 文件缺失时以 0 填充（校验自然失败），选中文件正常校验。
        let multi_stream: Vec<u8> = (0..25000usize)
            .map(|i| (i.wrapping_mul(31).wrapping_add(7) % 256) as u8)
            .collect();
        let multi = multifile_metainfo(&multi_stream);
        let priorities = [FilePriority::Normal, FilePriority::Skip, FilePriority::Skip];
        let skip_storage =
            Storage::prepare_with_priorities(&dir.path().join("skip"), &multi, &priorities)
                .expect("准备失败");
        skip_storage
            .write_piece(0, &multi_stream[..16384])
            .expect("写 piece0 失败");
        let owned = skip_storage
            .verify_pieces(&multi, &all_needed(2))
            .expect("校验失败");
        assert!(owned.has(0));
        assert!(!owned.has(1), "缺失 Skip 文件部分为 0，校验不应通过");
    }

    #[test]
    fn verify_pieces_reports_truncated_selected_file() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let metainfo = fixture_metainfo(SINGLE_EXACT);
        let storage = Storage::prepare(dir.path(), &metainfo).expect("准备失败");
        let file = OpenOptions::new()
            .write(true)
            .open(dir.path().join("exact.bin"))
            .expect("打开失败");
        file.set_len(100).expect("截断失败");
        assert!(matches!(
            storage.verify_pieces(&metainfo, &all_needed(2)),
            Err(StorageError::ReadFile { .. })
        ));
    }

    #[test]
    fn read_piece_cached_serves_from_cache_and_invalidates_on_write() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let metainfo = fixture_metainfo(SINGLE_EXACT);
        let storage = Storage::prepare(dir.path(), &metainfo).expect("准备失败");
        let piece0 = pattern(16384, 0x11);
        storage.write_piece(0, &piece0).expect("写 piece0 失败");
        // 首次读取从磁盘读取并填充缓存。
        let cached = storage.read_piece_cached(0).expect("读取应成功");
        assert_eq!(cached.as_slice(), piece0.as_slice());

        // 删除底层文件：已缓存的 piece0 仍可读（命中缓存），未缓存的 piece1 失败。
        fs::remove_file(dir.path().join("exact.bin")).expect("删除失败");
        let hit = storage.read_piece_cached(0).expect("应命中缓存");
        assert_eq!(hit.as_slice(), piece0.as_slice());
        assert!(matches!(
            storage.read_piece_cached(1),
            Err(StorageError::ReadFile { .. })
        ));

        // 写盘成功会失效缓存：手动重建文件后重写 piece0（成功），再删除文件，读取应失败。
        fs::write(dir.path().join("exact.bin"), vec![0u8; 32768]).expect("重建文件失败");
        storage.write_piece(0, &piece0).expect("重写 piece0 失败");
        fs::remove_file(dir.path().join("exact.bin")).expect("删除失败");
        assert!(
            matches!(
                storage.read_piece_cached(0),
                Err(StorageError::ReadFile { .. })
            ),
            "写盘成功后应失效对应缓存条目"
        );
    }

    #[test]
    fn read_piece_cached_evicts_least_recently_used_beyond_limit() {
        // 9 个 1 MiB piece（9 MiB > 8 MiB 上限）：按顺序读取时最久未用的 piece 0 被淘汰。
        let piece_length = 1024 * 1024u32;
        let piece_count = 9u32;
        let data_len = piece_length as usize * piece_count as usize;
        let metainfo = single_file_metainfo(piece_length, &vec![0u8; data_len]);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let storage = Storage::prepare(dir.path(), &metainfo).expect("准备失败");
        // 按读取顺序生成与缓存一致的 piece 数据（校验和仅用于构造 metainfo，见上）。
        let pieces: Vec<Vec<u8>> = (0..piece_count)
            .map(|index| {
                let mut piece = vec![index as u8; piece_length as usize];
                piece[0] = index as u8;
                piece
            })
            .collect();
        // 直接写盘不经过缓存（write_pieces 会失效缓存）。
        let refs: Vec<(u32, &[u8])> = pieces
            .iter()
            .enumerate()
            .map(|(index, data)| (index as u32, data.as_slice()))
            .collect();
        storage.write_pieces(&refs).expect("批量写失败");
        // 顺序读取 0..=8：插入第 9 个时淘汰最久未用的 piece 0。
        for index in 0..piece_count {
            let data = storage.read_piece_cached(index).expect("读取失败");
            assert_eq!(data[0], index as u8);
        }
        // 访问已在缓存中的 piece 5（刷新其最近使用顺序）。
        let data5 = storage.read_piece_cached(5).expect("读取失败");
        assert_eq!(data5[0], 5);
        // 删除底层文件：命中缓存的 5 可读，被淘汰的 0 读盘失败。
        fs::remove_file(dir.path().join("file.bin")).expect("删除失败");
        assert_eq!(storage.read_piece_cached(5).expect("应命中缓存")[0], 5);
        assert!(
            matches!(
                storage.read_piece_cached(0),
                Err(StorageError::ReadFile { .. })
            ),
            "最久未用的 piece 0 应已被淘汰"
        );
    }

    #[test]
    fn read_piece_cached_does_not_cache_piece_larger_than_limit() {
        // 单 piece 9 MiB > 8 MiB 上限：不进入缓存。
        let piece_length = 9 * 1024 * 1024u32;
        let data_len = piece_length as usize;
        let metainfo = single_file_metainfo(piece_length, &vec![0u8; data_len]);
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let storage = Storage::prepare(dir.path(), &metainfo).expect("准备失败");
        let piece = vec![0x7Cu8; data_len];
        storage.write_piece(0, &piece).expect("写 piece0 失败");
        let first = storage.read_piece_cached(0).expect("读取应成功");
        assert_eq!(first.len(), data_len);
        fs::remove_file(dir.path().join("file.bin")).expect("删除失败");
        assert!(
            matches!(
                storage.read_piece_cached(0),
                Err(StorageError::ReadFile { .. })
            ),
            "超过缓存上限的 piece 不应被缓存"
        );
    }

    /// 尝试创建符号链接（Windows 无权限/开发者模式时返回 false，测试跳过该平台断言）。
    fn try_symlink_dir(original: &Path, link: &Path) -> bool {
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(original, link).is_ok()
        }
        #[cfg(windows)]
        {
            std::os::windows::fs::symlink_dir(original, link).is_ok()
        }
        #[cfg(not(any(unix, windows)))]
        {
            false
        }
    }

    fn try_symlink_file(original: &Path, link: &Path) -> bool {
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(original, link).is_ok()
        }
        #[cfg(windows)]
        {
            std::os::windows::fs::symlink_file(original, link).is_ok()
        }
        #[cfg(not(any(unix, windows)))]
        {
            false
        }
    }

    #[test]
    fn prepare_rejects_symlink_dir_component() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let out = dir.path().join("out");
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&out).expect("创建输出目录失败");
        std::fs::create_dir_all(&outside).expect("创建外部目录失败");
        let stream = pattern(30000, 3);
        let metainfo = multifile_metainfo(&stream);
        if !try_symlink_dir(&outside, &out.join("multi")) {
            // Windows 未开启开发者模式/无管理员权限时无法创建符号链接：跳过。
            return;
        }
        let result = Storage::prepare(&out, &metainfo);
        assert!(
            matches!(result, Err(StorageError::Symlink { .. })),
            "目录组件为 symlink 时应拒绝：{:?}",
            result.err().map(|err| err.to_string())
        );
        assert_eq!(
            std::fs::read_dir(&outside).expect("读取失败").count(),
            0,
            "外部目录不应被创建任何文件"
        );
    }

    #[test]
    fn prepare_rejects_symlink_file_and_lazy_write_rechecks() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let out = dir.path().join("out");
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&outside).expect("创建外部目录失败");
        let stream = pattern(30000, 5);
        let metainfo = multifile_metainfo(&stream);

        // 1) prepare 阶段：输出文件本身是指向外部文件的 symlink → 拒绝且不改动外部文件。
        std::fs::create_dir_all(out.join("multi")).expect("创建目录失败");
        let outside_file = outside.join("evil.txt");
        if !try_symlink_file(&outside_file, &out.join("multi").join("a.txt")) {
            return;
        }
        let result = Storage::prepare(&out, &metainfo);
        assert!(
            matches!(result, Err(StorageError::Symlink { .. })),
            "文件为 symlink 时应拒绝：{:?}",
            result.err().map(|err| err.to_string())
        );
        assert!(!outside_file.exists(), "外部文件不应被创建/截断");

        // 2) lazy 写入阶段：prepare 成功后把 Skip 文件替换为 symlink → write_pieces 仍拒绝。
        let out2 = dir.path().join("out2");
        std::fs::create_dir_all(&out2).expect("创建目录失败");
        let priorities = [
            FilePriority::Skip,
            FilePriority::Normal,
            FilePriority::Normal,
        ];
        let storage = Storage::prepare_with_priorities(&out2, &metainfo, &priorities)
            .expect("prepare 应成功");
        let lazy_link = out2.join("multi").join("a.txt");
        assert!(
            try_symlink_file(&outside_file, &lazy_link),
            "应能创建符号链接"
        );
        // piece 1（16384..30000）跨越 Skip 的 a.txt 与 sub/b.bin → 惰性打开 a.txt 被拒绝。
        let result = storage.write_pieces(&[(1, &stream[16384..30000])]);
        assert!(
            matches!(result, Err(StorageError::Symlink { .. })),
            "惰性写入经 symlink 应被拒绝：{:?}",
            result.err().map(|err| err.to_string())
        );
        assert!(!outside_file.exists(), "外部文件不应被创建");
    }
}
