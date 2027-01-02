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

use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

#[cfg(unix)]
use std::os::unix::fs::FileExt as _;
#[cfg(windows)]
use std::os::windows::fs::FileExt as _;

use crate::metainfo::{FilePriority, Metainfo, TorrentVersion};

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
        })
    }

    /// 写入第 `index` 个 piece 的完整数据（阻塞定位写；调用方用 `spawn_blocking` 包裹）。
    ///
    /// 全局区间 `[index * piece_length, min((index + 1) * piece_length, total_length))`
    /// 与每个文件的 `[offset, offset + length)` 求交，按文件顺序拆分写入；支持跨文件 piece。
    /// 每个涉及的文件按需打开、写完立即关闭（不长期持有句柄）。
    ///
    /// # 错误
    /// - `index >= piece_count`：[`StorageError::PieceOutOfRange`]；
    /// - `data.len()` 不等于该 piece 的期望长度：[`StorageError::PieceLength`]；
    /// - 打开或写入失败：[`StorageError::WriteFile`]。
    pub fn write_piece(&self, index: u32, data: &[u8]) -> Result<(), StorageError> {
        if index >= self.piece_count {
            return Err(StorageError::PieceOutOfRange {
                index,
                piece_count: self.piece_count,
            });
        }
        if self.v2 {
            let (file, file_offset, expected_len) = self.v2_piece_location(index)?;
            if data.len() != expected_len {
                return Err(StorageError::PieceLength {
                    index,
                    expected: expected_len,
                    actual: data.len(),
                });
            }
            return self.write_file_range(file, file_offset, data);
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
            self.write_file_range(file, file_offset, &data[data_start..data_end])?;
        }
        Ok(())
    }

    /// 定位 v2 piece 所属文件、文件内偏移与实际长度（M23）。
    fn v2_piece_location(&self, index: u32) -> Result<(&StoredFile, u64, usize), StorageError> {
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
        Ok((file, file_offset, expected_len))
    }

    /// 把 `data` 写入单个文件的 `file_offset` 处（按需打开、写完即关闭）。
    ///
    /// `Skip` 文件（v1 跨文件边界 piece 的边界字节；M13）：按需创建父目录与文件；
    /// 选中文件仍要求已由 `prepare_with_priorities` 创建，缺失时报 WriteFile。
    fn write_file_range(
        &self,
        file: &StoredFile,
        file_offset: u64,
        data: &[u8],
    ) -> Result<(), StorageError> {
        let handle = if file.lazy {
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
        })?;
        write_all_at(&handle, file_offset, data).map_err(|err| StorageError::WriteFile {
            path: file.path.display().to_string(),
            detail: err.to_string(),
        })?;
        // 句柄在此处 drop（关闭），不留到下一次写入。
        Ok(())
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
            let (file, file_offset, len) = self.v2_piece_location(index)?;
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
}
