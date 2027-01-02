//! 断点缓存 fastresume（M17，见 `docs/plan.md` §6 M17）。
//!
//! - 缓存文件默认位于 `<out_dir>/.shoals-resume-<info_hash hex>.state`（纯文本、带版本号）；
//!   M27 起可通过 [`ResumeCache::prepare_with_cache_dir`] 指定缓存目录（serve 状态目录统一位置
//!   `<cache_dir>/<info_hash hex>.state`）；
//! - 内容：版本、info_hash、piece 几何信息、输出文件快照（大小 + mtime）、已拥有位图（hex）；
//! - 启动时若缓存有效且所有记录的文件快照仍匹配，可跳过全量 SHA-1 重校验；否则返回 `None`
//!   走完整重校验（文件被修改/截断/删除/替换、缓存损坏或版本不符）；
//! - 已知限制：文件大小与 mtime 都未变化的替换（例如人为恢复 mtime）无法检测——这是
//!   fastresume 的通用权衡；
//! - 写入用「临时文件 + rename」保证崩溃时不留下半写缓存；写入失败只记录日志，不影响下载。

use std::fs;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use crate::metainfo::Metainfo;
use crate::peer::bitfield::Bitfield;

/// 缓存格式版本（格式变化时递增，旧缓存自动失效并回退完整校验）。
const VERSION: &str = "1";

/// 一次引擎运行的断点缓存句柄（输出文件路径表 + 缓存路径）。
#[derive(Debug, Clone)]
pub struct ResumeCache {
    path: PathBuf,
    tmp_path: PathBuf,
    id_line: String,
    geometry_line: String,
    /// `(文件下标, 输出路径)`：每次保存时重新快照现存文件的大小 + mtime。
    file_paths: Vec<(usize, PathBuf)>,
    piece_count: u32,
    bitfield_bytes: usize,
}

impl ResumeCache {
    /// 创建缓存句柄（输出布局与 `Storage` 一致：单文件在 `out_dir/<name>`，多文件在
    /// `out_dir/<name>/<路径...>`）。尚未存在的文件（如 `Skip` 文件）在快照中不记录；
    /// 之后被创建/修改/删除都会使缓存不匹配。
    ///
    /// 等价于 `cache_dir = None` 的 [`ResumeCache::prepare_with_cache_dir`]
    /// （缓存写到 `<out_dir>/.shoals-resume-<info_hash hex>.state`）。
    pub fn prepare(out_dir: &Path, metainfo: &Metainfo) -> Self {
        Self::prepare_with_cache_dir(None, out_dir, metainfo)
    }

    /// 指定缓存目录的构造（M27）：`cache_dir` 为 `Some(dir)` 时缓存写到
    /// `<dir>/<info_hash hex>.state`（serve 状态目录统一位置）；`None` 时保持 M17 的
    /// `<out_dir>/.shoals-resume-<info_hash hex>.state`。
    ///
    /// 只计算缓存路径，不创建目录；写入失败只记录日志（缓存是优化，不影响正确性）。
    pub fn prepare_with_cache_dir(
        cache_dir: Option<&Path>,
        out_dir: &Path,
        metainfo: &Metainfo,
    ) -> Self {
        let info_hash_hex = hex::encode(metainfo.info_hash);
        let (path, tmp_path) = match cache_dir {
            Some(dir) => (
                dir.join(format!("{info_hash_hex}.state")),
                dir.join(format!("{info_hash_hex}.tmp")),
            ),
            None => (
                out_dir.join(format!(".shoals-resume-{info_hash_hex}.state")),
                out_dir.join(format!(".shoals-resume-{info_hash_hex}.tmp")),
            ),
        };
        let root = if metainfo.is_single_file {
            out_dir.to_path_buf()
        } else {
            out_dir.join(&metainfo.name)
        };
        let mut file_paths = Vec::new();
        for (index, entry) in metainfo.files.iter().enumerate() {
            let mut file_path = root.clone();
            for component in &entry.path {
                file_path.push(component);
            }
            file_paths.push((index, file_path));
        }
        Self {
            path,
            tmp_path,
            id_line: format!("info_hash={info_hash_hex}"),
            geometry_line: format!(
                "geometry={}:{}:{}",
                metainfo.piece_count, metainfo.piece_length, metainfo.total_length
            ),
            file_paths,
            piece_count: metainfo.piece_count,
            bitfield_bytes: Bitfield::byte_len(metainfo.piece_count),
        }
    }

    /// 快照当前现存输出文件（大小 + mtime）；不存在的文件不产生记录。
    fn current_stamps(&self) -> Vec<String> {
        let mut stamps = Vec::new();
        for (index, file_path) in &self.file_paths {
            let Ok(meta) = fs::metadata(file_path) else {
                continue;
            };
            let Ok(modified) = meta.modified() else {
                continue;
            };
            let Ok(duration) = modified.duration_since(UNIX_EPOCH) else {
                continue;
            };
            stamps.push(format!(
                "file={index}:{}:{}:{}",
                meta.len(),
                duration.as_secs(),
                duration.subsec_nanos()
            ));
        }
        stamps
    }

    /// 读取缓存：仅当版本、info_hash、piece 几何、文件快照全部匹配且位图合法时返回位图。
    ///
    /// 任何读取/解析/校验失败都返回 `None`（调用方回退到完整重校验，不 panic）。
    pub fn load(&self) -> Option<Bitfield> {
        let text = fs::read_to_string(&self.path).ok()?;
        let mut lines = text.lines();
        if lines.next()? != format!("version={VERSION}") {
            return None;
        }
        if lines.next()? != self.id_line {
            return None;
        }
        if lines.next()? != self.geometry_line {
            return None;
        }
        // 当前磁盘快照必须与缓存记录的文件快照逐行一致。
        let current = self.current_stamps();
        for expected in &current {
            if lines.next()? != expected {
                return None;
            }
        }
        let bitfield_line = lines.next()?;
        if lines.next().is_some() {
            return None;
        }
        let hex_text = bitfield_line.strip_prefix("bitfield=")?;
        let bytes = hex::decode(hex_text).ok()?;
        if bytes.len() != self.bitfield_bytes {
            return None;
        }
        Bitfield::from_bytes(&bytes, self.piece_count).ok()
    }

    /// 原子写入缓存（临时文件 + rename）；失败仅记录日志（缓存是优化，不影响正确性）。
    ///
    /// 每次保存都按当前磁盘状态重新快照文件（大小 + mtime），保证与最新已拥有位图一致。
    pub fn save(&self, owned: &Bitfield) {
        let mut content = String::new();
        content.push_str(&format!("version={VERSION}\n"));
        content.push_str(&self.id_line);
        content.push('\n');
        content.push_str(&self.geometry_line);
        content.push('\n');
        for line in self.current_stamps() {
            content.push_str(&line);
            content.push('\n');
        }
        content.push_str(&format!("bitfield={}\n", hex::encode(owned.as_bytes())));
        let write = || -> std::io::Result<()> {
            fs::write(&self.tmp_path, content.as_bytes())?;
            fs::rename(&self.tmp_path, &self.path)?;
            Ok(())
        };
        if let Err(err) = write() {
            tracing::debug!(path = %self.path.display(), error = %err, "写入断点缓存失败");
            let _ = fs::remove_file(&self.tmp_path);
        }
    }

    /// 缓存文件路径（测试/诊断用）。
    pub fn path(&self) -> &Path {
        &self.path
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SINGLE_EXACT: &[u8] = include_bytes!("../../../fixtures/single-exact.torrent");

    fn fixture_metainfo() -> Metainfo {
        crate::metainfo::from_bytes(SINGLE_EXACT).expect("夹具应可解析")
    }

    #[test]
    fn prepare_with_cache_dir_writes_into_given_directory_and_loads_back() {
        let out_dir = tempfile::tempdir().expect("创建临时目录失败");
        let cache_dir = tempfile::tempdir().expect("创建临时目录失败");
        let metainfo = fixture_metainfo();
        // 输出文件必须存在且大小与声明一致（文件快照匹配）。
        std::fs::write(out_dir.path().join("exact.bin"), vec![0u8; 32768]).expect("写输出文件失败");
        let cache =
            ResumeCache::prepare_with_cache_dir(Some(cache_dir.path()), out_dir.path(), &metainfo);
        assert_eq!(
            cache.path(),
            cache_dir
                .path()
                .join(format!("{}.state", hex::encode(metainfo.info_hash)))
                .as_path()
        );
        let mut owned = crate::peer::bitfield::Bitfield::empty(metainfo.piece_count);
        owned.set(0);
        cache.save(&owned);
        assert!(cache.path().is_file(), "应写到指定的缓存目录");
        let loaded = cache.load().expect("应可读取刚保存的缓存");
        assert_eq!(loaded, owned);
        // out_dir 不应出现旧的隐藏缓存文件。
        let legacy = out_dir.path().join(format!(
            ".shoals-resume-{}.state",
            hex::encode(metainfo.info_hash)
        ));
        assert!(
            !legacy.exists(),
            "启用缓存目录后不应在 out_dir 写旧路径缓存"
        );
    }

    #[test]
    fn prepare_without_cache_dir_keeps_legacy_out_dir_path() {
        let out_dir = tempfile::tempdir().expect("创建临时目录失败");
        let metainfo = fixture_metainfo();
        std::fs::write(out_dir.path().join("exact.bin"), vec![0u8; 32768]).expect("写输出文件失败");
        let cache = ResumeCache::prepare(out_dir.path(), &metainfo);
        assert_eq!(
            cache.path(),
            out_dir
                .path()
                .join(format!(
                    ".shoals-resume-{}.state",
                    hex::encode(metainfo.info_hash)
                ))
                .as_path()
        );
        let legacy = ResumeCache::prepare_with_cache_dir(None, out_dir.path(), &metainfo);
        assert_eq!(legacy.path(), cache.path());
        let owned = crate::peer::bitfield::Bitfield::empty(metainfo.piece_count);
        legacy.save(&owned);
        assert!(legacy.path().is_file());
        assert_eq!(legacy.load(), Some(owned));
    }
}
