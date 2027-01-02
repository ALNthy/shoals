//! `btd serve` 的状态目录与会话持久化（M27，见 `docs/plan.md` §6 M27）。
//!
//! 仅在启用 `btd serve --state-dir <DIR>` 时使用，布局：
//! - `<dir>/session.json`：会话状态快照（`version = 1`：全局设置、`next_id`、torrent 列表）；
//! - `<dir>/torrents/<info_hash>.torrent`：添加时的原始 `.torrent` 字节（重启恢复元数据）；
//! - `<dir>/fastresume/<info_hash>.state`：统一后的 fastresume 缓存目录（由引擎读写，
//!   `EngineConfig::resume_dir`）。
//!
//! 所有写入采用「同目录临时文件 + rename」原子写（与 M17 fastresume 相同），崩溃时不会留下
//! 半写文件。读取失败（缺失/损坏/版本不符）返回默认空状态并记录 warn，不阻塞 daemon 启动；
//! 运行期写失败由调用方仅记录 warn，不中断下载。

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// 会话状态文件格式版本（版本不符时忽略旧文件，按空会话启动）。
pub(crate) const STATE_VERSION: u32 = 1;

/// 状态文件名（`<state-dir>/session.json`）。
const SESSION_FILE: &str = "session.json";

/// 持久化的全局设置（字段可选：缺失时退回默认/旧行为）。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PersistedSettings {
    /// 全局下载限速（字节/秒；0 = 不限）。
    #[serde(default)]
    pub(crate) max_down_bps: Option<u64>,
    /// 全局上传限速（字节/秒；0 = 不限）。
    #[serde(default)]
    pub(crate) max_up_bps: Option<u64>,
    /// 最大同时下载任务数（0 = 不限）。
    #[serde(default)]
    pub(crate) max_active_downloads: Option<u64>,
    /// 最大同时做种任务数（0 = 不限）。
    #[serde(default)]
    pub(crate) max_active_seeds: Option<u64>,
}

/// 持久化的单个 torrent 状态。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PersistedTorrent {
    /// 会话内 id（重启后保持）。
    pub(crate) id: u64,
    /// info_hash（40 位十六进制）。
    pub(crate) info_hash: String,
    /// 每个文件的优先级（`skip`/`normal`/`high` 字符串，顺序与文件列表一致）。
    #[serde(default)]
    pub(crate) file_priorities: Vec<String>,
    /// 每 torrent 下载限速（字节/秒；0 = 不单独限制）。
    #[serde(default)]
    pub(crate) max_down_bps: u64,
    /// 每 torrent 上传限速（字节/秒；0 = 不单独限制）。
    #[serde(default)]
    pub(crate) max_up_bps: u64,
    /// 是否处于暂停状态（重启后保持暂停、不自动启动）。
    #[serde(default)]
    pub(crate) paused: bool,
    /// 是否已完成过下载（重启后占做种槽）。
    #[serde(default)]
    pub(crate) completed: bool,
}

/// 会话状态快照（`session.json`）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PersistedState {
    /// 格式版本（[`STATE_VERSION`]）。
    pub(crate) version: u32,
    /// 下一个分配的 torrent id。
    #[serde(default)]
    pub(crate) next_id: u64,
    /// 全局设置。
    #[serde(default)]
    pub(crate) settings: PersistedSettings,
    /// torrent 列表（按保存时的 id 升序）。
    #[serde(default)]
    pub(crate) torrents: Vec<PersistedTorrent>,
}

impl Default for PersistedState {
    fn default() -> Self {
        Self {
            version: STATE_VERSION,
            next_id: 1,
            settings: PersistedSettings::default(),
            torrents: Vec::new(),
        }
    }
}

/// 状态目录句柄（`--state-dir`）。
#[derive(Debug, Clone)]
pub(crate) struct StateStore {
    /// 状态目录根路径。
    dir: PathBuf,
}

impl StateStore {
    /// 以状态目录根路径创建句柄（不进行 I/O；目录由 [`StateStore::ensure_dirs`] 创建）。
    pub(crate) fn new(dir: PathBuf) -> Self {
        Self { dir }
    }

    /// 创建状态目录及 `torrents/`、`fastresume/` 子目录；失败返回错误（启动失败）。
    pub(crate) fn ensure_dirs(&self) -> io::Result<()> {
        fs::create_dir_all(self.dir.join("torrents"))?;
        fs::create_dir_all(self.dir.join("fastresume"))?;
        Ok(())
    }

    /// 状态目录下的 fastresume 缓存目录（`<dir>/fastresume`；传给 `EngineConfig::resume_dir`）。
    pub(crate) fn fastresume_dir(&self) -> PathBuf {
        self.dir.join("fastresume")
    }

    /// 会话状态文件路径（`<dir>/session.json`；测试/诊断用）。
    pub(crate) fn session_path(&self) -> PathBuf {
        self.dir.join(SESSION_FILE)
    }

    /// 读取会话状态：缺失、读取失败、JSON 损坏或版本不符时记录 warn 并返回默认空状态。
    pub(crate) fn load_session(&self) -> PersistedState {
        let path = self.session_path();
        let text = match fs::read_to_string(&path) {
            Ok(text) => text,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return PersistedState::default(),
            Err(err) => {
                tracing::warn!(path = %path.display(), error = %err, "读取会话状态失败，按空会话启动");
                return PersistedState::default();
            }
        };
        match serde_json::from_str::<PersistedState>(&text) {
            Ok(state) if state.version == STATE_VERSION => state,
            Ok(state) => {
                tracing::warn!(
                    path = %path.display(),
                    version = state.version,
                    "会话状态版本不受支持，按空会话启动"
                );
                PersistedState::default()
            }
            Err(err) => {
                tracing::warn!(path = %path.display(), error = %err, "解析会话状态失败，按空会话启动");
                PersistedState::default()
            }
        }
    }

    /// 原子写入会话状态（临时文件 + rename）；失败返回错误（调用方仅记录 warn）。
    pub(crate) fn save_session(&self, state: &PersistedState) -> io::Result<()> {
        let bytes = serde_json::to_vec_pretty(state)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
        write_atomic(&self.session_path(), &bytes)
    }

    /// 原始 `.torrent` 文件路径（`<dir>/torrents/<info_hash>.torrent`）。
    fn torrent_path(&self, info_hash: &str) -> PathBuf {
        self.dir
            .join("torrents")
            .join(format!("{info_hash}.torrent"))
    }

    /// 保存原始 `.torrent` 字节（原子写）；info_hash 非法时返回 `InvalidInput`。
    pub(crate) fn save_torrent(&self, info_hash: &str, bytes: &[u8]) -> io::Result<()> {
        if !is_valid_info_hash_hex(info_hash) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "info_hash 必须是 40 位十六进制字符串",
            ));
        }
        write_atomic(&self.torrent_path(info_hash), bytes)
    }

    /// 读取保存的原始 `.torrent` 字节；缺失、非法 info_hash 或读取失败返回 `None`。
    pub(crate) fn load_torrent(&self, info_hash: &str) -> Option<Vec<u8>> {
        if !is_valid_info_hash_hex(info_hash) {
            return None;
        }
        match fs::read(self.torrent_path(info_hash)) {
            Ok(bytes) => Some(bytes),
            Err(err) => {
                if err.kind() != io::ErrorKind::NotFound {
                    tracing::warn!(info_hash, error = %err, "读取保存的 .torrent 失败");
                }
                None
            }
        }
    }

    /// 删除某个 torrent 在状态目录中的 `.torrent` 与 fastresume 文件（不存在则忽略）。
    pub(crate) fn remove_torrent_files(&self, info_hash: &str) {
        if !is_valid_info_hash_hex(info_hash) {
            return;
        }
        let torrent = self.torrent_path(info_hash);
        if let Err(err) = fs::remove_file(&torrent) {
            if err.kind() != io::ErrorKind::NotFound {
                tracing::warn!(path = %torrent.display(), error = %err, "删除保存的 .torrent 失败");
            }
        }
        let fastresume = self.fastresume_dir().join(format!("{info_hash}.state"));
        if let Err(err) = fs::remove_file(&fastresume) {
            if err.kind() != io::ErrorKind::NotFound {
                tracing::warn!(path = %fastresume.display(), error = %err, "删除 fastresume 缓存失败");
            }
        }
    }
}

/// info_hash 是否为合法的 40 位十六进制字符串。
///
/// 状态文件中的 `info_hash` 属于不可信输入（用于拼接文件名）：非 40 位 hex 的条目在读取
/// `.torrent`/删除文件前被拒绝，避免路径穿越。
pub(crate) fn is_valid_info_hash_hex(info_hash: &str) -> bool {
    info_hash.len() == 40 && info_hash.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// 原子写文件：先写同目录 `<path>.tmp`，再 rename 覆盖目标；失败时清理临时文件。
///
/// 同目录 rename 在 Unix 与 Windows 上都会替换已有文件（与 M17 fastresume 的写法一致），
/// 崩溃时不会留下半写的目标文件。
fn write_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut tmp_name = path.as_os_str().to_os_string();
    tmp_name.push(".tmp");
    let tmp_path = PathBuf::from(tmp_name);
    let write = || -> io::Result<()> {
        fs::write(&tmp_path, bytes)?;
        fs::rename(&tmp_path, path)
    };
    if let Err(err) = write() {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_state() -> PersistedState {
        PersistedState {
            version: STATE_VERSION,
            next_id: 5,
            settings: PersistedSettings {
                max_down_bps: Some(1000),
                max_up_bps: Some(2000),
                max_active_downloads: Some(3),
                max_active_seeds: Some(4),
            },
            torrents: vec![PersistedTorrent {
                id: 2,
                info_hash: "aa".repeat(20),
                file_priorities: vec!["normal".to_string(), "skip".to_string()],
                max_down_bps: 100,
                max_up_bps: 200,
                paused: true,
                completed: true,
            }],
        }
    }

    #[test]
    fn save_session_and_load_back() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let store = StateStore::new(dir.path().to_path_buf());
        store.ensure_dirs().expect("创建状态目录失败");
        assert!(store.fastresume_dir().is_dir(), "应创建 fastresume 子目录");
        let state = sample_state();
        store.save_session(&state).expect("保存状态失败");
        assert!(store.session_path().is_file(), "应写出 session.json");
        assert_eq!(store.load_session(), state, "读回应与写入一致");
        // 覆盖写：再次保存新状态后读回新值。
        let mut updated = state.clone();
        updated.next_id = 9;
        store.save_session(&updated).expect("再次保存失败");
        assert_eq!(store.load_session(), updated);
        assert!(
            !store.session_path().with_extension("json.tmp").exists(),
            "原子写不应留下临时文件"
        );
    }

    #[test]
    fn load_missing_or_corrupt_session_returns_default() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let store = StateStore::new(dir.path().to_path_buf());
        assert_eq!(
            store.load_session(),
            PersistedState::default(),
            "缺失文件返回空状态"
        );
        std::fs::write(store.session_path(), b"{ not json").expect("写坏文件失败");
        assert_eq!(
            store.load_session(),
            PersistedState::default(),
            "损坏 JSON 返回空状态"
        );
        std::fs::write(store.session_path(), br#"{"version":99,"torrents":[]}"#)
            .expect("写版本文件失败");
        assert_eq!(
            store.load_session(),
            PersistedState::default(),
            "版本不符返回空状态"
        );
        // 版本相符但缺字段：默认值补齐（未知字段被忽略）。
        std::fs::write(store.session_path(), br#"{"version":1,"extra_field":true}"#)
            .expect("写最小状态失败");
        let state = store.load_session();
        assert_eq!(state.version, STATE_VERSION);
        assert!(state.torrents.is_empty());
    }

    #[test]
    fn save_torrent_load_and_remove_cleans_state_files() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let store = StateStore::new(dir.path().to_path_buf());
        store.ensure_dirs().expect("创建状态目录失败");
        let info_hash = "ab".repeat(20);
        let bytes = b"d4:infod4:name1:xee";
        store
            .save_torrent(&info_hash, bytes)
            .expect("保存 torrent 失败");
        assert_eq!(store.load_torrent(&info_hash).as_deref(), Some(&bytes[..]));
        // 预置 fastresume 文件，remove 时应一并删除。
        let fastresume = store.fastresume_dir().join(format!("{info_hash}.state"));
        std::fs::write(&fastresume, b"state").expect("写 fastresume 失败");
        store.remove_torrent_files(&info_hash);
        assert_eq!(
            store.load_torrent(&info_hash),
            None,
            "应删除保存的 .torrent"
        );
        assert!(!fastresume.exists(), "应删除 fastresume 缓存");
        // 再次删除不存在文件是安全的无操作。
        store.remove_torrent_files(&info_hash);
    }

    #[test]
    fn invalid_info_hash_is_rejected_for_file_operations() {
        let dir = tempfile::tempdir().expect("创建临时目录失败");
        let store = StateStore::new(dir.path().to_path_buf());
        store.ensure_dirs().expect("创建状态目录失败");
        for bad in [
            "../escape".to_string(),
            "zz".repeat(20),
            "abc".to_string(),
            String::new(),
        ] {
            assert!(!is_valid_info_hash_hex(&bad));
            assert!(
                store.save_torrent(&bad, b"x").is_err(),
                "非法 info_hash 不应写入：{bad}"
            );
            assert_eq!(
                store.load_torrent(&bad),
                None,
                "非法 info_hash 不应读取：{bad}"
            );
            store.remove_torrent_files(&bad);
        }
        assert!(is_valid_info_hash_hex(&"ab".repeat(20)));
    }
}
