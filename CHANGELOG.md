# 更新记录（CHANGELOG）

本文件记录 shoals 各版本的用户可见变更；格式参考 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，版本号遵循 [语义化版本](https://semver.org/lang/zh-CN/)。

## [1.0.0] - 2027-01-02

首个 1.0 稳定版本：`/api/v1` 与 CLI 输出/JSON 契约定稿（见 `docs/api.md`），Windows/Linux 单文件发布（内嵌 Web UI）。

### 协议与引擎

- BitTorrent v1、BEP 52 v2/hybrid（`meta version 2`、file tree、piece layers、Merkle 校验）；magnet `btih`/`btmh`（BEP 9/10 `ut_metadata`），v2 经 BEP 52 `hash request` 拉取 piece 层
- HTTP(S) 与 UDP tracker（BEP 15）、多 tracker tier（BEP 12）、DHT（BEP 5，IPv4，并行迭代查找）、PEX（BEP 11）、LSD（BEP 14）、NAT-PMP/UPnP 端口映射、web seed（BEP 19 HTTP Range）、Fast 扩展（BEP 6 子集，BEP 9/10 元数据）
- 入站监听与做种（BEP 3/6 子集）、多 peer 下载、多文件/优先级/顺序下载、续传与 fastresume 断点缓存、全局限速与每任务限速（令牌桶）、队列并发上限
- MSE/PE（RC4，策略 disabled/enabled/forced，入站同时接受明文与加密）、uTP（BEP 29，IPv4，LEDBAT）、SOCKS5 代理（TCP CONNECT + RFC 1929）、IPv6 与 `--ipv4-only`、磁盘批处理/读缓存/异步校验

### 守护进程与 API

- `btd serve`：托管 Web UI、REST `/api/v1` 与 SSE；状态目录持久化与重启恢复（`--state-dir`）、可选 TOML 配置（`--config`）
- 全局传输统计（`GET /api/v1/transfer` 与 SSE `transfer`）、详情含文件/每任务限速/保存路径/trackers/peers
- 网页通过 BT 链接添加（magnet 与 `http(s)` `.torrent` 链接；magnet 支持 `udp://` tracker 与 DHT，默认启用 DHT）
- 远程访问：`--bind`（非回环需 `--token`）、令牌鉴权（Bearer / `?token=` / Cookie）、Host/Origin 校验、每 IP 限流
- `/api/v1` 与 CLI 输出/JSON 控约定稿（`docs/api.md`、`docs/security.md`）；契约测试保证文档与实现一致

### Web UI

- Vue 3 + naive-ui + pinia：侧栏状态筛选/连接状态/全局限速、「海雾浅滩」主题（深浅两色）、传输总览（实时全局速率/连接数/状态计数）、任务表格（搜索/排序/多选/行内暂停恢复删除/文件类型徽标）、详情抽屉（概览/文件优先级/Peers/Trackers/限速）、设置（限速/队列/主题/语言）、添加对话框（链接或 `.torrent` 文件、全窗口拖拽）、中/英 i18n、可访问性与响应式；Playwright E2E

### CLI

- `info`、`peers`、`probe`、`download`（多 peer/续传/做种/magnet/文件选择 `--skip`/`--high`/`--json`）、`doctor`（环境/端口/网络诊断）、`serve`
- 统一退出码（0/1/2）、stdout 结果与 stderr 进度/日志分离、`--json` 覆盖全部适用子命令

### 安全与性能

- 不可信输入防护（路径规则、bencode 深度与大小、消息帧 1 MiB、torrent 10 MiB、符号链接拒绝、入站并发上限与有界队列）；威胁用例与 `fuzz_smoke`、`fuzz/` 7 个 cargo-fuzz 目标；`cargo audit` CI
- 磁盘批处理写/读缓存/消息解析优化（基准见 `docs/benchmarks.md`）；大种/多 peer/重复会话 soak 测试

### 发布工程

- `v*` tag 触发 `.github/workflows/release.yml`：Linux tar.gz 与 Windows zip（Windows 为单 `btd.exe`，内嵌 `web/dist`）+ `SHA256SUMS.txt` + GitHub Release
- `scripts/release-package.sh` 本地/CI 打包与校验和；`crates/btd/build.rs` 在构建时嵌入 `web/dist`

### 已知限制

见 README「已知限制（M11–M33）」与 `docs/security.md` §6、`docs/api.md` §2。

## 早期里程碑（v0.1–v0.9 摘要）

- v0.5（M0–M10）：bencode/.torrent、HTTP tracker、握手与消息、多 peer 下载与续传、多文件、守护进程与 Web UI、入站做种、magnet、DHT/UDP tracker/PEX
- v0.6–v0.8（M11–M26）：暂停/恢复、共享监听做种、文件选择/优先级/顺序、限速、队列、多 tracker tier、fastresume、IPv6、Fast、LSD/端口映射、web seed、SOCKS5、v2/hybrid、MSE、uTP、性能与磁盘 I/O
- v0.9（M27–M31）：状态目录与配置、Web UI 完善与 E2E、远程访问与鉴权、安全加固与 fuzz、CLI 诊断

[1.0.0]: https://github.com/ALNthy/shoals/releases/tag/v1.0.0
