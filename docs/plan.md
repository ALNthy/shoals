# BT 下载器 · 实施计划

> 状态：定稿（2027-01-01）。后续所有实现（人工或 AI）以本文件为准。
> 规范有歧义时：先列问题，不要自行假设。
> 变更记录：2027-01-01 初版（M0–M3 详细任务单；M4+ 先列验收标准）；2027-01-01 项目名定为 shoals（同步目录树根名）；2027-01-01 v0.5 验收：M0–M10 全部实现并通过验收（fmt/clippy/test/前端类型检查与构建/rqbit 互通 6 项）；2027-01-01 新增 §9 后续路线图（v0.6–v1.0，M11–M35，规划）；2027-01-02 补 M26 详细任务单（磁盘批处理/读缓存、SHA-1 移出主循环、消息解析减拷贝、criterion 基准与 soak，新增 dev 依赖 criterion）；2027-01-02 M26 完成（基准对比与 soak 记录见 docs/benchmarks.md）；2027-01-02 补 M27 详细任务单（serve 状态目录、可选 TOML 配置文件、重启恢复与 fastresume 统一到状态目录，新增 toml 依赖）；2027-01-02 M27 完成；2027-01-02 补 M28 详细任务单（qBittorrent 风格 Web UI、深色主题、zh/en i18n、Playwright E2E 与详情 peers/trackers DTO 扩展；按用户要求放开前端 UI 组件库/状态管理库约束，选用 naive-ui + pinia；新增 dev 依赖 @playwright/test）；2027-01-02 M28 完成；2027-01-02 M28 适配：新版「海雾浅滩」UI（侧栏品牌/连接状态、传输总览 TransferSummary、文件类型徽标）与全局传输统计 API（`GET /api/v1/transfer` + SSE `transfer` 事件）；2027-01-02 M28 适配：网页添加 BT 链接（`POST /api/v1/torrents` JSON `{"link"}` 支持 magnet 与 http(s) `.torrent`、添加对话框；`btd` 新增直接依赖 `reqwest`（同版本，无新 crate））；2027-01-02 M28 适配：magnet 元数据获取支持 `udp://` tracker 与 DHT（`dht::lookup_peers`、`MagnetOptions.dht`），`btd serve` 默认启用 DHT（`--no-dht`/`--dht-bootstrap`、配置 `dht`/`dht_bootstrap`、每个 torrent 接入 `EngineConfig.dht`），CLI magnet 启用 DHT 时同样使用；2027-01-02 补 M29 详细任务单（远程访问 `--bind`、访问令牌鉴权（API/SSE/静态资源）、Origin/CSRF、每 IP 限流与安全文档；不新增依赖）；2027-01-02 M29 完成；2027-01-02 M28 适配：DHT 并行迭代查找与早退收集、magnet 元数据并发拉取（最多 16 peer，单 peer 连接/握手 5 s/请求 10 s）、serve DHT 请求超时 1 s；2027-01-02 补 M30 详细任务单（fuzz 目标、威胁用例、cargo audit CI、资源上限审计文档；主 workspace 不新增依赖，新增独立 fuzz/ crate 与 CI audit/fuzz job）；2027-01-02 M30 完成；2027-01-02 补 M31 详细任务单（`--json` 覆盖 probe/download/doctor、`btd doctor` 诊断、download `--skip`/`--high` 与帮助分组、输出约定统一；无新增依赖）；2027-01-02 M31 完成；2027-01-02 补 M32 详细任务单（`/api/v1` 定稿：DTO/SSE/错误码表、版本化与弃用策略、CLI 输出与 JSON 稳定承诺、契约测试；无新增依赖）；2027-01-02 M32 完成；2027-01-02 补 M33 详细任务单（`build.rs` 内嵌 `web/dist`、版本 1.0.0、CHANGELOG、`release.yml` tag 触发双平台构建与 GitHub Release、`scripts/release-package.sh` 本地 dry-run、README 安装与发布；无新增 crate/npm 依赖，CI 使用官方 actions 与 softprops/action-gh-release）；2027-01-02 M33 完成；2027-01-02 补 M34 详细任务单（rqbit 多文件做种自动化、docs/interop.md 矩阵与手动清单、脚本化 24h soak、短时 soak 与基准复测记录；无新增依赖）；2027-01-02 M34 完成；2027-01-02 补 M35 详细任务单（README 导航式重写、user-guide/protocols/architecture/licenses 文档与文档覆盖契约测试；无新增依赖）；2027-01-02 M35 完成；v1.0 全部里程碑完成。

## 0. 一页概览

- 产品：从零实现的 BitTorrent 下载器。组成：`btd-core`（协议与引擎）、`btd`（CLI + 本地守护进程）、`web`（Vite + Vue 3 + TypeScript）。
- 路线：先 `.torrent` 后 magnet；先单文件/单 peer 再多文件/多 peer；先 CLI 再 Web UI；先下载后做种。
- 平台：Linux + Windows。不做桌面端（Tauri/Electron）。
- 明确不做（至少到 v0.5）：v2/hybrid、MSE 加密、uTP、web seed、限速、UPnP/NAT-PMP、暂停/恢复、远程访问。

## 1. 锁定决策

| 项 | 决定 |
|---|---|
| 路线 | 自研协议核心，先 `.torrent` 下载 |
| 运行时 | tokio（单 runtime） |
| v0.1 范围 | 单 peer、单文件、仅下载（CLI） |
| 平台 | Linux + Windows |
| 产品形态 | 本地守护进程 + 网页端 |
| Web 顺序 | v0.3（M6–M7）在入站/做种（M8）之前 |
| API | REST + SSE，仅监听 `127.0.0.1:3030`（`--port` 可改） |
| 前端 | Vue 3 + Vite + TypeScript；M28 起使用 naive-ui（UI 组件库）与 pinia（状态管理库）；图标用内联 SVG |
| pause / resume | v0.3 之后，不进 M6/M7 |
| bencode | 自写解析器，节点带原始字节区间；不用 bencode 库 |
| 首个 tracker | HTTP/HTTPS，BEP 3 + compact（BEP 23） |
| 存储 I/O | 阻塞定位读写 + `spawn_blocking`；Unix/Windows 双实现 |
| picker | M4 顺序 → M5 rarest-first + endgame |
| 续传 | 启动时重校验已有数据重建位图 |
| 进程模型 | M4/M5 引擎可复用；M6 起一个 Session 管多 torrent |
| 配置 | CLI 参数为主；无配置文件 |
| 工程 | edition 2024；stable ≥ 1.85；提交 `Cargo.lock`；`#![forbid(unsafe_code)]` |

初版依赖（按里程碑逐步加入）：

- `btd-core`：`thiserror`、`sha1`、`hex`、`rand`（M2 起）、`reqwest`（关闭默认 TLS、启用 rustls，避免 OpenSSL）、`url`、`tokio`
- `btd`：`clap`、`anyhow`、`tracing`、`tracing-subscriber`、`serde`、`serde_json`、`btd-core`
- dev：`proptest`、`axum`（mock tracker）、`tempfile`、`tokio`（macros/rt）
- M6 起：`axum`、`tower-http` 进入正式依赖

## 2. 版本与里程碑

| 版本 | 里程碑 | 形态 |
|---|---|---|
| v0.1 | M0–M4 | CLI；单 peer 单文件下载 |
| v0.2 | M5 | 引擎可用于真实 `.torrent`：多 peer、多文件、续传 |
| v0.3 | M6–M7 | 本地 daemon + HTTP API + Web UI（多 torrent） |
| v0.4 | M8–M9 | 入站/做种 + magnet |
| v0.5 | M10 | DHT + UDP tracker + PEX |
| v0.6 | M11–M17 | 生命周期闭环：暂停/恢复、serve 做种、文件选择/优先级/顺序下载、限速、队列、多 tracker tier、断点缓存 |
| v0.7 | M18–M22 | 网络互通：IPv6 与通告地址、Fast 扩展、LSD/UPnP/NAT-PMP、web seed、SOCKS5 |
| v0.8 | M23–M26 | 现代协议与性能：v2/hybrid、MSE、uTP、磁盘 I/O 与性能基准 |
| v0.9 | M27–M31 | 持久化与体验：配置与会话恢复、Web UI 完善 + E2E、远程访问鉴权、fuzz/安全加固、CLI 完善 |
| v1.0 | M32–M35 | 稳定与发布：API/输出稳定、发布工程、互操作矩阵与压测、文档 |

> v0.6–v1.0 为规划（2027-01-01，范围与验收要点见 §9），开工前逐项细化任务单；M11 起编号沿用。

| # | 里程碑 | 估算 | 任务单状态 |
|---|---|---|---|
| M0 | 工程骨架 + CI | 0.5–1 天 | 详细（§6） |
| M1 | bencode + `.torrent` + `btd info` | 1.5 天 | 详细（§6） |
| M2 | HTTP tracker + `btd peers` | 1–2 天 | 详细（§6） |
| M3 | 握手 + 消息编解码 + `btd probe` | 1.5–2 天 | 详细（§6） |
| M4 | 单 peer 单文件下载（v0.1） | 2–3 天 | 仅验收标准 |
| M5 | 多 peer + 续传 + 多文件（v0.2） | 4–6 天 | 仅验收标准 |
| M6 | 守护进程 + HTTP API | 2–3 天 | 仅验收标准 |
| M7 | Vite + Vue Web UI（v0.3） | 2–4 天 | 仅验收标准 |
| M8 | 入站 + 做种 | 2–3 天 | 仅验收标准 |
| M9 | magnet（BEP 9/10） | 2–3 天 | 仅验收标准 |
| M10 | DHT + UDP tracker + PEX | 4–6 天 | 仅验收标准 |

> 实现状态（2027-01-02）：M0–M10 已全部实现并通过 v0.5 验收（`cargo fmt --all --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test --workspace`、`web` 的 `vue-tsc --noEmit` + `npm run build`、ignored 的 rqbit 互通测试 6 项全部通过）；2027-01-01 M11（pause/resume）、M12（守护进程做种，含 `--no-seed`）、M13（文件选择/优先级/顺序下载）、M14（限速）、M15（队列与并发上限）、M16（多 tracker tier）、M17（断点缓存 fastresume）、M18（IPv6 与通告地址）、M19（Fast 扩展）、M20（LSD 与端口映射）、M21（web seed）、2027-01-02 M22（SOCKS5 代理）、M23（BEP 52 v2/hybrid）、M24（MSE 加密）、M25（uTP）、M26（性能与磁盘 I/O）、2027-01-02 M27（配置与会话持久化）、M28（Web UI 完善：qBittorrent 风格、naive-ui + pinia、深色主题、中文/English i18n、Playwright E2E）、2027-01-02 M29（远程访问与鉴权：`--bind`、访问令牌、Origin/CSRF、每 IP 限流与安全文档）已完成并通过验收（同上命令 + rqbit 互通 8 项 + M26 基准对比记录于 `docs/benchmarks.md` 与 ignored 大种/并发/soak 压测 + `web` 的 `npm run e2e`；v0.6、v0.7 与 v0.8 已完成，2027-01-02 M30（安全加固与 fuzz：storage 符号链接防护、serve 入站并发上限 256 与有界入站队列 64、威胁用例与 `fuzz_smoke`、fuzz/ 7 个目标、CI audit/fuzz job、docs/security.md）已完成并通过验收（同上命令 + 本地 cargo audit 因网络无法访问 github.com 拉取 advisory-db 未执行、由 CI audit job 覆盖；2027-01-02 M31（CLI 完善与诊断：`probe`/`download`/`doctor` 的 `--json`、`btd doctor` 环境/端口/网络诊断、`download` `--skip`/`--high` 文件选择与 `--help` 分组、输出约定统一）已完成并通过验收（同上命令）；2027-01-02 M32（API 与输出稳定：`docs/api.md` 定稿 `/api/v1` DTO/SSE/错误码/版本化与弃用策略、CLI 输出与 JSON 稳定承诺、字段集合快照与文档一致性契约测试）已完成并通过验收（含 `web` 的 `npm run e2e` 6/6）；v0.9 已完成（M27–M31）；2027-01-02 M33（发布工程：`build.rs` 内嵌 `web/dist` 的嵌入静态服务、版本 1.0.0、`CHANGELOG.md`、`release.yml` tag 触发双平台构建与 GitHub Release、`scripts/release-package.sh` 本地 dry-run、README 安装与发布）已完成并通过验收（同上命令 + 本地 dry-run：zip 与 `SHA256SUMS.txt`、`sha256sum -c` 通过、无 `web/dist` 目录下单 exe 托管嵌入 Web UI）；2027-01-02 M34（互操作矩阵与压测：新增 btd 多文件做种 → rqbit 自动化测试（9/9 通过）、`docs/interop.md`（矩阵/手动清单/公网实测记录）、`scripts/soak-24h.sh`、短时 soak 与 v1.0 基准复测记录进 `docs/benchmarks.md`）已完成并通过验收（同上命令 + rqbit 9/9 + 30 s soak 3/3）；2027-01-02 M35（文档：README 重写为导航入口、`docs/user-guide.md`、`docs/protocols.md`、`docs/architecture.md`、`docs/licenses.md` 与文档覆盖契约测试）已完成并通过验收（含 `web` 的 `npm run e2e` 6/6 与 rqbit 互通 9/9）；v1.0 已完成（M32–M35）——全部里程碑 M0–M35 已完成）；后续规划见 §9 路线图（v0.6–v1.0）。

估算假设：熟悉 Rust、每天 4–6 小时、含测试；仅作相对参考。

## 3. 架构

### 3.1 仓库结构

```
shoals/
├── Cargo.toml                 # workspace
├── Cargo.lock
├── crates/
│   ├── btd-core/              # 协议与引擎（无 CLI、无全局状态）
│   ├── btd/                   # 二进制 btd：CLI + serve
│   └── fixturegen/            # 开发工具：生成测试数据 + .torrent（M3 加入）
├── web/                       # Vite + Vue 3 + TS（M7）
├── fixtures/                  # M1 的固定 .torrent 夹具
├── docs/plan.md               # 本文件
└── .github/workflows/ci.yml
```

### 3.2 模块职责（btd-core）

| 模块 | 职责 | 引入 |
|---|---|---|
| `bencode` | 解码（节点带原始区间）、编码（测试/工具用）、上限 | M1 |
| `metainfo` | `.torrent` → 元数据、`info_hash`、piece 数、文件偏移表、路径安全 | M1 |
| `tracker` | announce URL 构造、响应解析、interval、错误 | M2 |
| `peer::handshake` | 68 字节握手构造/校验 | M3 |
| `peer::message` | 消息编解码、长度上限、未知消息跳过 | M3 |
| `peer::bitfield` | 位图校验、计数、区间 | M3 |
| `peer::conn` | 单连接任务：状态机、流水线、超时、keepalive | M3 最小版 → M4 完整 |
| `peer::manager` | 候选表、并发上限、退避、坏 peer 计分 | M5 |
| `piece` | PieceManager actor：位图、租约、picker、组装、SHA-1 | M4/M5 |
| `storage` | 全局偏移 ↔ 文件、整 piece 写、重校验、跨平台定位 I/O | M4/M5 |
| `engine` | `TorrentEngine`：组装 tracker/peer/piece/storage | M5 |
| `session` | 多 torrent 管理、快照、事件广播 | M6（放 core 或 btd） |

### 3.3 并发模型与数据流

- 任务：主任务、tracker 任务、PeerManager、每连接一个 peer 任务、PieceManager（actor，经 mpsc 收事件）、存储走 `spawn_blocking`。
- **PieceManager 是位图、在途请求、piece 缓冲的唯一拥有者**；peer 任务只持有自己的协议状态（am_choking/am_interested/peer_choking/peer_interested、bitfield、在途请求）。避免共享锁与锁顺序问题。
- 流程：tracker → 候选 peer → PeerManager 拨号 → 握手 → bitfield → interested → unchoke → 向 PieceManager 领任务 → request → 收块 → 交给 PieceManager 组装 → SHA-1 通过 → 落盘 → 标记已拥有 → 向所有 peer 广播 have → 全部完成。
- 内存上界：每 peer 在途块 ≤ 16；同时在组装的 piece ≤ 4；消息长度 ≤ 1 MiB。
- 时间参数（集中定义常量）：

| 常量 | 值 |
|---|---|
| `CONNECT_TIMEOUT` | 10 s |
| `HANDSHAKE_TIMEOUT` | 10 s |
| `MESSAGE_IDLE_TIMEOUT` | 180 s |
| `KEEPALIVE_INTERVAL` | 100 s |
| `REQUEST_TIMEOUT` | 30 s |
| `MAX_MESSAGE_SIZE` | 1 MiB |
| `MAX_TORRENT_SIZE` | 10 MiB |
| `MAX_BENCODE_DEPTH` | 64 |
| `BLOCK_SIZE` | 16384 |
| `MAX_PIECE_LENGTH` | 256 MiB |

### 3.4 关键不变量

- 只有 SHA-1 通过的 piece 才写盘、标记已拥有、广播 have。顺序：落盘 → 标记 → 广播。
- 位图：`ceil(piece_count/8)` 字节；MSB 在前（piece `i` → `byte[i/8]` 的 bit `7 - i%8`）；末字节多余位为 0。
- 请求块必须满足：`index < piece_count`、`begin < piece_len`、`begin + len ≤ piece_len`、`len ≤ 16384`；最后一块按实际大小。
- 一个未完成 piece 同时只租给一个 peer（endgame 例外）；租约到期归还。
- piece ↔ 文件按全局偏移求交；一个 piece 可跨多个文件。
- 先检查上界再分配；所有网络 await 有超时；路径拒绝 `..`、绝对路径、空组件（规则见 3.7）。
- 库代码对网络/文件输入不 `unwrap`/`expect`。

### 3.5 守护进程与 HTTP API（M6）

- 启动：`btd serve --port 3030 --listen-port 6881 --out <dir> [--no-seed] [--max-down <B/s>] [--max-up <B/s>] [--max-active-downloads N] [--max-active-seeds N]`：HTTP 默认只绑 `127.0.0.1`；同时托管 `web/dist`。`--listen-port`（默认 6881，`0` 随机）是共享 BT 监听（M12，绑 `0.0.0.0`）：单端口按对端握手 `info_hash` 路由到对应 torrent 的入站队列，未知/已释放的 `info_hash` 与非法握手立即关闭。`--no-seed` 关闭完成后做种（默认做种），完成后状态为 `done` 且入站连接关闭。`--max-down`/`--max-up` 为全局限速初值（M14，字节/秒，0 = 不限）。`--ipv4-only`/`--announce-ip`/`--announce-port` 控制双栈监听、IPv4-only 拨号与 tracker/DHT 通告地址（M18）。`--max-active-downloads`/`--max-active-seeds` 为队列并发上限初值（M15，0 = 不限）。
- 端点（`/api/v1`）：

| 方法与路径 | 作用 |
|---|---|
| `GET /api/v1/session` | 版本、默认下载目录、全局限速与队列并发上限（含 `max_down_bps`/`max_up_bps`/`max_active_downloads`/`max_active_seeds`） |
| `PATCH /api/v1/session` | 动态更新会话设置（M14/M15）：字段均可选（缺省保持原值）；返回 SessionInfo |
| `GET /api/v1/torrents` | torrent 摘要列表 |
| `POST /api/v1/torrents` | 添加：multipart 上传 `.torrent`（≤ 10 MiB） |
| `GET /api/v1/torrents/{id}` | 详情：状态、进度、速率、文件、peer 数、错误 |
| `DELETE /api/v1/torrents/{id}?delete_files=false` | 移除，可选删文件 |
| `POST /api/v1/torrents/{id}/pause` | 暂停（M11）：取消任务、断开 peer、announce `stopped`、保留文件；重复调用幂等 |
| `POST /api/v1/torrents/{id}/resume` | 恢复（M11）：重新启动并重校验已有数据；仅 `paused` 允许 |
| `PATCH /api/v1/torrents/{id}/files` | 更新文件选择/优先级（M13）：JSON `{"priorities":[...]}`；成功返回详情 |
| `PATCH /api/v1/torrents/{id}/limits` | 动态更新每 torrent 限速（M14）：JSON `{"max_down_bps": u64, "max_up_bps": u64}`；不重启任务，返回详情 |
| `GET /api/v1/transfer` | 全局传输统计（M28 适配新版 Web UI 传输总览：全局速率/连接数/累计字节/状态计数/限速与队列上限） |
| `GET /api/v1/events` | SSE 事件流（1 Hz `snapshot` 与 `transfer` + 状态变化事件） |

- pause/resume（M11）：成功返回 200 + 详情 DTO；不存在 404；状态不合法（暂停 `done`/`error`、恢复非 `paused`）409 `invalid_state`（`seeding` 可暂停与恢复）；暂停中再次 pause 幂等成功；重启 serve 不保留 `paused`（M27 持久化）。
- 文件选择/优先级（M13）：`files` 每项含 `priority`（`skip`/`normal`/`high`，默认 `normal`）。`PATCH /api/v1/torrents/{id}/files` 的 `priorities` 长度必须等于文件数且至少一个非 `skip`（否则 400 `invalid_request`）；不存在 404；`error` 状态 409 `invalid_state`；`paused` 只保存待恢复生效，其余状态取消当前任务后以新选择重启（重校验 needed piece，状态回到 `verifying`）。跨文件边界规则与进度口径见 §6 M13 任务单：`progress` 以 needed piece 覆盖字节数（`Progress::target_bytes`）为分母，`total_bytes` 仍为 torrent 总长度。
- 限速（M14）：令牌桶（字节/秒，`0` = 不限）；每 torrent 桶（详情 `max_down_bps`/`max_up_bps`，0 = 不单独限制）+ 全局限速桶（SessionInfo 字段）两级同时生效，有效速率取较慢者。下载在出站 peer 读到 `Piece` 块后按块字节数申请配额，上传在入站做种发出 `Piece` 前申请（跨连接/跨 torrent 聚合）；`PATCH /api/v1/session` 与 `PATCH /api/v1/torrents/{id}/limits` 动态改速率，不重启任务、不改变状态、不新增 SSE 事件；非法 JSON/负数 400，不存在 404。
- 限速（M14）：令牌桶（字节/秒，`0` = 不限）；每 torrent 桶（详情 `max_down_bps`/`max_up_bps`，0 = 不单独限制）+ 全局限速桶（SessionInfo 字段）两级同时生效，有效速率取较慢者。下载在出站 peer 读到 `Piece` 块后按块字节数申请配额，上传在入站做种发出 `Piece` 前申请（跨连接/跨 torrent 聚合）；`PATCH /api/v1/session` 与 `PATCH /api/v1/torrents/{id}/limits` 动态改速率，不重启任务、不改变状态、不新增 SSE 事件；非法 JSON/负数 400，不存在 404。
- 队列与并发上限（M15）：下载槽 = 处于校验/下载且未完成过的任务；做种槽 = 做种中或已完成任务重校验中。添加/恢复/选择变更时槽位已满 → `queued`（不启动引擎、不注册入站路由）；槽位释放（完成、暂停、删除、出错、调大上限）后按 id 升序自动提升，1 Hz ticker 兜底；下载完成时做种槽满且开启做种 → 取消引擎、标记已完成并 `queued` 等待做种槽（`completed` 在真正进入 seeding 时广播）；`queued` 可 pause，`resume` 遇满槽重新 `queued`。`PATCH /api/v1/session` 的队列字段可动态调整并立即重排。
- 事件：1 Hz `snapshot`（全部摘要）与 `transfer`（全局传输统计，M28 适配）+ 状态变化即时事件（added/completed/error/removed/paused/resumed）；断线重连；失败回退轮询。
- DTO 摘要：`{id: u64, name, info_hash(hex), state, total_bytes, downloaded_bytes, progress, down_bps, up_bps, peers, error}`；`state`：`queued | verifying | downloading | paused | seeding | done | error`（`paused` M11、`seeding` M12 加入；serve 下载完成进入 `seeding`，`done` 保留定义但正常不再进入）。详情另含 `files[{path, length, priority}]`（`priority` M13 加入）与 `max_down_bps`/`max_up_bps`（M14 加入，每 torrent 限速）。
- 并发：`Session` 持有 `HashMap<u64, Arc<TorrentHandle>>`；API 处理经 mpsc 发命令给 Session；SSE 用 `broadcast`；快照用原子计数。Ctrl-C 统一取消。
- 安全：只绑 loopback；校验 `Host`/`Origin`（防 DNS rebinding）；上传大小上限；错误统一 JSON `{code, message}`；静态资源用 `ServeDir`。
- 测试：处理器用 `tower::ServiceExt::oneshot` 或随机端口真实服务；不使用固定端口。

### 3.6 Web 前端（M7）

- 页面：列表页（名称、进度条、速度、状态、错误；添加按钮 + 拖拽 `.torrent`；删除确认）；详情页（进度、速率、peer 数、文件列表）；空/加载/断线重试状态。
- 数据：`fetch` 封装；SSE 订阅（重连 + 指数退避）；1 Hz 快照重渲染。M28 起使用 Pinia 管理会话/列表/偏好状态，Naive UI 组件库（放开原「不引组件库/状态库」约束，见 §6 M28）。
- 开发：Vite 代理 `/api` → `127.0.0.1:3030`；生产：`btd serve` 托管 `web/dist`，SPA 回退 `index.html`，hash 资源长缓存。
- CI：`npm ci && vue-tsc --noEmit && npm run build`。

### 3.7 Windows 适配点

- 存储层：Unix `read_at/write_at`，Windows `seek_read/seek_write`，统一封装，`spawn_blocking`；双平台单测。
- 路径校验（M1 起）：组件非空、UTF-8、不是 `.`/`..`、不含 `/`、`\`、`\0`；Windows 禁止 `<>:"|?*`、结尾空格/点、保留名（CON、PRN、AUX、NUL、COM1–9、LPT1–9，忽略大小写，带扩展名也算）；完整路径大小写不敏感查重；长路径（>260）记为已知限制。
- 句柄：Windows 下打开的文件不能删除——不要长期持有；删除/移除前先关文件。
- TLS：用 rustls，避免 Linux 的 OpenSSL 与 Windows 的 schannel 差异。
- CI：`ubuntu-latest` + `windows-latest` 跑 `cargo test --workspace`；fmt/clippy 只在 Ubuntu 跑。
- 测试端口一律用 0（随机），不假设 6881 可用。

## 4. 通用约定（所有里程碑）

1. edition 2024；`#![forbid(unsafe_code)]`；提交 `Cargo.lock`。
2. 错误：core 用 `thiserror` 枚举（解析错误尽量带字节偏移）；`btd` 用 `anyhow`。不可信输入不 panic。
3. 解析先查上界再分配；遵守 §3.3 的常量上限。
4. 所有 await I/O 带超时；所有长驻任务响应 CancellationToken。
5. 日志：`tracing`，写 stderr，字段带 `info_hash`、`peer`、`piece` 等；core 只发事件，由 `btd` 初始化 subscriber。`--json` 时 stdout 只能是 JSON。
6. 测试禁公网；网络集成测试 `#[ignore]` 或环境变量开关；CI 只跑离线测试。
7. 不引 BT 库、不引 bencode 库；不超出任务单列出的新依赖。
8. 一个里程碑一个提交；先写测试再实现；完成后逐条运行验收命令并贴输出；有歧义先问。
9. CLI：成功退出码 0；可处理的失败 1（stderr 以 `error: ` 开头）；用法错误 2（clap 默认）。人类可读输出格式稳定，测试里做快照。
10. 任务单按顺序执行，每个任务单假定之前里程碑已验收。

## 5. 测试策略与工具链

- 单元 + `proptest`（bencode、metainfo、bitfield、消息编解码、偏移表、picker）；后期加 fuzz（bencode、torrent、消息）。
- 本地集成（不碰公网）：测试内嵌 mock tracker（`axum` dev-dependency）；可控 mock peer；rqbit 子进程做真实互通。
- 夹具矩阵：小于一个 piece；恰好整数倍；整数倍 + 1；16 KiB 小 piece；多文件含空文件、跨文件 piece、非 ASCII 文件名；末块不满 16 KiB；超大文件（慢测，ignored）。
- 故障注入：坏哈希、超长长度、假 bitfield、不回应、半包、连接重置、重复块、慢 peer——不 panic、内存有界、能换 peer。
- **fixturegen**（M3 加入，开发工具）：`fixturegen --out <dir> --name <n> --size <N> --piece-length <P> [--announce <url>]`，生成确定性的 `<n>.bin`（第 i 字节 = `((i*31+7) % 256)`）与 `<n>.torrent`（单文件，piece 哈希由真实数据算出）。M1 的 `fixtures/*.torrent` 只有元数据，不含数据。
- **rqbit 对端**（手动 / ignored 集成）：
  - 做种：`rqbit download -o <dir> <file>.torrent`（数据已在目录中；若需 overwrite 相关开关，以 `rqbit --help` 为准），监听地址看日志。
  - 注意：rqbit 默认 HTTP API 也用 `127.0.0.1:3030`，与 `btd serve` 默认端口冲突；测试时错开端口。
- CI：Ubuntu 跑 fmt/clippy/test，Windows 跑 test；M7 起加前端 type-check + build。

## 6. 任务单

> 用法：每次交一个里程碑。示例提示：
> “实现 M2（见 docs/plan.md §6 M2）。先复述验收标准与歧义点，再动手；完成后逐条运行验收命令并贴输出。不要实现 M3 及以后的内容。”

### M0 任务单：workspace + 骨架 + CI

**目标**：双平台可编译、可测试的工程骨架，不含协议逻辑。

**要做的**

1. workspace：成员 `crates/btd-core`、`crates/btd`。
   - `btd-core`（lib `btd_core`）：模块空壳 `bencode`、`metainfo`、`tracker`、`peer`、`piece`、`storage`；`error.rs` 错误枚举框架；`lib.rs` 导出。
   - `btd`（bin `btd`）：clap 子命令 `info`、`peers`、`probe`、`download`、`serve`。`info` 先占位；未实现的子命令明确提示并退出 1，不要隐藏。
   - `fixtures/`（放 README）、`docs/plan.md`（本文件）、`.github/workflows/ci.yml`。
   - `web/` 不在 M0 创建。
2. 日志：`tracing` + `tracing-subscriber`（stderr），支持 `RUST_LOG` 与 `-v`。
3. CI：matrix `ubuntu-latest` + `windows-latest`；Ubuntu 跑 `cargo fmt --all --check`、`cargo clippy --workspace --all-targets -- -D warnings`；两个平台跑 `cargo test --workspace`；带 cargo 缓存。
4. 卫生：`rust-toolchain.toml`（stable + rustfmt + clippy；最低 1.85）、`.gitignore`（`target/`、`node_modules/`、`dist/`）、`README.md`（如何 build/test/运行、rqbit 对端说明）。

**依赖上限**：core 仅 `thiserror`；btd 仅 `clap`(derive)、`anyhow`、`tracing`、`tracing-subscriber`。

**不要做**：协议解析、网络、HTTP、前端、数据库、网络测试。

**验收命令**

- `cargo fmt --all --check`
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo test --workspace`（Linux + Windows）
- `cargo run -p btd -- --help`（显示 5 个子命令）
- `cargo run -p btd -- info fixtures/whatever.torrent` → 明确“未实现”，退出码 1

### M1 任务单：bencode + `.torrent` 解析 + `btd info`

**目标**：正确算出 `info_hash`、列出文件与 piece 信息；对任意输入不 panic。

**不要做**：tracker、网络、peer、下载、写文件。多文件只做元数据解析与映射，下载留到 M5。

**依赖新增**：core：`sha1`、`hex`；btd：`serde`、`serde_json`；dev：`proptest`、`tempfile`。

#### bencode 模块

- 值模型：整数（i64）、字节串、列表、字典（保持输入顺序，key 为字节串）；**每个节点带原始字节区间**；可按 key 取出子节点及其区间（用于取 `info` 原始字节）。
- 语法规则：整数拒绝前导零、`-0`、空、溢出；字节串长度必须落在输入范围内（允许长度前导零，宽容）；字典 key 必须是字节串；不要求 key 有序；重复 key 后者覆盖；拒绝尾随字节与截断；嵌套深度 ≤ 64；上层由调用方限制输入 ≤ 10 MiB。顶层接受任意合法值。
- 编码（测试/夹具用）：字典按 key 字节序排序、整数最短编码；只保证规范输入往返一致。
- 测试用构造器（便于生成畸形/合法输入）。

#### metainfo 模块

| 字段 | 说明 |
|---|---|
| `info_hash` | `[u8; 20]`，对 `info` 节点**原始区间字节**做 SHA-1 |
| `name` | UTF-8，非空 |
| `piece_length` | 正整数，≤ 256 MiB |
| `piece_hashes` | `Vec<[u8; 20]>`，由 `pieces` 按 20 字节切分 |
| `piece_count` | 由 `pieces` 推导 |
| `total_length` | u64，必须 > 0 |
| `is_single_file` | bool |
| `files` | `{path: Vec<String>, length: u64, offset: u64}`，按顺序累计 offset |
| `trackers` | `announce` + `announce-list` 展平、去重、保留首次出现顺序；可为空 |
| `private` | `info.private == 1` |

校验规则（错误必须可区分）：

- 顶层是字典且含 `info` 字典。
- `name` 非空；`piece length` 正整数；`pieces` 长度是 20 的倍数且非空。
- 单文件：有 `info.length`（非负）、无 `files`；多文件：`info.files` 非空，每项有非负 `length` 与非空 `path` 组件列表、无 `length`；两者互斥。
- 单个文件允许 0 字节；`total_length == 0` → 报错（“不支持”）。
- `piece_count == ceil(total_length / piece_length)`，否则报错。
- 路径安全（Unix + Windows，见 §3.7）：组件非空、UTF-8、不是 `.`/`..`、不含 `/`、`\`、`\0`；禁止 `<>:"|?*`；不以空格或 `.` 结尾；不是保留设备名（含扩展名也算）；完整路径大小写不敏感查重；单文件的 `name`、多文件的 `name`（目录名）同样校验。
- 非 UTF-8 → 明确错误（v0.1 不支持 `encoding`）。
- tracker 字符串非空；`announce-list` 为列表的列表；允许完全没有 tracker。
- 提供 `segments_for_piece(i) -> Vec<Segment{file_index, file_offset, piece_offset, len}>`：全局区间 `[i*P, min((i+1)*P, total))` 与各文件区间求交，按文件顺序、无重叠、完整覆盖。M1 只做逻辑与单测。

#### CLI `btd info`

`btd info <PATH> [--json]`。退出码：0 成功；1 解析/IO 错误（stderr 以 `error: ` 开头）；2 用法错误。文件 > 10 MiB → 错误。

人类可读输出（稳定格式）：

```
Name: <name>
Info hash: <40 位小写 hex>
Type: single-file | multi-file
Total size: <bytes>
Piece length: <bytes>
Piece count: <n>
Private: yes | no
Trackers:
  - <url>              （没有则 "<none>"）
Files:
  - <path> (<bytes>)   （多文件用 "/" 连接组件）
```

`--json` 字段：`name`、`info_hash`、`single_file`、`total_length`、`piece_length`、`piece_count`、`private`、`trackers[]`、`files[{path, length}]`；单文件时 `files` 只有一项，`path == name`。stdout 只输出 JSON。

#### 夹具（checked in；期望值写死进测试）

| 夹具 | 内容 |
|---|---|
| `single-one-piece.torrent` | `hello.bin`，1000 B，piece 16384，1 个 piece |
| `single-exact.torrent` | `exact.bin`，32768 B，piece 16384，2 个完整 piece |
| `multi-mixed.torrent` | `a.txt` 20000 B、`sub/b.bin` 5000 B、`empty.txt` 0 B；piece 16384；总 25000 B，piece 1 跨文件 |

tracker 用 `http://tracker.invalid/announce`。`info_hash` 期望值须用**独立实现**（Python `hashlib` 或 `sha1sum` 对提取的 info 原始字节）交叉核对后写死。畸形样例（截断、尾随字节、pieces 长度错误、路径穿越、Windows 保留名、缺 info）在测试里由合法字节变异生成。

#### 测试清单

- **bencode（≥ 20 例）**：合法整数/边界；非法整数（前导零、`-0`、空、溢出）；字节串（空、越界、长度前导零）；列表/字典嵌套；深度超限；截断；尾随字节；区间正确（`info` 区间精确等于原始子串）；重复 key 覆盖；key 无序可解；编码往返；proptest 往返；随机字节不 panic。
- **metainfo（≥ 20 例）**：三夹具期望值；`info_hash` 只依赖 info 原始字节（改动 info 外字段不影响）；每条校验规则各有拒绝用例；路径安全表驱动（Unix + Windows）；`segments_for_piece` 覆盖单文件、跨 2–3 文件、含空文件、末尾不满；对夹具做 500 次固定种子随机变异不 panic。
- **CLI 集成**（`CARGO_BIN_EXE_btd` + `std::process::Command`）：人类输出快照；`--json` 可解析且字段正确；文件不存在 → 1；畸形 torrent → 1 且 stderr 有 `error:`；未知子命令 → 2。

#### 验收命令

- `cargo fmt --all --check`
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo test --workspace`（Linux + Windows）
- `cargo run -p btd -- info fixtures/single-exact.torrent`
- `cargo run -p btd -- info --json fixtures/multi-mixed.torrent`
- `cargo run -p btd -- info fixtures/not-exist.torrent`（退出码 1，stderr 有 `error:`）

### M2 任务单：HTTP tracker + `btd peers`

**目标**：`btd peers <torrent>` 通过 HTTP(S) tracker 拿到并展示 peer 列表。

**范围**：`btd-core::tracker` + CLI。**不做**：UDP tracker、周期刷新、event=started、连接 peer、解析 tracker 层级策略（announce-list 直接展平）。

**依赖新增**：core：`reqwest`（关闭默认 TLS、启用 rustls）、`url`、`tokio`（net/time/rt）、`rand`；dev：`axum`、`tokio`（macros/rt）。

#### Announce 请求

- 只支持 `http://`、`https://`；其他 scheme 跳过并在结果里标注 unsupported。
- URL 构造：`<url 去掉 query 与 fragment>?<原 query 原样保留>&<我们的参数>`；原 query 字节不得重新编码（passkey 等）；无原 query 则直接 `?`。
- 参数：

| 参数 | 值 |
|---|---|
| `info_hash` | 20 个原始字节，每字节编码为 `%XX`（大写 hex），共 60 字符 |
| `peer_id` | 20 字节，编码规则同上，共 60 字符 |
| `port` | 声称的监听端口（`--port`，默认 6881） |
| `uploaded` | 0 |
| `downloaded` | 0 |
| `left` | `total_length` |
| `compact` | 1 |
| `numwant` | 默认 50 |
| `event` | M2 不发送；M4 起用 started/completed/stopped |

- percent-encode：RFC 3986 unreserved（`A-Z a-z 0-9 - . _ ~`）原样，其余字节 `%XX` 大写；空格是 `%20` 不是 `+`。
- `peer_id`：`-BT0001-` + 12 个随机字母数字（A-Za-z0-9），共 20 字节；不持久化；core 提供注入固定值以便测试。
- HTTP：GET；连接超时 10 s、总超时 `--timeout`（默认 20 s）；UA `btd/<version>`；重定向最多 10 次；TLS 用 rustls。

#### 响应解析

- 非 2xx → 错误（含状态码）；body 必须是 bencode 字典。
- `failure reason` → 错误，消息包含原文。
- `interval`：秒；缺失 → 1800；< 60 夹到 60；> 6 h 夹到 6 h。
- `peers`：
  - 字节串 → compact：每 6 字节 = IPv4 4 字节 + 端口 2 字节大端；长度非 6 的倍数 → 错误；
  - 列表 → 每项字典取 `ip`、`port`，单条畸形跳过，整体类型不对 → 错误。
- `peers6`（可选）：compact，每 18 字节（16 字节 IPv6 + 2 字节端口）。
- 结果按 `SocketAddr` 去重（保留首次出现）；忽略未知字段。
- 返回 `AnnounceResponse { interval, peers: Vec<SocketAddr> }`；错误用 `TrackerError` 枚举。

#### CLI

`btd peers <PATH> [--json] [--port 6881] [--numwant 50] [--timeout 20]`

- 对 metainfo 里全部 http(s) tracker 并发 announce；非 http(s) 打印 skipped；无 tracker → 错误退出 1。
- 人类输出示例：

```
Tracker http://tracker.example/announce: ok (interval 1800s, 12 peers)
Tracker udp://tracker.example:6969: skipped (unsupported scheme)
Tracker http://bad.example/announce: failed (<reason>)
Peers (12):
  1.2.3.4:6881
  [2001:db8::1]:6881
```

- `--json`：`{"peers":["1.2.3.4:6881",...],"trackers":[{"url":"...","ok":true,"interval":1800,"peers":12,"error":null}]}`；peers 排序去重；stdout 只输出 JSON。
- 退出码：至少 1 个 tracker 成功 → 0；否则 1。

#### 测试清单

- URL 构造：无 query；原 query（如 `passkey=ab%2Fcd` 原样保留）；带 fragment；http/https 判定；空字符串。
- percent-encode 向量：`0x00..=0x13` → `%00%01…%13`；unreserved 不变；`/`→`%2F`；空格→`%20`；hex 大写。
- 参数：`left=total_length`、`compact=1`、`numwant`；M2 不出现 `event`。
- peer_id：长度 20、前缀 `-BT0001-`、其余为字母数字；注入固定值。
- compact：`[1,2,3,4,0x1F,0x90]` → `1.2.3.4:8080`；多条；空字节串 → 0 个；长度非 6 倍数 → 错误；peers6 18 字节。
- 列表式 peers：正常；缺字段/坏端口跳过；`peers` 类型错误 → 错误。
- `failure reason`；非 200；HTML 响应体导致 bencode 错误；interval 缺失/夹取。
- mock tracker（`axum`，`127.0.0.1:0`）：断言 raw query 含 `info_hash=<60 字符>`、`compact=1`、原 `passkey` 保留；返回确定 peers；断言解析结果。
- CLI：无 tracker 的夹具 → 退出 1；`--json` 可解析；参数解析错误 → 2。

#### 验收命令

- `cargo fmt --all --check`
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo test --workspace`（含 mock tracker 测试；Linux + Windows）
- `cargo run -p btd -- peers fixtures/single-exact.torrent`（无 tracker → 退出 1，`error:` 清晰）
- 手动（可选，不进 CI）：合法测试 torrent + 公网 HTTP tracker，`btd peers <file.torrent>` 能列出 peers

### M3 任务单：握手 + 消息编解码 + `btd probe`

**目标**：完成握手、消息编解码、bitfield 与 `btd probe` 单连接探测。

**范围**：`peer::{handshake, message, bitfield}`、`peer::conn` 的 probe 最小实现、CLI `probe`、开发工具 `fixturegen`。**不做**：下载、picker、存储、完整的 interested/unchoke 状态机（M4）。

**依赖新增**：core 已在 M2 引入 tokio；无新依赖。新增 workspace 成员 `crates/fixturegen`（用 core 的 bencode 编码器与 sha1）。

#### 握手（BEP 3）

- 68 字节：`[19]["BitTorrent protocol"][8 字节 reserved][20 info_hash][20 peer_id]`；reserved 全 0（M3 不声明扩展）。
- 读：恰好 68 字节；校验 `pstrlen == 19`、协议串一致、`info_hash` 一致；远端 `peer_id` 等于自己的 → 报“连接到自己”。
- 超时：连接 10 s、握手 10 s。
- 保留位解读（probe 展示）：扩展协议 = `reserved[5] & 0x10`；DHT = `reserved[7] & 0x01`；Fast = `reserved[7] & 0x04`。

#### 消息编解码

- 帧：4 字节大端长度 L（不含自身）；L = 0 → keepalive；L ≥ 1 → 1 字节 id + (L−1) 字节负载。
- 上限：L ≤ 1 MiB（任何分配前检查）；未知 id → 丢弃负载，返回 `Unknown(id)`，不分配负载缓冲。
- 类型表：

| id | 消息 | 负载 |
|---|---|---|
| 0 | choke | 空 |
| 1 | unchoke | 空 |
| 2 | interested | 空 |
| 3 | not interested | 空 |
| 4 | have | u32 index |
| 5 | bitfield | 字节串 |
| 6 | request | u32 index, u32 begin, u32 length |
| 7 | piece | u32 index, u32 begin, 块数据（≥ 8 字节） |
| 8 | cancel | u32 index, u32 begin, u32 length |
| 9 | port | u16 |

- 所有整数大端；结构长度不符 → 错误（如 have 负载不是 4 字节）。
- 对称的 `read_message` / `write_message`；测试用 `tokio::io::duplex` 覆盖逐字节到达。

#### bitfield

- 长度 = `ceil(piece_count/8)`；MSB 在前（piece `i` → `byte[i/8]` 的 bit `7 - i%8`）；末字节多余位必须为 0；长度不符或尾位非 0 → 错误。
- 提供 `has`、`set`、`count`、`ranges() -> Vec<(u32,u32)>`（闭区间，升序合并，格式如 `0-7, 10, 12-13`）。
- 入口：`from_bytes(bytes, piece_count)`。

#### `btd probe`

`btd probe <ADDR> --torrent <PATH> [--timeout 10] [--wait 3]`

- 流程：连接 → 发握手 → 读握手 → 收集消息直到收到 bitfield、`--wait` 到期或空闲超时；记录 have，忽略其他消息。
- 输出（稳定格式）：

```
Connected: 127.0.0.1:51413
Peer ID: <40 位 hex>
Reserved: <16 位 hex>
Extensions: ext=no dht=no fast=no
Pieces: 2/2
Have: 0-1
```

  未收到 bitfield：`Pieces: unknown (no bitfield received)`、`Have: <none>`；只要握手成功退出码为 0。
- 退出码：0 成功；1 连接/握手/协议错误；2 用法错误。缺 `--torrent` → 2；metainfo 解析失败 → 1。

#### fixturegen（开发工具）

- `fixturegen --out <dir> --name <n> --size <N> --piece-length <P> [--announce <url>]`
- 写 `<dir>/<n>.bin`（第 i 字节 = `((i as u64 * 31 + 7) % 256) as u8`）与 `<dir>/<n>.torrent`（单文件；info 用 core 的 bencode 编码器构造；piece 哈希由真实数据分片 SHA-1 得出）。不进发布。

#### 测试清单

- 握手：构造长度 68、各字段偏移正确；成功校验；`pstrlen` 错、协议串错、info_hash 错、自己连自己、截断 → 报错。
- 消息：全类型 + keepalive 往返；字节级向量（have index=1 → `00 00 00 05 04 00 00 00 01`；choke → `00 00 00 01 00`）；负载长度错误；未知 id 后下一条仍能正确解码；L 超限在分配前报错；两条背靠背；逐字节流。
- bitfield：长度、尾位、count、ranges（1 位、整字节、跨字节、末尾部分位、全 1）。
- probe 核心（dummy peer，`TcpListener`）：正常（握手 + bitfield + have）；无 bitfield；握手后立即断开；乱码；超长消息；info_hash 不匹配。
- CLI：缺 `--torrent` → 2；连接被拒 → 1 且 stderr 有 `error:`。

#### 验收命令

- `cargo fmt --all --check`
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo test --workspace`（Linux + Windows）
- 手动互通（可选，需 rqbit）：
  1. `cargo run -p fixturegen -- --out /tmp/btd-fx --name sample --size 40000 --piece-length 16384`
  2. `rqbit download -o /tmp/btd-fx /tmp/btd-fx/sample.torrent`（做种；端口看日志）
  3. `cargo run -p btd -- probe 127.0.0.1:<port> --torrent /tmp/btd-fx/sample.torrent` → `Pieces: 3/3`

### M4–M10 验收标准（任务单开工前细化）

- **M4 单 peer 单文件下载（v0.1）**：`btd download <torrent> --out <dir> --peer <addr>...`；顺序 picker；状态机完整（bitfield → interested → unchoke → 流水线 → have）；块 16 KiB，每 peer 在途 8–16；整 piece SHA-1 后定位写盘（`spawn_blocking`）；完成退出。验收：fixturegen + rqbit 对端；三种尺寸（< 1 piece、整 2 piece、非整倍数）sha256 与源文件一致；mock peer 坏块可检出并重试；断线不 panic；内存有界。
- **M5 多 peer + 续传 + 多文件（v0.2）**：PeerManager（并发上限 30、超时退避、坏 peer 计分）；PieceManager actor + 租约；rarest-first；endgame（去重 + cancel）；have 广播；tracker 周期 announce（started/stopped/completed）；启动重校验续传；多文件映射 + 路径校验；`TorrentEngine` 可复用；进度显示与统计。验收：两个 rqbit 种源同时下载；杀掉一个仍完成；Ctrl-C 重启不重下已校验 piece；多文件夹具逐文件哈希一致；rarest-first 单测；mock 场景（越界、重复块、慢 peer）通过。
- **M6 守护进程 + HTTP API**：见 §3.5。验收：curl 完成上传 → 列表 → 详情 → 删除；SSE 持续收到快照；2 个 torrent 并行互不干扰；坏上传/超大/重复 info_hash 返回统一错误 JSON 且不 panic；处理器测试；静态托管可用；退出时取消任务释放端口。
- **M7 Web UI（v0.3）**：见 §3.6。验收：开发代理与生产托管均可用；拖拽上传后自动出现在列表；进度实时（≤ 1 s）；删除有确认；后端重启后提示断线并自动重连；`vue-tsc --noEmit` 与 build 通过。
- **M8 入站 + 做种**：监听端口（`--port`，默认 6881 或随机）；入站握手；响应 request 上传（16 KiB 切块）；简单 unchoke（最多 4 个，周期轮换）；计数；完成后继续做种 / `--seed`。验收：rqbit 从本端完整下完且哈希一致；退出时 announce stopped。
- **M9 magnet（BEP 9/10）**：magnet 解析（btih hex/base32、tr、dn）；扩展握手（reserved 位）；ut_metadata 拉取 info（16 KiB 分块、拼接、SHA-1 == btih）；保存 `.torrent`（可选）。验收：rqbit 做种 + magnet 下载成功；错误 metadata 被拒；hex/base32 单测。
- **M10 DHT + UDP tracker + PEX**：BEP 15（connect/announce）；BEP 5（KRPC、路由表、ping/get_peers/announce_peer、token、bootstrap）；BEP 11（ut_pex 收发）。验收：两个本地实例仅靠 DHT 互通完成下载；DHT/UDP tracker mock 单测；PEX 带来新 peer。

### M11 任务单：pause/resume（v0.6）

- 范围：`btd serve` 的暂停/恢复；`btd download` 不新增交互式暂停（Ctrl-C 退出后可续传）。不新增依赖。
- API：
  - `POST /api/v1/torrents/{id}/pause`、`POST /api/v1/torrents/{id}/resume`；成功 200 + `TorrentDetail`（与 `GET /api/v1/torrents/{id}` 相同）。
  - id 非整数 → 400 `invalid_request`；不存在 → 404 `not_found`；状态不允许 → 409 `invalid_state`。
  - `pause`：`queued`/`verifying`/`downloading` → 取消当前引擎任务（断开全部 peer、尽力 announce `stopped`）、状态置 `paused`、保留已落盘数据；对 `paused` 幂等（200，不重复发事件）；对 `done`/`error` → 409。
  - `resume`：仅 `paused` 允许 → 用保存的元数据重新启动引擎（`TorrentEngine::new` 重校验已有数据），返回状态 `verifying`；其余状态（含 `done`/`error`）→ 409。
  - 暂停期间 DTO：`state=paused`、`down_bps=up_bps=0`、`peers=0`；`downloaded_bytes`/`progress` 保留暂停前最后值；重启 serve 不保留（M27 持久化）。
  - 状态与并发：Session actor 串行处理命令；`paused` 为受保护状态，暂停后旧任务不得再覆盖状态/广播 error/completed；恢复新建取消令牌与任务，重建引擎后替换进度计数。
  - SSE：即时事件新增 `paused`、`resumed`（payload 为摘要 DTO）；1 Hz `snapshot` 含 `paused`。
- 前端：`TorrentState` 增加 `paused`；`api.ts` 增加 `pauseTorrent`/`resumeTorrent` 与 SSE 回调；列表与详情按状态显示「暂停」/「恢复」按钮（`done`/`error` 不显示）；中文标签与徽章样式。
- 测试（serve 集成，mock HTTP tracker + 沉默 peer）：下载中暂停 → 200 `paused`、peer 连接关闭、tracker 收到 `stopped`、速度与 peers 归零；重复 pause 幂等；运行中/done/error/不存在分别 409/409/409/404；暂停后 resume → 200 非 `paused`，补全数据后恢复完成并广播 `completed`；删除暂停中的任务可用；SSE 收到 `paused`/`resumed`/`completed` 且快照含 `paused`。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cd web && npm ci && npm run typecheck && npm run build`；ignored rqbit 互通测试不回归。
- 已知限制（权威记录）：暂停/删除等待任务结束最多 5s（`TASK_STOP_TIMEOUT`）；若 tracker 不可达（`stopped` announce 最长 20s），旧任务在后台收尾，紧接着 resume 存在极短并发窗口（与 remove 同策略）；暂停做种/恢复会重走启动重校验并在进入 seeding 时再次广播 `completed`。

### M12 任务单：守护进程做种（v0.6）

- 范围：`btd serve` 新增 `--listen-port <port>`（绑定 `0.0.0.0`，默认 6881，`0` 随机；stderr 打印 `bt listening on 0.0.0.0:<port>`；与 HTTP `--port` 区分）与 `--no-seed`（关闭完成后做种；默认做种）。单一共享 TCP 监听：accept 后窥视（peek）68 字节握手取出 `info_hash`，路由到对应 torrent 的入站队列；无效握手或未知/已释放的 `info_hash` 立即关闭连接。`TorrentEngine::with_inbound_streams(streams, listen_port)` 注入外部路由的入站连接（不再自行 `bind`；`listen_port` 仅用于向 tracker/DHT 通告本端端口）。serve 默认所有 torrent 以 `seed_after_complete = true` 运行，下载完成后保持做种；`--no-seed` 时完成后进入 `done` 且入站连接关闭；`state` 增加 `seeding`（`done` 保留在 DTO 定义中，仅在 `--no-seed` 下进入）。
- 状态与生命周期：
  - 下载/校验完成（`Progress::pieces_done == pieces_total`，由 1 Hz ticker 检测）时 `downloading → seeding` 并广播 `completed`；已完整数据添加后直接进入 seeding。
  - `seeding` 可被 pause（停做种、断开入站连接、释放路由）与 resume（重校验后重新进入 seeding）；删除/暂停时从路由表注销，恢复时注册全新入站队列；旧任务不得覆盖 `paused`/`seeding`。
  - `up_bps` 沿用现有 DTO 字段，由入站上传字节经 `Progress::uploaded_bytes` 驱动（不新增 DTO 字段）。
- 核心取消：`run_inbound_task` 的握手阶段也响应取消令牌，暂停/删除时立即关闭正在握手的入站连接。
- 前端：暂停/恢复按钮把 `seeding` 视为可暂停状态。
- 测试：serve 离线集成（两个完整 torrent 经共享端口按 info_hash 路由到各自引擎，实际完成握手 + bitfield + interested/unchoke + request/piece 数据一致；未知/非法握手立即关闭；pause/delete 释放路由并断开连接；resume 重新注册；`--no-seed` 下完成进入 `done`、广播 `completed`、入站关闭、pause/resume 409）；rqbit ignored 互通（rqbit 从 `btd serve` 完整下载且哈希一致、完成后保持 seeding）；`serve --help` 列出 `--no-seed`。原有 serve 测试中完成态的 `done` 断言更新为 `seeding`。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cd web && npm ci && npm run typecheck && npm run build`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`。
- 已知限制（权威记录）：serve 的 `done` 仅在 `--no-seed` 下出现；做种期间速率以入站上传字节计（`up_bps`）；重启 serve 后路由与状态不保留。

### M13 任务单：文件选择、优先级与顺序下载（v0.6）

- 数据模型：`FilePriority { Skip, Normal, High }`（`metainfo.rs`，默认 `Normal`）。piece 优先级 = 覆盖它的文件中最高者（`Skip < Normal < High`）；仅当 piece 优先级 != `Skip` 时该 piece 需要下载（needed）。
- 跨文件 piece 边界规则：
  - 需要下载的 piece 若同时覆盖选中文件与 `Skip` 文件：仍整块下载并按整块 SHA-1 校验；落盘时 `Skip` 文件的边界部分字节也写入（保持整 piece 可读、重启可重校验，维持「整 piece 落盘 → 标记拥有 → 广播 have」不变量）。
  - 纯 `Skip` piece（只覆盖 `Skip` 文件）不请求、不校验、不写盘；只含纯 `Skip` piece 的文件不创建；仅作为边界 piece 一部分的 `Skip` 文件按需惰性创建，只包含写入的边界字节（缺失/截短的 `Skip` 文件在读盘时以 0 填充，校验自然失败视为未拥有）。
- 存储：`Storage::prepare_with_priorities(out_dir, metainfo, priorities)`（`prepare` 为全部 `Normal` 的包装）；`Skip` 文件不预创建，写边界 piece 时按需创建文件与父目录；选中文件行为不变（缺失写入报错）。
- 引擎：`EngineConfig.file_priorities: Vec<FilePriority>`（空 = 全部 `Normal`；非空时长度必须等于文件数，否则 `EngineError::InvalidSelection`）与 `EngineConfig.sequential: bool`（默认 false）。
  - 启动重校验只覆盖 needed piece；`initial_owned` 只含 needed；`Progress.pieces_total` = needed 数、`downloaded_bytes` = 已拥有 needed piece 字节、新增 `Progress.target_bytes` = needed piece 覆盖字节数（serve 的 `progress` 以它为分母）。
  - 完成条件 = 所有 needed piece 已拥有；`PieceManager` 的候选/endgame/`is_complete` 均以 needed 为准，纯 `Skip` piece 不进入候选。
  - 优先级调度：候选按（优先级档：High 先于 Normal；同档 rarest-first；再按 index）选择。`sequential` 时忽略优先级与 rarest-first，选该 peer 拥有的最小 index（同时在组装上限仍为 4）。
- CLI：`btd download --sequential` 顺序下载；不新增文件选择/优先级参数（选择经 serve API 与 Web）。
- serve API：
  - 详情 DTO 的 `files` 每项增加 `priority: "skip"|"normal"|"high"`。
  - `PATCH /api/v1/torrents/{id}/files`，JSON `{"priorities": ["normal","skip",...]}`（长度 = 文件数，至少一个非 `skip`）；成功 200 + 详情 DTO；非法 JSON/取值/长度或全部 `skip` → 400 `invalid_request`；不存在 404；`error` 状态 → 409 `invalid_state`。
  - 应用语义：更新 Entry 的选择与引擎配置（供后续恢复/重启使用）；`paused` 只保存、恢复时生效；其余状态取消当前任务（保留已落盘数据）后以新选择重新启动（重校验 needed piece），状态回到 `verifying`。
  - SSE 不新增事件类型；1 Hz `snapshot` 反映重启后的状态。
- Web：详情页文件列表复选框（勾选 = `normal`，取消 = `skip`），调用 PATCH 并用返回详情刷新文件列表与摘要；失败就地显示错误。
- 测试：metainfo（piece 优先级/needed 边界）、storage（`Skip` 不预创建、边界惰性写入与读取、缺失按 0）、piece（优先级排序、同档 rarest-first、`Skip` 不入候选与完成判定、sequential 顺序）；engine（mock seeder：只请求 needed piece、仅写选中/边界文件且哈希通过、重启重校验跳过纯 `Skip`、优先级与顺序的请求顺序）；serve（PATCH 校验/重启/详情 priority；原 files 断言更新）；`download --help` 列出 `--sequential`；rqbit 互通不回归。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cd web && npm ci && npm run typecheck && npm run build`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`。
- 已知限制（权威记录）：跨文件边界 piece 会对 `Skip` 文件写入边界字节（纯 Skip 文件不创建）；`high` 优先级仅 core 与 PATCH API 可用（Web 只有 normal/skip 勾选，CLI 无文件选择参数）；`--sequential` 仅 `btd download`（serve/Web 未暴露）；选择变更会取消并重启任务（短暂中断并重校验），`error` 状态更新返回 409；serve `progress` 以选中 piece 覆盖字节数为分母，`total_bytes` 仍为整 torrent 大小。

### M14 任务单：限速（v0.6）

- 核心：新增 `btd_core::rate::RateLimiter`（线程安全令牌桶，单位字节/秒，`0` = 不限速）。初始令牌为 0（避免启动突发），空闲累积上限为 1 秒速率；`set_rate` 动态调整（正在等待的申请按 ≤50ms 轮询重新计算，调低时桶内令牌截到新速率 1 秒容量）；`acquire(bytes, cancel)` 按额度分片等待，取消令牌触发时返回 `false`。
  - `RateLimitHandles { download, upload, global_download, global_upload }`（`Option<Arc<RateLimiter>>`）；`acquire_download`/`acquire_upload` 依次向每 torrent 桶与全局桶申请（两级都受限时有效速率取较慢者；申请顺序固定，无死锁）。
- 引擎/协议：`EngineConfig.rate_limits: RateLimitHandles`（默认全 `None` = 不限速）。
  - 下载：出站 peer 任务的 reader 在读到 `Piece` 消息后、转交主循环前按块字节数申请下载配额（暂停继续读 socket 形成反压；取消时 reader 退出）。
  - 上传：入站做种任务在发出 `Piece` 前按块字节数申请上传配额（同一全局桶跨连接/跨 torrent 聚合；取消时退出）。
  - 其余帧（握手/控制消息）不计费；不改变协议与哈希不变量。
- CLI：`btd download --max-down <B/s> --max-up <B/s>`（0/省略 = 不限，单位字节/秒）→ 每 torrent 桶；`btd serve --max-down/--max-up` 设置全局桶初值。
- serve API / DTO：
  - `GET /api/v1/session` 追加 `max_down_bps`、`max_up_bps`（全局桶速率，0 = 不限）；`PATCH /api/v1/session` 请求 `{"max_down_bps": u64, "max_up_bps": u64}` 动态更新全局桶并返回 SessionInfo；非法 JSON/负数 400。
  - 详情 DTO 追加 `max_down_bps`/`max_up_bps`（每 torrent 桶速率，0 = 不单独限制，仅受全局限制）；`PATCH /api/v1/torrents/{id}/limits` 请求同上，动态更新每 torrent 桶（无需重启任务，任意状态可改）；成功 200 + 详情，不存在 404、非法 400。
  - 限速只改令牌桶速率：不重启任务、不触发状态变化、不新增 SSE 事件。`Session` 持有全局两桶并传入每个引擎的 `RateLimitHandles`；Entry 持有每 torrent 两桶（动态更新同一个 `Arc`）。
- Web：顶栏「限速设置」面板（全局下载/上传，输入单位 KB/s，0 = 不限）读写 `/api/v1/session`；详情页增加每 torrent 限速输入并读写 `/api/v1/torrents/{id}/limits`；保存后立即生效，失败显示错误。
- 测试：
  - `rate.rs`：不限速立即返回；限速节奏符合 `bytes/rate`；动态调高/取消等待；每 torrent + 全局两级同时生效。
  - engine：下载限速吞吐在目标 ±15%（mock seeder 本地回环，3 MB、1 MB/s）；做种上传限速吞吐 ±15%（`leecher_download`）；不限速现有测试不回归。
  - serve：GET session 含全局速率；PATCH session 动态更新；详情含每 torrent 速率；PATCH limits 校验、动态更新且不改变状态；CLI `--help` 列出新参数。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cd web && npm ci && npm run typecheck && npm run build`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`。
- 已知限制（权威记录）：单位字节/秒（Web 输入 KB/s 取整保存）；上传限速仅覆盖入站做种上传，协议控制帧与 magnet 元数据交换不计费；下载在收到 `Piece` 块后计费（reader 反压），空闲突发上限 1 秒速率；动态调整最多 50ms 生效；吞吐验收为真实计时 ±15%，极高负载 CI 可能抖动。

### M15 任务单：队列与并发上限（v0.6）

- 范围：`btd serve` 的 Session 级并发上限：`--max-active-downloads`（同时处于校验/下载且未完成过的任务数）与 `--max-active-seeds`（同时做种中或已完成任务重校验中的任务数），默认 0 = 不限；可通过 `PATCH /api/v1/session` 动态修改并立即重排。`btd download` 为单任务不涉及。
- API / DTO：`SessionInfo` 追加 `max_active_downloads`、`max_active_seeds`；`PATCH /api/v1/session` 请求字段全部可选（`max_down_bps`/`max_up_bps`/`max_active_downloads`/`max_active_seeds`，缺省保持原值），非法/负数 400，返回更新后的 SessionInfo。
- 队列语义：
  - 添加 / 恢复（paused）/ 选择变更（M13 重启）时若所需槽位已满：任务进入 `queued`——不启动引擎、不注册入站路由、不占槽位，保留元数据/选择/限速/完成标记。
  - 槽位释放（任务完成进入 seeding、暂停、删除、出错、选择变更释放旧槽、并发上限调大）后按 id 升序自动提升 `queued` 任务并立即重排；1 Hz ticker 兜底重排。
  - 下载完成（ticker 检测）时：做种槽可用 → `seeding` 并广播 `completed`；做种槽已满且开启做种 → 取消引擎（保留数据）、标记已完成、状态 `queued`，等待做种槽释放后重校验并进入 seeding（`completed` 在真正进入 seeding 时广播）；`--no-seed` 不占做种槽，完成后直接 `done`。
  - 已完成任务（曾进入 seeding 或被排入做种队列）重校验期间占做种槽而非下载槽；选择变更后重置为未完成（需要下载槽）。
  - `queued` 可 pause（转 `paused`，不启动引擎）；`resume` 时槽位不足则重新进入 `queued`；删除 `queued` 任务直接移除并提升后续。
- Web：全局设置面板增加「最大同时下载」「最大同时做种」输入（0 = 不限），与限速一起 PATCH `/api/v1/session`；`queued` 状态沿用现有「排队中」标签与按钮逻辑。
- 测试（serve 集成）：下载槽 =1 时后续任务 queued，任务完成/暂停/删除释放槽位后自动提升进入 seeding；做种槽 =1 时第二个完成任务排队做种、暂停/删除做种者后提升、恢复已暂停做种者遇满槽重新 queued、调大上限立即提升；PATCH session 部分更新与校验；默认 0=不限全部既有测试不回归。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cd web && npm ci && npm run typecheck && npm run build`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`。
- 已知限制（权威记录）：默认并发上限 0 = 不限；做种槽满时完成任务的 `completed` 事件延迟到真正进入 seeding 才广播；拒绝 `error` 状态的设置/选择变更；重启 serve 不保留队列/暂停/设置（M27）。

### M16 任务单：多 tracker tier（BEP 12，v0.6）

- 元数据：`Metainfo` 保留 `tracker_tiers: Vec<Vec<String>>`（外层按尝试顺序、内层为同层轮换列表；`announce` 总在第一层最前；同一 URL 只保留首次出现的层；空层忽略）；展平列表 `trackers` 保持原顺序与去重语义兼容。
- 引擎 tracker 任务：按层顺序展平后尝试（层内按顺序轮换）；当前 tracker 负责周期 announce（间隔取其返回的 interval，`announce_interval_override` 仅测试用），失败时按「层内下一位 → 后续层 → 回绕」切换；每个 tracker 独立指数退避（`EngineConfig.tracker_retry_initial` 默认 30s、`tracker_retry_max` 默认 30min，成功后清零）；`started`/`completed`/`stopped` 控制事件优先当前 tracker，失败时忽略退避轮询其它 tracker（每个至多试一次、不记退避）；首轮全部 tracker 失败仍上报 `AllFailed`（保留「无候选且无 tracker 立即 NoPeers」）；周期阶段全部 tracker 在退避或本轮失败时不退出，等到最早退避结束再试（可恢复）。
- CLI：`btd download --tracker <URL>`（可重复）：追加到 `tracker_tiers` 末尾，每个作为新层；与已有 URL 重复则忽略。
- 测试：metainfo tier 解析；engine mock tracker：首层全失败切次层成功下载、同层 A 失败轮换到 B、A 退避到期后恢复；既有单 tracker started/completed/stopped、周期 announce、全失败 NoPeers 不回归；CLI `--help` 列出 `--tracker`。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cd web && npm ci && npm run typecheck && npm run build`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`。
- 已知限制（权威记录）：层内按顺序轮换而非随机洗牌；`--tracker` 每项作为独立新层追加，不支持同层并行；每 tracker 退避 30s 起/30min 封顶（成功后清零）；周期阶段全部 tracker 失败不退出而是等待退避后重试，仅首轮全失败上报 `AllFailed`。

### M17 任务单：断点缓存 fastresume（v0.6）

- 范围：新增 `btd_core::resume::ResumeCache`：缓存文件 `<out_dir>/.shoals-resume-<info_hash hex>.state`（纯文本带版本号：info_hash、piece 几何、现存输出文件快照（大小 + mtime）、已拥有位图 hex）；`save` 每次按当前磁盘快照原子写（临时文件 + rename，失败仅日志）；`load` 仅在版本/几何/文件快照逐行一致且位图合法时返回位图，任何异常返回 `None` 回退完整重校验（不 panic）。
- 引擎：`TorrentEngine::new` 在输出准备后先尝试缓存命中（位图按 needed 掩码）；未命中走完整重校验并把结果写入缓存；`piece_actor` 每个 piece 校验落盘、标记拥有后刷新缓存。
- 兼容：缓存不绑定文件选择（命中后与 needed 取交集）；状态目录位置在 M27 统一；已知限制：大小与 mtime 均未变化的替换无法检测。
- 测试：引擎首次下载生成缓存；无 peer 重启直接续传；合法缓存命中确实跳过重校验（全 0 文件 + 全拥有缓存直接成功）；文件改写/截断 → 缓存不匹配回退重校验（无 peer 时报 NoPeers）；缓存损坏回退完整校验并成功；既有续传/选择/限速测试不回归。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cd web && npm ci && npm run typecheck && npm run build`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`。
- 已知限制（权威记录）：文件大小与 mtime 都未变化的替换无法检测；缓存位于 `<out_dir>/.shoals-resume-*.state`，未统一到状态目录（M27）；每个 piece 落盘标记后额外做一次原子小文件写。

### M18 任务单：IPv6 与通告地址（v0.7）

- 监听（M18）：`bind_inbound_listener`：默认同时服务 IPv6 与 IPv4（先绑 `[::]:port`，Linux 双栈覆盖 IPv4 则只用一个套接字；Windows `[::]` 为 V6ONLY 时再绑 `0.0.0.0:port`）；系统无 IPv6 或 `--ipv4-only` 时仅绑 `0.0.0.0`；engine 自监听与 `btd serve` 共享监听共用该函数。
- 拨号：候选（extra_peers、tracker、DHT、PEX）在 `--ipv4-only` 时过滤掉 IPv6 地址，不进入拨号队列（避免占用候选/退避）；其余情况 IPv6 候选正常拨号与下载/做种。
- 通告地址：`EngineConfig.ipv4_only/announce_ip/announce_port`；tracker announce 的 `port` 与 `ip` 参数可被覆盖（`--announce-ip` 未给出时不发送 `ip`）；DHT `announce_peer` 使用 `announce_ip`（仅 IPv4；DHT 仍为 IPv4 协议）与 `announce_port`，不再写死 `127.0.0.1`；DHT IPv6（BEP 32）后置并记为已知限制。
- CLI：`btd download` 与 `btd serve` 新增 `--ipv4-only`、`--announce-ip <IP>`、`--announce-port <PORT>`；serve 将其透传给每个 torrent 引擎。
- 测试：IPv6 回环 mock seeder 下载成功；`--ipv4-only` 跳过 IPv6 候选返回 NoPeers；IPv6 与 IPv4 回环均可从双栈做种端完整下载；`announce_ip`/`announce_port` 反映到 tracker query（`ip=` 与 `port=`）；两命令 `--help` 列出新参数；rqbit 互通不回归。
- 已知限制（权威记录）：DHT 仍仅 IPv4（BEP 32 IPv6 DHT 后置）且默认通告 `127.0.0.1`（可用 `--announce-ip` 覆盖）；双栈监听依赖系统 `[::]` 默认行为（Linux 双栈单套接字；Windows V6ONLY 时补绑 IPv4；无 IPv6 环境退回 IPv4）；LSD/端口映射仍仅 IPv4。

### M19 任务单：Fast 扩展（BEP 6，v0.7）

- 消息编解码（`peer::message`）：新增 id 13–17：`SuggestPiece{index}`、`HaveAll`、`HaveNone`、`RejectRequest{index,begin,length}`、`AllowedFast{index}` 编解码与长度校验（have all/none 无负载；reject 同 request 12 字节）。
- 握手：出站与入站握手置 fast 扩展位（`reserved[7] |= 0x04`）；记录对端 `supports_fast()`。
- 流兼容：
  - 出站（下载端）：对端支持 fast 且本端无 piece 时以 `HaveNone` 代替空 bitfield；收到 `HaveAll`/`HaveNone` 更新该 peer 位图为全 1/全 0；`SuggestPiece`/`AllowedFast` 解码后忽略（当前 picker 不使用）；收到 `RejectRequest` 若匹配在途请求则移除并按拒绝处理。
  - 入站（做种端）：对端支持 fast 且本端拥有全部 piece 时发送 `HaveAll`、一个都没有时发送 `HaveNone`，否则照常发送 `Bitfield`；忽略对端的 fast 消息。
- PieceManager：`on_block_rejected(peer, request)` 把该块退回 `Pending` 并记录该 peer 拒绝过它；租约到期前不把同一块再分配给该 peer（避免 reject 死循环）；租约到期（`expire_leases`）或 peer 注销时清除拒绝记录，允许重试。
- 测试：消息编解码往返（新 5 种消息）；PieceManager reject 后同一 peer 不立即重试、租约到期后另一 peer 可接手；engine mock seeder 对首个请求回复 reject，客户端在租约到期后重新请求并完成下载；rqbit 互通不回归。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cd web && npm ci && npm run typecheck && npm run build`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`。
- 已知限制（权威记录）：`SuggestPiece`/`AllowedFast` 仅解码忽略（picker 未据此优先）；`reject` 记录随租约到期清除，无独立退避；握手 fast 位总是置位。

### M20 任务单：LSD 与端口映射（v0.7）

- 新增 `btd_core::lsd`（BEP 14）：`LsdConfig`（默认关闭；`internal_port=0` 由引擎填实际端口，默认组播 `239.192.152.143:6771`、周期 300s；`group/bind_addr/announce_ip` 可覆盖以便回环测试）；`spawn_lsd` 周期发送 `NOTIFY ssdp:alive`（Location 为 `http://ip:port/<percent-encoded info_hash>`），收到同 info_hash 的 alive 通告即上报候选 peer，收到 `BT-SEARCH`（匹配 `Infohash`）上报来源 `ip:port` 并单播回复 alive；无关/不同 info_hash/畸形报文忽略；绑定/加入组播失败只记日志。
- 新增 `btd_core::portmap`：`PortMapConfig`（默认关闭；`internal_port=0` 由引擎填实际端口）；NAT-PMP（RFC 6886）：TCP 映射请求 12 字节布局、响应解析（版本/opcode/result/内部端口校验）、按租期一半续期、取消时发送 lifetime=0 释放、失败按 `retry_interval` 重试；UPnP IGD：SSDP 发现 → HTTP 设备描述解析 `WANIPConnection`/`WANPPPConnection` 的 `controlURL` → SOAP `AddPortMapping`/`DeletePortMapping`（半租期续期、取消删除）；失败仅日志。
- 引擎：`EngineConfig.lsd`/`port_mapping`（`None` = 关闭，零副作用）；`run` 启动后按 `claimed_port` 填充端口并派生 `aux_cancel` 子令牌，用 `CancelOnDrop` 保证 `run` 结束/丢弃时取消辅助任务（含端口映射释放）；LSD 发现的 peer 经 `allowed_peers` 过滤（遵循 `--ipv4-only`）加入拨号候选。
- CLI：`btd download` 新增 `--lsd`、`--portmap`、`--portmap-gateway <ADDR>`（默认 `192.168.1.1:5351`）；`btd serve` 本里程碑未暴露开关（默认关闭）。
- 测试：LSD 回环 mock 收发（alive 通告格式、同 info_hash 发现 peer、不同 info_hash 忽略、BT-SEARCH 来源与单播回复、畸形报文忽略）；NAT-PMP mock 网关（请求字节布局、响应解析、续期至少一次、取消发送 lifetime=0 释放）；UPnP `controlURL` 解析与 SOAP 请求体；关闭开关时既有测试零回归；CLI `--help` 列出新参数。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cd web && npm ci && npm run typecheck && npm run build`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`。

### M21 任务单：web seed（BEP 19，v0.7）

- 元数据：`Metainfo` 新增 `url_list: Vec<String>`，解析顶层 `url-list`（单个字节串或字节串列表；非空、UTF-8 校验；非法类型/空串返回 `Error::InvalidUrlList`）。
- 引擎：`EngineConfig.web_seed_enabled`（默认 true）/`web_seed_timeout`（默认 10s）；`url_list` 含 `http://`/`https://` 源且非做种阶段时启动 `webseed::run_web_seed` 任务。
- 下载模型：web seed 以固定伪 peer `WEB_SEED_PEER_ID`（位图全 1）注入 `PieceManager`，与真实 peer 共享 picker、租约、endgame 与「SHA-1 通过才写盘/标记/广播 have」不变量；正常模式下同一 piece 由租约保证只被一个 peer（含伪 peer）下载；在途块上限 4；块经 HTTP `Range` 拉取，跨文件块按文件分段请求拼接；`206` 要求精确长度，`200`（源忽略 Range）按整文件切片；长度不符/非 2xx/超时按失败处理。
- 失败与回退：多源按轮换顺序尝试；单源失败按连续失败次数退避（200ms 起指数增长、5s 封顶），连续失败 3 次禁用；块失败退回 `Pending`；全部源禁用后任务注销伪 peer 退出（释放租约与在途块，真实 peer 立即接手；无其他候选时引擎按 `NoPeers` 失败）；引擎用 `is_finished` 感知任务结束并解除 `NoPeers` 等待；`CancelOnDrop` 子令牌保证引擎结束/取消时停止任务。
- 测试：`url-list` 单串/列表/非法类型/空串解析；`file_url` 路径拼装与 percent-encode；退避与源轮换单测；本地 axum HTTP mock：web seed 单独下载（每块恰好请求一次、数据一致）、错误/慢速/截断源回退真实 peer 完成、web seed + peer 混合（piece0 仅 web seed 且只拉一次、peer 补齐其余且不重复）；rqbit 互通不回归。
- 已知限制（权威记录）：仅 `http://`/`https://` 源；不校验 `Content-Range`/ETag/If-Range；`200` 整文件切片会读取完整响应体；所有源共享同一个伪 peer 身份（单任务在途上限 4，未按源单独限流）；web seed 失败退避期间持有 piece 租约（真实 peer 需等待全部源禁用/租约到期后接手）。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cd web && npm ci && npm run typecheck && npm run build`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`。

### M22 任务单：SOCKS5 代理（v0.7）

- 新增 `btd_core::socks5`：`Socks5Proxy`（`addr` + 可选 `username`/`password`；`url()` 生成 `socks5h://` URL，凭据 percent-encode）；自实现 RFC 1928 CONNECT（仅 TCP，目标地址 IPv4/IPv6，解析 IPv4/IPv6/域名 atyp 回复并校验）与 RFC 1929 用户名密码认证；`Socks5Error` 枚举（Io/Timeout/Protocol/NoAcceptableMethod/AuthenticationRequired/AuthenticationFailed(u8)/Reply(u8)）；整次建连受 `timeout` 约束。
- 依赖：`btd-core` 的 `reqwest` 增加 `socks` feature（内部自带代理实现，不新增 crate 依赖）。
- 出站路径：peer 拨号经 `socks5::connect`（受 `connect_timeout` 约束，取消立即返回 `DialFailed`）；HTTP(S) tracker 与 web seed 使用 `build_http_client_with_proxy` 的 `socks5h://` 代理 URL（域名由代理解析）；UDP tracker 在启用 SOCKS5 时从 `tracker_tiers` 过滤跳过（不实现 UDP ASSOCIATE）；DHT 仅在显式配置时仍直连；LSD/端口映射为本地局域网发现不做代理。
- CLI：`btd download` 与 `btd serve` 新增 `--socks5 <ADDR>`、`--socks5-user <USER>`、`--socks5-password <PASS>`；凭据参数必须成对且依赖 `--socks5`（clap `requires_all`，违反时为用法错误退出码 2）。
- 测试：mock SOCKS5 服务器单测（无认证/用户名密码、IPv4 与域名目标、拒绝码与认证失败、URL 格式化）；引擎集成测试（peer 与 HTTP tracker 经代理、UDP tracker 被跳过返回 `NoPeers` 且不产生 TCP 代理连接）；未启用时既有测试零回归；CLI `--help` 列出新参数与成对校验测试。
- 已知限制（权威记录）：仅 TCP CONNECT（无 UDP ASSOCIATE/BIND）；启用后所有 `udp://` tracker 被静默跳过；DHT 仅显式配置时直连、不经代理；LSD、NAT-PMP、UPnP 与入站连接不代理；peer 目标由 tracker/DHT/PEX 以 `SocketAddr` 提供，不经代理解析域名；凭据只支持 RFC 1929 1–255 字节；代理建连失败只记 debug 日志并按普通连接失败重试；`--socks5-password` 会出现在进程命令行参数中。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cd web && npm ci && npm run typecheck && npm run build`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`。

### M23 任务单：BEP 52 v2/hybrid（v0.8）

- 依赖：`btd-core` 新增 `sha2 = "0.10"`（RustCrypto，与既有 `sha1` 同系列；不引 BT/bencode 库）；`Cargo.lock` 提交。
- 契约与决策（歧义点）：
  - hybrid 采用 **v1 层** 下载（网络 `info_hash` = v1 SHA-1、v1 `pieces`/线性布局、下载时同时校验 v1 与 v2 哈希）；同时解析并校验 v2 `file tree`/`piece layers` 与 v1/v2 文件列表、顺序、piece 对齐一致性；不实现 reserved 位升级握手/加入 v2 swarm。
  - `Metainfo` 新增 `version: TorrentVersion`（V1/V2/Hybrid）与 `v2: Option<V2Meta>`；`info_hash` 保持 20 字节网络标识（v2-only 为 SHA-256 前 20 字节截断；hybrid/v1 为 SHA-1），`V2Meta.info_hash` 保存完整 32 字节 SHA-256；peer 握手、HTTP/UDP tracker、DHT、LSD、serve 路由与 CLI/API/日志沿用 20 字节截断 hash。
  - v2 `file tree` 文件顺序为各层 key 原始字节序深度优先；单文件判定为根仅一个文件（输出 `out_dir/<file path>`）；多文件沿用 `out_dir/<name>/<path...>`；路径按 v1 安全规则校验（非法/非 UTF-8 拒绝而不是清洗）。
- 元数据（`metainfo.rs` + 新 `v2.rs`）：支持 `meta version = 2`（`file tree` 叶子 `{"": {length, pieces root}}`、顶层 `piece layers` 字典）；v2 `piece length` 必须为 2 的幂且 ≥ 16 KiB；`pieces root` 为 16 KiB 块 SHA-256 Merkle 树根（最后一块按实际字节哈希不补零，右侧补 32 字节零哈希到 2 的幂）；`piece layers` 值存储高度 `log2(piece_length / 16 KiB)` 的层、仅覆盖数据的 `ceil(length / piece_length)` 个哈希（省略纯填充节点）；解析时校验长度与重建根（错误 merkle 返回 `MerkleRootMismatch`，缺失/长度不符/单 piece 文件多余条目等返回 `InvalidPieceLayers`；缺 root、零长度带 root、根是文件、文件有兄弟条目等返回 `InvalidFileTree`）；`InvalidMetaVersion`/`UnsupportedMetaVersion`。
- v2 布局与存储：非空文件在 piece 地址空间中按 piece 边界对齐，piece 不跨文件，文件最后一个 piece 可短于 `piece_length`；新增 `Metainfo::piece_len`/`verify_piece`（v1 SHA-1；v2 单 piece 文件按 `pieces root`，多 piece 文件按 piece 层高度哈希；hybrid 双校验）并适配 `segments_for_piece`；PieceManager/Storage/engine/webseed/入站请求校验改用 `piece_len` 与 `verify_piece`；Storage 在 v2 下按 `piece_files`/`file_first_piece` 直接定位所属文件与文件内偏移。
- hybrid 与 BEP 47 padding：v1 `files` 中 `attr` 含 `p` 的 padding 文件不进入 `files`/文件选择/API/CLI、不写盘（读取与校验时该区为 0），允许同路径重复；v1 数据流偏移与 piece 数仍计入 padding；hybrid 校验真实文件列表/顺序/长度一致且每个真实文件 v1 起始偏移对齐 piece 边界并对应 v2 首个 piece 下标，piece 总数一致（否则 `HybridMismatch`）。
- magnet（`magnet.rs`）：解析 `xt=urn:btmh:1220<64 位 hex>`；同时给出 btih 与 btmh 时按 v1/hybrid 处理（握手用 btih），仅 btmh 时 `v2_only`（握手/announce 用截断 SHA-256，metadata 用 SHA-256 校验）；v2/hybrid metadata 不含 `piece layers`：对 `length > piece_length` 的文件用 BEP 52 `hash request` 按 `min(num_nodes, 512)` 分块拉取完整 piece 层（`base layer = log2(P / 16 KiB)`、`proof layers = 0`），校验完整层 merkle root 后截取覆盖数据的哈希；保存 `.torrent` 时写入 `piece layers`（空字典也写）；hybrid 仅给 btmh 报清晰错误；所有大文件 piece 数之和上限 `MAX_TORRENT_SIZE / 32`。
- 对等协议（`peer/message.rs`、`peer/conn.rs`）：新增 BEP 52 消息 id 21/22/23 `HashRequest`/`Hashes`/`HashReject`（bencode 负载）；入站做种响应 `hash request` 的 piece 层子集（`base layer = piece layer`、`length` 为 2..=512 的 2 的幂、`index` 为其倍数、`proof layers = 0`，否则 `HashReject`）；支持 v2/hybrid 做种普通 request/piece。
- fixturegen：新增 `--v2`、`--hybrid`（互斥；单文件夹具）：生成真实 16 KiB 块 Merkle 树与 piece layers（`--hybrid` 同时写 SHA-1 v1 pieces），校验 `--piece-length` 为 2 的幂且 ≥ 16 KiB；生成后经 `metainfo::from_bytes` 校验。
- 测试：`v2.rs` 向量（零哈希/补齐/高度 0 与 1/短末块/错误根）；metainfo（v2 单/多文件/零长度、布局与哈希、错误 merkle/长度/缺失/非法结构、hybrid 单文件与带 padding 多文件及对齐/双哈希、layer requests 与 hash response、wrap 保留 info 原始字节）；magnet（btmh/hybrid 解析与非法值、v2 assembler、mock peer 解析 v2 单/多 piece 与错误根拒绝、hybrid btih 拉层）；message 往返与畸形负载；engine（v2 单/多文件下载、v2 corrupt peer 被 SHA-256 拒绝、hybrid 带 padding 下载不写 padding、v2 magnet 端到端解析+拉层+下载、v2 web seed、v2 做种与入站 hash request）；CLI（v2/hybrid 下载完成、错误 merkle 的 `btd info` 退出 1）；fixturegen（v2/hybrid 夹具、非法参数/互斥）；rqbit 互通新增 hybrid v1 层做种 → rqbit 下载。
- 已知限制（权威记录）：hybrid 走 v1 层且不实现 v2 升级握手（不加入 v2-only swarm；v2-only 对端互通未验证，rqbit 9.1 不支持纯 v2 torrent，仅验证 hybrid v1 层互通）；hybrid magnet 仅提供 btmh 时无法确定 v1 网络 hash（报错，需同时提供 btih）；peer 握手/tracker（含 UDP）/DHT/LSD/serve 路由/CLI 与 API 展示/fastresume 缓存仍使用 20 字节截断 hash（CLI/API 展示 40 hex，不显示完整 64 位 v2 hash）；BEP 52 hash 消息仅实现最小子集：客户端只请求 `base layer = piece layer`、`proof layers = 0` 且 ≤ 512 分块，入站做种连接仅响应同一 piece 层、`proof layers = 0`、长度 2..=512 的请求（不提供叶子层、proof 哈希与紧邻 piece 请求的强制响应规则），magnet v2 依赖对端支持该子集，单 piece 文件无需 hash request；不做按块 proof/部分 piece 验证；`piece length` 上限仍 256 MiB，v2 单 piece 大文件根计算与内存占用未做流式优化；file tree 非 UTF-8/不安全路径拒绝（不清洗/改名），仅识别 BEP 47 `p` 属性（`l`/`x`/`h` 忽略）；hybrid 进度 `total_bytes` 与目标字节按 v1 线性长度（含 padding 字节），padding 文件不进入文件列表/文件选择；`btd serve` 未新增 v2 展示字段；未与 libtorrent 等第三方 v2 客户端实测。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cd web && npm ci && npm run typecheck && npm run build`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`。

### M24 任务单：MSE 加密（v0.8）

- 依赖：不新增 crate（复用 `sha1` 与 `rand`；RC4 与 768 位 DH 模幂为新建 `btd-core/src/mse.rs` 内的纯 Rust 定长实现，`#![forbid(unsafe_code)]`）。
- 模块 `btd_core::mse`：`EncryptionPolicy`（`Disabled`/`Enabled`/`Forced`）；`Rc4`（标准 KSA/PRGA，每方向初始化后丢弃前 1024 字节）；`Rc4Reader`/`Rc4Writer`（包装 `AsyncRead`/`AsyncWrite`，透明加解密握手后的消息流）；768 位 DH 固定素数（与 libtorrent MSE 相同）+ 生成元 2、160 位随机私钥、96 字节大端公钥/共享密钥；SHA-1 派生 `keyA`/`keyB` RC4 密钥与 `req1`/`req2`/`req3` 同步/混淆哈希；完整 PE 握手（`Ya || PadA`、`Yb || PadB`、`sync_hash`、混淆 `req2` 哈希、`VC`、`crypto_provide/select`、`PadC/PadD`、`len(IA)`/`IA`）。
- 协议行为：发起方 `Disabled`（默认）只走明文标准握手；`Enabled` 提供 RC4+明文（`0x03`），MSE 握手失败、超时或识别到明文对端握手头时重连回退明文；`Forced` 只提供 RC4（`0x02`）并要求选中 RC4，失败不回退；入站始终同时接受明文与 MSE，MSE 优先选 RC4（提供 `0x02` 时），否则按明文选择（`0x01`）继续（PE 握手仍用 RC4，此后消息流明文）。
- 对等连接集成：`conn.rs` 出站握手与入站握手在拆分 `TcpStream` 前完成（入站先读 20 字节判断明文协议头/BT 或 MSE；全零非法前缀立即拒绝），之后用 `Rc4Reader`/`Rc4Writer`（可选 RC4）承载消息读写；出站 `PeerWriter` 以完整帧为单位加密，`have` 收尾等路径同样经过加密。
- 共享监听（`btd serve`）：`InboundConnection` 携带可选 MSE 路由阶段状态；调度器对加密入站先完成响应方路由阶段（DH 公钥交换、找 `sync_hash`、解出 `HASH('req2', info_hash)`），按路由表匹配 torrent 后交给对应入站任务完成剩余握手（校验 info_hash）；明文路径保持 68 字节握手头窥视路由。
- magnet：`MagnetOptions.encryption` 遵循同一出站策略与 `Enabled` 回退；加密流上继续 `ut_metadata` 与 BEP 52 `hash request`。
- CLI：`btd download` 与 `btd serve` 新增 `--encrypt <disabled|enabled|forced>`（默认 `disabled`）；magnet 元数据获取与 serve 添加的 torrent 出站连接遵循该策略；`btd probe`/`btd peers`/tracker/HTTP web seed 不加密。
- 测试：mse 单元测试（RC4 已知向量、DH 公钥/共享密钥参考向量与非法公钥拒绝、RC4/明文协商、双方向流加解密、预读字节与 `Rc4Writer` 部分写、明文对端识别、错误 info_hash 拒绝）；engine（`Enabled`/`Forced` 对 MSE mock 对端下载并协商 RC4；`Enabled` 对明文 mock 重连回退成功；`Forced` 对明文 mock 不回退并失败；入站同时接受明文与 MSE `Enabled`/`Forced` leecher，错误 info_hash 拒绝）；magnet（MSE 对端 `Forced`/`Enabled` 成功、`Enabled` 回退明文、`Forced` 拒绝明文）；serve（共享监听加密连接按 `req2` 路由并做种、未知 info_hash 拒绝）；CLI（`--encrypt` help/非法值退出 2、`--encrypt forced/enabled` 对 MSE mock 下载）；rqbit 明文互通不回归。
- 已知限制（权威记录）：仅实现 MSE/PE 的 RC4 模式（不支持 AES 等其它模式；RC4 为兼容 MSE 必需的弱流密码）；MSE 仅覆盖 peer TCP 连接与 magnet 元数据 peer 连接，HTTP(S)/UDP tracker、DHT、LSD、web seed、`btd probe`、`btd peers` 不加密；入站始终同时接受明文与 RC4，不提供强制入站加密开关；`Enabled` 回退会新建 TCP 重连，失败尝试与回退尝试各受 `handshake_timeout` 约束；对端发送非明文协议头的非法握手可能等到握手超时才关闭；768 位 DH 模幂为固定 12 limb 纯 Rust 实现，未做常数时间加固（理论本地计时侧信道）；不支持 uTP 加密与加密通道内其它扩展差异；未与真实 libtorrent 客户端联测（已用独立实现交叉验证双向 RC4 与明文选择握手）；`--encrypt` 只控制出站，不影响入站接受策略。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cd web && npm ci && npm run typecheck && npm run build`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`。

### M25 任务单：uTP（BEP 29，v0.8）

- 依赖：不新增 crate（复用 `tokio::net::UdpSocket` 与 `rand`；uTP 协议、状态机与拥塞控制全部自实现于新建 `btd-core/src/utp.rs`）。
- 评估与裁剪（歧义点）：
  - 端口策略：uTP 使用独立 UDP 套接字，默认端口与 `--port` 同号（`--utp-port` 可覆盖，`0` 随机），不与 DHT/LSD 共享 UDP 套接字（DHT 仍用自身 UDP 端口；同端口冲突时启动报错）；uTP 仅 IPv4（绑定 `0.0.0.0`），IPv6 候选仍走 TCP。
  - 出站与并存：`--utp`（默认关闭）启用 uTP；出站连接优先 uTP，失败/超时（含 SYN 超时）回退 TCP；SOCKS5 模式下跳过 uTP 直接走 TCP 代理；单 torrent 监听时同时绑定 TCP 与 UDP uTP 并在同一事件循环接受两类入站；`btd serve` 共享监听本里程碑未接入 uTP（不暴露 `--utp`，仍 TCP-only）；magnet 元数据获取、`probe`、`peers`、tracker 仍走 TCP。
  - 裁剪：不实现自动 MTU 探测（最大负载 1200 字节，超时降到 150 且不恢复）、不实现 Nagle/延迟 ACK（收到数据即回 ACK，可与数据包捎带）、SACK 最多 512 包位、不实现延迟 ACK 定时器与 CUBIC/AES 等扩展。
- 模块 `btd-core/src/utp.rs`：
  - 头部/报文：20 字节 v1 头编解码（类型/版本、conn_id、时间戳与延迟字段、窗口、seq/ack）、未知扩展跳过、Selective ACK 扩展生成/解析；u16 序列号回绕比较；
  - `UtpEndpoint`：UDP 套接字复用器（连接表按 `(对端地址, 接收 conn_id)` 索引、`connect` 出站、`accept` 入站队列、后台驱动任务处理收包/发包/定时器）；`UtpStream` 实现 `AsyncRead + AsyncWrite`（接收缓冲 1 MiB 并通过 `wnd_size` 通告，发送缓冲 1 MiB 背压，`shutdown`/`Drop` 触发 FIN）；
  - 状态机：ST_SYN → ST_STATE（SYN-ACK）→ 已连接 ST_DATA/ST_STATE 双向传输 → ST_FIN 优雅关闭 / ST_RESET 强制关闭；连接 ID 遵循 BEP 29：发起方 SYN 使用 `base`、后续使用 `base+1`，响应方发送 `base`、接收 `base+1`；SYN 消耗一个序列号，SYN-ACK 用 ST_STATE 不消耗序列号；乱序重排（上限 1024 包）、重复/过旧包丢弃并回 ACK、FIN 乱序等待、FIN 确认；
  - 重传与超时：RTT/RTTVAR 估计与 `rto = max(rtt + 4*rttvar, 500ms)`（初始 `initial_rto=1000ms`），连续超时指数退避；3 次重复 ACK 或 SACK 确认 ≥3 个后续包快速重传；超时重传全部未确认包并把窗口/最大包降到 150 字节；连续超时超过 8 次判定连接失败；SYN 重试上限 4 次且受 `connect_timeout`（默认 3s）约束；
  - LEDBAT：以对端回传的 `timestamp_difference_microseconds` 为样本，维护最近 2 分钟滑动最小基准（样本数上限 4096），`our_delay = sample - base`，目标延迟 100ms，按 BEP 29 公式 `scaled_gain = 1 MSS * delay_factor * window_factor` 调整窗口（上限 1 MiB、下限 150 字节）；丢包窗口减半；超时窗口坍缩到最小包长。
- peer 集成：新增 `PeerIo`（`Tcp(TcpStream)` / `Utp(UtpStream)`）实现 `AsyncRead + AsyncWrite`，握手、MSE 与消息层统一在 `PeerIo` 上并通过 `tokio::io::split` 拆分读写半部；`InboundConnection.stream` 改为 `PeerIo`，新增 `InboundConnection::utp`；`EngineConfig` 新增 `utp_enabled`（默认 false）、`utp_port`、`utp_config`；`run()` 启用时绑定 `UtpEndpoint`（监听场景同时接收 uTP 入站并 spawn 入站任务）；出站 `connect_peer_transport` 先尝试 uTP 失败回退 TCP；`btd serve` 入站连接包装 `PeerIo::Tcp` 保持原行为。
- CLI：`btd download` 新增 `--utp`、`--utp-port <PORT>`（`requires = "utp"`，默认端口同 `--port`，0 随机；违反为用法错误退出 2）；`btd serve` 未新增 uTP 参数。
- 测试：utp 单测（头部往返/非法版本类型/未知扩展跳过/SACK 扩展、序列号回绕、RTT 公式、LEDBAT 低延迟增长/高延迟缩小/2 分钟滑动基准/丢包减半/超时坍缩、连接 ID 规则、回环连接+双向传输+FIN、UDP 代理丢包/重排/重复仍完整交付、连接超时失败、全部数据丢失最终超时报错）；engine（无 TCP 监听的 uTP-only 做种端 → uTP 下载端回环下载（明文与 `forced` MSE 各一次）、uTP 对端无响应时回退 TCP 下载）；CLI（仅 uTP 的两进程下载、`--utp-port` 缺 `--utp` 用法错误、`--help` 列出新参数）；既有 TCP 测试与 rqbit 互通不回归。
- 已知限制（权威记录）：uTP 仅 IPv4（IPv6 仍走 TCP）；`btd serve` 共享监听未接入 uTP 且未暴露 `--utp`；magnet 元数据获取、`probe`、`peers`、tracker 仍走 TCP；启用 `--utp` 时对 TCP-only 对端需等待 uTP 连接超时（默认约 3s）后才回退 TCP；SOCKS5 模式下禁用 uTP（全走 TCP 代理）；uTP 与 DHT 各自使用独立 UDP 套接字，同端口配置会绑定失败；不实现自动 MTU 探测（固定 1200，超时后固定 150）、无 Nagle/延迟 ACK、SACK 最多 512 包位、无 CUBIC/AES 等扩展；可叠加 MSE 加密（字节流层透明），但未做 uTP 与真实第三方客户端（如 rqbit 实验性 uTP）互通测试；未实现 UDP 端口映射；收发缓冲各 1 MiB 固定上限。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cd web && npm ci && npm run typecheck && npm run build`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`。

### M26 任务单：性能与磁盘 I/O（v0.8）

- 依赖：仅 `btd-core` 新增 dev-dependency `criterion = { version = "0.8", default-features = false, features = ["cargo_bench_support"] }`（基准框架，不进入运行时依赖；关闭默认的 plotters/rayon 特性）；不新增其它 crate；`Cargo.lock` 提交。不引 `bytes` 等依赖，不引入 `unsafe`。
- 歧义点与决策：
  - **SHA-1 移出主循环**：下载完成路径的 piece 哈希校验从 PieceManager actor 主循环移到阻塞线程池（`spawn_blocking`）。`PieceManager` 改为两阶段：`on_block_received` 收齐后不再计算哈希，piece 进入 `verifying` 状态并返回 `BlockOutcome::PieceReady`（数据交给调用方校验）；`verifying` 中的 piece 计入「同时在组装/校验/待写盘」配额（`active.len() + verifying.len() ≤ MAX_ACTIVE_PIECES` = 4，§3.3 内存上界不变），期间不进入候选、不被重选；校验失败经 `on_piece_verified(index, false)` 返回 `PieceFailure`（归责 peer = 收齐该 piece 最后一块的发送者，失败计数/取消/耗尽语义与原先 `BlockOutcome::PieceFailed` 一致）；校验通过由调用方进入批量写盘，写盘成功后 `on_piece_written(index)` 释放配额再 `mark_owned` / 广播 have；`BlockOutcome::PieceFailed` 保留用于块长度错误等同步失败（归责当前 peer）。
  - **批处理写**：新增 `Storage::write_pieces(&[(u32, &[u8])])` 批量写（每个涉及文件只打开一次，仍写完即关闭、不长期持有句柄，§3.7）；actor 把校验通过的 piece 收集为待写批次：达到 `WRITE_BATCH_MAX = MAX_ACTIVE_PIECES`（4）个或距首个待写 piece 超过 `WRITE_BATCH_DELAY = 2ms` 时提交一次批量写；同一时刻最多一个写任务；批次写成功后按顺序对每个 piece 执行 标记拥有 → 广播 have → 进度/事件，并刷新一次断点缓存（原每 piece 保存一次，现每批一次）。写批次参数（越界 index/长度不符）在任何写入前预校验，参数错误不写任何数据；I/O 错误按 fatal 结束（既有语义）。
  - **读缓存**：`Storage` 内置共享读缓存（`Mutex` LRU，上限 `READ_CACHE_MAX_BYTES = 8 MiB`，按字节淘汰最久未用；单 piece 大于上限不缓存），供入站做种经 `read_piece_cached` 复用（每连接仍保留最近 1 个 piece 的引用以省去重复调度）；写盘成功后失效对应 index；启动重校验的批量读不走该缓存。
  - **批处理读/重校验**：`Storage::verify_pieces(&Metainfo, &Bitfield)` 把连续 needed piece 划分为不超过 `VERIFY_WINDOW_BYTES = 4 MiB` 的窗口（至少 1 个 piece），窗口内每个涉及文件只打开一次并顺序读取（v1/v2/hybrid 统一按 `segments_for_piece` 定位）；非 needed piece 不读不校验（保持 M13）；`Skip`/缺失文件填 0、截短错误语义与 `read_piece` 一致；逐 piece 调用 `verify_piece`。引擎 `verify_existing` 改用它。
  - **消息解析减拷贝**：新增 `MessageReader<R>`（每连接一个持久读缓冲，初始 8 KiB 按需增长至上限 `READ_BUFFER_SIZE = 64 KiB`；一次 read 读入多字节/多条消息；小消息直接从缓冲解析不分配；`Piece` 块数据已在缓冲时一次拷贝到目标 `Vec`，超出缓冲的剩余部分直接 `read_exact` 到目标；未知消息分块丢弃不分配）；`read_message` 自由函数保持原有「不预读」语义（只消费当前消息字节，调用方继续使用同一读取器），与 `MessageReader` 共享解码逻辑；出站/入站 reader 任务与 magnet 元数据/hash 层读取循环改用持久 `MessageReader`（超时语义不变）；BEP 52 `Hashes` 负载单次 bencode 解析（原解析两次）；`encode_message` 改为单次分配一次拷贝（输出字节不变）。
  - **基准**：基准放 `crates/btd-core/benches/`（`core.rs`：可移植基线项——`read_message` 解析、Storage 单 piece 写/读、PieceManager 收块；`io.rs`：M26 新路径——持久 `MessageReader` 解析、批量写、批量重校验、读缓存命中、单 piece `verify_piece`、两阶段收齐）。与 v0.5 的对比记录在 `docs/benchmarks.md`（临时 git worktree 在 v0.5 提交 `62e71a0` 上运行同一 `core.rs`——其中收齐路径在 v0.5 含 SHA-1，同机同参数）；基准不进 CI。
  - **大种/高并发/长时压测**：新增 `#[ignore]` 手动测试（本地 mock 做种端，不触公网）：大种（32 MiB / 16 KiB piece = 2048 piece 单文件完整下载）、多 peer 高并发（8 个 mock 做种端并发供片）、soak（按 `BTD_SOAK_SECONDS` 默认 30 s 循环创建/下载/删除并多 torrent 并发，周期采样进程 RSS，断言稳态后无持续增长）。本机运行结果记录在 `docs/benchmarks.md`；CI 不跑 ignored 测试。
- 模块与接口：
  - `peer/message.rs`：`MessageReader<R>`（`new`/`read_message`/`buffered`/`into_inner` 与 `READ_BUFFER_INITIAL`/`READ_BUFFER_SIZE`）、`read_message` 保留流式不预读实现（与 `MessageReader` 共享 `decode_payload`）、`encode_message` 单分配、`Hashes` 负载单次解析。
  - `peer/conn.rs`：出站/入站 reader 任务改用持久 `MessageReader`；入站做种读 piece 改用 `Storage::read_piece_cached` 并保留每连接最近 1 piece 引用。
  - `piece.rs`：`verifying` 集合（记录完成 peer）、`on_piece_verified(index, ok) -> Option<PieceFailure>`、`on_piece_written(index)`、`verifying_count()`；`request_work`/候选重建/`on_peer_have` 排除 verifying；配额 `active.len() + verifying.len() < MAX_ACTIVE_PIECES`。
  - `storage.rs`：`write_pieces`、`verify_pieces`、`read_piece_cached`、读缓存与写后失效、`READ_CACHE_MAX_BYTES` / `VERIFY_WINDOW_BYTES` 常量；`write_piece` 委托 `write_pieces`。
  - `engine.rs`：piece actor 异步校验（`spawn_blocking` 调 `verify_piece`）+ 待写批次（2 ms / 4 piece）+ 批量落盘与结果处理；`verify_existing` 改用 `storage.verify_pieces`；`WRITE_BATCH_DELAY`/`WRITE_BATCH_MAX` 常量；新增 `#[ignore]` soak 测试。
  - `magnet.rs`：元数据与 hash 层读取循环改用持久 `MessageReader`（超时语义不变）。
  - 基准与文档：`crates/btd-core/benches/core.rs`、`io.rs` 与 `Cargo.toml` 的 `[[bench]]`；`docs/benchmarks.md`（v0.5 对比与 soak 记录）。
- 测试：
  - message：`MessageReader` 与 `read_message` 对全部消息类型结果一致；分片喂入（逐字节/随机分块）与半包；大帧（> 64 KiB 的 piece/bitfield/hash 负载）跨缓冲；未知消息不分配；超长长度在分配前报错；EOF/截断错误类型不变；多条消息一次读取减少底层 `read` 调用次数（计数 AsyncRead）；预读字节可经 `buffered` 取回、`into_inner` 取回底层读取器；`encode_message` 与既有字节向量一致。
  - `read_message` 自由函数保持「不预读」语义（只消费当前消息字节，`&[u8]` 切片剩余可继续解析），与 `MessageReader` 共享解码逻辑。
  - piece：两阶段校验（收齐 → verifying → 校验失败重试/耗尽/归责 peer；校验成功 → 写盘完成释放配额）；verifying 占用配额；verifying 中 piece 不进入候选/不被重选；`on_piece_verified`/`on_piece_written` 对未知 index 无操作；既有单测按两阶段更新并保持断言语义。
  - storage：`write_pieces` 与逐个 `write_piece` 等价（单/多文件跨文件、v2、乱序批次）；批内参数错误不写任何数据；`verify_pieces` 与逐 piece 读取校验结果一致（全选/部分 needed、跨文件、末短块、v2、截短报错、Skip 缺失填 0）；`read_piece_cached` 命中（删除底层文件后仍可读）、写后失效、超过 8 MiB 淘汰最久未用、超大 piece 不缓存。
  - engine：既有下载/做种/校验/续传/限速/v2/MSE/uTP/SOCKS5/web seed 测试全部不回归；新增 `#[ignore]` soak 大种/并发/RSS 循环。
  - 基准：`cargo bench -p btd-core --bench core` 与 `--bench io` 可运行；`docs/benchmarks.md` 记录 v0.5 对比与本机 soak 结果。
- 已知限制（权威记录）：批处理写窗口最多引入 `WRITE_BATCH_DELAY`（2 ms）的 have 广播/完成事件延迟，批大小上限 4 个 piece（受组装配额约束）；批量写中途 I/O 失败不保证已写片段回滚（与原有单写语义一致，引擎以 fatal 结束）；读缓存每 Storage 实例上限 8 MiB、每连接读缓冲上限 64 KiB（新增固定内存预算，§3.3 原有「同时在组装的 piece ≤ 4」不变但含测试/待写中的 piece）；消息读取不做零拷贝（块数据仍需一次必要拷贝进入组装缓冲），超过 64 KiB 的帧走直接读取路径；基准为单机数据且不进 CI，soak 为 ignored 手动测试（RSS 采样依赖平台工具：Linux `/proc/self/status`、Windows PowerShell，其它平台只打印跳过断言）；未做 io_uring/mmap/合并相邻段为单次 writev、fastresume 保存节流（仍每批刷新，单 piece 批次时等价每 piece 一次）、跨 torrent 共享缓存池；`btd serve`/CLI/API/Web 无新增参数与字段。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cargo bench -p btd-core --bench core -- --warm-up-time 0.5 --measurement-time 2`（人工记录到 `docs/benchmarks.md`）；`cd web && npm ci && npm run typecheck && npm run build`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`；`cargo test -p btd-core --release soak -- --ignored --nocapture --test-threads=1`（人工运行并记录）。

### M27 任务单：配置与会话持久化（v0.9）

- 依赖：`btd` 新增 `toml = "1"`（解析可选 TOML 配置文件；不进入 `btd-core`）；不新增其它 crate；`Cargo.lock` 提交。
- 歧义点与决策：
  - **状态目录**：`btd serve --state-dir <DIR>`（可选，默认不启用）。提供时启动阶段创建目录（失败退出 1），布局：`<dir>/session.json`（会话状态快照，`version = 1`）、`<dir>/torrents/<info_hash>.torrent`（添加时的原始 `.torrent` 字节）、`<dir>/fastresume/<info_hash>.state`（统一后的 fastresume 缓存）。**不提供 `--state-dir` 时行为与 M26 等价**（不读写状态目录，fastresume 仍在 `<out_dir>/.shoals-resume-<hash>.state`）。
  - **持久化内容与恢复**：保存全局设置（`max_down_bps`/`max_up_bps`/`max_active_downloads`/`max_active_seeds`）、`next_id` 与 torrent 列表（`id`、`info_hash`、每文件优先级、每 torrent 限速、`paused`、`completed`）。活动运行态（`verifying`/`downloading`/`seeding`/`queued`/`error`）不保存，重启后由引擎重新推导：`paused` 条目恢复为 `paused`（不启动、不注册入站路由）；其余条目恢复为 `queued` 后按现有槽位逻辑（`promote_queued`）启动；`completed` 保存为 `entry.completed || state ∈ {done, seeding}`，恢复后占做种槽并按本次启动的 seeding 配置进入 `seeding`（默认）或 `done`（`--no-seed`）；恢复分配原 `id`；`out_dir` 与网络/启动参数不保存（恢复使用本次启动的 `--out` 与参数）。
  - **写入时机与容错**：add（写 `.torrent` 与状态）、remove（删 `.torrent` 与 fastresume 文件并更新状态）、pause/resume、文件选择更新（含 paused 只保存分支）、每 torrent 限速、全局设置（`PATCH /session`）、ticker 检测到 completed/seeding 变化时。所有状态文件写入为「临时文件 + rename」原子写；运行期写失败仅 warn 日志、不中断下载；读取时缺失→空会话，损坏/版本不符/非法条目（`info_hash` 非 40 位 hex、`.torrent` 缺失或解析失败/哈希不匹配、优先级长度不符或含非法值、全 skip、id 重复或为 0）→ warn 并跳过该条目，不阻塞启动（跳过后的状态在下一次保存时清理）。
  - **fastresume 统一**：`EngineConfig` 新增 `resume_dir: Option<PathBuf>`（默认 `None`）；`ResumeCache::prepare_with_cache_dir(Option<&Path>, out_dir, metainfo)`（`None` 保持 M17 的 `<out_dir>/.shoals-resume-<hash>.state`；`Some(dir)` 读写 `<dir>/<info_hash>.state`）。serve 启用状态目录时对每个引擎设 `resume_dir = <state-dir>/fastresume`；`btd download` 不设置（行为不变）。
  - **配置文件**：`btd serve --config <PATH>`（可选 TOML）。未知键/类型错误/非法值报错清晰：stderr `error: 配置文件 <path> 无效：...`（含字段与位置）退出 1；文件不可读退出 1。键与 serve 参数同名（snake_case）：`port`、`listen_port`、`out`、`state_dir`、`no_seed`、`max_down`、`max_up`、`max_active_downloads`、`max_active_seeds`、`ipv4_only`、`announce_ip`、`announce_port`、`socks5`、`socks5_user`、`socks5_password`、`encrypt`（`"disabled"`/`"enabled"`/`"forced"`，大小写敏感）。配置文件中相对路径（`out`/`state_dir`）相对于配置文件所在目录解析；CLI 相对路径仍相对当前工作目录。优先级：**CLI 显式参数 > 配置文件 > 默认**；会话设置的启动初值：**CLI 显式 > 配置文件 > 状态文件保存值（启用状态目录时）> 默认 0**；`no_seed`/`ipv4_only` 为逻辑或（CLI 标志或配置 true）。`--out` 改为可选：CLI 与配置文件都未提供时按用法错误退出 2（stderr `error:` 开头）；socks5 凭据成对与依赖 `socks5` 在合并后再次校验（配置/混合缺失 → 退出 1 错误）。
- 模块与接口：
  - `btd-core/src/resume.rs`：新增 `ResumeCache::prepare_with_cache_dir`（`prepare` 委托它）。
  - `btd-core/src/engine.rs`：`EngineConfig::resume_dir: Option<PathBuf>`（默认 `None`）；`TorrentEngine::new` 按其选择缓存位置。
  - `btd/src/state.rs`（新）：`StateStore`（`new`/`ensure_dirs`/`load_session`/`save_session`/`save_torrent`/`load_torrent`/`remove_torrent_files`/`fastresume_dir`）、`PersistedState`/`PersistedSettings`/`PersistedTorrent`（`STATE_VERSION = 1`）、原子写 `write_atomic`。
  - `btd/src/config.rs`（新）：`ServeConfig`（`#[serde(deny_unknown_fields)]`、全部可选字段）与 `ServeConfig::load`（读取/解析/相对路径解析；`encrypt` 由 `EncryptArg` 的 serde 反序列化校验）。
  - `btd/src/serve.rs`：`ServeArgs` 新增 `--state-dir`、`--config`，`--out` 改为可选；`cmd_serve` 接收 clap `ArgMatches` 以区分 CLI 显式参数并合并配置；`Session::start` 新增 `state_dir: Option<PathBuf>`、会话设置初值改为 `Option<u64>`（`None` = 未显式指定，可被状态文件覆盖）；`session_actor` 启动时恢复条目（`restore_entry`）、各变更点调用 `persist_state`、新增 `SessionCommand::Persist`（`patch_session` 更新全局设置后调用）；add/恢复的 `EngineConfig` 设 `resume_dir`；remove 清理状态目录中的 `.torrent` 与 fastresume 文件。
  - `btd/src/main.rs`：`Cli::command().get_matches()` + `from_arg_matches`（`ValueSource::CommandLine` 判定显式参数）；新增 `UsageError`（退出码 2）并在 `main` 映射；`mod config; mod state;`。
- 测试：
  - core：`ResumeCache::prepare_with_cache_dir` 在指定目录读写缓存（out_dir 不产生 `.shoals-resume-*`）；`EngineConfig.resume_dir` 命中时跳过重校验、文件变化时回退重校验。
  - state 单测：原子写/覆盖读回、损坏 JSON/版本不符/缺文件 → 空状态、torrent 保存/读取/删除、非法 info_hash 条目恢复时跳过。
  - config 单测：全字段解析、未知键报错、类型/枚举非法报错含字段、相对路径按配置文件目录解析、缺失文件报错。
  - serve 测试：带状态目录添加→重启（同进程重建 Session）恢复列表/id/选择（含与文件数不符或全 skip 的容错）/每 torrent 限速/全局设置/队列上限/paused（不自动启动）/completed（占做种槽并按本次 seeding 配置进入 seeding 或 done）；删除后重启不再恢复且状态文件清理；损坏 `session.json` 空会话启动；`PATCH /session` 后持久化；fastresume 在 `<state-dir>/fastresume/` 生成且重启命中（日志「命中断点缓存，跳过重校验」/行为）；无状态目录路径不读写任何状态文件。
  - CLI：`--help` 列出 `--state-dir`/`--config`；配置文件生效与 CLI 覆盖（全局限速/队列上限/out）；非法配置（未知键、非法值、缺失文件、socks5 凭据不成对）退出 1 且 `error:` 开头；缺 `--out`（无配置）仍退出 2；状态目录 + 配置文件 + CLI 的会话设置优先级（CLI > 配置 > 状态文件 > 默认）；真实子进程强杀（add → 选择/限速/pause → `child.kill()` → 重启同一 `--state-dir`）恢复列表/选择/暂停/限速。
  - 回归：既有 serve/CLI 测试（无状态目录/无配置路径）全部不变；rqbit 互通不回归。
- 已知限制（权威记录）：状态只在列出的变更点原子写（未列出的瞬时状态变化重启后由引擎重新推导）；恢复使用本次启动的 `--out`，改变输出目录会使文件快照不匹配并回退完整重校验；不保存 error 信息与瞬时统计；状态文件损坏/版本不符时忽略（仅 warn 日志，旧文件被下一次保存覆盖）；状态文件未知字段被忽略（配置文件未知键被拒绝）；配置文件 `encrypt` 大小写敏感；不提供默认状态目录/默认配置文件路径（必须显式指定）；`delete_files=false` 删除 torrent 不触碰输出文件（只清理状态目录内的 `.torrent` 与 fastresume）；不持久化 LSD/端口映射（serve 未暴露对应参数）；未做多进程并发访问同一状态目录的加锁保护。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cd web && npm ci && npm run typecheck && npm run build`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`。

### M28 任务单：Web UI 完善（qBittorrent 风格，v0.9）

- 依赖（按用户 2027-01-02 要求放开 M7 的「不引 UI 组件库与状态管理库」约束，`CLAUDE.md`/§1/§3.6/§9.4 同步更新）：
  - 前端运行时新增 `naive-ui`（UI 组件库，Vue 3 原生，内置深浅主题与 zh/en locale）与 `pinia`（状态管理库）；不引图标库（内联 SVG）。
  - 前端开发依赖新增 `@playwright/test`（E2E；浏览器 Chromium）。
  - 后端（`btd-core`/`btd`）不新增 crate 依赖。
- 范围与歧义点裁决（对齐 qBittorrent Web UI 的**功能形态**，非像素级复刻）：
  - **布局**：qbt 式「顶部工具栏 + 左侧状态筛选栏 + 主列表 + 右侧详情抽屉」。工具栏：添加 torrent（文件选择/全窗口拖拽）、暂停/恢复/删除（对选中项，支持多选）、设置、主题切换（浅/深/跟随系统）、语言切换（中文/English）、连接状态与全局上下行速度摘要。左栏：状态筛选（全部/下载中/做种中/已完成/暂停/排队中/校验中/出错）带计数。主区：搜索框（按名称/info_hash 大小写不敏感过滤）+ 可排序表格（列：选择框、名称、大小、进度条+百分比、状态、peer 数、下载速度、上传速度、已下载；列头点击切换升降序，默认 id 升序；行内快捷暂停/恢复/删除按钮）；点击行打开详情抽屉（保留 hash 路由 `#/torrent/<id>` 以支持直达链接）。
  - **详情抽屉**（qbt 详情面板的标签页）：概览（名称、info_hash、状态、进度、大小、已下载、上下行速度、peers、保存路径 `out_dir`、限速、错误）、文件（path/size/优先级选择 `skip`/`normal`/`high`，修改即 PATCH files 提交完整列表）、Peers（地址/方向/传输/加密/下载速率/上传速率/已下载/已上传；抽屉打开时 1 s 刷新详情）、Trackers（层级/URL）、限速（每 torrent 上下行 KB/s + 保存）。删除确认（含「同时删除已下载文件」）。
  - **设置对话框**（qbt 选项对话框）：下载（默认下载目录，只读）、速度（全局上下行限速 KB/s）、队列（最大同时下载/做种数）、Web UI（主题：浅色/深色/跟随系统；语言：中文/English）；保存走 `PATCH /session`；主题/语言偏好持久化 `localStorage`（`shoals.theme`/`shoals.locale`），主题同时写 `document.documentElement.dataset.theme`（供样式与 E2E）。
  - **深色主题**：`NConfigProvider` 使用 `darkTheme` + 自定义 `themeOverrides`（主色/圆角近似 qbt 蓝）；`data-theme` 驱动自有 CSS 变量；跟随系统时监听 `prefers-color-scheme`；`prefers-reduced-motion` 时关闭过渡。
  - **i18n（zh/en）**：轻量字典 `src/i18n/index.ts`（不引 vue-i18n），全部界面文案（工具栏/筛选/列头/状态/按钮/对话框/详情/通知/错误回退）走 `t()`；Naive UI 组件用内置 `zhCN`/`enUS`；切换即时生效并更新 `document.documentElement.lang`。
  - **可访问性**：图标按钮带 `aria-label`/`title`；侧栏筛选可键盘聚焦并带计数；表格列头 `aria-sort`、行可键盘（Enter）打开详情；抽屉/对话框内标签栏用自写 `TabsBar`（`role=tablist`/`role=tab`/`aria-selected`，替代无 tab role 的 NTabs）；抽屉/对话框使用 Naive UI 焦点圈定与 Esc 关闭；可见焦点样式；操作结果用 `useMessage`（aria-live）；搜索框带可访问名称。
  - **后端 DTO 扩展（只增字段，向后兼容）**：`GET /api/v1/torrents/{id}` 新增：
    - `out_dir: String`（保存路径）；
    - `trackers: [{url, tier}]`（来自 metainfo `tracker_tiers`/`trackers`，`tier` 从 1 开始；无实时 announce 状态）；
    - `peer_list: [{addr, direction, transport, encrypted, down_bytes, up_bytes, down_bps, up_bps}]`（字段名用 `peer_list`：摘要已有 `peers`（连接数），flatten 后不能重名；`direction` 为 `inbound`/`outbound`；`transport` 为 `tcp`/`utp`；`encrypted` 为 MSE/RC4 消息流）。
    - 网页添加 BT 链接（M28 适配）：`POST /api/v1/torrents` 除 multipart 上传外支持 `application/json` 请求体 `{"link": "<magnet: 或 http(s)://.torrent>"}`——magnet 经 `magnet::parse_magnet` + `resolve_metadata` 拉取元数据（整体超时 60 s、候选 peer 来自 magnet `tr` tracker 的 http(s)/udp://（`discover_peers` 补充 `udp_tracker::announce`）以及启用时的一次性 DHT 查找 `dht::lookup_peers`（M28 适配：`MagnetOptions.dht/dht_timeout`，仅 v1/btih；`lookup_and_announce` 重写为并行 XOR 距离迭代（每批最多 16 节点并发、响应超时 1 s、最多 64 节点）、`lookup_peers` 发现首批 peer 后最多再等 1.5 s 或收满 16 个后 200 ms 返回（最长 20 s）并带 Drop 清理守卫；元数据拉取对候选 peer 并发（最多 16 个，单 peer 连接/握手 5 s、请求 10 s））、`MagnetOptions.port/encryption` 取 serve 的 BT 监听端口与 `--encrypt`），HTTP(S) 链接经 `build_http_client_with_proxy` 下载（整体超时 20 s、响应体上限 10 MiB、配置 SOCKS5 时经代理）；成功后经既有 `session.add(metainfo, Some(torrent_bytes))` 加入（状态目录保存重建的 `.torrent`）；错误映射 400 `invalid_request`/`invalid_torrent`、409 `duplicate_info_hash`、413 `torrent_too_large`、502/504 `metadata_failed`/`torrent_fetch_failed`；依赖：`btd` 新增直接依赖 `reqwest`（与 core 同 crate 版本与 rustls/socks，另启用 `stream` 以限流读取响应体；无新 crate 进入 `Cargo.lock`）。前端新增添加对话框（链接输入 + 文件选择，`AddTorrentModal`），`api.ts` 新增 `addTorrentLink`，`torrents store` 新增 `addLink`。serve 与 CLI 的 DHT（M28 适配）：`btd serve` 默认启用 DHT（默认 bootstrap 为 3 个公网路由器域名，启动时 `lookup_host` 解析；`--no-dht` 关闭、`--dht-bootstrap <HOST:PORT>` 可重复替代默认且与 `--no-dht` 互斥；配置文件键 `dht`/`dht_bootstrap`；`Session` 保存 `DhtConfig`（listen_port=0，每任务随机 UDP 端口）并传给每个 torrent 的 `EngineConfig.dht` 与 magnet `MagnetOptions.dht`；测试/E2E/rqbit 夹具默认 `--no-dht` 保证离线）；`btd download <magnet>` 显式启用 DHT 时也在元数据阶段使用之；`btd serve` 的已知限制：DHT 仅 IPv4、每任务独立 DHT 节点（非共享路由表）、magnet 无候选时等满 20 s DHT 查找超时。
    - 全局传输统计（M28 适配「海雾浅滩」新版 UI 的传输总览）：新增 `GET /api/v1/transfer` 与 SSE `transfer` 事件（每秒随 `snapshot` 广播），字段 `{down_bps, up_bps, connections, downloaded_bytes, uploaded_bytes, counts{all,queued,verifying,downloading,paused,done,seeding,error}, max_down_bps, max_up_bps, max_active_downloads, max_active_seeds}`；由 actor 汇总各条目（`summary` 速率/peer/已下载、`uploaded_bytes`、状态计数）与共享限速/队列上限；前端 `TransferSummary` 使用之（不再由列表聚合）。
  - **core peer 统计**：新增 `btd-core/src/peer/stats.rs`：`PeerRegistry`（共享计数注册表：`register(addr, direction, transport, encrypted)` 返回 RAII `PeerHandle`，drop 注销；`add_down`/`add_up` 累加接受的块字节；`snapshots()`）；`Progress` 内嵌 registry 并新增 `pub fn peer_snapshots(&self)`。出站 `run_peer_session` 握手成功后注册（transport 由 `PeerIo::is_utp()`、encrypted 由 `Negotiated.mode == CryptoMode::Rc4`；收到被接受的 `Piece` 块时 `add_down`）；入站 `run_inbound_task` 握手成功后注册（发出 `Piece` 时 `add_up`）。
  - **serve peers 速率**：`TorrentHandle` 保存 `trackers`（构造时从 metainfo 计算）与 `peers: Mutex<Vec<PeerInfo>>`；Session 1 Hz ticker 对每个条目用 `progress.peer_snapshots()` 与上次累计字节差分计算每 peer 速率（新出现的 peer 首秒速率为 0；对端消失后从列表移除）。
  - **多选批量操作**：前端对选中项按顺序逐项调用既有单条 pause/resume/delete API，汇总错误（后端不新增批量端点）。
  - **E2E（Playwright）**：`web/e2e/` + `playwright.config.ts`（Chromium、单 worker、离线）；fixture 启动真实 `btd serve`（`BTD_BIN` 或 `../target/debug/btd`，`--port 0 --listen-port 0 --out <tmp>`，cwd 为仓库根以托管 `web/dist`，从 stderr 解析 `listening on http://`），测试内生成真实 `.torrent`（Node `crypto` SHA-1）并预置完整数据使其上传后进入 `seeding`。用例：空状态→上传→列表显示（SSE 更新）；详情抽屉（概览 out_dir、文件优先级改为 high/skip 并验证、Peers/Trackers 标签、限速保存）；搜索/筛选/排序；暂停/恢复/删除确认（含多选）；设置对话框改全局限速与队列上限生效；主题切换 `data-theme=dark`；语言切换为英文并刷新后保持；图标按钮 `aria-label`、Esc 关闭抽屉等可访问性基础。
  - **CI**：新增 `e2e` job（ubuntu-latest：`cargo build -p btd`、Node 22、`npm ci`、`npx playwright install --with-deps chromium`、`npm run build`、`npm run e2e`）；`web` job 保持 `npm ci && npm run typecheck && npm run build`。
- 模块与接口：
  - `btd-core/src/peer/stats.rs`（新）：`PeerRegistry`/`PeerHandle`/`PeerDirection`/`PeerTransport`/`PeerSnapshot`；`peer/mod.rs` 导出；`engine.rs` `Progress` 增加 registry 与 `peer_snapshots()`、conn 任务传入 registry；`conn.rs` 出/入站注册与块字节累加、`PeerIo::is_utp()`。
  - `btd/src/serve.rs`：`TorrentDetail` 新增 `out_dir`/`trackers`/`peer_list` 与 `PeerDto`/`TrackerDto`；`TorrentHandle` 保存 trackers/peers；`session_actor` ticker 更新 peers 与速率；新增 `TransferInfo`/`TorrentCounts`、`SessionCommand::Transfer`、`Session::transfer`、`GET /api/v1/transfer` 与 SSE `transfer` 事件（`transfer_info` 汇总）。
  - `web/`：`package.json`（`naive-ui`、`pinia`、dev `@playwright/test`、`scripts.e2e`）；`src/api.ts`（新增类型与字段）、`src/format.ts`、`src/i18n/index.ts`、`src/stores/{session,torrents,ui}.ts`、`src/components/{TopBar,SideBar,TorrentTable,DetailDrawer,SettingsModal,DeleteModal,AppShell,TabsBar,Icon}.vue`、`src/App.vue`、`src/style.css`、`src/main.ts`、`playwright.config.ts`、`e2e/*.spec.ts`、`e2e/fixtures.ts`、`e2e/torrent.ts`。
  - 文档：`CLAUDE.md`、`docs/plan.md`（§1/§3.6/§9.2/§9.4 约束更新与本任务单）、`README.md` Web 章节与已知限制。
- 测试：
  - core：`peer::stats` 单测（注册/drop 注销/累加/快照/多克隆共享）；`Progress::peer_snapshots`；engine 测试：出站下载快照出现 outbound（tcp、down_bytes > 0）、入站做种快照出现 inbound（up_bytes > 0）、MSE 加密连接 `encrypted == true`、uTP 连接 `transport == utp`、连接断开后快照清空。
  - serve：`GET /api/v1/transfer` 初始全 0、上传后 counts/累计字节/限速与队列上限正确、暂停后计数更新；SSE `transfer` 事件随 `snapshot` 广播；详情 JSON 含 `out_dir`/`trackers`（tier 从 1 起）/`peer_list`；做种接受 leecher 请求后 detail 的 `peer_list` 出现 inbound 条目且 `up_bytes > 0`、加密连接 `encrypted == true`、持续上传时 `up_bps > 0`、断开后清空；既有详情断言不回归。
  - web：`vue-tsc --noEmit`、`npm run build`、`npm run e2e` 全绿。
  - 回归：既有 serve/CLI/core 测试与 rqbit 互通。
- 已知限制（权威记录）：为 qBittorrent Web UI 的**功能形态参考**而非像素级复刻；支持按 magnet/`http(s)` `.torrent` 链接添加（M28 适配；magnet 元数据获取候选来自 magnet `tr` tracker（http(s)/udp://）与启用时的 DHT，无 serve 级 `--peer`，同步等待最长 60 s/20 s，magnet tracker announce 与 DHT 不经 SOCKS5）；DHT 默认启用（`--no-dht` 关闭、`--dht-bootstrap` 替代默认 bootstrap；每任务随机 UDP 端口、仅 IPv4、仅 v1/btih）；文件表不显示每文件进度（后端无每文件进度）；peers 表不显示客户端名/版本与扩展状态（后端未暴露）；trackers 表仅列出配置的 tracker（URL/层级），不显示实时 announce 状态/消息/peers 数；每 peer 速率按 1 Hz 采样、首次出现的 peer 首秒速率为 0；`encrypted` 仅表示 MSE/RC4 消息流（MSE 明文选择不算加密）；多选批量操作为前端逐项串行调用既有单条 API（非原子批处理）；E2E 仅 Chromium 单机离线，不覆盖 SSE 断线重连弱网场景与移动端；无图标库（内联 SVG）；移动端仅基本响应式（抽屉全屏、侧栏可收起），未做触控专门优化。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cd web && npm ci && npm run typecheck && npm run build && npm run e2e`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`。

### M29 任务单：远程访问与鉴权（v0.9）

- 依赖：不新增 Rust crate 与 npm 依赖（令牌校验、常量时间比较、percent 解码、Cookie 与查询参数解析、限流均自实现）。
- 歧义点与裁决：
  - **监听地址**：`btd serve --bind <IP>`（默认 `127.0.0.1`，保持只绑回环）；显式给出非回环地址（如 `0.0.0.0`、具体网卡 IP 或 IPv6 地址）才允许远程访问。**非回环绑定必须同时提供 `--token`（或配置文件中的 `token`），否则启动报错（退出 1，stderr 提示需要 `--token`）**；`--bind` 不是合法 IP 为用法错误（clap 退出 2）。M27 配置文件新增 `bind`、`token` 键；优先级 CLI 显式 > 配置文件 > 默认。
  - **访问令牌**：`btd serve --token <TOKEN>`（可选）。启用后**全部 HTTP 请求**（`/api/v1/*`、SSE `/api/v1/events`、静态资源与 SPA 回退）都需要令牌；未配置 `--token` 时行为与之前完全一致（不鉴权）。令牌三种携带来源任一匹配即可：`Authorization: Bearer <token>`（API/脚本首选）、查询参数 `?token=<token>`（EventSource 与浏览器首次打开；值做 percent 解码）、Cookie `shoals_token=<token>`。比较使用常量时间相等；空 token 或包含空白/分号/逗号（无法安全放入 Cookie/头部）的 token 在启动时报错（退出 1）。日志不打印 token 明文（启动日志只记录 `auth` 是否启用）。401 响应：`/api/` 路径返回 JSON `{code:"unauthorized", message:...}` 并带 `WWW-Authenticate: Bearer`；静态资源/HTML 返回 401 纯文本提示（说明用 `/?token=<令牌>` 打开）。
  - **浏览器首次打开流程**：`GET /?token=<令牌>` 通过鉴权；对 `text/html` 的 200 响应下发 `Set-Cookie: shoals_token=<令牌>; Path=/; HttpOnly; SameSite=Strict`，使随后的 `/assets/*` 等静态子请求自动携带 Cookie；前端 `initAuth()` 读取 URL 的 `token` 查询参数存入 `localStorage`（`shoals.token`）并用 `history.replaceState` 从地址栏移除；之后所有 `fetch` 带 `Authorization: Bearer`，SSE 使用 `?token=`。刷新页面依赖 Cookie 加载 HTML，前端从 `localStorage` 取令牌请求 API；Cookie 被清后需重新带 `?token=` 打开。
  - **Origin/CSRF**：默认回环绑定时保持 M6 的 Host/Origin 白名单（仅 `localhost`/`127.0.0.1`/`[::1]`）。非回环绑定时放宽 Host 语法校验（允许任意合法主机名/IP 与可选端口，以支持用绑定地址或反向代理域名访问；防 DNS rebinding 依赖访问令牌）；若请求带 `Origin`，必须与请求 `Host` 同源（忽略大小写）或为回环页面，否则 403 `forbidden`（防跨站带令牌请求）。
  - **请求限流**：按客户端 IP（`ConnectInfo<SocketAddr>`）令牌桶：容量 `RATE_LIMIT_BURST = 120`、补充速率 `RATE_LIMIT_PER_SECOND = 60` 请求/秒；桶表超过 1024 个 IP 时清理 60 秒未活跃条目。默认即启用（覆盖全部路由，位于最外层先于 Host/Origin 与鉴权检查，以同时限制未授权请求与令牌猜测）；超出返回 429 JSON `{code:"rate_limited"}` + `Retry-After: 1`。连接来源信息缺失（例如直接调用 router）时不限流。中间件顺序：cache_headers（最外）→ rate_limit → host_origin → auth → 路由。
  - **安全文档**：README 新增「安全与远程访问」小节：默认只绑回环；远程访问推荐 `--bind` 或反向代理（只监听本机）配合强随机令牌（如 `openssl rand -hex 32`）；**强烈建议经反向代理（nginx/Caddy）提供 HTTPS/TLS**（明文 HTTP 会暴露令牌与内容）；说明浏览器首次打开、Bearer/查询参数携带方式、限流阈值、配置文件含 token 的磁盘权限风险、`--token` 出现在进程命令行参数中、令牌存 `localStorage` 可被 XSS 读取、无多用户/会话/登出/令牌轮换，以及反向代理后的限流与访问日志提示。
- 模块与接口：
  - `btd/src/serve.rs`：`ServeArgs` 新增 `--bind <IP>`、`--token <TOKEN>`；`ResolvedServeArgs` 增加 `bind`/`token` 并在 `resolve_serve_args` 中合并与校验（非回环需 token、token 字符集）；`SecurityConfig { bind: IpAddr, token: Option<String> }`（默认 `127.0.0.1` + 无 token）；`run_server`/`build_router` 接收 `SecurityConfig`，`axum::serve` 改用 `into_make_service_with_connect_info::<SocketAddr>()`；新增 `SecurityState`/`RateLimiterState`/`RateBucket`、中间件 `rate_limit_guard`/`auth_guard`、改造 `host_origin_guard`（按 `bind_is_loopback` 分支）；辅助 `any_host_allowed`/`origin_matches_host`/`token_eq`/`query_param`/`percent_decode`/`cookie_value`；常量 `RATE_LIMIT_BURST`/`RATE_LIMIT_PER_SECOND`/`AUTH_COOKIE_NAME`。
  - `btd/src/config.rs`：`ServeConfig` 新增 `bind: Option<IpAddr>`、`token: Option<String>`。
  - `web/src/api.ts`：`initAuth()`（读取并保存 URL `?token=` 到 `localStorage` `shoals.token`、清理地址栏）、`authToken()`；`request()` 自动附加 `Authorization: Bearer`；`subscribeEvents` 的 EventSource 地址带 `?token=`；401 `unauthorized` 映射为本地化提示（i18n 新增 `auth.unauthorized`）。`web/src/main.ts` 挂载前调用 `initAuth()`。
  - `web/e2e/fixtures.ts`：导出 `startAppServer(extraArgs)` 供带 `--token` 的用例复用；新增带令牌的 E2E 用例。
- 测试：
  - serve 单测/集成：带 token 的服务器——`/api/v1/session` 无令牌 401（JSON `unauthorized` + `WWW-Authenticate: Bearer`）；`Authorization: Bearer`、`?token=`、Cookie 三种来源均通过；错误令牌 401；SSE `/api/v1/events` 无令牌 401、带 `?token=` 返回 200 且 `content-type: text/event-stream`；静态首页无令牌 401、`/?token=` 返回 200 且下发 `Set-Cookie: shoals_token=...; Path=/; HttpOnly; SameSite=Strict`、带 Cookie 访问静态资源 200；未配置 token 时全部路径不鉴权（既有测试回归）。非回环安全模式：任意合法 Host + 令牌放行；跨源 Origin 403；同源 Origin 放行；无令牌 401；回环模式下非 loopback Host 仍 403（原始 TCP 请求构造自定义 Host/Origin）。限流：默认服务器快速发送超过 burst 的请求出现 429 `rate_limited` 且带 `Retry-After: 1`。辅助函数单测（`token_eq`/`percent_decode`/`query_param`/`cookie_value`/`any_host_allowed`/`origin_matches_host`）。
  - config：`bind`/`token` 解析（未知键拒绝保持）。
  - CLI：`serve --help` 列出 `--bind`/`--token`；`--bind 0.0.0.0` 无 token 退出 1 且 stderr 提示需要 `--token`；配置文件 `bind = "0.0.0.0"` 无 token 退出 1；`--bind` 非法值 clap 退出 2；`--token ""` / 含空白等非法字符退出 1；带 `--token` 的进程：无令牌 `/api/v1/session` 401、带 `?token=` 与 `/?token=` 200、`/api/v1/events?token=` 200。
  - web：`vue-tsc --noEmit`、`npm run build`、`npm run e2e`（既有 4 用例不回归 + 新增令牌用例：无令牌打开 401 → `/?token=` 打开后页面加载、地址栏移除 token、上传/SSE 正常）。
  - 回归：既有 Rust 测试与 rqbit 互通。
- 已知限制（权威记录）：仅单令牌（无多用户/角色/会话/登出/令牌轮换）；令牌经明文 HTTP 传输（远程访问必须配合反向代理 TLS，文档说明）；`--token` 出现在进程命令行参数中（可用 M27 配置文件或反向代理避免），配置文件中的 `token` 以明文落盘；令牌存 `localStorage` 且由服务端下发 Cookie（可被 XSS 读取）；非回环模式放宽 Host 白名单，防 DNS rebinding 仅依赖令牌；Cookie 为 `SameSite=Strict` 不带 `Secure`（HTTP 直连场景可用，TLS 由反向代理提供）；限流按客户端 IP（反向代理后所有客户端共享代理 IP 的桶）且 SSE 长连接只计建立请求；无 CORS 响应头（跨源请求被同源校验与 401 拒绝）；无 IP 白名单/自动封禁；SSE 的 `?token=` 可能出现在反向代理访问日志中。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cd web && npm ci && npm run typecheck && npm run build && npm run e2e`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`。

### M30 任务单：安全加固与 fuzz（v0.9）

- 依赖：主 workspace 不新增 Rust crate 或 npm 依赖；新增独立 `fuzz/` crate（cargo-fuzz 布局，含 `[workspace]` 不加入主 workspace）依赖 `libfuzzer-sys = "0.4"` 与 `tokio`（仅用于 `read_message` 的 `&[u8]` AsyncRead），只在 CI 的 `fuzz` job（nightly + cargo-fuzz）构建；CI 新增 `audit` job（`rustsec/audit-check` action）。
- 歧义点与裁决：
  - **fuzz 目标**（7 个）：`bencode`（`parse`/`parse_prefix`）、`metainfo`（`from_bytes`）、`magnet`（`parse_magnet`）、`message`（`read_message` 对内存切片用 no-op waker 单次 poll）、`dht`（`parse_message`/`decode_nodes`/`decode_peer`）、`pex`（`parse_pex`）、`ut_metadata`（`parse_extension_handshake`/`parse_ut_metadata`/`parse_prefix`）。本地 Windows 无 nightly 与 clang/libFuzzer 支持 → 主测试集新增 `crates/btd-core/tests/fuzz_smoke.rs`（确定性 xorshift64 伪随机变异输入覆盖同一批解析入口的等价 smoke，不 panic，随 `cargo test` 每次运行）；CI 的 `fuzz` job 在 `schedule`（每周一）与 `workflow_dispatch` 运行 `cargo fuzz run <target> -- -max_total_time=60`，覆盖全部 7 个目标（cargo-fuzz 失败即 job 失败）。
  - **威胁用例**逐项：
    - 路径穿越/Windows 规则：metainfo 校验既有单测（`path_safety_table_*`）覆盖；新增集成测试 `threat_cases.rs` 经 `metainfo::from_bytes` 对 `../`、绝对路径、`C:\`、UNC、保留设备名、分隔符、空组件、NUL 等输入断言拒绝，合法对照通过。
    - symlink：`storage.rs` 新增 `StorageError::Symlink { path }` 与 `ensure_no_symlink(out_dir, path)`——在 `prepare_with_priorities` 创建/打开文件前与 `open_for_write`（含 lazy 创建）前，从 out_dir 起逐级 `symlink_metadata` 检查所有相对组件，任何符号链接直接拒绝（不跟随、不 set_len/截断外部文件）；`Storage` 保存 `out_dir`。测试在 Unix 创建真实 symlink（文件与目录组件）验证拒绝且外部目录文件未被改动；Windows 上尝试 `symlink_file`/`symlink_dir`，无权限创建时跳过（注释说明需开发者模式/管理员），不弱化其它平台断言。
    - 磁盘耗尽/写失败：存储层错误映射为 `StorageError`（既有）；serve 层新增测试「输出路径被同名目录占用（准备/写入失败）→ 任务进入 `error` 状态或请求返回清晰错误，不 panic、服务继续正常响应」。
    - 超大分配：bencode 字节串长度先比对剩余输入再切片（不预分配）、嵌套深度上限 `MAX_BENCODE_DEPTH`、消息帧 `MAX_MESSAGE_SIZE`（1 MiB，读取/分配前校验，既有单测）、torrent 10 MiB、`metadata_size` 上限、DHT/PEX 内存与输入长度同阶；威胁测试与 fuzz 目标覆盖。
    - 慢速攻击：serve 入站握手窥视/引擎握手沿用 `HANDSHAKE_TIMEOUT`；magnet 单 peer 连接/握手/请求沿用超时（serve 5 s/5 s/10 s）；新增集成测试「对端接受 TCP 后只发 1 字节并挂起」在短超时下 `resolve_metadata` 快速返回 `FetchFailed`。
    - 连接泛洪：serve 共享 BT 监听新增全局并发上限 `MAX_INBOUND_CONNECTIONS = 256`（`InboundLimiter` 原子计数 + RAII guard，超限直接关闭连接并 debug 日志）；serve→torrent 与 engine 自建监听的入站队列由无界 channel 改为有界 `mpsc::channel(INBOUND_BACKLOG = 64)`（满时 accept/dispatch 等待，由内核 backlog 与全局上限兜底；`InboundStreams` 类型改为 `mpsc::Receiver<InboundConnection>`）；每 torrent 已建立入站 peer 上限沿用 `max_inbound_peers = 30`。单测 `InboundLimiter` 上限与释放语义。
    - 重复块与恶意 bitfield：重复/越界块忽略由既有 `piece::tests::duplicate_and_unrequested_blocks_are_ignored`、`engine::tests::duplicate_and_out_of_range_blocks_are_ignored` 覆盖；非法 bitfield 由 `peer::bitfield` 与 `probe_rejects_invalid_bitfield` 覆盖；威胁测试再覆盖「`read_message` 收到超长帧在分配前报错」。
  - **`cargo audit`**：CI `audit` job 每次 push/PR 运行 `rustsec/audit-check`；本地运行 `cargo audit`，如无告警记录通过；如有告警，升级/替换依赖或记录未处理原因（不静默忽略）。
  - **资源上限审计文档**：新增 `docs/security.md`：信任边界与威胁模型、资源上限清单（上限值/实现位置/超限行为：上传 10 MiB、文件数/路径规则、bencode 深度/整数位宽、消息帧 1 MiB、握手 68 字节/超时、metadata_size 上限、ut_metadata 分片、DHT lookup 节点/候选/超时、PEX 数量上限、入站并发 256 + 队列 64 + 每 torrent 入站 peer 30、magnet 并发 16、HTTP 限流 120/60 rps、SSE 广播容量 256、写入缓存/读缓存/活跃 piece 上限等）、威胁用例→测试映射、fuzz 目标与运行方式、cargo audit 说明与剩余风险（出站请求无全局连接数上限、DNS 解析依赖系统、明文 HTTP 需反向代理 TLS 等）。README 链接该文档。
- 模块与接口：
  - `btd-core/src/storage.rs`：`StorageError::Symlink`、`Storage.out_dir`、`ensure_no_symlink`（prepare 与 open_for_write 调用）。
  - `btd-core/src/engine.rs`：`pub const INBOUND_BACKLOG: usize = 64`、`pub type InboundStreams = mpsc::Receiver<InboundConnection>`、自建入站 accept 与无监听分支改用 `mpsc::channel` 并 `send().await`。
  - `btd/src/serve.rs`：`InboundSender = mpsc::Sender<InboundConnection>`、`MAX_INBOUND_CONNECTIONS`、`InboundLimiter`/`InboundGuard`、`run_bt_listener` 限制并发并 `dispatch_inbound` 持 guard、`dispatch_inbound` 的 `send().await`、`start_entry_task` 改用 `mpsc::channel(INBOUND_BACKLOG)`。
  - `fuzz/`：`Cargo.toml`、7 个 `fuzz_targets/*.rs`；`.gitignore` 忽略 `fuzz/target`、`fuzz/artifacts`、`fuzz/corpus`、`fuzz/coverage`。
  - `crates/btd-core/tests/fuzz_smoke.rs`、`crates/btd-core/tests/threat_cases.rs`。
  - `.github/workflows/ci.yml`：`on` 增加 `schedule`（每周）与 `workflow_dispatch`；新增 `audit` job 与 `fuzz` job（仅 schedule/dispatch）。
  - `docs/security.md` 新增；README 安全章节与已知限制补充。
- 测试：
  - core：storage symlink 拒绝（Unix；Windows 视权限跳过）+ 外部文件未被修改；engine `INBOUND_BACKLOG`/有界通道下入站测试不回归；`fuzz_smoke` 覆盖 7 类解析入口不 panic；`threat_cases`（bencode 恶意/超大长度/深嵌套、torrent 路径穿越/Windows 保留名、慢速对端超时、超长帧在分配前报错、重复/越界块与恶意 bitfield 引用既有测试与新增断言）。
  - serve：`InboundLimiter` 单测；输出路径被目录占用时进入 `error`（或返回清晰错误）且服务继续可用；既有入站/共享监听/加密/做种测试回归。
  - CI：`audit` job 配置；`fuzz` job 配置；本地 `cargo audit` 结果记录。
- 已知限制（权威记录）：Windows 上无特权时无法创建 symlink，相关测试自动跳过（Unix 覆盖）；fuzz 目标本地不跑 libFuzzer（需 nightly + clang），通过 `fuzz_smoke` 与 CI 定时 job 覆盖；`cargo audit` 依赖 RustSec 公告数据库与网络；出站（客户端主动连接 peer/web seed/magnet）无全局并发总连接上限（每 torrent `MAX_CONCURRENT_PEERS` 已限制）；入站并发上限为进程级 256（`btd serve`），engine 自建监听依赖有界队列 + `max_inbound_peers`；HTTP 请求体无总读取超时（依赖反向代理/连接关闭，仅限流）；symlink 检查与创建/打开之间存在 TOCTOU（本地攻击者已在输出目录有写权限时的残余风险）。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`（含 `fuzz_smoke` 与 `threat_cases`）；`cargo audit`；`cd web && npm run typecheck && npm run build`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`。

### M31 任务单：CLI 完善与诊断（v0.9）

- 依赖：不新增 Rust crate 或 npm 依赖。
- 歧义点与裁决：
  - **`--json` 覆盖范围**：`info`（已有）、`peers`（已有）、`probe`（新增）、`download`（新增）、`doctor`（新增）；`btd serve` 是长驻守护进程，不提供 `--json`（启动/日志走 stderr）。`--json` 时 stdout 只输出一个合法 JSON 文档（`info`/`doctor` 为 pretty；`peers`/`probe`/`download` 为单行 compact）；进度行、日志与错误仍写 stderr（`error: ...`）。
  - **JSON 字段**：
    - `probe --json`：`{addr, peer_id, reserved, extensions:{extended, dht, fast}, pieces:{have, total}|null, have:[u32]}`（与人类可读输出同口径；未收到 bitfield 时 `pieces` 为 `null`）。
    - `download --json`：`{name, info_hash, out_dir, total_bytes, piece_count, resumed_pieces, downloaded_pieces, peers_used, seeding}`（成功时的最终结果；做种模式在下载完成时输出一行 JSON 后继续做种直到 Ctrl-C；失败无 stdout JSON、退出 1）。
  - **`btd doctor`**：`btd doctor [--json] [--port 3030] [--listen-port 6881] [--dht-bootstrap <HOST:PORT> ...] [--out <DIR>]`。检查项：`env`（版本/OS/架构，恒 ok）、`web_dist`（`web/dist/index.html` 存在 ok 否则 warn）、`cwd_writable`（当前目录写探测）、`out_dir`（仅 `--out` 给出时：存在目录写探测文件；不存在时检查最近已存在祖先目录是否可写；路径是文件或不可写为 fail）、`http_port`（在 `127.0.0.1:<port>` 绑定测试）、`bt_port`（在 `0.0.0.0:<listen-port>` 绑定测试）、`dht_udp`（绑定随机 UDP 端口）、`dht_bootstrap`（默认列表与 `btd serve` 的 `DEFAULT_DHT_BOOTSTRAP` 相同；解析 IPv4 地址后向每个发 DHT `ping`，最多等 1.5 s：≥1 响应 ok、0 响应 warn、解析不到任何 IPv4 地址 warn）。退出码：存在 `fail` 项 → 退出 1（报告仍输出到 stdout，stderr `error: 诊断发现 N 项失败`）；否则退出 0（warn 不影响退出码）；参数错误沿用 clap 退出 2。人类可读输出每行 `[ok|warn|fail] <name>: <detail>`；`--json` 输出 `{ok, version, checks:[{name, status, detail}]}`（pretty）。
  - **`download` 新参数（选择）与帮助分组**：新增 `--skip <PATH>`（可重复）与 `--high <PATH>`（可重复），路径为 torrent 内相对路径（`FileEntry.path` 用 `/` 连接；单文件为文件名）：`--skip` 不创建/不下载/不写盘，`--high` 优先下载；未知路径或同一路径同时出现在两者 → 退出 1 清晰错误；`--sequential` 仍按引擎语义忽略优先级排序（`Skip` 仍生效）。`--help` 用 `help_heading` 分组为「网络 / 文件与顺序 / 限速 / 输出」，汇总 v0.6–v0.8 新增参数。
  - **进度输出统一**：`download` 进度行始终写 stderr（每秒 `progress: <done>/<total> pieces, <bytes>/<total> bytes, peers=<n>`），最终结果写 stdout（人类一行或 `--json` 一行 JSON）；`probe`/`peers`/`info`/`doctor` 结果写 stdout、错误与日志写 stderr；退出码约定（0/1/2，§4 第 9 条）不变。
- 模块与接口：
  - `btd/src/main.rs`：`Command` 新增 `Doctor(DoctorArgs)`；`ProbeArgs` 新增 `json`；`DownloadArgs` 新增 `skip`/`high`/`json` 与各字段 `help_heading`；`resolve_download_priorities`、`DownloadJson`、`format_download_result`（人类行与 JSON 共用完成结果文本）、`ProbeJson`/`ProbeExtensionsJson`/`ProbePiecesJson`、`DoctorArgs`/`DoctorReport`/`DoctorCheck`/`cmd_doctor`/`probe_dht_bootstrap`/`probe_writable`；模块文档补充 `doctor`。
  - `btd/src/serve.rs`：`DEFAULT_DHT_BOOTSTRAP` 改为 `pub(crate)` 供 doctor 复用。
  - `README.md`：子命令列表加 `doctor`；新增 `btd doctor` 用法/检查项/退出码说明；`download` 用法行补 `--skip`/`--high`/`--json` 与帮助分组；说明 `--json` 覆盖全部适用子命令与进度输出约定。
- 测试（`crates/btd/tests/cli.rs`）：
  - `help_lists_all_subcommands` 含 `doctor`；`download --help` 含 `--json`/`--skip`/`--high` 与分组标题（「网络」「文件与顺序」「限速」「输出」）。
  - `probe --json`：有 bitfield 与无 bitfield 两例的 JSON 字段（与人类快照同场景）；人类可读快照不回归。
  - `download --json`（mock seeder）：stdout 恰为单行 JSON，`name/info_hash/out_dir/total_bytes/piece_count/resumed_pieces/downloaded_pieces/peers_used/seeding` 正确；人类可读输出测试不回归。`download --skip nope` 退出 1 且 stderr 含未知路径；`--skip sample.bin --high sample.bin` 退出 1 冲突；`--high sample.bin` 下载成功；`--skip` 全文件时行为按引擎（不 panic）。
  - `doctor`：本地 mock UDP 响应 DHT `ping` → `--json` 字段（`ok=true`、checks 含 env/web_dist/cwd_writable/http_port/bt_port/dht_udp/dht_bootstrap；`dht_bootstrap.status=ok`）且退出 0；人类输出每行以 `[ok]`/`[warn]`/`[fail]` 开头且退出 0；端口被占用（`--port` 指向已监听端口）→ `http_port` fail、退出 1、stdout 仍为合法 JSON、stderr `error:`；`--out` 指向已有文件 → `out_dir` fail、退出 1；bootstrap 无响应 → `dht_bootstrap` warn 且退出 0（约 1.5 s 超时）；`doctor --help` 退出 0 并列出 `--port`/`--listen-port`/`--dht-bootstrap`/`--out`/`--json`。
  - 回归：既有 CLI 快照/退出码测试全部保持；`--json` 时 stdout 仅 JSON（不混入进度/日志）。
- 已知限制（权威记录）：`doctor` 的 DHT 探测为尽力而为（仅 IPv4、任意合法 KRPC 响应视为可达、1.5 s 超时、默认 bootstrap 需外网）；`--out` 不存在时仅检查最近已存在祖先目录（不创建目录）；`web_dist` 相对当前工作目录检查（与 `btd serve` 默认一致）；`btd serve` 无 `--json`；`download` 路径匹配只认 `/` 连接的相对路径（不支持 torrent 目录名前缀或通配符）；`--sequential` 下 `--high` 不影响请求顺序（`--skip` 仍生效）；`doctor` 的端口测试与实际 `btd serve` 绑定地址在 IPv6/双栈场景可能不同（doctor 用 IPv4 0.0.0.0/127.0.0.1）；`--json` 的精确 schema 稳定性承诺与契约快照在 M32 定稿。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cd web && npm run typecheck && npm run build`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`。

### M32 任务单：API 与输出稳定（v1.0）

- 依赖：不新增 Rust crate 或 npm 依赖。
- 歧义点与裁决：
  - **API 版本化与弃用策略**：主版本体现在路径前缀 `/api/v1`；`SessionInfo.version` 为软件 SemVer 版本（非 API 版本）。兼容变更（不升主版本）：新增可选字段/新增响应字段、新增错误码、新增 SSE 事件、新增 `state` 枚举值、放宽校验；破坏性变更（删除/重命名字段、改变字段类型或语义、改变错误码含义/状态码）：发布 `/api/v2`，`/api/v1` 至少再保留一个 minor 版本周期并在 `docs/api.md` 标注 `deprecated`，同步 CHANGELOG 与 `docs/api.md` 变更记录。客户端契约：忽略未知 JSON 字段、未知 SSE 事件、未知 `state` 值（前端对未知状态按通用态显示）。当前无已弃用端点/字段。
  - **错误响应**：统一 `{code, message}`（`message` 为人类可读中文说明，不保证逐字稳定；`code` 为稳定契约）。错误码表（11 个）：`unauthorized`(401)、`forbidden`(403)、`rate_limited`(429)、`invalid_request`(400)、`invalid_torrent`(400)、`torrent_too_large`(413)、`duplicate_info_hash`(409)、`not_found`(404)、`invalid_state`(409)、`metadata_failed`(502/504)、`torrent_fetch_failed`(502/504)。
  - **CLI 输出稳定承诺**：所有子命令的退出码（0 成功 / 1 可处理失败且 stderr 以 `error:` 开头 / 2 用法错误）与 stdout/stderr 分工为稳定契约；人类可读输出（`info` 快照、`peers` 文本、`probe` 文本、`download` 完成行 `Downloaded <name> (<bytes> bytes, <pieces> pieces) to <out>`、`doctor` 行 `[ok|warn|fail] <name>: <detail>`）由快照测试保护；`--json` schema（`info`/`peers`/`probe`/`download`/`doctor`）为稳定契约，兼容变更遵循与 HTTP API 相同的规则；`btd serve` 无 `--json`。字段清单与示例写入 `docs/api.md`「CLI 输出契约」。
  - **契约测试（schema 快照）**：`serve::tests::api_contract_dto_field_sets_match_documented_schema` 对真实服务器的 `GET /session`、`GET /transfer`、`POST /torrents`/`GET /torrents`（摘要）、`GET /torrents/{id}`（详情与 `files` 项）及 404 错误体断言精确字段集合（排序后与内联快照相等）；`serve::tests::contract_docs_cover_dto_fields_error_codes_events_and_cli_json` 用 `include_str!("../../../docs/api.md")` 断言全部 DTO 字段名、错误码、SSE 事件名、CLI 子命令名与 CLI `--json` 字段名都在文档中（文档与实现一致），文档不得缺失；既有 CLI 快照测试保持人类可读输出。
- 模块与接口：
  - `docs/api.md`（新增）：概述（基址、鉴权、限流、Origin/Host、Content-Type）、版本化与弃用策略、端点表、DTO schema 表（`TorrentSummary` / `TorrentDetail` + `FileDto`/`TrackerDto`/`PeerDto` / `SessionInfo` / `TransferInfo` + `TorrentCounts` / 请求体）、错误响应与错误码表、SSE 事件表（`snapshot`/`transfer`/`added`/`completed`/`error`/`removed`/`paused`/`resumed` 与载荷）、CLI 输出契约（退出码、人类可读格式、`--json` 字段表与示例）、文档变更记录。
  - `crates/btd/src/serve.rs`（tests 追加契约测试，无生产代码改动）。
  - `README.md`：链接 `docs/api.md`（API 与输出契约）。
- 测试：上述两项契约测试；既有测试与快照全部不回归；`vue-tsc`/build/E2E 不受影响（无前端改动，但 README 提到契约）。
- 已知限制（权威记录）：`message` 文本与人类可读输出的具体措辞不作为机器解析契约（仅结构/前缀/字段与退出码稳定）；错误码 `message` 为中文；`docs/api.md` 记录的是当前实现的完整契约，未定义 OpenAPI/JSON Schema 机器可读文件（契约测试以字段集合快照 + 文档关键字检查代替）；`/api/v1` 与静态资源/SSE 共用鉴权与限流；前端对未知 `state` 值的通用显示尚未专门测试。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cd web && npm run typecheck && npm run build && npm run e2e`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`。

### M33 任务单：发布工程（v1.0）

- 依赖：主 workspace / 前端不新增 crate 或 npm 依赖；`crates/btd/build.rs` 仅用 `std`；GitHub Release 工作流使用官方 actions（`actions/upload-artifact@v4`、`actions/download-artifact@v4`）与 `softprops/action-gh-release@v2`（仅 CI）。
- 歧义点与裁决：
  - **内嵌 `web/dist`**：`crates/btd/build.rs` 在构建时扫描仓库 `web/dist`（存在时）生成 `$OUT_DIR/embedded_assets.rs`（`EMBEDDED_ASSETS: &[(&str, &[u8])]`，`include_bytes!` 绝对路径；对 `web/dist` 目录及每个文件发 `cargo:rerun-if-changed`）；不存在时生成空表。`btd serve` 运行时优先级：当前工作目录存在 `web/dist/index.html` → 文件系统托管（`ServeDir`/`ServeFile`，开发模式与 E2E）；否则若嵌入表非空 → `embedded_assets_handler`（精确路径命中返回字节 + 按扩展名 `Content-Type`；非 `/assets/` 未知路径回退 `index.html`；`/assets/` 未命中 404；缓存头沿用 `cache_headers_guard`：`/assets/` 长缓存、HTML `no-cache`）；两者都无 → 回退文件系统（404）。Windows/Linux 发布产物因此都是自包含单文件（Windows 单 `btd.exe`）。默认不新增 `--web-dir` 参数。
  - **版本号与 SemVer**：workspace `Cargo.toml` `version` 升至 `1.0.0`（三个 crate 继承；`SessionInfo.version`/CLI 版本随之变化，契约测试用 `env!("CARGO_PKG_VERSION")` 动态比较）；新增 `CHANGELOG.md`（Keep a Changelog 风格，`1.0.0` 汇总 M0–M33 与早期摘要）。
  - **发布工作流**：新增 `.github/workflows/release.yml`，`on: push tags: ['v*']`，`permissions: contents: write`；`build` job（`ubuntu-latest`/`windows-latest` matrix）：`npm ci && npm run build` → `bash scripts/release-package.sh --skip-web` → `actions/upload-artifact@v4`；`release` job：下载并合并 artifacts、`sha256sum shoals-* > SHA256SUMS.txt`、`softprops/action-gh-release@v2` 创建 Release（`generate_release_notes: true`，上传产物与校验和）。CI 不推送/不创建 tag（由维护者发布时 `git tag v1.0.0 && git push --tags` 触发）。
  - **本地打包脚本**：`scripts/release-package.sh [--skip-web]`：读 `Cargo.toml` 版本与 `rustc -vV` host；`cargo build --release -p btd`；把 `btd[.exe]` 与 `README.md`/`CHANGELOG.md` 放入临时目录；Windows 产出 `dist/shoals-<version>-<host>.zip`（优先 `zip`，无则 PowerShell `Compress-Archive`），Linux 产出 `.tar.gz`；在 `dist/` 写 `SHA256SUMS.txt`。本地以该脚本做 dry-run 验收（含解压到无 `web/dist` 的临时目录运行 `btd serve` 验证嵌入首页与 `sha256sum -c`）。
  - **Docker 镜像**：可选 → 不提供，README 说明可用官方 Rust 镜像多阶段构建。
  - **安装说明**：README 新增「安装与发布（M33）」：下载、SHA-256 校验、解压运行、静态资源优先级、源码构建、本地 dry-run、发布流程（tag → CI → Release）、Docker 说明。
- 模块与接口：
  - `crates/btd/build.rs`（新增）；`crates/btd/src/serve.rs`（`mod embedded`、`build_router` 静态来源选择、`embedded_assets_handler`/`embedded_response`、测试 `embedded_assets_served_when_web_dir_missing`）；`Cargo.toml`（version 1.0.0，`Cargo.lock` 同步）。
  - `.github/workflows/release.yml`、`scripts/release-package.sh`、`CHANGELOG.md`（新增）；`README.md`、`docs/plan.md` 更新。
- 测试与验收：
  - `serve::tests::embedded_assets_served_when_web_dir_missing`：构建时存在 `web/dist`（本地已构建）时验证空 `web_dir` 下 `/` 返回嵌入 index.html（`no-cache`）、`/assets/<嵌入资源>` 200 + 长缓存、`/assets/缺失` 404、SPA 回退、API 正常；嵌入表为空（未构建前端的 CI test job）时跳过。
  - 本地 dry-run：`bash scripts/release-package.sh --skip-web` 产出 `dist/shoals-1.0.0-x86_64-pc-windows-msvc.zip` 与 `dist/SHA256SUMS.txt`；`cd dist && sha256sum -c SHA256SUMS.txt` 通过；解压后把 `btd.exe` 复制到无 `web/dist` 的临时目录运行 `btd serve --port 0 --out <tmp> --no-dht`，请求 `/` 得到嵌入的 `<!doctype html>` 页面（含 `<div id="app">`），`/api/v1/session` 返回 `version: "1.0.0"`。
  - 回归：fmt/clippy/test --workspace（版本 1.0.0 下全部测试）、web typecheck/build/e2e、rqbit ignored。
- 已知限制（权威记录）：内嵌仅在构建时存在 `web/dist` 时生效；无代码签名/自动更新/安装包（仅 zip/tar.gz + SHA256SUMS）；Docker 未提供；GitHub Release 需推送 `v*` tag 由 CI 触发（本地无网络推送时用脚本 dry-run）；Linux 产物为 `x86_64-unknown-linux-gnu`（glibc 依赖 CI runner，未做 musl/交叉编译）；发布包仅含 `btd` 与 README/CHANGELOG（不含 `fixturegen`、源码、`docs/`）。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cd web && npm run typecheck && npm run build && npm run e2e`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`；`bash scripts/release-package.sh --skip-web`（本地 dry-run，校验和与单文件运行验证）。

### M34 任务单：互操作矩阵与压测（v1.0）

- 依赖：不新增 Rust crate 或 npm 依赖；复用本机 `rqbit`（`RQBIT_BIN` 或 PATH）做离线自动化互操作；Transmission/qBittorrent/Deluge 为手动清单（本环境未安装，不写无法验证的自动化代码）。
- 歧义点与裁决：
  - **可离线自动化**：在既有 8 项 rqbit ignored 测试基础上新增 `btd_seeder_multi_file_to_rqbit_download`（`btd download --seed` 多文件做种含空文件/子目录/非 ASCII 文件名 → rqbit 完整下载逐文件一致），共 9 项；全部 `#[ignore]`，只走本机回环（关闭 rqbit DHT/LSD/UPnP/tracker），不进 CI；CI 只跑离线单元/集成测试。
  - **手动清单**：`docs/interop.md` 给出矩阵（rqbit 通过项/已知限制；Transmission/qBittorrent/Deluge 未验证）、三方客户端手动互操作步骤与记录表模板、公网 tracker/magnet/DHT 手动验收步骤与本环境实测记录（DHT 查找 2.7–3.3 s 找到 45–63 候选；本机到公网 peer 的 TCP 握手被全部关闭/超时，未完成端到端，如实记录为环境受限）。
  - **24h soak 与基准记录**：新增 `scripts/soak-24h.sh`（release 模式运行三个 ignored soak 测试，`BTD_SOAK_SECONDS` 默认 86400，日志写 `logs/`；手动在专用环境执行，不进 CI）；本次运行 30 s 短时 soak 并把实测输出（大种 32 MiB 1.01 s / 31.6 MiB/s；8 peers 16 MiB 0.69 s；30 s 358 轮 RSS 17.0→18.1 MiB 稳定）与 v1.0 基准复测数值（core 6 项、io 9 项中位数，`--warm-up-time 0.5 --measurement-time 1`）追加到 `docs/benchmarks.md`「M34（v1.0）压测与基准复测」；24h 实际运行标注为待手动执行。
  - **文档与链接**：README 已知限制新增 M34 条并在「安装与发布」链接 `docs/interop.md`/`docs/benchmarks.md`。
- 模块与接口：`crates/btd/tests/rqbit_interop.rs`（新增 1 项 ignored 测试）；`scripts/soak-24h.sh`（新增）；`docs/interop.md`（新增）；`docs/benchmarks.md`（追加 M34 节）；`README.md`、`docs/plan.md`。
- 测试与验收：
  - `cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`：9/9 通过（本机 rqbit 9.1）。
  - 短时 soak（`BTD_SOAK_SECONDS=30 cargo test -p btd-core --release --lib -- --ignored soak --nocapture --test-threads=1`）：3/3 通过并记录输出。
  - 基准（`cargo bench -p btd-core --bench core|io -- --warm-up-time 0.5 --measurement-time 1`）：记录中位数到 `docs/benchmarks.md`。
  - 回归：fmt/clippy/test --workspace、web typecheck/build（E2E 不涉及前端改动可省略或复跑）、rqbit 9/9。
- 已知限制（权威记录）：仅 rqbit 有自动化互操作；Transmission/qBittorrent/Deluge 与公网 tracker/magnet/DHT 未在本环境验证（手动清单待执行）；纯 v2、MSE、uTP 与 rqbit 的互操作未验证或不支持（按矩阵标注）；24h soak 未实际运行（只提供脚本与 30 s 记录、基准为快速参数复测）；本机公网 P2P 出站受限导致无 tracker 磁力端到端未完成（DHT 发现候选正常）。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cd web && npm run typecheck && npm run build`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`；`BTD_SOAK_SECONDS=30 cargo test -p btd-core --release --lib -- --ignored soak --nocapture --test-threads=1`。

### M35 任务单：文档（v1.0）

- 依赖：不新增 Rust crate 或 npm 依赖。
- 歧义点与裁决：
  - **文档语言与结构**：全部文档为手写中文（无英文版）；README 重写为导航式入口（概览、快速开始、文档索引、仓库结构、环境要求、构建与测试/补充命令、安装与发布、安全与远程访问、已知限制、许可证），原先分散在 README 的详细操作说明迁入并重组为 `docs/user-guide.md`（CLI 全部子命令与参数表、全局选项与环境变量 `RUST_LOG`/`BTD_SOAK_SECONDS`/`RQBIT_BIN`/`BTD_BIN`、TOML 全部 20 个键、状态目录、Web UI 指南、诊断与排错、文档索引）。
  - **协议支持矩阵**：新增 `docs/protocols.md`：逐项列出 BEP（BEP 3/5/6/9/10/11/12/14/15/19/20/23/27/29/47/52）与 MSE、SOCKS5、NAT-PMP/UPnP、IPv6、fastresume 的实现状态（✅/🟡/❌）与已知限制（如 BEP 27 仅解析不据此禁用 DHT/PEX/LSD、BEP 6 子集、DHT/PEX 仅 IPv4、uTP 限制等），并列出范围外项。
  - **架构与贡献指南**：新增 `docs/architecture.md`：仓库结构、`btd-core` 全部模块职责表（含 `peer/` 子模块）、`btd`/`web` 模块、关键不变量（校验后写盘/单一所有权与租约/内存上界/不可信输入不 panic/Windows 路径安全/原子持久化）、并发模型、测试体系表（单元/集成/契约/E2E/互通/soak/基准/fuzz/audit）与贡献指南（规范来源、依赖与 `#![forbid(unsafe_code)]`、测试禁公网、注释与文档同步、Conventional Commits、检查清单、新解析器清单、调试工具）。
  - **许可证声明**：新增 `docs/licenses.md`：项目 `GPL-3.0-only`；Rust 直接依赖表（许可证/用途，含 dev 与 fuzz 的 `libfuzzer-sys`）与间接依赖许可证分组统计（`cargo metadata` 闭包 254 包，来自 2027-01-02 实际输出）；前端直接依赖表（许可证来自 `web/node_modules/<pkg>/package.json`）；完整清单生成命令；说明无自动生成器、发布二进制应随附源码（GPL 合规）。
  - **文档与实现一致的契约测试**（`crates/btd/tests/cli.rs`）：`user_guide_covers_all_cli_flags_subcommands_and_config_keys` 运行全部子命令 `--help`（含顶层）并用扫描提取所有 `--flag`（排除 `--help`/`--version`，共 ≥30 个）断言 `docs/user-guide.md` 覆盖每个 flag、6 个子命令、20 个 TOML 配置键（反引号形式）与 4 个环境变量；`docs_cover_core_modules_protocols_and_licenses` 断言 `docs/architecture.md` 覆盖全部 20 个顶层 core 模块（`xxx.rs`）与 6 个 `peer/` 子模块及 `btd`/`web`/`fuzz` 路径、`docs/protocols.md` 覆盖 15 个 BEP 编号、`docs/licenses.md` 覆盖 `GPL-3.0-only` 与 31 个直接依赖名、`README.md` 链接全部 10 份文档。
  - **已知限制更新**：README 已知限制中过时的「Web 与测试」条目（4 个 E2E 用例/未内嵌/尚无 fuzz 与 audit）更新为 v1.0 事实；新增「文档（M35）」条（中文手写、示例以 Windows 为主、无 OpenAPI 规范、手动清单与 24h soak 未执行）。
- 模块与接口：`docs/user-guide.md`、`docs/protocols.md`、`docs/architecture.md`、`docs/licenses.md`（新增）；`README.md`（重写为导航式并保留安装/安全/已知限制/许可证章节）；`crates/btd/tests/cli.rs`（新增 2 项文档覆盖测试）；`docs/plan.md`（本任务单与状态）。
- 测试与验收：
  - `cargo test -p btd --test cli -- user_guide_covers docs_cover`：2/2 通过；
  - `cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；
  - `cd web && npm run typecheck && npm run build && npm run e2e`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`（不回归）。
- 已知限制（权威记录）：文档为中文手写且无英文版；示例以 Windows 10 为主；未提供 OpenAPI/JSON Schema 机器可读规范或自动许可证清单生成器（`docs/licenses.md` 为人工维护 + 生成命令说明）；手动互操作与公网清单、24h soak 尚未在对应环境执行；契约测试只保证「文档覆盖」而非语义逐字一致。
- 验收命令：`cargo fmt --all --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace`；`cd web && npm run typecheck && npm run build && npm run e2e`；`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`。

## 7. 主要风险

- `info_hash` 取错字节 → M1 固定向量 + 独立实现交叉核对。
- 协议细节（bitfield 位序、末块、16 KiB 上限、消息帧）→ 每点单测 + rqbit 互通。
- 多 peer 并发复杂度 → PieceManager 单一所有权 + 租约；顺序 picker 先跑通。
- 公网 tracker 不可控（HTTPS、拒未知客户端）→ 本地 mock + rqbit + `--peer`。
- 端口冲突：rqbit 默认 3030 与 `btd serve` 默认相同 → 测试错开端口。
- Windows 细节（路径、句柄、TLS）→ §3.7 + 双平台 CI。
- 估算最易低估：M5、M10。

## 8. Backlog（v0.3 之后按需）

> 以下为 v0.5 时记录的 backlog；除明确「不做」的项（多用户、前端组件库/状态管理库）外，均已在 §9 路线图排期（v0.6–v1.0），新想法继续追加于此。

- pause/resume、限速、多 tracker 层级策略（BEP 12 tier 语义）、IPv6 开关、`--ipv4-only` 等选项。
- v2/hybrid（BEP 52）、Fast 扩展（BEP 6）、MSE、uTP、web seed（BEP 19）。
- 远程访问与鉴权、多用户、配置持久化、断点缓存优化。
- 前端：状态管理、组件库、E2E（Playwright）、i18n。
- 打包发布：Windows 单 exe + 内嵌 dist、Linux 发布包。

## 9. 后续路线图（v0.6–v1.0 · 完整 BT 下载器）

> 状态：规划（2027-01-01）。v0.5 之后的里程碑，编号自 M11 续。执行约定同 §4/§6：一次只交一个里程碑；开工前在 §9 对应条目基础上补详细任务单（列出歧义点、依赖与新依赖清单，新增依赖须写入任务单，§4 第 7 条）；先写测试再实现；完成后更新 §2 实现状态并逐条跑验收命令。§0 中「至少到 v0.5」的范围外项按本路线图分批纳入。
- 已知限制（权威记录）：`btd serve` 未暴露 `--lsd`/`--portmap` 开关；LSD 未发送 `ssdp:byebye` 下线通告，真实组播 6771 未设 `SO_REUSEADDR`（同机多实例可能绑定失败，仅日志）；NAT-PMP 不做外部地址查询（opcode 0）且仅 TCP，网关需指定或默认 `192.168.1.1:5351`；UPnP 为简化实现（仅 IPv4 IGD、字符串 XML 解析、无完整错误码/端口冲突重试，未在真实路由器验证）；失败均只记日志并重试，不影响下载。

### 9.1 「完整」的定义（v1.0 完成标准）

- **协议**：v1 + hybrid/v2（BEP 52）；HTTP(S)/UDP tracker；DHT（IPv4 + IPv6）；PEX、LSD（BEP 14）；Fast 扩展（BEP 6）；ut_metadata、ut_pex；web seed（BEP 19）；MSE；uTP（BEP 29）。
- **传输与控制**：多 tracker tier（BEP 12）、上下行限速、队列与并发上限、文件选择/优先级/顺序下载、CLI 与守护进程都能做种、UPnP/NAT-PMP 端口映射、SOCKS5 代理、IPv6 与 `--ipv4-only`。
- **可靠性**：断点缓存（fastresume）、重启/崩溃恢复、fuzz 与威胁用例、资源上限有文档、24h soak 通过。
- **体验**：CLI/API/Web 覆盖全部操作；配置与会话持久化；Web 可用性（文件选择、排序搜索、设置、深浅主题、i18n、E2E）；预编译发布产物。
- **工程**：`/api/v1` 与 CLI 输出稳定；Linux + Windows CI 全绿（含前端）；互操作矩阵与性能基准有记录。

### 9.2 里程碑明细

每个里程碑开工前细化任务单；估算口径同 §2（熟悉 Rust、每天 4–6 小时、含测试，仅作相对参考）。

#### v0.6 可靠与可控（M11–M17，约 17–26 天）

- **M11 pause/resume**（2–3 天，2027-01-01 已完成）
  - 范围：引擎暂停/恢复——暂停即取消下载任务、断开全部 peer、announce `stopped`、保留已落盘数据；恢复重走启动流程并重校验。serve 的 `POST /torrents/{id}/pause|resume` 替换 501；DTO `state` 增加 `paused`；SSE 状态事件；Web 列表/详情暂停、恢复按钮。
  - 验收：暂停后无 peer 流量且 `state=paused`，恢复后继续完成；对已完成/暂停中/不存在任务的重复调用语义明确并有测试；Web 按钮可用；重启 serve 不保留 paused（M27 持久化）。
- **M12 守护进程做种**（3–5 天，2027-01-01 已完成）
  - 范围：`btd serve` 新增 BT 监听端口 `--listen-port`（默认 6881，`0` 随机；与 HTTP 的 `--port` 区分）与 `--no-seed`（可选关闭完成后做种，默认做种）；单端口共享监听，握手读出 `info_hash` 后路由到对应 torrent 的入站队列（engine 提供注入入站连接的接口，不再自己 bind）；完成任务保持做种（`--no-seed` 时为 `done` 并关闭入站）；`state` 增加 `seeding`；上传字节/`up_bps` 进 DTO；Web 展示。
  - 验收：rqbit 从 `btd serve` 完整下载且哈希一致（ignored 互通测试）；未知 info_hash 立即关闭；多 torrent 共享端口互不干扰；删除/暂停时释放路由；`--no-seed` 完成后进入 `done` 且不再做种。
- **M13 文件选择、优先级与顺序下载**（4–6 天，2027-01-01 已完成）
  - 范围：按文件选择（下载/跳过）与优先级（高/正常/跳过）贯穿 metainfo/engine/picker/storage（跳过的文件不请求、不写盘；跨文件 piece 的边界规则在任务单定义）；`--sequential` 顺序下载；API 更新文件选择、Web 文件勾选；续传重校验只覆盖选中文件。
  - 验收：只写选中文件且跨文件 piece 哈希通过；优先级影响 picker 顺序的单测；顺序下载按 piece index 推进；Web 勾选生效；rqbit 互通不回归。
- **M14 限速**（2–3 天，2027-01-01 已完成）
  - 范围：令牌桶限速（全局 + 每 torrent × 上行/下行），出站 peer 下载与入站上传统一计费；CLI `--max-down`/`--max-up`、API 动态修改、Web 设置。
  - 验收：本地吞吐在目标容差内（±15%）；做种上传同样受限；动态调整即时生效；不限速时无回归。
- **M15 队列与并发上限**（2–3 天，2027-01-01 已完成）
  - 范围：Session 级最大同时下载/做种数（`--max-active-downloads`/`--max-active-seeds`），超出进入 `queued`；任务完成/暂停/删除后自动提升下一个；API/Web 可调；与 `paused` 交互明确定义。
  - 验收：N+1 个任务时第 N+1 个 `queued`，释放后自动开始；并发上限单测；重启不保留（M27 持久化）。
- **M16 多 tracker tier（BEP 12）**（2–3 天，2027-01-01 已完成）
  - 范围：`Metainfo` 保留 `announce-list` tier 结构；层内随机/轮换、层间顺序尝试、失败切换、每 tracker 独立退避与 interval；`--tracker` 追加 tracker。
  - 验收：mock tracker 多 tier 测试（首层全失败切次层、层内轮换、退避恢复）；单 tracker 行为不回归。
- **M17 断点缓存（fastresume）**（2–3 天，2027-01-01 已完成）
  - 范围：校验通过后原子写缓存（以 info_hash 为键：位图 + 每文件 size/mtime + piece 数）；启动时文件与缓存匹配则跳过全量 SHA-1 重校验；不匹配/损坏/版本变化回退重校验；与 M13 文件选择兼容；状态目录位置在 M27 统一。
  - 验收：重启跳过重校验直接续传；改动/截断/替换文件能检测并重校验；缓存损坏不 panic。

#### v0.7 网络互通（M18–M22，约 13–20 天）

- **M18 IPv6 与通告地址**（3–4 天，2027-01-01 已完成）
  - 范围：双栈监听（策略在任务单定）、出站拨号 IPv6（`peers6`、DHT/手动地址）、`--ipv4-only`；`--announce-ip`/`--announce-port`；DHT 通告地址不再写死 `127.0.0.1`；DHT IPv6（BEP 32）在本里程碑或其后单独确认。
  - 验收：IPv6 回环的下载/做种/mock tracker 测试；`--ipv4-only` 不拨 IPv6；rqbit 互通不回归；纯 IPv4 环境行为不变。
- **M19 Fast 扩展（BEP 6）**（2–3 天，2027-01-01 已完成）
  - 范围：握手保留位、have all/have none、suggest/allow deny/reject；reject 后重新排队且避免死循环；兼容现有 bitfield/have 流。
  - 验收：mock 对端协议单测；reject 不丢任务、无无限重试；rqbit 互通不回归。
- **M20 LSD 与端口映射**（3–5 天，2027-01-01 已完成）
  - 范围：LSD（BEP 14）与 UPnP/NAT-PMP 端口映射（获取、续期、释放），均可开关；映射失败不影响下载。
  - 验收：本机/回环 mock 测试（LSD 收发、NAT 报文与续期）；关闭开关零副作用。
- **M21 web seed（BEP 19）**（3–5 天，2027-01-01 已完成）
  - 范围：解析 `url-list`；HTTP(S) Range 下载（并发上限、重试/降权）与 peer 下载共享 picker，遵守「SHA-1 通过才写盘/标记/广播」不变量；同一 piece 不重复下载。
  - 验收：本地 HTTP mock 源单独与混合下载；源错误/慢速/截断时回退；rqbit 互通不回归。
- **M22 SOCKS5 代理**（2–3 天，2027-01-02 已完成）
  - 范围：出站 TCP（peer、HTTP(S) tracker）经 SOCKS5；DHT UDP 是否经 SOCKS5 UDP ASSOCIATE 由任务单定；`--socks5`（含可选认证）。
  - 验收：本地 mock SOCKS5 测试；未启用时路径不变；错误信息清晰。

#### v0.8 现代协议与性能（M23–M26，约 17–27 天）

- **M23 BEP 52 v2/hybrid**（5–8 天，2027-01-02 已完成）
  - 范围：v2 `.torrent`（`meta version 2`、file tree、merkle piece layers）与 hybrid 解析；v2 info_hash 与 magnet `btmh`；SHA-256 校验与存储偏移；hybrid 走 v1 层或双栈由任务单定；DHT v2（截断 info_hash）可选。
  - 验收：fixturegen 扩展生成 v2/hybrid 夹具；v2 与 hybrid 下载完成；错误 merkle 被拒；magnet v2 下载；与支持 v2 的对端互通（如有）。
- **M24 MSE 加密**（3–5 天，2027-01-02 已完成）
  - 范围：PE 握手与 RC4 流加密；出站策略（禁用/尽力/强制）、入站同时接受明文与加密；握手失败回退明文。
  - 验收：mock 对端加密/明文双通；策略开关测试；明文互通不回归。
- **M25 uTP（BEP 29）**（5–8 天，2027-01-02 已完成）
  - 范围：UDP 传输（状态机、重传/超时、LEDBAT 拥塞控制）与 TCP 并存；端口复用策略在任务单定。开工前先评估并给出裁剪方案（可后置到 v1.0 之后）。
  - 验收：本地回环 uTP 下载；丢包/乱序 mock 测试；TCP 路径不回归。
- **M26 性能与磁盘 I/O**（4–6 天，2027-01-02 已完成）
  - 范围：磁盘缓存/批处理读写、SHA-1 移出主循环并在 blocking 线程池、消息解析减拷贝；criterion 基准（dev 依赖写入任务单）；大种/高并发/长时压测。
  - 验收：基准对比 v0.5 有记录；§3.3 内存上界不变；soak 无泄漏/无增长；无行为回归。

#### v0.9 持久化、体验与安全（M27–M31，约 14–23 天）

- **M27 配置与会话持久化**（3–5 天，2027-01-02 已完成）
  - 范围：daemon 状态目录（torrent 列表、文件选择、限速、暂停/排队状态、fastresume 缓存）；可选 TOML 配置文件（新增 `toml` 依赖；优先级 CLI > 配置文件 > 默认，无配置文件行为不变）；启动恢复任务列表与状态；原子写保证崩溃一致性。
  - 验收：强杀后重启恢复列表/选择并跳过已校验 piece 的重校验；配置非法值报错清晰；无状态目录时行为与 v0.5 等价。
- **M28 Web UI 完善**（4–6 天，2027-01-02 已完成）
  - 范围：文件选择与优先级、排序/搜索、暂停/恢复/限速/设置页、详情 peer/tracker 列表、深色主题、i18n（至少中/英）、可访问性；Playwright E2E（npm dev 依赖，CI 增加 e2e job 或本地跑）；按用户要求对齐 qBittorrent Web UI 功能形态并放开 UI 组件库/状态管理库约束（naive-ui + pinia，见 §6 M28 任务单）。
  - 验收：`vue-tsc --noEmit`、build、E2E 全绿；1 Hz 更新与断线重连不回归。
- **M29 远程访问与鉴权**（2–4 天，2027-01-02 已完成）
  - 范围：显式 `--bind` 才允许非 loopback（默认仍 `127.0.0.1`）；API token 鉴权（含 SSE 与静态资源）；Origin/CSRF 与请求限流；安全文档（推荐反向代理 TLS）。
  - 验收：默认行为不变；开启鉴权后无 token 返回 401（含 SSE）；鉴权与 Origin 测试；文档安全须知。
- **M30 安全加固与 fuzz**（3–5 天，2027-01-02 已完成）
  - 范围：cargo-fuzz 目标（bencode/metainfo/magnet/message/dht/pex/ut_metadata）；威胁用例（路径穿越/symlink/磁盘耗尽/超大分配/慢速攻击/连接泛洪/重复块与恶意 bitfield）；`cargo audit` 进 CI；资源上限审计文档。
  - 验收：fuzz 目标可跑（CI 定时或 smoke）；威胁用例全绿且不 panic；audit 无未处理告警。
- **M31 CLI 完善与诊断**（2–3 天，2027-01-02 已完成）
  - 范围：`--json` 覆盖全部子命令；`btd doctor`（环境/端口/网络诊断）；进度输出统一；汇总 `download` 新参数（限速、选择、顺序、ipv4-only、socks5）。
  - 验收：CLI 快照测试更新；退出码约定（§4 第 9 条）保持；`--json` 时 stdout 仅 JSON。

#### v1.0 稳定与发布（M32–M35，约 8–13 天）

- **M32 API 与输出稳定**（1–2 天，2027-01-02 已完成）
  - 范围：`/api/v1` 定稿（DTO/SSE schema、错误码表、版本化与弃用策略）；CLI 人类可读输出与 JSON 稳定承诺。
  - 验收：契约测试（schema 快照）；文档与实现一致。
- **M33 发布工程**（2–3 天，2027-01-02 已完成）
  - 范围：GitHub Releases 预编译产物（Linux/Windows，Windows 单 exe 内嵌 `web/dist`）+ SHA256 校验；tag 触发 CI 构建；CHANGELOG 与 SemVer；安装说明；Docker 镜像可选。
  - 验收：打 tag 产出可下载可运行；按文档从干净环境可安装运行。
- **M34 互操作矩阵与压测**（3–5 天，2027-01-02 已完成）
  - 范围：rqbit/Transmission/qBittorrent/Deluge 互操作测试（可离线部分自动化，其余手动清单）；公网 tracker/magnet/DHT 手动验收清单（不进 CI）；24h soak 与性能基准记录进 docs。
  - 验收：矩阵记录（通过项/已知限制）；离线互操作测试全绿。
- **M35 文档**（2–3 天，2027-01-02 已完成）
  - 范围：README 重写、用户手册（CLI/API/Web）、协议支持矩阵（BEP 列表与已知限制）、架构与贡献指南、第三方依赖与许可证声明。
  - 验收：覆盖全部公开接口与参数且与实现一致。

### 9.3 优先级与裁剪

- **P0 v0.6**：日常可用闭环；完成后即为「功能完整的客户端」。
- **P1 v0.7**：公网/局域网互通与现代种源。
- **P2 v0.8**：现代协议与性能；M24（MSE）、M25（uTP）风险最高，评估后可裁剪或后置。
- **P3 v0.9–v1.0**：产品化、持久化与发布。
- 任何里程碑开工前若工作量超估算，先拆分/调整再动手；不得违反 §3.4 不变量。

### 9.4 原决策的变更与保留

- §0「至少到 v0.5 不做」的 pause/resume、限速、UPnP/NAT-PMP、v2/hybrid、MSE、uTP、web seed、远程访问：在 v0.6–v0.9 依次纳入。
- §1「配置：CLI 参数为主；无配置文件」→ M27 引入可选配置文件，CLI 优先级最高，无配置文件时行为不变。
- §1「API 只监听 127.0.0.1」→ M29 提供显式 `--bind` 与鉴权，默认仍只绑 loopback。
- 仍不做：桌面端（Tauri/Electron）、移动端、多用户/账号体系、插件系统、图标库。
- 2027-01-02（M28，按用户要求）：放开前端「不引 UI 组件库与状态管理库」约束，选用 naive-ui + pinia。

总估算约 70–110 天（口径同 §2，仅作相对参考）。
