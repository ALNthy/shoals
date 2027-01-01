# BT 下载器 · 实施计划

> 状态：定稿（2027-01-01）。后续所有实现（人工或 AI）以本文件为准。
> 规范有歧义时：先列问题，不要自行假设。
> 变更记录：2027-01-01 初版（M0–M3 详细任务单；M4+ 先列验收标准）；2027-01-01 项目名定为 shoals（同步目录树根名）；2027-01-01 v0.5 验收：M0–M10 全部实现并通过验收（fmt/clippy/test/前端类型检查与构建/rqbit 互通 6 项）。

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
| 前端 | Vue 3 + Vite + TypeScript；不引 UI 组件库 |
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

> 实现状态（2027-01-01）：M0–M10 已全部实现并通过 v0.5 验收（`cargo fmt --all --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test --workspace`、`web` 的 `vue-tsc --noEmit` + `npm run build`、ignored 的 rqbit 互通测试 6 项全部通过）；v0.5 之后的范围见 §8 Backlog。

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

- 启动：`btd serve --port 3030 --out <dir>`，默认只绑 `127.0.0.1`；同时托管 `web/dist`。
- 端点（`/api/v1`）：

| 方法与路径 | 作用 |
|---|---|
| `GET /api/v1/session` | 版本、默认下载目录等只读信息 |
| `GET /api/v1/torrents` | torrent 摘要列表 |
| `POST /api/v1/torrents` | 添加：multipart 上传 `.torrent`（≤ 10 MiB） |
| `GET /api/v1/torrents/{id}` | 详情：状态、进度、速率、文件、peer 数、错误 |
| `DELETE /api/v1/torrents/{id}?delete_files=false` | 移除，可选删文件 |
| `GET /api/v1/events` | SSE 事件流 |

- 不提供 pause/resume（v0.3 之后再加；未实现前相关路径返回 404/501）。
- 事件：1 Hz `snapshot`（全部摘要）+ 状态变化即时事件（added/completed/error/removed）；断线重连；失败回退轮询。
- DTO 摘要：`{id: u64, name, info_hash(hex), state, total_bytes, downloaded_bytes, progress, down_bps, up_bps, peers, error}`；`state`：`queued | downloading | verifying | done | error`（`seeding` 到 M8 再加）。详情另含 `files[{path, length}]`。
- 并发：`Session` 持有 `HashMap<u64, Arc<TorrentHandle>>`；API 处理经 mpsc 发命令给 Session；SSE 用 `broadcast`；快照用原子计数。Ctrl-C 统一取消。
- 安全：只绑 loopback；校验 `Host`/`Origin`（防 DNS rebinding）；上传大小上限；错误统一 JSON `{code, message}`；静态资源用 `ServeDir`。
- 测试：处理器用 `tower::ServiceExt::oneshot` 或随机端口真实服务；不使用固定端口。

### 3.6 Web 前端（M7）

- 页面：列表页（名称、进度条、速度、状态、错误；添加按钮 + 拖拽 `.torrent`；删除确认）；详情页（进度、速率、peer 数、文件列表）；空/加载/断线重试状态。
- 数据：`fetch` 封装；SSE 订阅（重连 + 指数退避）；1 Hz 快照重渲染，不引状态库。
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

## 7. 主要风险

- `info_hash` 取错字节 → M1 固定向量 + 独立实现交叉核对。
- 协议细节（bitfield 位序、末块、16 KiB 上限、消息帧）→ 每点单测 + rqbit 互通。
- 多 peer 并发复杂度 → PieceManager 单一所有权 + 租约；顺序 picker 先跑通。
- 公网 tracker 不可控（HTTPS、拒未知客户端）→ 本地 mock + rqbit + `--peer`。
- 端口冲突：rqbit 默认 3030 与 `btd serve` 默认相同 → 测试错开端口。
- Windows 细节（路径、句柄、TLS）→ §3.7 + 双平台 CI。
- 估算最易低估：M5、M10。

## 8. Backlog（v0.3 之后按需）

- pause/resume、限速、多 tracker 层级策略（BEP 12 tier 语义）、IPv6 开关、`--ipv4-only` 等选项。
- v2/hybrid（BEP 52）、Fast 扩展（BEP 6）、MSE、uTP、web seed（BEP 19）。
- 远程访问与鉴权、多用户、配置持久化、断点缓存优化。
- 前端：状态管理、组件库、E2E（Playwright）、i18n。
- 打包发布：Windows 单 exe + 内嵌 dist、Linux 发布包。