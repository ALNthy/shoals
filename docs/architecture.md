# 架构与贡献指南

> 对应 `docs/plan.md` §6 M35 任务单。需求规范以 [`plan.md`](plan.md) 为准；本文说明代码结构、关键不变量、测试体系与开发流程。

## 1. 仓库结构

```text
crates/btd-core/       协议与引擎库（#![forbid(unsafe_code)]，thiserror 错误枚举，不 panic）
  src/                 见 §2 模块表；tests/ 为集成测试（fuzz_smoke.rs、threat_cases.rs）
  benches/              criterion 基准（core.rs、io.rs；harness = false）
crates/btd/             CLI 与守护进程（anyhow 错误）
  src/                  main.rs（CLI 子命令与输出）、serve.rs（HTTP API/SSE/静态托管/鉴权/限流）、
                        config.rs（TOML 配置）、state.rs（状态目录持久化）
  build.rs              构建时生成嵌入资源表（web/dist）
  tests/                cli.rs（CLI 集成/快照）、rqbit_interop.rs（ignored 离线互通）、
                        （serve 的单测在 src/serve.rs 的 tests 模块）
crates/fixturegen/      测试夹具生成器（不随发布分发）
web/                    Vue 3 + Vite + TypeScript + naive-ui + pinia
  src/                  api.ts、main.ts、App.vue、theme.ts、format.ts、i18n/、stores/、components/
  e2e/                  Playwright 用例与 fixtures（启动真实 btd serve）
fuzz/                   独立 cargo-fuzz crate（不加入主 workspace）：7 个解析器目标
scripts/                release-package.sh（本地/CI 发布打包）、soak-24h.sh（浸泡测试）
docs/                   plan、api、user-guide、protocols、architecture、security、interop、
                        benchmarks、licenses
fixtures/               测试夹具（.torrent 等）
```

## 2. `btd-core` 模块

| 模块 | 职责 |
|---|---|
| `lib.rs` | 公共常量（超时、大小上限 `MAX_TORRENT_SIZE`/`MAX_MESSAGE_SIZE`/`MAX_BENCODE_DEPTH`/`MAX_PIECE_LENGTH`）、模块导出 |
| `error.rs` | 库级错误 |
| `bencode.rs` | bencode 解析（带字节偏移的错误、深度上限、不预分配巨量、`parse_prefix`）；`Node` 编码 |
| `metainfo.rs` | `.torrent` 解析与校验（v1/`info`、v2/hybrid、`piece layers`、路径规则与 Windows 保留名、`FilePriority`） |
| `v2.rs` | BEP 52 Merkle 树/piece 层/文件树校验辅助 |
| `storage.rs` | 输出文件布局、预创建、按全局偏移批量读写（`write_pieces`/`read_piece`/`read_piece_cached`）、批量校验（`verify_pieces`）、读缓存、symlink 拒绝 |
| `piece.rs` | `PieceManager`：piece 状态、单一所有权与租约、请求调度（rarest-first/顺序/优先级）、两阶段校验（`verifying` 计入活跃配额）、重复/越界块忽略 |
| `rate.rs` | 令牌桶限速（`RateLimiter`、`RateLimitHandles`） |
| `peer/handshake.rs` | BT 握手编解码与扩展位判断 |
| `peer/message.rs` | 消息帧编解码（`Message`、`MessageReader` 持久缓冲、`read_message`/`write_message`、单分配编码） |
| `peer/bitfield.rs` | 位图（长度校验、计数、区间格式化） |
| `peer/conn.rs` | 单连接任务：握手/MSE 协商、消息循环、块请求、`probe` 探测、uTP 抽象 |
| `peer/manager.rs` | 候选 peer 管理、连接调度（`MAX_CONCURRENT_PEERS`）、退避与评分、PEX 接收 |
| `peer/stats.rs` | 活跃 peer 注册表（`PeerRegistry`/`PeerHandle` RAII、连接方向/传输/加密与字节统计） |
| `engine.rs` | `TorrentEngine`：actor 循环、piece actor（异步校验 + 批写）、出/入站任务、tracker/DHT/PEX/LSD/端口映射/web seed 协调、`EngineConfig`、`DownloadStats`、事件广播、恢复与 fastresume |
| `tracker.rs` | HTTP(S) tracker announce（紧凑/列表解析、层级与退避）、HTTP 客户端构建（代理支持） |
| `udp_tracker.rs` | BEP 15 UDP tracker（connect/announce、重试） |
| `dht.rs` | BEP 5 DHT：KRPC 编解码、路由表、peer store、token、`spawn_dht`（常驻节点）、`lookup_peers`（一次性并行迭代查找） |
| `magnet.rs` | magnet 解析（`btih`/`btmh`/`tr`/`dn`）、BEP 10 扩展握手、`ut_metadata` 消息与组装、`resolve_metadata`（tracker/extra/DHT 候选、并发拉取） |
| `pex.rs` | BEP 11 `ut_pex` 编解码与解析上限 |
| `lsd.rs` | BEP 14 本地服务发现（组播 NOTIFY/BT-SEARCH） |
| `portmap.rs` | NAT-PMP 与 UPnP IGD 端口映射 |
| `webseed.rs` | BEP 19 HTTP(S) Range 下载源 |
| `socks5.rs` | SOCKS5 代理（RFC 1928/1929） |
| `mse.rs` | MSE/PE 握手（RC4 流、DH、`req2`/`req1`）与 `EncryptionPolicy` |
| `utp.rs` | BEP 29 uTP 端点/流（LEDBAT、重传、SACK、重组） |
| `resume.rs` | fastresume 缓存（文件快照 + 已拥有位图） |

## 3. `btd` 与 `web` 模块

- `btd/src/main.rs`：clap 子命令（`info`/`peers`/`probe`/`download`/`doctor`/`serve`）、人类可读与 `--json` 输出、会话级 runtime 驱动引擎；`serve.rs`：`Session` actor（torrent 条目、队列/限速、状态持久化恢复）、`TorrentHandle` 原子状态与详情、REST 处理器、SSE 事件（`snapshot`/`transfer` + 即时事件）、静态资源（文件系统或嵌入）、M29 安全中间件（`cache_headers` → `rate_limit` → `host_origin` → `auth`）、`InboundRouter`/`dispatch_inbound`（共享 BT 监听与 MSE 路由）、`InboundLimiter`。
- `web/src`：`api.ts`（REST/SSE 客户端与类型、令牌初始化）、`stores/{torrents,session,ui}.ts`（Pinia：列表/传输统计/详情/SSE 连接与重连回退、会话与设置、主题/语言）、`components/`（AppShell、SideBar、TopBar、TransferSummary、TorrentTable、DetailDrawer、SettingsModal、DeleteModal、AddTorrentModal、TabsBar、Icon）、`i18n/`（zh/en）、`theme.ts` + `style.css`（「海雾浅滩」深浅主题 token）。

## 4. 关键不变量

1. **SHA-1/SHA-256 校验通过才写盘/标记/广播**：块先进入组装与校验（`verifying`），哈希通过后才写盘、标记拥有并广播 `have`/`completed`；错误数据丢弃并计分。
2. **单一所有权与租约**：piece 在 `PieceManager` 中由单一任务持有（租约超时可回收），避免重复下载与并发写同一 piece。
3. **内存上界**：同时在组装/校验/待写盘的 piece ≤ `MAX_ACTIVE_PIECES`（4）；每 peer 在途块 ≤ `pipeline_depth`（默认 8，最大 16）；读缓存 8 MiB/Storage；消息帧 ≤ 1 MiB；详见 [`security.md`](security.md)。
4. **不可信输入不 panic**：库代码对网络/文件输入不使用 `unwrap`/`expect`，解析错误带位置/原因，资源上限见 `security.md`。
5. **Windows 路径安全**：torrent 内路径必须为安全相对路径（拒绝 `..`/绝对/分隔符/保留设备名/NUL 等），输出写入前逐级拒绝符号链接组件。
6. **状态持久化原子写**：状态目录文件使用临时文件 + rename；非法/损坏条目跳过并记日志，不阻塞启动。

## 5. 并发模型

- CLI `download` 在单线程 tokio runtime 上驱动 `TorrentEngine::run`；后台任务用 `CancellationToken` 取消（Ctrl-C 触发）。
- 引擎由多个 tokio 任务组成：主 actor（事件/命令 `select!`）、piece actor（校验与批写：`spawn_blocking` 校验 + 最多 4 piece 或 2 ms 批写）、每 peer 连接任务（出站拨号/入站队列）、tracker/DHT/PEX/LSD/端口映射/web seed 任务；通过 `broadcast`/`mpsc` 通道交互，块数据通过共享组装缓冲交接。
- `btd serve`：`Session` actor 串行处理命令（Add/Remove/Pause/Resume/Detail/List/Transfer/Patch/Persist/Shutdown），`TorrentHandle` 用原子量暴露摘要/进度给 HTTP 处理器与 SSE ticker；共享 BT 监听为每个 torrent 建立有界入站队列（`INBOUND_BACKLOG = 64`），全局并发入站上限 256。
- 限速：全局与每 torrent 的 `RateLimiter` 桶通过 `Arc` 与引擎共享，动态改速率立即生效。

## 6. 测试与工具

| 层级 | 位置 | 运行 |
|---|---|---|
| 单元测试 | 各模块 `#[cfg(test)]`（`cargo test --workspace`，离线） | 每次提交 / CI |
| 集成/威胁/契约测试 | `btd-core/tests/{fuzz_smoke,threat_cases}.rs`；`btd` 的 `serve::tests`（含契约测试）与 `tests/cli.rs`（快照/退出码） | 每次提交 / CI |
| 前端 E2E | `web/e2e`（Playwright 启真实 `btd serve`，离线） | `npm run e2e` / CI `e2e` job |
| 互通 | `btd/tests/rqbit_interop.rs`（`#[ignore]`，需本机 rqbit） | 手动/发布前 |
| soak / 基准 | `engine.rs` 的 `#[ignore]` soak（`BTD_SOAK_SECONDS`、`scripts/soak-24h.sh`）；`cargo bench -p btd-core --bench core|io` | 手动/发布前 |
| fuzz | `fuzz/` 7 目标（CI `fuzz` job：schedule/workflow_dispatch，nightly + cargo-fuzz）；`fuzz_smoke` 每次 `cargo test` 运行 | CI 定时 + 本地 smoke |
| 依赖审计 | CI `audit` job（`rustsec/audit-check`）；本地 `cargo audit` | CI |

## 7. 贡献指南

- **规范来源**：任何功能/行为修改先查 `docs/plan.md`；新需求先写任务单（歧义点裁决、依赖、模块、测试、已知限制、验收命令）到 §6 再实现；一次只交一个里程碑，一个里程碑一个提交。
- **依赖**：不引 BT 库/bencode 库；新增依赖须写入任务单；前端允许 naive-ui/pinia，图标用内联 SVG；`#![forbid(unsafe_code)]` 与 `edition 2024`、提交 `Cargo.lock`。
- **测试**：先写测试再实现；不删除、跳过或弱化测试；测试禁公网（网络/互通测试用 `#[ignore]` 或环境变量开关；端口用 0；本地 mock）。修改 API/CLI 输出时同步更新 `docs/api.md`（契约测试会检查字段/错误码/事件/子命令/CLI JSON 字段；新增 CLI 参数时更新 `docs/user-guide.md`）与快照测试。
- **注释与文档**：注释用中文；模块、公共类型与公共函数写文档注释（职责/参数/返回/错误/边界与对应 plan 条目）；协议细节、关键不变量与并发逻辑注明「为什么」；注释随代码同步更新。
- **提交信息**：Conventional Commits，中文摘要（`<type>(<scope>): <中文摘要>`；type：`feat`/`fix`/`docs`/`test`/`refactor`/`perf`/`chore`/`ci`；scope：里程碑 `mNN` 或模块名）；标题空行后列正文要点；破坏性变更加 `!` 并在正文写 `BREAKING CHANGE:`。
- **格式化与检查**：`cargo fmt --all --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test --workspace`、`cd web && npm run typecheck && npm run build && npm run e2e`；发布前运行 ignored rqbit（`cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1`）、soak 与基准。
- **新解析器清单**：在对应模块实现带偏移/原因的错误与上限 → 单元/威胁测试 → 加入 `fuzz/fuzz_targets/` 与 `fuzz_smoke.rs` → 更新 `docs/security.md` 资源上限表与 `docs/protocols.md`。
- **调试**：`btd -v` / `RUST_LOG` 过滤；`btd doctor`；`docs/benchmarks.md` 基准对比；DHT/magnet 有 debug 日志（`DHT 一次性查找结束` 等）。
