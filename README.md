# shoals — BitTorrent 下载器

项目名 **shoals**：从零实现的 BitTorrent 下载器，命令行二进制为 `btd`。当前版本 **1.0.0**（见 [CHANGELOG.md](CHANGELOG.md)）；需求规范与全部里程碑 M0–M35 的完成记录见 [docs/plan.md](docs/plan.md)。

- **协议**：BitTorrent v1 与 BEP 52 v2/hybrid；HTTP(S) 与 UDP tracker；DHT（BEP 5）；PEX、LSD、NAT-PMP/UPnP 端口映射；Fast 扩展；web seed（HTTP(S) Range）；magnet（BEP 9/10 `ut_metadata`，v1 `btih` 与 v2 `btmh`）；MSE/PE（RC4）；uTP（BEP 29）；SOCKS5 代理；IPv6 — 详见 [docs/protocols.md](docs/protocols.md)
- **守护进程与 API**：`btd serve` 提供 REST `/api/v1`、SSE 与 Web UI；状态目录持久化与重启恢复；TOML 配置；远程访问令牌鉴权、Host/Origin 校验与每 IP 限流 — 详见 [docs/api.md](docs/api.md) 与 [docs/user-guide.md](docs/user-guide.md)
- **Web UI**：Vue 3 + naive-ui + pinia（「海雾浅滩」深浅主题、传输总览、状态筛选/搜索/排序/多选、详情抽屉文件优先级/Peers/Trackers/限速、设置、中/英 i18n、磁力/种子链接添加对话框、Playwright E2E）
- **CLI**：`info`、`peers`、`probe`、`download`（多 peer/多文件/续传/做种/magnet/`--skip`/`--high`/`--json`）、`doctor`（环境/端口/网络诊断）、`serve`
- **工程**：`#![forbid(unsafe_code)]`、Rust edition 2024（stable ≥ 1.85）、测试禁公网、单文件发布（内嵌 Web UI）、安全文档与 fuzz/审计

## 快速开始

```bash
# 下载（支持 .torrent 或 magnet）
btd download <torrent|magnet> --out ./downloads

# 启动守护进程与 Web UI（默认只监听 127.0.0.1:3030，DHT 默认启用）
btd serve --out ./downloads
# 浏览器打开 http://127.0.0.1:3030/ → 「添加 Torrent」上传文件或粘贴 magnet / .torrent 链接

# 诊断（环境/端口/DHT 可达性）
btd doctor
```

全部子命令与参数、TOML 配置、Web UI 说明见 **[docs/user-guide.md](docs/user-guide.md)**；API 参考见 **[docs/api.md](docs/api.md)**。

## 文档

| 文档 | 内容 |
|---|---|
| [docs/user-guide.md](docs/user-guide.md) | 用户手册：CLI 全部子命令与参数、TOML 配置、状态目录、Web UI 指南、诊断与排错 |
| [docs/api.md](docs/api.md) | `/api/v1` 端点/DTO/SSE/错误码、版本化与弃用策略、CLI 输出与 JSON 契约 |
| [docs/protocols.md](docs/protocols.md) | 协议支持矩阵（BEP 列表、部分实现与不支持项） |
| [docs/architecture.md](docs/architecture.md) | 架构、模块职责、关键不变量、并发模型、测试体系与贡献指南 |
| [docs/security.md](docs/security.md) | 威胁模型、资源上限清单、威胁用例与 fuzz、依赖审计、剩余风险 |
| [docs/interop.md](docs/interop.md) | 互操作矩阵（rqbit 自动化 + Transmission/qBittorrent/Deluge 手动清单）、公网验收清单、soak 说明 |
| [docs/benchmarks.md](docs/benchmarks.md) | 性能基准（M26 v0.5 对比与 M34 v1.0 复测）与 soak 记录 |
| [docs/licenses.md](docs/licenses.md) | 项目许可与第三方依赖/许可证声明 |
| [docs/plan.md](docs/plan.md) | 唯一需求规范：路线图、里程碑任务单、实现状态与已知限制 |
| [CHANGELOG.md](CHANGELOG.md) | 版本更新记录（Keep a Changelog / SemVer） |

## 仓库结构

- `crates/btd-core`：协议与引擎库（bencode、metainfo、storage、piece、engine、peer、tracker、dht、magnet、pex、lsd、portmap、webseed、socks5、mse、utp、resume 等）
- `crates/btd`：命令行 `btd` 与本地守护进程（`serve.rs`、`config.rs`、`state.rs`、`build.rs` 嵌入静态资源）
- `crates/fixturegen`：测试夹具生成工具（开发辅助，不随发布分发）
- `web/`：Vite + Vue 3 + TypeScript + naive-ui + pinia 前端与 Playwright E2E
- `fuzz/`：cargo-fuzz 目标（独立 crate，不加入主 workspace）
- `scripts/`：`release-package.sh`（发布打包）、`soak-24h.sh`（浸泡测试）
- `docs/`、`fixtures/`：文档与测试夹具

## 环境要求

- Rust stable ≥ 1.85（`rust-toolchain.toml` 指定 stable 通道与 rustfmt、clippy 组件）
- 前端：Node.js（Vite 8 要求 ≥ 20.19 / 22.12）与 npm

## 构建与测试

```bash
cargo build --workspace
cargo test --workspace
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
```

补充命令：

```bash
# 前端类型检查、构建与 E2E（Playwright Chromium，离线；E2E 用例启动真实 btd serve）
cd web && npm ci && npm run typecheck && npm run build && npx playwright install chromium && npm run e2e

# 与 rqbit 互通（ignored，需本机 rqbit：PATH 或 RQBIT_BIN）
cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1

# 短时 soak / 24h soak（release；BTD_SOAK_SECONDS 控制循环时长）
BTD_SOAK_SECONDS=30 cargo test -p btd-core --release --lib -- --ignored soak --nocapture --test-threads=1
bash scripts/soak-24h.sh

# 基准
cargo bench -p btd-core --bench core
cargo bench -p btd-core --bench io
```

开发辅助：`cargo run -p fixturegen -- <子命令>`（生成 `.torrent` 夹具，`--help` 查看用法）；代码结构、不变量与贡献流程见 [docs/architecture.md](docs/architecture.md)。

## 安装与发布（M33）

> 互操作矩阵、手动验收清单（Transmission/qBittorrent/Deluge、公网 tracker/magnet/DHT）与压测记录见 [`docs/interop.md`](docs/interop.md)（M34）；性能基准与 soak 见 [`docs/benchmarks.md`](docs/benchmarks.md)。

### 下载预编译版本

GitHub Releases（<https://github.com/ALNthy/shoals/releases>，由推送 `v*` tag 触发 `.github/workflows/release.yml` 自动构建）提供：

- `shoals-<version>-x86_64-pc-windows-msvc.zip`：含单个 `btd.exe`（**内嵌 `web/dist`**，无需额外前端文件）与 `README.md`/`CHANGELOG.md`
- `shoals-<version>-x86_64-unknown-linux-gnu.tar.gz`：含 `btd`（同样内嵌 `web/dist`）与 `README.md`/`CHANGELOG.md`
- `SHA256SUMS.txt`：两平台产物的 SHA-256 校验和

校验并运行（当前版本 `1.0.0`，见 `Cargo.toml` 与 `CHANGELOG.md`）：

```bash
# Linux
sha256sum -c SHA256SUMS.txt
tar -xzf shoals-*-x86_64-unknown-linux-gnu.tar.gz -C shoals
./shoals/btd --help
./shoals/btd serve --out ./downloads            # 打开 http://127.0.0.1:3030/
```

```powershell
# Windows（PowerShell）
Get-FileHash .\shoals-*-x86_64-pc-windows-msvc.zip -Algorithm SHA256   # 与 SHA256SUMS.txt 对照
Expand-Archive .\shoals-*-x86_64-pc-windows-msvc.zip -DestinationPath .\shoals
.\shoals\btd.exe --help
.\shoals\btd.exe serve --out .\downloads          # 浏览器打开 http://127.0.0.1:3030/
```

- 静态资源优先级：`btd serve` 在**当前工作目录**存在 `web/dist/index.html` 时使用文件系统目录（开发模式），否则使用构建时嵌入的资源（发布单二进制）；两者都没有时静态路径返回 404（API 仍可用）。嵌入由 `crates/btd/build.rs` 在构建时扫描 `web/dist` 生成（`cargo:rerun-if-changed` 跟踪每个文件）。
- 从源码构建发布二进制：`cd web && npm ci && npm run build && cd .. && cargo build --release -p btd`（产物 `target/release/btd[.exe]`）。
- 本地 dry-run 打包：`bash scripts/release-package.sh`（先构建前端；`--skip-web` 跳过 npm 构建）→ 输出 `dist/shoals-<version>-<host>.{zip|tar.gz}` 与 `dist/SHA256SUMS.txt`（`cd dist && sha256sum -c SHA256SUMS.txt`）。
- 发布流程：更新 `Cargo.toml` 的 `version` 与 `CHANGELOG.md` → 提交 → `git tag v<version>` 并推送 tag → CI（`release.yml`）在两平台构建、打包、生成 `SHA256SUMS.txt` 并创建 GitHub Release。
- Docker 镜像未提供（可选；可用官方 Rust 镜像多阶段构建并复制 `btd` 二进制，无额外系统依赖）。

## 安全与远程访问（M29）

> 完整威胁模型、资源上限清单、威胁用例映射、fuzz 目标与依赖审计见 [`docs/security.md`](docs/security.md)（M30）。

```bash
# 默认：只绑 127.0.0.1，不鉴权（与旧版行为一致）
cargo run -p btd -- serve --out <dir>
# 远程访问示例：显式绑定非回环地址必须同时设置强随机令牌（如 openssl rand -hex 32 生成）
cargo run -p btd -- serve --out <dir> --bind 0.0.0.0 --token <强随机令牌>
# 只在本机监听、置于反向代理之后（推荐）：反向代理负责 TLS 与访问控制
cargo run -p btd -- serve --out <dir> --token <强随机令牌>
```

- **监听地址**：`--bind <IP>`（默认 `127.0.0.1`）；显式给出非回环地址（`0.0.0.0`、网卡 IP、IPv6 地址）才启用远程访问。**非回环绑定必须同时提供 `--token`（或配置文件中的 `token`），否则启动报错退出 1**。`--bind`/`--token` 也可写入 M27 配置文件（键 `bind`、`token`；优先级 CLI 显式 > 配置文件 > 默认）。
- **访问令牌**：设置 `--token <TOKEN>` 后，**全部 HTTP 请求**（`/api/v1/*`、SSE `/api/v1/events`、静态资源与 SPA 回退）都需要令牌；未设置时不鉴权（默认行为不变）。令牌只允许可见 ASCII 字符且不含空白、分号、逗号；日志不打印令牌明文。三种携带方式任一匹配（常量时间比较）：
  - `Authorization: Bearer <TOKEN>`（脚本/curl 首选，如 `curl -H "Authorization: Bearer <TOKEN>" http://host:3030/api/v1/session`）；
  - 查询参数 `?token=<TOKEN>`（SSE 必需；浏览器首次打开页面用 `http://<host>:<port>/?token=<TOKEN>`）；
  - Cookie `shoals_token=<TOKEN>`（浏览器带 `?token=` 打开 HTML 后由服务端下发 `Set-Cookie: shoals_token=...; Path=/; HttpOnly; SameSite=Strict`，后续 `/assets/*` 等静态子请求自动携带；前端同时把令牌存入 `localStorage`（`shoals.token`）并从地址栏移除 `token` 参数，之后 API 请求带 `Authorization: Bearer`、SSE 带 `?token=`）。
- **未授权响应**：`/api/*` 返回 401 JSON `{code:"unauthorized", message:...}` 并带 `WWW-Authenticate: Bearer`；静态资源/HTML 返回 401 纯文本（提示用 `/?token=<令牌>` 打开）。错误令牌同样 401。
- **Origin/CSRF**：回环绑定保持原有白名单（`Host`/`Origin` 只允许 `localhost`、`127.0.0.1`、`[::1]`，防 DNS rebinding）。非回环绑定允许任意合法 `Host`（支持绑定地址或反向代理域名访问；防 DNS rebinding 依赖访问令牌），若请求带 `Origin`，必须与请求 `Host` 同源（忽略大小写）或为本机回环页面，否则 403 `forbidden`。
- **请求限流**：按客户端 IP 的令牌桶，突发容量 120 个请求、持续补充速率 60 请求/秒（默认即启用，覆盖全部路由，先于 Host/Origin 与鉴权检查，也约束未授权请求与令牌暴力猜测）；超出返回 429 JSON `{code:"rate_limited"}` 与 `Retry-After: 1`。反向代理后所有客户端共享代理 IP 的桶；SSE 长连接只计建立请求。
- **TLS（强烈建议）**：`btd serve` 自身只提供明文 HTTP；直连时令牌与内容会明文传输。远程访问请置于反向代理（nginx/Caddy）之后并启用 HTTPS（例如 Caddy：`example.com { reverse_proxy 127.0.0.1:3030 { flush_interval -1 } }`；nginx 需对 `/api/v1/events` 关闭 `proxy_buffering` 并透传 `Authorization`/`Cookie`）。反代场景可让 `btd serve` 继续只监听 `127.0.0.1`（默认）并设置 `--token`（或由反代自行做访问控制与鉴权）。
- **注意**：`--token` 会出现在进程命令行参数中（可用配置文件 `token` 或反向代理避免；配置文件中的 token 以明文落盘，请限制权限）；令牌存 `localStorage` 与 HttpOnly Cookie 双通道，存在 XSS 可读风险；无多用户/角色/会话/登出/令牌轮换；Cookie 未设 `Secure`（TLS 由反向代理提供）；SSE 的 `?token=` 可能出现在反向代理访问日志中。

## 已知限制

> 面向使用者的摘要；完整语义与验收口径以 `docs/plan.md` §6 M11–M29 任务单的「已知限制」与 §9 路线图为准。

- **尚未实现（路线图）**：远程访问与鉴权、fuzz、发布产物等见 `docs/plan.md` §9。
- **守护进程与状态**：未传 `--state-dir` 时重启 `btd serve` 不保留任何状态（torrent 列表、文件选择、暂停/排队、限速、队列与全局设置均在内存中）；启用 `--state-dir` 时恢复列表/选择/暂停/完成标记/限速/队列上限（活动运行态由引擎重新推导，`queued` 按当前上限重新排队）；`btd serve` 未暴露 `--lsd`/`--portmap` 开关；暂停/删除等待任务结束最多 5s，tracker `stopped` 最长 20s 在后台收尾；暂停做种/恢复会重校验并再次广播 `completed`。
- **配置与会话持久化（M27）**：状态只在列出的变更点原子写（未列出的瞬时状态变化重启后由引擎重新推导）；恢复使用本次启动的 `--out`，改变输出目录会使 fastresume 文件快照不匹配并回退完整重校验；不保存 error 信息与瞬时统计；状态文件损坏/版本不符/含非法条目时记录 warn 并忽略或跳过（旧文件在下一次保存时被覆盖）；状态文件未知字段被忽略（配置文件未知键被拒绝）；配置文件 `encrypt` 大小写敏感；不提供默认状态目录/默认配置文件路径（必须显式指定）；`delete_files=false` 删除 torrent 只清理状态目录内的 `.torrent` 与 fastresume 而不触碰输出文件；未做多进程并发访问同一状态目录的加锁保护。
- **远程访问与鉴权（M29）**：仅单令牌（无多用户/角色/会话/登出/令牌轮换）；令牌经明文 HTTP 传输，远程访问必须配合反向代理 TLS；`--token` 出现在进程命令行参数中且配置文件中的 `token` 明文落盘（注意权限）；令牌存 `localStorage` 并下发 HttpOnly Cookie（可被 XSS 读取）；非回环模式放宽 Host 白名单，防 DNS rebinding 仅依赖令牌；Cookie 为 `SameSite=Strict` 不带 `Secure`；限流按客户端 IP（反向代理后共享代理 IP 桶）且 SSE 长连接只计建立请求；无 CORS 响应头、无 IP 白名单/自动封禁；SSE 的 `?token=` 可能出现在反向代理日志中。
- **网页添加 BT 链接（M28 适配）**：magnet 元数据获取先并发尝试 magnet 内 `tr` tracker（`http(s)://` 与 `udp://`）与额外 peer，全部失败或无候选时再经 DHT（启用时；serve 无 `--peer` 额外候选）；DHT 查找为并行迭代（每批最多 16 个节点、`request_timeout` 1 s、最多 64 个节点，发现首批 peer 后最多再等 1.5 s 或收满 16 个后 200 ms 即返回，最长 `dht_timeout` 20 s）；元数据拉取对候选 peer 并发进行（最多 16 个同时，单 peer 连接/握手 5 s、读请求 10 s）；公网大量候选 peer 不可达或在握手阶段关闭时返回最后一条失败原因。DHT 每任务独立随机 UDP 端口、仅 IPv4、仅支持 v1/`btih`（v2-only 磁力链接不使用 DHT）；DHT 默认启用但离线环境或公网 bootstrap 不可达时会等满 DHT 查找超时（20 s）后才报 `NoPeers`；`POST /torrents` 的链接请求同步等待后端解析/下载（magnet 最长 60 s、`.torrent` URL 最长 20 s，期间占用该 HTTP 请求）；magnet 的 tracker announce 与 DHT 查找不经 SOCKS5（与 CLI 一致，仅 HTTP `.torrent` 链接下载经代理）；`.torrent` URL 仅支持 `http(s)`、跟随最多 10 次重定向、不校验 `Content-Type`；v2/hybrid magnet 的既有约束（hybrid 仅给 `btmh` 需同时给 `btih` 等）沿用；链接输入上限 8192 字节。
- **文件选择/优先级/顺序**：跨文件边界 piece 会向 `Skip` 文件写入边界字节（纯 `Skip` 文件不创建）；`high` 优先级仅 core/API 可用（Web 只有 normal/skip 勾选，CLI 无文件选择参数）；`--sequential` 仅 `btd download`；选择变更会取消并重启任务，`error` 状态更新返回 409；serve 的 `progress` 以选中 piece 覆盖字节为分母，`total_bytes` 仍是整个 torrent 大小。
- **互操作矩阵与压测（M34）**：自动化互操作仅覆盖 rqbit（离线 ignored 9 项全部通过：v1 单/多文件双向、magnet、UDP tracker、PEX、`btd serve` 共享监听、hybrid v1 层）；Transmission/qBittorrent/Deluge 与公网 tracker/magnet/DHT 为手动清单（本环境未安装/公网出站受限，未验证项在 `docs/interop.md` 如实标注）；24h soak 需手动运行 `scripts/soak-24h.sh`（本次仅记录 30 s 短时 soak 与 v1.0 基准复测，见 `docs/benchmarks.md`）；纯 v2 与 MSE 与 rqbit 不互通（已知限制）。
- **发布工程（M33）**：发布二进制内嵌 `web/dist` 仅在构建时存在 `web/dist` 时生效（未构建前端时嵌入表为空，运行时回退文件系统 `web/dist` 或 404）；无代码签名、自动更新与安装包，仅提供 zip/tar.gz 与 `SHA256SUMS.txt`；Docker 镜像未提供；GitHub Release 由推送 `v*` tag 的 CI 生成（本地无推送时用 `scripts/release-package.sh` dry-run）；交叉编译产物取决于 CI runner 默认工具链（`x86_64-unknown-linux-gnu` 依赖系统 glibc）；发布包只含 `btd` 二进制与 README/CHANGELOG（不含 `fixturegen` 与源码）。
- **安全加固（M30）**：输出路径逐级拒绝符号链接组件（`StorageError::Symlink`；Windows 无创建符号链接权限时相应测试跳过）；`btd serve` 共享 BT 监听全局并发入站连接上限 256，serve→torrent 与 engine 自建监听的入站队列为有界 64（满时暂停 accept/投递），每 torrent 入站 peer 上限沿用 30；`fuzz/` 为独立 cargo-fuzz crate（7 个目标），本地 Windows 无 nightly/clang 不跑 libFuzzer，由 `cargo test -p btd-core --test fuzz_smoke` 等价覆盖，CI `fuzz` job 在每周定时与手动触发时各跑 60 s；`cargo audit` 在 CI `audit` job 运行（本地曾因无法访问 github.com 拉取 advisory-db 未能执行）；出站连接无进程级总上限、入站不按 IP 限速、BT/HTTP 泛洪防护依赖系统与反向代理、symlink 检查存在本地 TOCTOU 窗口（详见 `docs/security.md`）。
- **限速、队列与断点缓存**：限速单位为字节/秒（Web 用 KB/s 取整）；上传限速只作用于入站做种，协议控制帧与 magnet 元数据交换不计费，动态调整最多 50ms 生效；队列并发上限默认 0 = 不限；fastresume 无法检测「大小与 mtime 均未变化」的替换，缓存文件默认位于输出目录（启用 `--state-dir` 时统一到 `<state-dir>/fastresume/`，M27），每批写盘成功后额外一次小文件原子写（单 piece 批次等价每 piece 一次）；限速吞吐测试为真实计时 ±15%，极端负载下 CI 可能抖动。
- **web seed**：仅 `http://`/`https://` 源，不校验 `Content-Range`/ETag/If-Range；`200`（源忽略 Range）会读取完整响应体再切片；单任务在途块上限 4，所有源共享同一伪 peer 身份；源失败退避期间仍持有其 piece 租约，真实 peer 需等源被禁用或租约到期后接手。
- **SOCKS5 代理**：仅 TCP CONNECT（无 UDP ASSOCIATE/BIND），启用后 `udp://` tracker 被静默跳过；DHT 直连、不经代理（CLI 仅显式配置时启用，`btd serve` 默认启用）；LSD/端口映射/入站连接不代理；peer 目标不做本地域名解析；凭据仅支持 RFC 1929 1–255 字节；代理建连失败按普通连接失败重试（debug 日志）；`--socks5-password` 会出现在进程命令行中。
- **v2/hybrid（BEP 52）**：hybrid 走 v1 层（不实现 v2 升级握手/不加入 v2-only swarm；rqbit 9.1 不支持纯 v2，仅验证 hybrid v1 层互通；hybrid magnet 仅给 `btmh` 时会报错，需同时提供 `btih`）；peers/tracker（含 UDP）/DHT/LSD/serve 路由/CLI 与 API/断点缓存仍使用 20 字节截断 hash（CLI/API 显示 40 hex，不显示完整 64 位 v2 hash）；BEP 52 hash 消息仅实现最小子集：客户端只请求 `base layer = piece layer`、`proof layers = 0` 且按 ≤ 512 分块，入站做种连接只响应 piece 层、`proof layers = 0`、长度 2..=512 的请求（不支持叶子层、proof 哈希与按块验证），magnet v2 依赖对端支持该子集，单 piece 文件无需 hash request；`file tree` 非 UTF-8/不安全路径直接拒绝，只识别 BEP 47 `p` 属性（padding 不写盘、不进文件列表）；hybrid 的进度分母含 padding 字节；`btd serve` 无 v2 展示字段；未与 libtorrent 等第三方 v2 客户端实测。
- **MSE 加密**：仅支持 MSE/PE 的 RC4 模式（不支持 AES 等其它模式；RC4 为兼容 MSE 必需的弱流密码）；仅覆盖 peer TCP 与 magnet 元数据 peer，tracker/DHT/LSD/web seed/`btd probe`/`btd peers` 不加密；入站始终接受明文与 RC4，不能强制要求入站加密；`enabled` 的 MSE 失败回退会新建 TCP 重连（每次各受握手超时限制）；非法非明文握手头可能等到握手超时才关闭；768 位 DH 模幂为纯 Rust 定长实现且未做常数时间加固；未与真实 libtorrent 客户端联测；`--encrypt` 只影响出站。
- **uTP**：仅 IPv4（IPv6 仍走 TCP）；`btd serve` 共享监听未接入 uTP 且未暴露 `--utp`；magnet 元数据获取、`probe`、`peers`、tracker 仍走 TCP；启用 `--utp` 时对 TCP-only 对端需等待 uTP 连接超时（默认约 3s）后回退 TCP；SOCKS5 模式下禁用 uTP；uTP 与 DHT 各自使用独立 UDP 套接字（同端口会绑定失败）；固定 MTU 1200（超时后 150 不恢复）、无 Nagle/延迟 ACK、SACK 最多 512 包位、无 CUBIC/AES 扩展；可叠加 MSE 加密但未与真实第三方 uTP 客户端互通测试；未做 UDP 端口映射；收发缓冲各 1 MiB。
- **协议细节**：多 tracker tier 层内为顺序轮换（非随机洗牌），`--tracker` 每项为独立新层，周期阶段全部失败会退避重试而非退出；DHT 仅 IPv4（BEP 32 后置）、默认通告 `127.0.0.1`（用 `--announce-ip` 覆盖）、节点状态不持久化；PEX 仅 IPv4；LSD 未发下线通告且组播 6771 未设 `SO_REUSEADDR`（同机多实例可能冲突，仅日志）；NAT-PMP 不查外部地址且仅 TCP，UPnP 为简化实现（仅 IPv4 IGD 基本映射，未在真实路由器验证）；Fast 的 `SuggestPiece`/`AllowedFast` 仅解码忽略、`reject` 记录随租约到期清除；magnet 支持 v1 `btih` 与 v2 `btmh`（hybrid 仅给 `btmh` 时需同时提供 `btih`）；不支持非 UTF-8 `encoding`、`total_length == 0` 拒绝；Windows 长路径（>260）为已知限制。
- **性能与磁盘 I/O（M26）**：写盘按批处理（最多 4 个 piece 或 2 ms 窗口，可能引入最多 2 ms 的 have 广播/完成事件延迟）；批量写中途 I/O 失败不对已写片段回滚（引擎以 fatal 结束）；读缓存每 Storage 实例上限 8 MiB（写盘成功后失效对应条目），每连接读缓冲上限 64 KiB（初始 8 KiB）；消息读取不做零拷贝（块数据进组装缓冲仍需一次拷贝），超过 64 KiB 的帧直接读取；未做 io_uring/mmap/合并相邻段 writev、fastresume 保存节流或跨 torrent 共享缓存池；基准为单机数据、不进 CI，soak 为 `#[ignore]` 手动测试（RSS 采样依赖 Linux `/proc` 或 Windows PowerShell）；`btd serve`/CLI/API/Web 无新增参数与字段。
- **Web UI（M28）**：为 qBittorrent Web UI 的**功能形态参考**而非像素级复刻；支持按 magnet/`http(s)` `.torrent` 链接添加（M28 适配：添加对话框，见上条限制）；文件表不显示每文件进度（后端无每文件进度）；Peers 表不显示客户端名/版本与扩展状态，每 peer 速率按 1 Hz 采样、首次出现的 peer 首秒速率为 0，`encrypted` 仅表示 MSE/RC4 消息流（MSE 明文选择不算加密）；Trackers 表仅列出配置的 tracker（层级/URL），不显示实时 announce 状态/消息/peers 数；多选批量操作为前端逐项串行调用既有单条 API（非原子批处理）；E2E 仅 Chromium 单机离线（6 个用例），不覆盖 SSE 断线重连弱网场景与移动端；图标为内联 SVG（不引图标库）；移动端仅基本响应式（窄屏侧栏横向筛选条、按钮隐藏文字、抽屉全屏）；构建产物因 Naive UI 约 565 KB（gzip 约 163 KB，未做代码分割）。
- **Web 与测试**：Web 有 Playwright E2E（Chromium，6 个用例，CI `e2e` job）与 `vue-tsc` + build；`web/dist` 在构建时存在则内嵌进二进制（M33），运行时优先当前目录的文件系统 `web/dist`；rqbit 互通 9 项为 `#[ignore]` 手动测试；fuzz 目标在 `fuzz/`（7 个，CI 定时/手动 `fuzz` job）另有每次测试运行的 `fuzz_smoke`；`cargo audit` 在 CI `audit` job（本地曾因无法访问 github.com 拉取 advisory-db 未执行，记录见 `docs/security.md`）；24h soak 由 `scripts/soak-24h.sh` 手动运行（未实际运行 24h，30 s 短时记录见 `docs/benchmarks.md`）。
- **文档（M35）**：README 为导航入口，详细操作见 `docs/user-guide.md`；全部文档为手写中文（无英文版），示例以 Windows 10 环境为主（Linux 按常规路径调整）；未提供 OpenAPI/JSON Schema 机器可读规范（契约由 `docs/api.md` 与契约测试守护）；手动互操作/公网清单与 24h soak 尚未在对应环境执行（如实标注于 `docs/interop.md`）。

## 许可证

本项目采用 [GNU General Public License v3.0](LICENSE)（SPDX：`GPL-3.0-only`）。
