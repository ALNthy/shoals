# shoals — BitTorrent 下载器

项目名 **shoals**：从零实现的 BitTorrent 下载器，命令行二进制为 `btd`。

- `crates/btd-core`：协议与引擎库
- `crates/btd`：命令行 `btd` 与本地守护进程
- `crates/fixturegen`：测试夹具生成工具（开发辅助，不随发布分发）
- `web/`：Vite + Vue 3 + TypeScript 前端

需求规范与里程碑计划见 [docs/plan.md](docs/plan.md)。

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

## 运行

```bash
cargo run -p btd -- --help
```

子命令：`info`、`peers`、`probe`、`download`（多 peer、多文件、续传、入站与做种、magnet、DHT/UDP tracker/PEX、文件选择/优先级/顺序下载、限速、多 tracker tier、IPv6、Fast 扩展、LSD、端口映射、web seed、SOCKS5 代理、BEP 52 v2/hybrid、MSE 加密、uTP）、`doctor`（M31，环境/端口/网络诊断）、`serve`（本地守护进程 + HTTP API + Web）——均已实现。

下载（M5：多 peer、多文件、续传；M8：入站监听与做种；M9：magnet；M10：DHT/UDP tracker/PEX；M12：多 tracker tier（BEP 12）、`--tracker` 追加；M13：`--sequential` 顺序下载）：

```bash
cargo run -p btd -- download <torrent|magnet> --out <dir> [--peer 127.0.0.1:6881 ...] [--port 6881] [--seed] [--sequential] [--skip <PATH> ...] [--high <PATH> ...] [--max-down <B/s>] [--max-up <B/s>] [--tracker <URL> ...] [--ipv4-only] [--announce-ip <IP>] [--announce-port <PORT>] [--lsd] [--portmap] [--portmap-gateway <ADDR>] [--dht-port <port>] [--dht-bootstrap <addr> ...] [--socks5 <ADDR>] [--socks5-user <USER> --socks5-password <PASS>] [--encrypt <disabled|enabled|forced>] [--utp] [--utp-port <PORT>] [--json]
```

- `<torrent>` 也可以是 `magnet:?xt=urn:btih:<40 位 hex 或 32 位 base32>[&tr=...][&dn=...]`（M9）：先通过 BEP 10 扩展握手 + BEP 9 `ut_metadata` 从 `--peer`、tracker（`tr=` 中的 `http(s)://` 与 `udp://`，M28 适配补充 udp）或启用 DHT（`--dht-port`/`--dht-bootstrap`）时的 DHT 发现的 peer 拉取 info 原始字节（16 KiB 分块；拼接后 SHA-1 必须等于 `btih`，错误 metadata 被拒绝并尝试下一个 peer），成功后把重建的 `.torrent` 保存到 `<out>/<name>.torrent`，再走与普通 `.torrent` 相同的下载/做种流程；`dn` 仅作展示；v2 magnet 支持 `btmh`（单 piece 文件直接用 `pieces root` 校验，多 piece 文件经 BEP 52 `hash request` 拉取 piece 层）；

- IPv6（M18）：入站默认双栈监听（无 IPv6 环境自动退回 `0.0.0.0`），出站可拨号 tracker/DHT/手动提供的 IPv6 候选；`--ipv4-only` 仅 IPv4 监听且过滤 IPv6 候选；`--announce-ip`/`--announce-port` 覆盖 tracker `ip`/`port` 参数与 DHT 通告地址（DHT 仍仅 IPv4）；
- `--peer` 可重复且可选，候选与 tracker 返回的 peers 合并；输出目录已有数据时会先重校验（续传），只下载缺失/损坏的 piece；
- 输出布局：单文件写到 `<out>/<name>`；多文件写到 `<out>/<name>/<路径...>`（`info.name` 作为目录名，与标准客户端/rqbit 一致，便于互通时互相使用对方的数据目录）；断点缓存（M17）写到 `<out>/.shoals-resume-<info_hash>.state`（文件快照 + 已拥有位图），重启时若文件大小/mtime 未变则跳过全量重校验直接续传，文件被修改/截断/删除或缓存损坏时回退完整重校验；
- `--port`：入站监听端口（绑定 `0.0.0.0`，默认 6881，`0` 由系统分配随机端口）；下载期间即接受入站连接，只提供已通过校验的 piece；对端 request 严格按 plan §3.4 校验，非法/越界请求忽略；
- 做种（M8）：最多同时 unchoke 4 个入站 peer，默认每 30s 周期轮换；`--seed` 时下载完成后继续做种（tracker 收到 `completed` 后保持周期 announce，Ctrl-C 退出时 announce `stopped` 并以退出码 0 结束）；不做种时 Ctrl-C 取消下载，已落盘的 piece 保留可再次运行续传；
- `--sequential`（M13）：顺序下载，按 piece index 从小到大请求（忽略优先级与 rarest-first）；
- 文件选择（M31）：`--skip <PATH>`（可重复）跳过指定文件（不创建、不下载、不写盘），`--high <PATH>`（可重复）优先下载指定文件；路径为 torrent 内相对路径（多文件用 `/` 连接，如 `sub/b.bin`；单文件为文件名）；未知路径或同一文件同时出现在两者中报错退出 1；`--sequential` 时 `--high` 不改变请求顺序（`--skip` 仍生效）。`download --help` 按「网络 / 文件与顺序 / 限速 / 输出」分组列出全部参数；
- 限速（M14）：`--max-down <字节/秒>`、`--max-up <字节/秒>`（0/省略 = 不限）用令牌桶限制本 torrent 的下载/上传吞吐（本地回环下载与做种上传同样受限，取消时立即退出等待）；
- 多 tracker 层级（M16，BEP 12）：按 `announce-list` 的层顺序尝试 tracker、层内按顺序轮换；当前 tracker 失败时切换到层内下一个、再切后续层；每个 tracker 独立指数退避（30s 起、上限 30min，成功后清零）；周期阶段全部 tracker 退避时等待最早到期再试（可恢复）；`--tracker <URL>` 可重复，每项作为新层追加在末尾（重复 URL 忽略）；
- LSD（M20，BEP 14）：`--lsd` 启用本地服务发现（组播 239.192.152.143:6771，默认关闭）：周期发送 `NOTIFY ssdp:alive`，按 info_hash 发现局域网 peer，并响应 `BT-SEARCH`（单播回复 alive）；加入组播失败只记日志；
- 端口映射（M20）：`--portmap` 启用 NAT-PMP（`--portmap-gateway` 默认 `192.168.1.1:5351`）与 UPnP IGD 的 TCP 映射（获取、半租期续期、退出/取消时释放/删除）；默认关闭，失败不影响下载；
- DHT（M10，BEP 5）：`--dht-port <port>`（`0` 随机）或 `--dht-bootstrap <addr>`（可重复）任一给出即启用；UDP 监听端口记录在日志字段 `dht_port` 中；自动周期 `get_peers`/`announce_peer`，发现的 peer 加入候选（启用 DHT 时即使 tracker 都失败也不会因无候选立即报 `NoPeers`）；简化实现：仅 IPv4；默认通告地址为本机 BT 监听端口的 `127.0.0.1`（可用 `--announce-ip`/`--announce-port` 覆盖，DHT 仍仅 IPv4）；
- web seed（M21，BEP 19）：自动使用 torrent 的 `url-list`（http/https）作为 HTTP Range 下载源，与 peer 共享 picker/租约/SHA-1 校验不变量（不重复下载同一 piece）；多源轮换、单源连续失败退避（200ms 起、5s 封顶）并 3 次失败禁用，源错误/慢速/截断时回退真实 peer，全部源禁用后退出；
- SOCKS5 代理（M22）：`--socks5 <ADDR>` 让出站 peer 连接、HTTP(S) tracker 与 web seed 经代理（`--socks5-user`/`--socks5-password` 可选且需成对，RFC 1929 认证；HTTP 使用 `socks5h://` 由代理解析域名）；启用后 `udp://` tracker 被跳过、DHT 仅显式配置时直连，LSD/端口映射/入站连接不代理；
- v2/hybrid（M23，BEP 52）：支持纯 v2 `.torrent`（`meta version = 2`、`file tree`、`piece layers`；16 KiB 块 SHA-256 Merkle 树；每个非空文件在 piece 地址空间按 piece 边界对齐、piece 不跨文件）与 hybrid（走 v1 层：v1 `info_hash`/`pieces` 线性布局，同时解析校验 v2 字段并在下载时校验 v1 SHA-1 与 v2 Merkle 哈希；BEP 47 padding 文件自动跳过不写盘）；magnet 支持 `xt=urn:btmh:1220<64 位 hex>`（纯 v2 握手/announce 用截断 SHA-256，多 piece 文件经 BEP 52 `hash request` 拉取 piece 层并校验 merkle root，保存的 `.torrent` 含 `piece layers`）；
- MSE/PE 加密（M24）：`--encrypt disabled`（默认，明文）/`enabled`（先尝试 MSE/RC4，失败或识别到明文对端时重连回退明文）/`forced`（只允许 MSE/RC4，失败不回退）；作用范围是 peer TCP 连接与 magnet 元数据获取，入站（含 `btd serve` 共享监听）始终同时接受明文与 MSE 加密连接；
- uTP（M25，BEP 29）：`--utp` 启用（默认关闭）；监听时在独立 UDP 端口（`--utp-port`，默认与 `--port` 同号，`0` 随机）同时接受 uTP 入站并与 TCP 并存；出站优先 uTP，失败/超时回退 TCP（SOCKS5 模式下直接走 TCP）；实现 uTP v1 头部/SACK、SYN 握手、乱序重排、RTO/快速重传/超时与 LEDBAT（目标延迟 100ms）；仅 IPv4；
- UDP tracker（M10，BEP 15）：tracker URL 支持 `udp://host:port/announce`（connect + announce，超时重试 3 次，错误包按失败处理）；
- Fast 扩展（M19，BEP 6）：握手声明 fast 位；支持 `HaveAll`/`HaveNone`（全拥有/全无时替代 bitfield）、`SuggestPiece`/`AllowedFast` 解码忽略、`RejectRequest`（被拒绝的块退回重排，租约到期前不再向同一 peer 重试同一块，避免死循环）；
- PEX（M10，BEP 11）：出站连接默认置扩展位并发送只声明 `ut_pex` 的 BEP 10 扩展握手，收到对端 PEX 的 `added` 列表即加入候选并拨号；默认每 60s 把已知未拉黑候选（排除对端自身）发送给声明了 `ut_pex` 的对端；
- 进度行与 tracing 日志写 stderr，完成时 stdout 输出一行结果（`--json` 时为一行 JSON，见下「输出约定（M31）」）；`up_bps` 按入站上传字节统计。

## 诊断（doctor，M31）

```bash
cargo run -p btd -- doctor [--json] [--port 3030] [--listen-port 6881] [--dht-bootstrap <HOST:PORT> ...] [--out <DIR>]
```

- 检查项（固定顺序）：`env`（版本/OS/架构）、`web_dist`（`web/dist/index.html` 存在，缺失为 warn）、`cwd_writable`（当前目录写探测）、`out_dir`（仅 `--out` 给出：存在目录写探测，不存在检查最近已存在祖先目录，路径是文件或不可写为 fail）、`http_port`（绑定 `127.0.0.1:<port>`）、`bt_port`（绑定 `0.0.0.0:<listen-port>`）、`dht_udp`（随机 UDP 端口可绑定）、`dht_bootstrap`（默认列表与 `btd serve` 相同；解析 IPv4 后并发发 DHT `ping`，最多等 1.5 s：≥1 响应 ok、0 响应或无法解析 warn）。
- 人类可读输出每行 `[ok|warn|fail] <name>: <detail>`；`--json` 输出 `{ok, version, checks:[{name, status, detail}]}`（pretty）。
- 退出码：存在 `fail` 项 → 退出 1（报告仍写 stdout，stderr `error: 诊断发现 N 项失败`）；否则退出 0（warn 不影响退出码）；参数错误 2。
- 限制：DHT 探测仅 IPv4 且为尽力而为（离线环境 `dht_bootstrap` 为 warn）；`--out` 不存在时不创建目录；`web_dist` 相对当前工作目录检查（与 `btd serve` 默认一致）。

## 输出约定（M31）

- 完整契约（端点、DTO 字段、错误码、SSE 事件、版本化与弃用策略）见 [`docs/api.md`](docs/api.md)。
- 所有子命令结果写 stdout；`download` 进度行（每秒 `progress: <done>/<total> pieces, <bytes>/<total> bytes, peers=<n>`）、tracing 日志与错误（`error: ...`）写 stderr；退出码 0 成功 / 1 可处理失败 / 2 用法错误。
- `--json` 覆盖 `info`、`peers`、`probe`、`download`、`doctor`（`btd serve` 是长驻进程，不提供 `--json`）：启用时 stdout 只输出一个合法 JSON 文档（`info`/`doctor` 为 pretty；`peers`/`probe`/`download` 为单行 compact），不混入进度或日志。
  - `probe --json`：`{addr, peer_id, reserved, extensions:{extended, dht, fast}, pieces:{have, total}|null, have:[u32]}`。
  - `download --json`：`{name, info_hash, out_dir, total_bytes, piece_count, resumed_pieces, downloaded_pieces, peers_used, seeding}`（`--seed` 做种模式在下载完成时输出后继续做种）。
  - `doctor --json`：`{ok, version, checks:[{name, status, detail}]}`。

## 守护进程与 HTTP API（serve）

```bash
cargo run -p btd -- serve --port 3030 --bind 127.0.0.1 --listen-port 6881 --out <dir> [--state-dir <DIR>] [--config <PATH>] [--token <TOKEN>] [--no-seed] [--max-down <B/s>] [--max-up <B/s>] [--max-active-downloads N] [--max-active-seeds N] [--ipv4-only] [--announce-ip <IP>] [--announce-port <PORT>] [--socks5 <ADDR>] [--socks5-user <USER> --socks5-password <PASS>] [--encrypt <disabled|enabled|forced>] [--no-dht] [--dht-bootstrap <HOST:PORT> ...]
```

- HTTP 默认只监听 `127.0.0.1`（默认端口 3030；`--port 0` 由系统分配；`--bind <IP>` 显式指定非回环地址才允许远程访问且必须同时设置 `--token`，见「安全与远程访问」）；`--out` 为默认下载目录（也可在配置文件中提供 `out`）；`--encrypt` 控制该守护进程出站 peer/magnet 连接策略（M24）；**DHT 默认启用**（M28 适配：默认 bootstrap 为 `router.bittorrent.com:6881`、`router.utorrent.com:6881`、`dht.transmissionbt.com:6881`，启动时解析域名；每个 torrent 与 magnet 元数据获取各启动一个 DHT 节点、绑定随机 UDP 端口，仅 IPv4；`--dht-bootstrap <HOST:PORT>` 可重复并替代默认列表，`--no-dht` 关闭且与 `--dht-bootstrap` 互斥；配置文件键 `dht = false` 关闭、`dht_bootstrap = [...]` 替代默认；优先级 CLI 显式 > 配置文件 > 默认）；同时托管 `web/dist` 静态资源（未知路径回退 `index.html`）。启动时 stderr 打印 `listening on http://127.0.0.1:<port>` 与 `bt listening on 0.0.0.0:<port>`。
- 状态目录（M27，可选 `--state-dir <DIR>`）：启用后创建 `<DIR>/session.json`（会话状态快照，`version = 1`）、`<DIR>/torrents/<info_hash>.torrent`（原始 `.torrent`）与 `<DIR>/fastresume/<info_hash>.state`（fastresume 统一位置）。torrent 添加/删除、暂停/恢复、文件选择、每 torrent 限速、全局设置（`PATCH /session`）与完成检测时原子写入（临时文件 + rename，失败仅日志）；重启时恢复列表/id、文件选择、每 torrent 与全局限速、队列并发上限、`paused`（保持暂停不自动启动）、`completed`（占做种槽并按本次是否 `--no-seed` 进入 `seeding` 或 `done`），其余条目按队列上限重新启动；文件快照匹配时经 fastresume 跳过全量重校验。损坏的状态文件/非法条目（非法 `info_hash`、缺少或解析失败的 `.torrent`、非法优先级等）记录日志并跳过，不阻塞启动。**不传 `--state-dir` 时不读写任何状态文件，行为与旧版一致（fastresume 仍在 `<out>/` 下）**。
- 配置文件（M27，可选 `--config <PATH>`）：TOML 顶层键与 serve 参数同名（`port`、`listen_port`、`out`、`state_dir`、`no_seed`、`max_down`、`max_up`、`max_active_downloads`、`max_active_seeds`、`ipv4_only`、`announce_ip`、`announce_port`、`socks5`、`socks5_user`、`socks5_password`、`encrypt`），全部可选，未知键被拒绝；配置文件中的相对路径（`out`/`state_dir`）相对于配置文件所在目录解析。优先级：CLI 显式参数 > 配置文件 > 默认；会话设置（全局限速/队列上限）启动初值：CLI 显式 > 配置文件 > 状态文件保存值 > 默认 0。非法配置（未知键、类型/值错误、缺失文件、socks5 凭据不成对）报错清晰并以退出码 1 结束；`--out` 缺失（且配置无 `out`）为用法错误退出码 2。
- `--listen-port`（M12，绑定 `0.0.0.0`，默认 6881，`0` 随机）：共享 BT 监听端口。accept 后窥视对端 68 字节握手按 `info_hash` 路由到对应 torrent 的入站队列；未知/已释放的 `info_hash`、非法握手或握手超时立即关闭；多个 torrent 共享同一端口互不干扰。
- API（前缀 `/api/v1`）：
  - `GET /session`：版本、默认下载目录、全局限速（`max_down_bps`/`max_up_bps`，字节/秒，0 = 不限）与队列并发上限（`max_active_downloads`/`max_active_seeds`，0 = 不限）；`PATCH /session`（M14/M15）：请求字段均可选（`max_down_bps`/`max_up_bps`/`max_active_downloads`/`max_active_seeds`，缺省保持原值），动态更新并返回会话信息；`--max-down/--max-up/--max-active-downloads/--max-active-seeds` 为对应初值；
  - `GET /transfer`（M28 适配新版 Web UI 传输总览）：全局传输统计——全局下载/上传速率 `down_bps`/`up_bps`（所有 torrent 之和）、已连接 peer 数 `connections`（暂停任务计 0）、累计 `downloaded_bytes`/`uploaded_bytes`、各状态计数 `counts{all,queued,verifying,downloading,paused,done,seeding,error}`、全局限速与队列并发上限（字段同 `GET /session`）；
  - `GET /torrents`：摘要列表；`POST /torrents`：添加 torrent（M28 适配网页添加 BT 链接，两种请求体）——`multipart/form-data` 上传 `.torrent`（字段 `file`，≤ 10 MiB）；`application/json` 提交 `{"link": "<magnet:?… 或 http(s)://…/.torrent>"}`：magnet 链接经 BEP 9/10 拉取元数据（整体超时 60 s；候选 peer 来自 magnet 的 `tr` tracker——`http(s)://` 与 `udp://` 均支持——以及启用时的 DHT（默认启用，无 tracker 的磁力链接经 DHT `get_peers` 发现 peer，仅 v1/`btih`）；出站遵循 `--encrypt`），HTTP(S) 链接直接下载 `.torrent`（整体超时 20 s、上限 10 MiB、配置 SOCKS5 时经代理）；成功 201 + 摘要，重复 409 `duplicate_info_hash`，链接无效 400 `invalid_request`，获取失败 502 `metadata_failed`/`torrent_fetch_failed`（超时 504），非合法 torrent 400 `invalid_torrent`；
  - `GET /torrents/{id}`：详情（摘要 + 文件列表，文件项含 `priority`：`skip`/`normal`/`high`；含每 torrent 限速 `max_down_bps`/`max_up_bps`）；`DELETE /torrents/{id}?delete_files=false`：移除；
  - `POST /torrents/{id}/pause`：暂停（M11：取消任务、断开 peer、尽力 announce `stopped`、保留已落盘数据；对已暂停幂等）；`POST /torrents/{id}/resume`：恢复（重新启动并重校验已有数据；仅 `paused` 允许）；成功均返回 200 + 详情 DTO，不存在 404，状态不合法 409 `invalid_state`；未启用 `--state-dir` 时重启 serve 不保留 `paused`（M27 启用后恢复）；
  - `PATCH /torrents/{id}/files`（M13）：更新文件选择/优先级，请求体 `{"priorities":["normal","skip",...]}`（长度 = 文件数且至少一个非 `skip`）；成功 200 + 详情，非法参数 400 `invalid_request`，不存在 404，`error` 状态 409 `invalid_state`；`paused` 只保存待恢复生效，其余状态以新选择重启任务并重校验。进度 `progress` 以选中（needed）piece 覆盖字节数为分母，`total_bytes` 仍为 torrent 总长度；
  - `PATCH /torrents/{id}/limits`（M14）：动态更新每 torrent 限速，请求体 `{"max_down_bps": u64, "max_up_bps": u64}`（字节/秒，0 = 不单独限制、仅受全局限制）；成功 200 + 详情，不重启任务、不改变状态；不存在 404，非法请求体 400；详情 DTO 含 `max_down_bps`/`max_up_bps`；
  - `GET /events`：SSE（1 Hz `snapshot`（全部摘要）与 `transfer`（全局传输统计，字段同 `GET /transfer`）+ 即时 `added`/`completed`/`error`/`removed`/`paused`/`resumed`），`state` 含 `paused`（M11）与 `seeding`（M12）。
- 文件选择（M13）：`skip` 文件不请求、不校验、不写盘；只含纯 `skip` piece 的文件不创建。跨文件 piece 边界规则：需要下载的 piece 若同时覆盖选中文件与 `skip` 文件，仍整块下载并校验，`skip` 文件的边界部分字节也会写入（仅按需惰性创建，保持整 piece 可续传重校验）；重启重校验只覆盖 needed piece。
- 做种（M12）：所有 torrent 下载/校验完成后进入 `seeding` 并保持做种（未完成时也可向入站 peer 提供已校验 piece）；`seeding` 可暂停/恢复；删除或暂停时注销路由并断开入站连接；`up_bps` 由入站上传字节计算。`--no-seed` 可关闭做种：完成后停在 `done`（仍广播 `completed`），入站连接关闭，`done` 状态不可暂停/恢复。
- 队列与并发（M15）：超过 `max_active_downloads`（校验/下载中）或 `max_active_seeds`（做种中或已完成任务重校验中）的任务进入 `queued`（不启动引擎、不注册入站路由）；槽位释放（完成、暂停、删除、出错、调大上限）后按 id 升序自动提升；下载完成遇做种槽已满时取消引擎并排队等待做种槽（`completed` 在真正进入 seeding 时广播）；`queued` 可暂停，`resume` 遇满槽重新排队。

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

## Web 前端（web）

- 技术栈（M28）：Vue 3 + Vite + TypeScript + **Naive UI**（UI 组件库）+ **Pinia**（状态管理）；图标用内联 SVG（不引图标库）；i18n 为轻量自写字典（中文 / English）；按用户要求 M28 起放开 M7 的「不引 UI 组件库与状态管理库」约束。依赖源在 `web/.npmrc` 中设为 npmmirror 镜像。
- 开发：先在一个终端运行 `cargo run -p btd -- serve --port 3030 --out <dir>`，再在另一个终端：

```bash
cd web
npm install
npm run dev   # Vite 把 /api（含 SSE）代理到 127.0.0.1:3030
```

- 构建与校验：`cd web && npm ci && npm run typecheck && npm run build`（产物在 `web/dist`，已 gitignore）；生产环境由 `btd serve` 托管 `web/dist`（SPA 回退 `index.html`；`/assets/` 下 hash 资源长缓存，HTML `no-cache`）。
- E2E（Playwright + Chromium，离线）：先 `cargo build -p btd`，再 `cd web && npm run build && npx playwright install chromium && npm run e2e`；测试 fixture 为每个用例启动真实 `btd serve`（随机端口、独立 `--out` 目录）并生成真实 `.torrent`/预置数据；CI 有独立 `e2e` job。
- 功能（M28，qBittorrent 风格；M28 适配「海雾浅滩」主题与新版布局）：
  - 左侧栏（墨青侧栏）：品牌标识、状态筛选（全部/下载中/做种中/校验中/排队中/已暂停/已完成/出错，带计数）、底部后端连接状态点与全局限速摘要；
  - 工作区顶栏：当前筛选视图标题 + 添加 Torrent（点击打开添加对话框：可粘贴 magnet 磁力链接或 http(s) `.torrent` 链接，也可切换到文件选择；另支持全窗口拖拽 `.torrent`）、对选中项的暂停/恢复/删除（支持多选）、设置、主题切换（浅色/深色/跟随系统）、语言切换（中文/English）；
  - 传输总览（内容区上方）：全局实时下载/上传速度大数字与下载中/做种中/连接数/已完成计数，数据来自 `GET /api/v1/transfer` 与 SSE `transfer` 事件（每秒刷新；未收到数据时显示 0）；
  - 主表格：搜索（名称/info_hash 大小写不敏感）、点击列头排序（`aria-sort`）、表头全选与行多选；列含文件类型徽标（按扩展名着色）、大小、进度条+百分比、状态、peer 数、下载/上传速度、已下载、行内暂停/恢复/删除；空/加载/无匹配状态（含空态插图与行提示）；
  - 详情抽屉（点击行或键盘 Enter/Space 打开，hash 路由 `#/torrent/<id>`，Esc 关闭）：概览（名称、info_hash、状态、进度、大小、速度、peers、保存路径 `out_dir`、限速、错误）、文件（优先级 `skip`/`normal`/`high` 下拉即提交）、Peers（地址/方向/传输/加密/上下行速率与字节，打开时每秒刷新）、Trackers（层级/URL）、限速（每 torrent KB/s）；头部有暂停/恢复/删除；
  - 设置对话框：默认下载目录（只读）、全局限速、队列并发上限、外观（浅色/深色/跟随系统）与语言（中文/English）；主题与语言立即生效并持久化 `localStorage`（`shoals.theme`/`shoals.locale`），主题写入 `<html data-theme>`；
  - 删除确认（可选同时删除已下载文件）；1 Hz SSE 快照实时更新；断线提示并以指数退避自动重连（期间回退轮询）；基础可访问性（图标按钮 `aria-label`、标签栏 `role=tab`、键盘可打开详情与操作控件、`prefers-reduced-motion` 关闭过渡）。

## 生成测试夹具（fixturegen）

```bash
cargo run -p fixturegen -- --out /tmp/btd-fx --name sample --size 40000 --piece-length 16384
```

生成确定性的 `<out>/<name>.bin` 与对应的单文件 `<out>/<name>.torrent`（`info.name` 为 `<name>.bin`；可加 `--announce <url>`；M23 起 `--v2` 生成纯 v2 夹具、`--hybrid` 生成 v1+v2 hybrid 夹具，两者互斥且 `--piece-length` 须为 2 的幂且 ≥ 16 KiB）。

## 与 rqbit 互通测试

[rqbit](https://github.com/ikatson/rqbit) 是真实第三方客户端，可用作对端做互通验收（见 `docs/plan.md` §5）。互通测试需要本机安装 rqbit（`cargo install rqbit`，或用环境变量 `RQBIT_BIN` 指定可执行文件路径；已在 rqbit 9.1.0 上验证），不进 CI，CI 只跑离线测试。

自动化（ignored 集成测试，全部走本机回环且关闭 rqbit 的 DHT/LSD/UPnP/tracker）：

```bash
cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1
```

覆盖：M4 rqbit 做种 → `btd download`（小于 1 piece、整 2 piece、非整倍数三种尺寸）；M5 多文件（空文件、子目录、非 ASCII 文件名）逐文件一致；M8 `btd --seed` 做种 → rqbit 完整下载；M9 rqbit 做种 → btd magnet；M10 `udp://` tracker（本地 mock 转发到真实 rqbit 对端）与 PEX 接收（rqbit 发来的 PEX 给 btd 带来新 peer 并完成下载）；M12 `btd serve` 共享监听做种 → rqbit 完整下载（完成后保持 `seeding`）；M23 btd 做种 hybrid（v1 兼容层）→ rqbit 完整下载。未找到 rqbit 时各测试打印「跳过」并返回。

手动：

- 做种：`rqbit download -o <dir> <file>.torrent`（已有数据时需加 `--overwrite`，监听地址看日志）；一次性下载可加 `-e --disable-http-api --initial-peers 127.0.0.1:<port>`。
- 注意：rqbit 默认 HTTP API 也使用 `127.0.0.1:3030`，与 `btd serve` 默认端口冲突，测试时错开端口或加 `--disable-http-api`；rqbit 默认对端读超时为 10 s（`--peer-read-write-timeout`），无流量的连接会被它断开。

## 性能基准与压测（M26）

criterion 基准位于 `crates/btd-core/benches/`（`core` 为可与 v0.5 对比的基线项，`io` 为 M26 新路径；不进 CI）：

```bash
cargo bench -p btd-core --bench core -- --warm-up-time 0.5 --measurement-time 2
cargo bench -p btd-core --bench io -- --warm-up-time 0.5 --measurement-time 2
```

手动压测（`#[ignore]`，本地 mock 做种端，不触公网；`BTD_SOAK_SECONDS` 控制 soak 时长，默认 30）：

```bash
cargo test -p btd-core --release soak -- --ignored --nocapture --test-threads=1
```

包含大种（32 MiB / 2048 piece）、8 个做种端并发供片与循环创建/下载/删除的 RSS soak；与 v0.5 的基准对比数据和本机 soak 结果记录在 [docs/benchmarks.md](docs/benchmarks.md)。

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
- **Web 与测试**：Web 有 Playwright E2E（Chromium，4 个用例，CI `e2e` job）与 `vue-tsc` + build；`web/dist` 未内嵌进二进制（需从工作目录托管）；rqbit 互通 8 项为 `#[ignore]` 手动测试；尚无 fuzz、`cargo audit` 与 24h soak（性能基准与 30–180 s 手动 soak 见 `docs/benchmarks.md`）。

## 许可证

本项目采用 [GNU General Public License v3.0](LICENSE)（SPDX：`GPL-3.0-only`）。
