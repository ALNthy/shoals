# 互操作矩阵、手动验收清单与压测记录（M34）

> 对应 `docs/plan.md` §6 M34 任务单与 §9.2 M34。自动化互操作测试全部只走本机回环网络（不访问公网、不进 CI）；公网项与第三方客户端项为**手动清单**，本环境未安装这些客户端，未验证项如实标注。

## 1. 自动化互操作测试（rqbit，离线）

命令（需要本机安装 `rqbit` 在 `PATH` 中，或设置 `RQBIT_BIN` 指向可执行文件；未找到时各测试打印「跳过」并返回）：

```bash
cargo test -p btd --test rqbit_interop -- --ignored --test-threads=1
```

2027-01-02 在 Windows 10 x64（rqbit 9.1，`target/debug/btd`）实测：**9 项全部通过**（约 19 s）。

| # | 测试（`crates/btd/tests/rqbit_interop.rs`） | 场景 | 结果 |
|---|---|---|---|
| 1 | `rqbit_seeder_to_btd_download_three_sizes` | rqbit 做种 → `btd download`（小于 1 piece、整 2 piece、非整倍数三种尺寸） | 通过 |
| 2 | `rqbit_seeder_to_btd_multi_file_matches_tree` | rqbit 多文件做种（空文件、子目录、非 ASCII 文件名）→ `btd download` 逐文件一致 | 通过 |
| 3 | `btd_seeder_to_rqbit_download` | `btd download --seed` 做种 → rqbit 完整下载（3 MB 单文件） | 通过 |
| 4 | `btd_seeder_multi_file_to_rqbit_download` | `btd download --seed` 多文件做种（空文件、子目录、非 ASCII 文件名）→ rqbit 完整下载（M34 新增） | 通过 |
| 5 | `serve_seeder_to_rqbit_download` | `btd serve` 共享监听做种（HTTP 上传 `.torrent`）→ rqbit 完整下载，完成后保持 `seeding` | 通过 |
| 6 | `rqbit_seeder_to_btd_magnet_download` | rqbit 做种 → `btd download magnet:?xt=urn:btih:...`（BEP 9/10 `ut_metadata`） | 通过 |
| 7 | `rqbit_seeder_to_btd_via_udp_tracker_mock` | `udp://` tracker（BEP 15，本地 mock 转发到真实 rqbit 对端）→ `btd download` | 通过 |
| 8 | `rqbit_pex_brings_new_peer_to_btd` | PEX（BEP 11）：rqbit 发来的 `added` 给 btd 带来新 peer 并完成下载 | 通过 |
| 9 | `rqbit_downloads_from_btd_seeding_hybrid_v1_layer` | btd 做种 hybrid（v1 兼容层）→ rqbit 完整下载（M23） | 通过 |

## 2. 互操作矩阵

图例：**通过** = 自动化离线测试通过（见上表）；**未验证** = 本环境未安装该客户端/未执行手动清单（提供步骤见 §3）；**已知限制** = 不支持或仅部分支持。

| 能力 / 方向 | rqbit（9.1） | Transmission | qBittorrent | Deluge |
|---|---|---|---|---|
| v1 单文件：对方做种 → btd 下载 | 通过（#1） | 未验证 | 未验证 | 未验证 |
| v1 单文件：btd 做种 → 对方下载 | 通过（#3/#5） | 未验证 | 未验证 | 未验证 |
| v1 多文件：对方做种 → btd 下载 | 通过（#2） | 未验证 | 未验证 | 未验证 |
| v1 多文件：btd 做种 → 对方下载 | 通过（#4） | 未验证 | 未验证 | 未验证 |
| magnet（`btih`，BEP 9/10）：对方做种 → btd 下载 | 通过（#6） | 未验证 | 未验证 | 未验证 |
| UDP tracker（BEP 15，btd 客户端） | 通过（#7） | 未验证 | 未验证 | 未验证 |
| PEX（BEP 11，btd 接收） | 通过（#8） | 未验证 | 未验证 | 未验证 |
| hybrid（BEP 52）v1 兼容层：btd 做种 → 对方下载 | 通过（#9） | 未验证 | 未验证 | 未验证 |
| 纯 v2（BEP 52，无 v1 层） | 已知限制（rqbit 9.1 不支持纯 v2；btd 自身 v2 用单元/集成测试覆盖） | 未验证 | 未验证 | 未验证 |
| MSE/PE 加密（btd `--encrypt enabled`） | 已知限制（rqbit 不支持 MSE；btd 尽力模式回退明文可与 rqbit 互通，未单独自动化） | 未验证 | 未验证 | 未验证 |
| uTP（BEP 29） | 未验证 | 未验证 | 未验证 | 未验证 |
| DHT（BEP 5）本地互通 | 已知限制（rqbit 测试关闭 DHT；btd ↔ btd 通过 `download_two_processes_interoperate_via_dht_only` 覆盖） | — | — | — |
| Web seed（BEP 19） | 不适用（btd 客户端侧能力，本地 HTTP mock 测试覆盖） | — | — | — |
| 入站加密与明文同时接受（btd 做种端） | 未单独自动化（明文路径已含于 #3–#5；MSE 入站由单元测试覆盖） | 未验证 | 未验证 | 未验证 |

## 3. 手动互操作清单（Transmission / qBittorrent / Deluge）

准备：`cargo build --release -p btd`；用 `fixturegen` 或任意 `.torrent` + 数据文件；为每个用例在回环地址上执行两方向，比较输出文件 SHA-256（`sha256sum` / `Get-FileHash`）与进度状态。避免各客户端默认端口冲突（btd 用 `--port`/`--listen-port` 指定空闲端口；等待对方开始做种后再启动下载，或用手动 `--peer`/`--initial-peers` 指向对方）。

### 3.1 Transmission（`transmission-daemon` + `transmission-remote` 或桌面客户端）

1. 启动 `transmission-daemon --config-dir <tmp> --peerport 51413`（关闭 DHT/LSD/UPnP 可选）；用客户端「添加种子」或 `transmission-remote -a <torrent>` 添加并指定数据目录，确认状态为 Seeding。
2. **Transmission 做种 → btd 下载**：`btd download <torrent> --out <out> --peer 127.0.0.1:51413`，等待完成后比对文件哈希与 `btd info`/进度。
3. **btd 做种 → Transmission 下载**：`btd download <torrent> --out <seed> --port <空闲端口> --seed`（先用完整数据预置并让 btd 校验进入做种），添加 `.torrent` 到 Transmission 并通过 `--peer`/tracker 指向 btd；等待完成后比对哈希。
4. magnet：Transmission 做种（打开 `--utp`/DHT 可选）→ `btd download "magnet:?xt=urn:btih:<hash>" --peer 127.0.0.1:51413`。
5. 记录下表的版本号与结果（含加密/MSE、uTP 选项是否开启）。

### 3.2 qBittorrent（`qbittorrent-nox` 或桌面客户端）

1. 关闭冲突选项（或保持默认）；添加 `.torrent` 并指向数据目录做种（Web UI 或 `qbittorrent-nox`）。
2. **qBittorrent 做种 → btd 下载**：`btd download <torrent> --out <out> --peer 127.0.0.1:<其监听端口>`。
3. **btd 做种 → qBittorrent 下载**：btd `--seed` 做种后向 qBittorrent 添加 torrent 并添加 peer（或本地 tracker）；等待完成并比对文件。
4. magnet：`btd download "magnet:?xt=urn:btih:<hash>" --peer 127.0.0.1:<端口>`（qBittorrent 需开启 DHT 或提供 peer）。
5. 可选：qBittorrent 开启「要求加密」测试 btd `--encrypt enabled`；开启 uTP 测试 btd `--utp`。

### 3.3 Deluge（`deluged` + `deluge-console` 或桌面客户端）

1. 启动 `deluged`（必要时 `--config <tmp>`）；`deluge-console add <torrent> -p <数据目录>` 并等待做种。
2. **Deluge 做种 → btd 下载**：`btd download <torrent> --out <out> --peer 127.0.0.1:<监听端口>`。
3. **btd 做种 → Deluge 下载**：btd `--seed` 后用 `deluge-console add` 添加并通过 peer 列表/tracker 指向 btd；等待完成后比对文件。
4. magnet 与加密/uTP 同 3.2。

### 3.4 手动记录表模板

| 日期 | 客户端与版本 | 方向/能力 | btd 版本 | 结果（通过/失败） | 备注（选项、错误、日志） |
|---|---|---|---|---|---|
| | | | | | |

> 2027-01-02 本环境（Windows 10 x64）未安装 Transmission/qBittorrent/Deluge，以上手动项均为「未验证」，待在有对应客户端的环境按清单执行并记录。

## 4. 公网 tracker / magnet / DHT 手动验收清单（不进 CI）

步骤：
1. `btd doctor`：`env`/`http_port`/`bt_port`/`dht_udp`/`dht_bootstrap` 的检查（DHT bootstrap 需 ≥1 个 IPv4 节点响应才为 `ok`；`warn` 表示离线或 UDP 被阻断）。
2. HTTP tracker：`btd peers <公开 .torrent>`（或 `btd download` 观察 tracker 状态）；确认返回 peers 与 `--tracker` 追加层生效。
3. UDP tracker：`btd peers` 对 `udp://` tracker 可用性（与 `btd download` 日志）；或使用带 `udp://` 的磁力 `tr=`。
4. magnet（带 tracker）：`btd download "magnet:?xt=urn:btih:<hash>&tr=<http(s) 或 udp:// tracker>" --out <dir>`，确认经 `ut_metadata` 拉取元数据并保存 `<out>/<name>.torrent`。
5. magnet（无 `tr`，仅 DHT）：`btd download "magnet:?xt=urn:btih:<hash>" --dht-bootstrap <可达 bootstrap IP:端口> --out <dir>`，确认 DHT 发现候选 peer（`-v` 日志 `magnet 经 DHT 查找到候选 peer`）并拉取元数据。
6. `btd serve` 网页添加：启动（默认启用 DHT）→ Web UI「添加 Torrent」粘贴 magnet/`.torrent` URL → 成功出现任务并开始下载/做种；失败时在对话框显示后端错误消息。
7. 记录：日期、网络环境（是否代理/防火墙）、`btd doctor` 结果、各步结果与日志。

### 2027-01-02 本环境实测记录

- `btd doctor`：`dht_bootstrap` 可达（默认 3 个 bootstrap 域名解析出 IPv4，部分节点响应 ping）。
- 无 `tr=` 的磁力（Windows 10 business editions 22H2 镜像，`btih=aed8ca03...`）：
  - 并行 DHT 查找（`lookup_peers`）在 2.7–3.3 s 内找到 **45–63 个候选 peer**（此前后台顺序实现 20 s 内找不到），元数据拉取并发 16 在 8–16 s 内尝试完全部候选；
  - 但本机网络到这些公网 peer 的 TCP 连接全部在握手阶段被关闭（`early eof`/`connection refused`/超时，`--encrypt enabled` 同样失败），因此**未能从公网 peer 拉取元数据**——判断为本机网络环境（出站 P2P 被阻断）而非客户端逻辑问题（同逻辑在回环 rqbit 互通测试 #6 通过）。
  - 结论：公网 magnet/DHT 场景在允许 P2P 出站的环境中按上述步骤 5 复验；本记录如实标记为「本环境受限，未完成端到端下载」。

## 5. 压测与性能记录

- 短时 soak（30 s，release）与 v1.0 基准复测数值记录在 `docs/benchmarks.md`「M34（v1.0）压测与基准复测」一节。
- 24 小时 soak：`scripts/soak-24h.sh`（默认 `BTD_SOAK_SECONDS=86400`，release，日志写 `logs/`）运行三个 ignored soak 测试：
  - `soak_large_torrent_download`（32 MiB / 2048 piece 完整下载）、
  - `soak_many_peers_concurrent_download`（16 MiB / 1024 piece / 8 个并发做种端）、
  - `soak_repeated_sessions_bounded_memory`（循环创建/下载/删除并发会话，每 2 s 采样 RSS，断言末段峰值 ≤ 前段峰值 + 32 MiB）。
- 2027-01-02 本环境只运行了 30 s 短时 soak（结果稳定，见 `docs/benchmarks.md`）；**24h 运行需在专用环境手动执行**（未在本次自动化/CI 中运行），完成后把日志摘要（RSS 曲线、轮数）追加到本节。
