# shoals 用户手册（CLI / Web / 配置）

> 适用于 shoals `1.0.0`（`btd`）。接口与输出契约见 [`api.md`](api.md)；安全模型见 [`security.md`](security.md)；协议支持见 [`protocols.md`](protocols.md)；互操作与压测见 [`interop.md`](interop.md) 与 [`benchmarks.md`](benchmarks.md)；安装与发布见 [README](../README.md#安装与发布m33)。

## 1. 快速开始

```bash
# 1) 下载 .torrent 或 magnet 到目录（多 peer、续传、支持做种）
btd download <torrent|magnet> --out ./downloads

# 2) 启动本地守护进程与 Web UI（默认只监听 127.0.0.1:3030）
btd serve --out ./downloads
# 浏览器打开 http://127.0.0.1:3030/ ；点「添加 Torrent」上传文件或粘贴 magnet / .torrent 链接

# 3) 环境 / 端口 / 网络诊断
btd doctor
```

- 退出码约定：`0` 成功；`1` 可处理失败（stderr 以 `error:` 开头）；`2` 用法错误。
- 结果写 stdout；进度行、日志与错误写 stderr；`--json` 时 stdout 只输出一个合法 JSON 文档（见 [`api.md`](api.md) §7）。

## 2. 全局选项与环境变量

全局选项（任意子命令前）：`-v, --verbose...`（可重复：`-v` 为 debug，`-vv` 为 trace；默认 `info`）、`-h, --help`、`-V, --version`。

| 环境变量 | 作用 |
|---|---|
| `RUST_LOG` | 覆盖日志过滤（`tracing` `EnvFilter` 语法，如 `RUST_LOG=btd_core::dht=debug`）；设置后忽略 `-v` 级别 |
| `BTD_SOAK_SECONDS` | ignored soak 测试 `soak_repeated_sessions_bounded_memory` 的运行秒数（默认 30；`scripts/soak-24h.sh` 默认 86400） |
| `RQBIT_BIN` | 互操作测试查找 `rqbit` 可执行文件的路径（未设置时在 `PATH` 中查找） |
| `BTD_BIN` | Playwright E2E 使用的 `btd` 二进制路径（默认 `target/debug/btd`） |

## 3. 子命令参考

### 3.1 `btd info <PATH>`

解析 `.torrent` 并展示元数据（名称、info_hash、大小、piece、tracker、文件列表）。

| 选项 | 说明 |
|---|---|
| `--json` | 以 JSON 输出（stdout 只输出 JSON；字段见 `api.md` §7） |

### 3.2 `btd peers <PATH>`

读取 `.torrent`，并发向全部 tracker 查询 peer 列表并输出（退出码：至少一个 tracker 成功 → 0；无 tracker 或全部失败 → 1）。

| 选项 | 默认 | 说明 |
|---|---|---|
| `--json` | 关 | 以 JSON 输出（`peers` 与每 tracker 的 `ok`/`interval`/`peers`/`error`） |
| `--port <PORT>` | 6881 | 向 tracker 声称的监听端口 |
| `--numwant <NUMWANT>` | 50 | 向 tracker 请求的 peer 数量 |
| `--timeout <TIMEOUT>` | 20 | 单次 announce 的总超时（秒） |

### 3.3 `btd probe <ADDR> --torrent <PATH>`

对单个 peer（`IP:PORT`，如 `127.0.0.1:6881` 或 `[::1]:6881`）做握手并收集扩展位/位图/have。

| 选项 | 默认 | 说明 |
|---|---|---|
| `--torrent <PATH>` | 必填 | `.torrent` 文件路径 |
| `--timeout <TIMEOUT>` | 10 | 连接、握手与等待单条消息的空闲超时（秒） |
| `--wait <WAIT>` | 3 | 握手成功后收集消息的总时长（秒） |
| `--json` | 关 | 以 JSON 输出（`addr`、`peer_id`、`reserved`、`extensions`、`pieces`、`have`） |

### 3.4 `btd download <torrent|magnet> --out <DIR>`

下载 `.torrent` 或 `magnet:` 链接（多 peer、多文件、续传、入站做种、DHT/UDP tracker/PEX）。`<torrent>` 位置参数是 `.torrent` 路径或磁力链接（`btih` 40 位 hex / 32 位 base32；v2 `btmh` 1220+64 hex）。`--help` 按「网络 / 文件与顺序 / 限速 / 输出」分组列出选项：

| 选项 | 默认 | 说明 |
|---|---|---|
| `--out <DIR>` | 必填 | 输出目录（不存在时自动创建） |
| `--peer <ADDR>` | — | 额外候选 peer（可重复；与 tracker/DHT 返回的候选合并） |
| `--port <PORT>` | 6881 | 入站监听端口（绑定 `0.0.0.0`；`0` 由系统分配） |
| `--seed` | 关 | 下载完成后继续做种（Ctrl-C 退出并 announce stopped） |
| `--sequential` | 关 | 顺序下载（按 piece index 升序；忽略优先级与 rarest-first） |
| `--skip <PATH>` | — | 跳过指定文件（可重复；torrent 内相对路径，多文件用 `/` 连接、单文件为文件名）：不创建、不下载、不写盘 |
| `--high <PATH>` | — | 优先下载指定文件（可重复；路径规则同 `--skip`；不能与 `--skip` 指向同一文件） |
| `--max-down <B/s>` | 0（不限） | 本 torrent 下载限速（令牌桶） |
| `--max-up <B/s>` | 0（不限） | 本 torrent 上传限速 |
| `--tracker <URL>` | — | 追加 tracker（可重复；每项作为新层追加在末尾，重复 URL 忽略） |
| `--ipv4-only` | 关 | 仅使用 IPv4（监听只绑 `0.0.0.0`，不拨号 IPv6 候选） |
| `--announce-ip <IP>` | — | 向 tracker/DHT 通告的本端 IP |
| `--announce-port <PORT>` | 实际监听端口 | 向 tracker/DHT 通告的本端端口 |
| `--lsd` | 关 | 启用本地服务发现（BEP 14，组播 239.192.152.143:6771） |
| `--portmap` | 关 | 启用 NAT-PMP/UPnP 端口映射（TCP） |
| `--portmap-gateway <ADDR>` | `192.168.1.1:5351` | NAT-PMP 网关地址 |
| `--socks5 <ADDR>` | — | 出站 SOCKS5 代理（peer 连接、HTTP(S) tracker、web seed 经代理；`udp://` tracker 跳过） |
| `--socks5-user <USER>` | — | SOCKS5 用户名（需与 `--socks5-password` 同时给出） |
| `--socks5-password <PASS>` | — | SOCKS5 密码（需与 `--socks5-user` 同时给出） |
| `--encrypt <POLICY>` | `disabled` | 出站 MSE/PE 策略：`disabled` 明文 / `enabled` 先 MSE 失败回退明文 / `forced` 仅 MSE |
| `--dht-port <PORT>` | 随机（给出即启用） | 启用 DHT（BEP 5）的 UDP 监听端口（`0` 随机；端口记录在日志字段 `dht_port`） |
| `--dht-bootstrap <ADDR>` | — | DHT bootstrap 节点（可重复；给出即启用 DHT） |
| `--utp` | 关 | 启用 uTP（BEP 29）：出站优先 uTP（失败回退 TCP），监听时同时接受 uTP 入站 |
| `--utp-port <PORT>` | 与 `--port` 同号 | uTP UDP 监听端口（`0` 随机；需与 `--utp` 同时使用） |
| `--json` | 关 | 最终结果输出一行 JSON（`name`、`info_hash`、`out_dir`、`total_bytes`、`piece_count`、`resumed_pieces`、`downloaded_pieces`、`peers_used`、`seeding`；进度仍写 stderr） |

行为要点：

- 输出布局：单文件 `<out>/<name>`；多文件 `<out>/<name>/<路径...>`（与标准客户端一致）；断点缓存 `<out>/.shoals-resume-<info_hash>.state`（启用 `btd serve --state-dir` 时统一到 `<state-dir>/fastresume/`，M27）。
- 已有输出文件时先重校验（续传）；只下载缺失/损坏的 piece。magnet 元数据获取候选来自 `--peer`、磁力 `tr=`（`http(s)://` 与 `udp://`）以及启用 DHT 时的 DHT（并行 XOR 距离迭代）；成功后把重建的 `.torrent` 保存到 `<out>/<name>.torrent`。
- 做种：最多同时 unchoke 4 个入站 peer（每 30s 周期轮换）；`--seed` 时完成后保持做种；不做种时 Ctrl-C 取消下载（已落盘 piece 保留可续传）。
- `--skip` 全文件时按引擎语义（全部为 `Skip` 的文件不创建不写盘；`--sequential` 忽略 `--high` 的优先级排序但 `--skip` 仍生效）。
- 进度行（每秒，stderr）：`progress: <done>/<total> pieces, <bytes>/<total> bytes, peers=<n>`；完成行（stdout）：`Downloaded <name> (<total_bytes> bytes, <pieces> pieces) to <out_dir>` 或 `--json` 一行 JSON。

示例：

```bash
btd download ubuntu.torrent --out ./dl --max-down 5242880 --tracker udp://tracker.example:6969/announce
btd download "magnet:?xt=urn:btih:<40 位 hex>&tr=http%3A%2F%2Ftracker.example%2Fannounce" --out ./dl --seed --port 6881
btd download bundle.torrent --out ./dl --skip "sub/b.bin" --high a.txt --sequential --json
btd download file.torrent --out ./dl --socks5 127.0.0.1:9050 --encrypt enabled --utp
btd download "magnet:?xt=urn:btih:<hex>" --out ./dl --dht-bootstrap 127.0.0.1:6881
```

### 3.5 `btd doctor`

环境 / 端口 / 网络诊断（M31）。不确定配置能否启动 `btd serve` 时先运行它。

| 选项 | 默认 | 说明 |
|---|---|---|
| `--json` | 关 | 以 JSON 输出（`ok`、`version`、`checks`：每项 `name`/`status`/`detail`） |
| `--port <PORT>` | 3030 | 检查的 HTTP 端口（测试绑定 `127.0.0.1:<port>`） |
| `--listen-port <PORT>` | 6881 | 检查的 BT 入站端口（测试绑定 `0.0.0.0:<listen-port>`） |
| `--dht-bootstrap <HOST:PORT>` | 与 `btd serve` 相同的默认公网 bootstrap | DHT bootstrap 节点（可重复；`HOST:PORT` 或 `IP:PORT`） |
| `--out <DIR>` | — | 额外检查输出目录可写性（不存在时检查最近已存在祖先目录） |

检查项（固定顺序）：`env`（版本/OS/架构）、`web_dist`（`web/dist/index.html` 存在；缺失为 warn）、`cwd_writable`、`out_dir`（仅 `--out` 给出）、`http_port`、`bt_port`、`dht_udp`、`dht_bootstrap`（解析 IPv4 后并发 DHT `ping`，最多等 1.5 s：≥1 响应 ok，0 响应或解析失败 warn）。

- 人类可读输出每行 `[ok|warn|fail] <name>: <detail>`；退出码：存在 `fail` → 1（报告仍写 stdout，stderr `error: 诊断发现 N 项失败`）；否则 0（warn 不影响退出码）。

### 3.6 `btd serve`

本地守护进程：HTTP API（`/api/v1`，见 [`api.md`](api.md)）、SSE 与 Web UI（托管 `web/dist` 或构建时嵌入的静态资源）。启动时 stderr 打印 `listening on http://127.0.0.1:<port>` 与 `bt listening on 0.0.0.0:<port>`。

| 选项 | 默认 | 说明 |
|---|---|---|
| `--port <PORT>` | 3030 | HTTP 端口（`0` 由系统分配） |
| `--bind <IP>` | 127.0.0.1 | HTTP 监听地址；显式给出非回环地址（如 `0.0.0.0`）才允许远程访问，且必须同时设置 `--token` |
| `--token <TOKEN>` | — | 访问令牌：启用后全部 HTTP 请求（API/SSE/静态资源）需携带（`Authorization: Bearer`、`?token=` 或 Cookie）；字符限可见 ASCII 且不含空白/分号/逗号 |
| `--out <DIR>` | 必填（或配置 `out`） | 默认下载目录 |
| `--state-dir <DIR>` | — | 状态目录：持久化 torrent 列表/文件选择/暂停/限速/队列/完成标记与 fastresume，重启恢复 |
| `--config <PATH>` | — | TOML 配置文件（见 §4） |
| `--listen-port <PORT>` | 6881 | 共享 BT 入站监听端口（`0` 随机；按 `info_hash` 路由到各 torrent） |
| `--no-seed` | 关 | 下载完成后不做种（完成态为 `done`） |
| `--max-down <B/s>` / `--max-up <B/s>` | 0（不限） | 全局限速初值 |
| `--max-active-downloads N` / `--max-active-seeds N` | 0（不限） | 队列并发上限初值（其余任务 `queued`） |
| `--ipv4-only` | 关 | 仅使用 IPv4 |
| `--announce-ip <IP>` / `--announce-port <PORT>` | — | 通告地址/端口 |
| `--socks5 <ADDR>` / `--socks5-user <USER>` / `--socks5-password <PASS>` | — | 出站 SOCKS5 代理与凭据（凭据需成对） |
| `--encrypt <POLICY>` | `disabled` | 出站 MSE/PE 策略（`disabled`/`enabled`/`forced`）；入站始终同时接受明文与加密 |
| `--no-dht` | 关（DHT 默认启用） | 关闭 DHT |
| `--dht-bootstrap <HOST:PORT>` | 默认公网路由器列表 | DHT bootstrap 节点（可重复，替代默认列表；与 `--no-dht` 互斥） |

- DHT 默认启用（M28 适配）：默认 bootstrap 为 `router.bittorrent.com:6881`、`router.utorrent.com:6881`、`dht.transmissionbt.com:6881`（启动时解析域名，仅取 IPv4）；每个 torrent 与 magnet 元数据获取各启动一个 DHT 节点（随机 UDP 端口）。离线/测试可用 `--no-dht` 关闭。
- 状态目录（`--state-dir`）：创建 `<DIR>/session.json`（`version = 1` 会话快照）、`<DIR>/torrents/<info_hash>.torrent`、`<DIR>/fastresume/<info_hash>.state`；各变更点原子写入（临时文件 + rename）；重启恢复列表/id、文件选择、限速、队列上限、`paused`（保持暂停）、`completed`（占做种槽，按本次 `--no-seed` 进入 `seeding` 或 `done`），损坏条目跳过并记日志。
- 静态资源：当前工作目录存在 `web/dist/index.html` 时用文件系统（开发模式）；否则使用构建时嵌入的资源（发布单二进制）；都没有时静态路径 404（API 仍可用）。`/assets/*` 长缓存（`max-age=31536000, immutable`），HTML `no-cache`。
- 持久化设置优先级：CLI 显式 > 配置文件 > 状态文件保存值 > 默认 0（全局限速与队列上限）。`--config` 的通用优先级：CLI 显式 > 配置文件 > 默认。

## 4. TOML 配置文件

`--config <PATH>` 指定的 TOML 顶层键与 `btd serve` 参数同名（snake_case），全部可选；未知键被拒绝（`deny_unknown_fields`）；相对路径（`out`、`state_dir`）相对于配置文件所在目录解析（CLI 的相对路径仍相对当前工作目录）。

| 键 | 类型 | 对应参数 / 说明 |
|---|---|---|
| `port` | 整数 | `--port`（HTTP 端口） |
| `listen_port` | 整数 | `--listen-port`（BT 入站端口） |
| `out` | 字符串 | `--out`（默认下载目录） |
| `state_dir` | 字符串 | `--state-dir`（状态目录） |
| `no_seed` | 布尔 | `--no-seed` |
| `max_down` | 整数（字节/秒） | `--max-down` |
| `max_up` | 整数（字节/秒） | `--max-up` |
| `max_active_downloads` | 整数 | `--max-active-downloads` |
| `max_active_seeds` | 整数 | `--max-active-seeds` |
| `ipv4_only` | 布尔 | `--ipv4-only` |
| `announce_ip` | IP 字符串 | `--announce-ip` |
| `announce_port` | 整数 | `--announce-port` |
| `socks5` | `IP:端口` 字符串 | `--socks5` |
| `socks5_user` | 字符串 | `--socks5-user`（需与 `socks5_password` 成对） |
| `socks5_password` | 字符串 | `--socks5-password` |
| `encrypt` | `"disabled"` / `"enabled"` / `"forced"` | `--encrypt`（大小写敏感） |
| `bind` | IP 字符串 | `--bind`（非回环地址需同时设置 `token`） |
| `token` | 字符串 | `--token`（明文落盘，注意文件权限） |
| `dht` | 布尔 | `false` 关闭 DHT（默认启用；`--dht-bootstrap` 可覆盖该关闭） |
| `dht_bootstrap` | 字符串数组 | DHT bootstrap 节点列表（替代默认列表） |

示例：

```toml
port = 3030
bind = "127.0.0.1"
token = "change-me-不可提交到仓库"
out = "downloads"
state_dir = "state"
max_down = 0
max_up = 0
max_active_downloads = 3
max_active_seeds = 5
encrypt = "enabled"
dht = true
dht_bootstrap = ["router.bittorrent.com:6881", "dht.transmissionbt.com:6881"]
```

非法配置（未知键、类型/枚举错误、缺失文件、socks5 凭据不成对）报错并以退出码 1 结束；`--out` 缺失（且配置无 `out`）为用法错误退出码 2。

## 5. Web UI 使用指南

启动 `btd serve --out <dir>` 后打开 `http://127.0.0.1:3030/`（远程访问时用 `/?token=<令牌>` 首次打开并设置 Cookie）。

- **左侧栏**：品牌标识；状态筛选（全部/下载中/做种中/校验中/排队中/已暂停/已完成/出错，带计数）；底部后端连接状态点与全局限速摘要。
- **工作区顶栏**：当前筛选视图标题；「添加 Torrent」（打开添加对话框）；对选中项的暂停/恢复/删除（支持多选，删除经确认对话框）；设置；主题切换（浅色/深色/跟随系统）；语言切换（中文/English）。
- **传输总览**：全局实时下载/上传速度大数字与下载中/做种中/连接数/已完成计数（数据来自 `GET /api/v1/transfer` 与 SSE `transfer` 事件，每秒刷新）。
- **添加 Torrent 对话框**：粘贴 magnet 磁力链接（需带 `tr=` tracker 或依赖默认启用的 DHT）或 `http(s)` `.torrent` 链接 → 「添加」（解析/下载期间显示「正在添加…」，失败在对话框内显示原因）；「选择 .torrent 文件」切换到本地文件；也可直接把 `.torrent` 拖到页面任意位置。
- **任务表格**：搜索（名称/info_hash）、点击列头排序（`aria-sort`）、表头全选与行多选；列含文件类型徽标、大小、进度条+百分比、状态、peer 数、下载/上传速度、已下载、行内暂停/恢复/删除；空/加载/无匹配状态；点击行打开详情。
- **详情抽屉**（点击任务或行内按钮）：概览（保存路径、各字段）、文件（勾选/优先级 skip/normal/high）、Peers（地址/方向/传输/加密/速率，1 Hz 采样）、Trackers（URL/层级）、限速（每任务 `max_down_bps`/`max_up_bps`）。
- **设置**：全局限速、队列并发上限、主题、语言（持久化到浏览器本地存储）。键盘：`Esc` 关闭弹窗/抽屉；抽屉与弹窗带 `role`/`aria-*` 标注。
- 移动端基本响应式（窄屏侧栏横向筛选条、按钮隐藏文字、抽屉全屏）。

## 6. 远程访问与安全（摘要）

- 默认只监听 `127.0.0.1`；远程访问用 `--bind <IP> --token <强随机令牌>`（或保持回环并在反向代理后配置令牌/访问控制）。
- 令牌三种携带方式：`Authorization: Bearer <token>`（脚本/API 首选）、`?token=<token>`（EventSource 与浏览器首次打开）、Cookie `shoals_token`（`GET /?token=` 打开 HTML 时下发 `HttpOnly; SameSite=Strict`）。
- 强烈建议置于启用 HTTPS 的反向代理（Caddy/nginx）之后；`btd serve` 自身只提供明文 HTTP。
- 每客户端 IP 令牌桶限流（突发 120、持续 60 请求/秒，超限 429 + `Retry-After: 1`）；Host/Origin 校验防 CSRF/DNS rebinding（非回环绑定时 `Origin` 必须与 `Host` 同源或为回环页面）。
- 完整细则与风险清单见 README「安全与远程访问」与 [`security.md`](security.md)。

## 7. 诊断与排错

- 先跑 `btd doctor`（JSON 模式 `btd doctor --json`）检查端口占用、目录可写性、`web_dist`、DHT bootstrap 可达性。
- 日志：`btd -v serve ...`（debug）或 `RUST_LOG=btd_core::dht=debug,btd_core::magnet=debug`；日志写 stderr，带 `info_hash`/`peer`/`piece`/`dht_port` 等字段。
- 常见问题：
  - 网页添加磁力报 `metadata_failed`「没有可用的 peer」：磁力无 `tr=` 且 DHT 未启用/不可达（检查 `btd doctor` 的 `dht_bootstrap`，确认 `--no-dht` 未设置；离线环境可加 `tr=` 或使用 `--dht-bootstrap` 指向可达节点）。
  - 报「获取磁力元数据超时」（504）：整体 60 s 内未完成（候选 peer 不可达/握手失败）；`-v` 日志会列出每个 peer 的失败原因（`early eof`/连接超时/被拒等）。
  - 端口被占用：`--port`/`--listen-port` 换端口（`0` 随机）；或 `btd doctor --port N --listen-port M` 定位。
  - 远程访问 401：确认 `--token` 已设置并携带令牌（浏览器用 `/?token=` 首次打开）；403：检查 Host/Origin（反向代理需保留 Host 或与 Origin 同源）。
  - `btd serve` Web 页面 404：当前目录未找到 `web/dist` 且二进制未内嵌前端——先 `cd web && npm ci && npm run build` 再重启，或使用发布版二进制（内嵌）。
- 压测与基准：`scripts/soak-24h.sh [秒数]`（release soak，日志写 `logs/`）；`cargo bench -p btd-core --bench core|io`；E2E：`cd web && npm ci && npx playwright install chromium && npm run build && npm run e2e`。

## 8. 更多文档

| 文档 | 内容 |
|---|---|
| [`api.md`](api.md) | HTTP `/api/v1` 端点/DTO/SSE/错误码/版本化策略与 CLI 输出/JSON 契约 |
| [`protocols.md`](protocols.md) | 协议支持矩阵（BEP 列表与已知限制） |
| [`architecture.md`](architecture.md) | 架构、模块职责、不变量、测试体系与贡献指南 |
| [`security.md`](security.md) | 威胁模型、资源上限清单、fuzz 与依赖审计 |
| [`interop.md`](interop.md) | 互操作矩阵、手动验收清单、公网实测与 soak 说明 |
| [`benchmarks.md`](benchmarks.md) | 性能基准（M26 对比与 M34 复测）与 soak 记录 |
| [`licenses.md`](licenses.md) | 项目许可与第三方依赖许可证 |
| [`plan.md`](plan.md) | 需求规范、里程碑任务单与实现状态 |
| [`../CHANGELOG.md`](../CHANGELOG.md) | 版本更新记录（SemVer） |
