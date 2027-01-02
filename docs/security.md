# 安全模型与资源上限审计（M30）

> 对应 `docs/plan.md` §6 M30 任务单与 §9.2 M30。所有对端、种子、magnet、tracker、DHT、PEX 与 HTTP API 请求方输入均视为**不可信**：解析器不 panic、错误携带位置/原因、内存分配与输入长度同阶，并由下表的上限约束。

## 1. 信任边界与威胁模型

| 区域 | 可信度 | 说明 |
|---|---|---|
| 本地用户 / CLI 参数 / 配置文件 / 状态目录 | 可信（用户本机） | 状态目录/输出目录的权限由用户负责 |
| `.torrent` 文件 / 上传 multipart / 链接添加（magnet、http(s) `.torrent`） | **不可信** | 校验大小、bencode 结构、路径组件（含 Windows 规则）、符号链接 |
| 对端 peer（TCP/uTP、明文/MSE）、入站连接 | **不可信** | 消息帧上限、握手超时、bitfield/piece 校验、重复/越界块忽略、入站并发上限 |
| tracker（HTTP/UDP）、DHT 节点、PEX 报文、web seed、magnet `ut_metadata` | **不可信** | 响应解析有界、候选数量与查找节点上限、元数据哈希校验后才使用 |
| HTTP API / Web 客户端（回环或经 `--bind` + `--token`） | 未鉴权时仅回环；远程必须令牌 | M29：Host/Origin 校验、令牌常量时间比较、每 IP 限流；见 README「安全与远程访问」 |
| 反向代理 / TLS | 用户部署 | `btd serve` 自身只提供明文 HTTP，远程访问需反向代理 TLS |

## 2. 资源上限清单

| 资源 / 输入 | 上限 | 实施位置 | 超限行为 |
|---|---|---|---|
| `.torrent` 解析输入 | 10 MiB（`MAX_TORRENT_SIZE`） | `btd_core::metainfo::from_bytes` | `TorrentTooLarge`；API 413 `torrent_too_large` |
| HTTP 上传请求体 | 10 MiB + 64 KiB（`UPLOAD_BODY_LIMIT`） | `btd::serve` 的 `DefaultBodyLimit`（仅 `POST /api/v1/torrents`） | 413 |
| 链接输入 | 8192 字节 | `btd::serve::add_torrent_link` | 400 `invalid_request` |
| `.torrent` URL 下载 | 整体 20 s、响应体 10 MiB、最多 10 次重定向（`build_http_client_with_proxy`） | `btd::serve::fetch_torrent_url` | 504 / 413 / 502 `torrent_fetch_failed` |
| magnet 元数据获取 | 整体 60 s；tracker announce 20 s；DHT 20 s；单 peer 连接/握手 5 s、请求 10 s；并发 16 | `btd::serve::add_torrent_link`、`btd_core::magnet` | 502/504 `metadata_failed` |
| bencode 嵌套深度 | 64 层（`MAX_BENCODE_DEPTH`） | `btd_core::bencode` | 解析错误（带偏移） |
| bencode 字节串/整数 | 字节串长度先与剩余输入比较（不预分配巨量内存）；整数限 `i64` 且拒绝非规范形式 | `btd_core::bencode` | 解析错误 |
| 路径组件（torrent 内） | 相对路径；禁止 `..`/`.`/空组件/`/`/`\`/NUL/盘符/UNC/Windows 保留设备名（`CON` 等）；大小写不敏感重复 | `btd_core::metainfo::validate_component` / `is_reserved_device_name` | 解析错误 |
| 符号链接（输出路径） | 输出目录起逐级 `symlink_metadata` 检查，任何组件为符号链接拒绝 | `btd_core::storage::ensure_no_symlink`（prepare 与每次写入前） | `StorageError::Symlink`（引擎进入 `error` 状态） |
| piece length | ≤ 256 MiB（`MAX_PIECE_LENGTH`） | `btd_core::metainfo` | 解析错误 |
| 消息帧 | ≤ 1 MiB（`MAX_MESSAGE_SIZE`），读长度后立即校验，不分配负载 | `btd_core::peer::message` | `MessageError::TooLarge`，断开连接 |
| 每 peer 在途块 | ≤ `pipeline_depth`（默认 8，最大 16） | `btd_core::engine` / `piece` | 忽略多余块/拒绝请求 |
| 每 torrent 活跃 piece（组装/校验/待写盘） | 4（`MAX_ACTIVE_PIECES`） | `btd_core::piece` | 不再分配新 piece 请求 |
| 读缓存 / 写批次 | 每 `Storage` 读缓存 8 MiB；写批最多 4 piece 或 2 ms | `btd_core::storage` / `engine` | 淘汰/分批 |
| 握手与请求超时 | 连接 10 s、握手 10 s、请求 30 s（serve magnet 5/5/10 s）；serve 入站握手窥视 10 s | `btd_core`、`btd::serve` | 超时关闭连接/记失败 |
| `ut_metadata` | `metadata_size` 1..=10 MiB；分片 16 KiB；拼接后校验 SHA-1/SHA-256 | `btd_core::magnet` | 拒绝该对端 |
| DHT | 路由表每桶 8（`K_BUCKET`）；`peer_store` 每 info_hash ≤100、TTL 30 min；lookup 最多 64 节点、候选池 128、每批 16、请求超时 1 s（serve）；响应大小有界（≤ K 节点或 ≤100 peer） | `btd_core::dht` | 丢弃/截断查询 |
| PEX | 单消息 ≤ 1 MiB 帧上限（内存与输入同阶）；解析条目去重上限由候选集合约束 | `btd_core::pex` / `engine` | 解析错误或忽略 |
| 每 torrent 出站并发连接 | 30（`MAX_CONCURRENT_PEERS`） | `btd_core::peer::manager` | 不建立更多连接 |
| 每 torrent 已建立入站 peer | 30（`max_inbound_peers`），同时上传 ≤4（`max_unchoked_inbound`） | `btd_core::engine` | 拒绝新入站连接 / 排队 |
| serve 共享监听并发入站连接 | 256（`MAX_INBOUND_CONNECTIONS`，RAII 计数） | `btd::serve::run_bt_listener` / `InboundLimiter` | 直接关闭新连接（debug 日志） |
| 入站队列（serve→torrent 与 engine 自建监听） | 有界 64（`INBOUND_BACKLOG`） | `btd_core::engine`、`btd::serve` | 队列满时暂停 accept/投递（内核 backlog 兜底） |
| HTTP API 限流 | 每 IP 突发 120、持续 60 请求/秒；桶表 >1024 IP 清理 60 s 未活跃项 | `btd::serve::rate_limit_guard` | 429 `rate_limited` + `Retry-After: 1` |
| SSE 广播 | 容量 256 事件；慢客户端 lagged 后由下一次 1 Hz 快照覆盖 | `btd::serve` | 丢弃旧事件 |
| 全局限速 / 队列并发 | 用户配置；0 = 不限 | `btd_core::rate` / `btd::serve` | 按配置生效 |

## 3. 威胁用例与测试映射

| 威胁 | 用例 / 测试 |
|---|---|
| 路径穿越、绝对路径、Windows 保留名、分隔符、NUL、大小写重复 | `crates/btd-core/tests/threat_cases.rs::torrent_paths_with_traversal_and_windows_reserved_names_are_rejected`；`metainfo::tests::path_safety_table_*`、`duplicate_paths_are_case_insensitive` |
| symlink 逃逸（目录组件 / 文件 / lazy 写入前被替换） | `storage::tests::prepare_rejects_symlink_dir_component`、`prepare_rejects_symlink_file_and_lazy_write_rechecks`（Unix；Windows 无创建权限时跳过） |
| 磁盘耗尽 / IO 失败（输出路径被目录占用） | `serve::tests::output_path_conflict_reports_error_state_without_crashing`；`storage::tests::write_piece_fails_when_file_missing` |
| 超大长度声明 / 深嵌套 / 非法 bencode（不 OOM、不 panic） | `threat_cases.rs::malicious_bencode_inputs_error_without_panic_or_oom`；`bencode` 单测 |
| 超大分配（消息帧、torrent、metadata） | `threat_cases.rs::oversized_message_frame_is_rejected_before_reading_payload`；`conn::tests::probe_rejects_oversized_message`；`metainfo`/`magnet` 大小上限单测 |
| 慢速攻击（握手只发 1 字节后挂起） | `threat_cases.rs::slow_metadata_peer_times_out_without_hanging`；serve 入站握手窥视/引擎握手超时 |
| 连接泛洪 | `serve::tests::inbound_limiter_enforces_limit_and_releases_on_drop`；有界入站队列（`INBOUND_BACKLOG`）+ 每 torrent `max_inbound_peers` |
| 重复块 / 越界块 / 未请求块 | `piece::tests::duplicate_and_unrequested_blocks_are_ignored`、`engine::tests::duplicate_and_out_of_range_blocks_are_ignored` |
| 恶意 bitfield（长度不符 / 越界访问 / 探测） | `threat_cases.rs::malformed_bitfields_are_rejected`、`peer::conn::tests::probe_rejects_invalid_bitfield`、`peer::bitfield` 单测 |
| 不可信输入不 panic（解析器全集） | `crates/btd-core/tests/fuzz_smoke.rs::parsers_do_not_panic_on_mutated_and_random_inputs`（每次 `cargo test` 运行） |

## 4. fuzz

- 目标（`fuzz/` 独立 cargo-fuzz crate，不加入主 workspace）：`bencode`、`metainfo`、`magnet`、`message`、`dht`、`pex`、`ut_metadata`。
- 本地（无需 nightly/clang）：`cargo test -p btd-core --test fuzz_smoke` —— 确定性伪随机变异输入覆盖同一批解析入口（不 panic）。
- CI：`.github/workflows/ci.yml` 的 `fuzz` job 在 `schedule`（每周一）与 `workflow_dispatch` 时用 nightly + `cargo-fuzz` 运行 `cargo fuzz run <target> -- -max_total_time=60 -rss_limit_mb=2048`（7 个目标，失败即 job 失败）；本地 Windows 未安装 nightly/clang 时不以 libFuzzer 运行，行为等价性由 `fuzz_smoke` 覆盖。
- 手动本地安装 fuzz 工具：`rustup toolchain install nightly`、`cargo install cargo-fuzz --locked`，然后在 `fuzz/` 目录 `cargo fuzz run <target>`。

## 5. 依赖审计（`cargo audit`）

- CI：`audit` job（每次 push/PR）运行 `rustsec/audit-check`，发现未处理的 RustSec 告警即失败。
- 本地执行：`cargo install cargo-audit --locked && cargo audit`。
- 2027-01-02 本地执行记录：`cargo audit` 无法访问 `https://github.com/RustSec/advisory-db.git`（网络连接被重置：`connection reset` / `Could not read advertised ref`），未能在此环境拉取公告库；工具已安装成功（`cargo-audit`），待网络可达时重跑或依赖 CI 的 `audit` job。无已知未处理告警记录。

## 6. 剩余风险与已知限制

- Windows 无管理员/开发者模式时无法创建符号链接，相关测试自动跳过（Unix CI 覆盖）。
- symlink 检查与随后的 `open` 之间存在 TOCTOU 窗口（能改写输出目录内容的本地攻击者已在用户权限内；仅防御预置 symlink）。
- 出站连接无进程级总上限：每 torrent 有 `MAX_CONCURRENT_PEERS`（30）与 magnet 并发 16 的约束，但多 torrent 叠加可建立较多出站连接。
- BT 入站仅按并发上限（256）与每 torrent 上限（30）限制，未按来源 IP 限速/封禁；UDP/HTTP 层拒绝服务依赖操作系统与反向代理。
- DHT 响应遵循 BEP 5（UDP 无源验证），响应大小有界（≤ K 节点或 ≤ `peer_store` 上限）；LSD/端口映射/DHT UDP 的本地网络行为依赖局域网/路由器。
- HTTP API 请求体无总读取超时（仅 `DefaultBodyLimit` 与限流）；慢速 HTTP 攻击应由反向代理与本机防火墙缓解。SSE 长连接只计一次限流。
- 明文 HTTP 直连会暴露令牌与内容：远程访问必须置于 TLS 反向代理之后（见 README「安全与远程访问」）。
- 状态目录/配置文件（含可选 `token`）权限、`--token` 出现在命令行参数中、令牌存 `localStorage`/Cookie 的风险见 README 已知限制。
