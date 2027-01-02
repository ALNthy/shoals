# HTTP API 与 CLI 输出契约（`/api/v1` 定稿，M32）

> 对应 `docs/plan.md` §6 M32 任务单与 §9.2 M32。本文档是 shoals `btd` 对外接口的**稳定契约**：
> 由 `crates/btd/src/serve.rs` 的契约测试（`api_contract_dto_field_sets_match_documented_schema`、
> `contract_docs_cover_dto_fields_error_codes_events_and_cli_json`）与 `crates/btd/tests/cli.rs` 的快照测试守护；
> 修改实现时须同步更新本文档与 CHANGELOG。

## 1. 概述

- 基址：`http://127.0.0.1:3030`（`btd serve --port <PORT>`；`--bind <IP>` 显式指定非回环地址时必须同时设置 `--token`，见 README「安全与远程访问」）。
- 路径前缀：`/api/v1`；请求/响应体为 UTF-8 JSON（`Content-Type: application/json`），文件上传为 `multipart/form-data`。
- 鉴权（M29）：设置 `--token` 后**全部**请求（`/api/v1/*`、SSE、静态资源）需携带令牌：`Authorization: Bearer <token>`、查询参数 `?token=<token>` 或 Cookie `shoals_token`；`/api/` 未授权返回 401 JSON `{code:"unauthorized"}` 并带 `WWW-Authenticate: Bearer`。
- Host/Origin：回环绑定仅允许 `localhost`/`127.0.0.1`/`[::1]`；非回环绑定时 `Origin` 必须与 `Host` 同源或为回环页面，否则 403 `forbidden`。
- 限流（M29）：按客户端 IP 令牌桶（突发 120、持续 60 请求/秒），超限返回 429 `rate_limited` 并带 `Retry-After: 1`。
- 静态资源：非 `/api/` 路径由 `web/dist` 托管，未知路径回退 `index.html`（SPA）。

## 2. 版本化与弃用策略

- 主版本体现在路径前缀 `/api/v1`；`SessionInfo.version` 是**软件版本**（SemVer，`Cargo.toml` 的 version），不是 API 版本。
- **兼容变更**（不升主版本）：新增响应字段、新增可选请求字段、新增错误码、新增 SSE 事件、新增 `state` 枚举值、放宽输入校验。
- **破坏性变更**（必须发布 `/api/v2` 并保留 `/api/v1` 至少一个 minor 版本周期）：删除或重命名字段/端点/事件、改变字段类型或语义、改变错误码含义或 HTTP 状态码、收紧校验。
- 弃用流程：在本文档对应条目标注 `deprecated (since x.y; removed no earlier than vN)` 并写入 CHANGELOG 与下方「变更记录」；当前**没有**已弃用的端点、字段或事件。
- 客户端契约：必须忽略未知 JSON 字段、未知 SSE 事件与未知 `state` 值（按通用状态显示）；除 `--json`/人类可读结构外，`message` 文本不保证逐字稳定，不应被机器解析。

## 3. 端点

| 方法与路径 | 请求 | 成功响应 | 错误码 |
|---|---|---|---|
| `GET /api/v1/session` | 无 | 200 `SessionInfo` | 401/403/429 |
| `PATCH /api/v1/session` | `{max_down_bps?, max_up_bps?, max_active_downloads?, max_active_seeds?}`（均可选，缺省保持原值） | 200 `SessionInfo` | 400 `invalid_request` |
| `GET /api/v1/transfer` | 无 | 200 `TransferInfo`（全局传输统计） | 401/403/429 |
| `GET /api/v1/torrents` | 无 | 200 `TorrentSummary[]`（按 `id` 升序） | — |
| `POST /api/v1/torrents` | 两种请求体：`multipart/form-data` 上传 `.torrent`（字段 `file`，≤ 10 MiB）；或 `application/json` `{"link": "..."}`（`magnet:` 磁力或 `http(s)://` `.torrent` 链接） | 201 `TorrentSummary` | 400 `invalid_request`/`invalid_torrent`；409 `duplicate_info_hash`；413 `torrent_too_large`；502/504 `metadata_failed`/`torrent_fetch_failed` |
| `GET /api/v1/torrents/{id}` | 无 | 200 `TorrentDetail` | 400 `invalid_request`（id 非正整数）；404 `not_found` |
| `DELETE /api/v1/torrents/{id}?delete_files=false` | 查询参数 `delete_files`（可选，默认 `false`） | 204 无响应体 | 400 `invalid_request`；404 `not_found` |
| `POST /api/v1/torrents/{id}/pause` | 无 | 200 `TorrentDetail` | 400 `invalid_request`；404 `not_found`；409 `invalid_state` |
| `POST /api/v1/torrents/{id}/resume` | 无 | 200 `TorrentDetail` | 400 `invalid_request`；404 `not_found`；409 `invalid_state` |
| `PATCH /api/v1/torrents/{id}/files` | `{"priorities": ["normal","skip",...]}`（长度等于文件数，每项 `skip`/`normal`/`high`，至少一个非 `skip`） | 200 `TorrentDetail` | 400 `invalid_request`；404 `not_found`；409 `invalid_state` |
| `PATCH /api/v1/torrents/{id}/limits` | `{"max_down_bps": u64, "max_up_bps": u64}`（两项均必填，0 = 不限） | 200 `TorrentDetail` | 400 `invalid_request`；404 `not_found` |
| `GET /api/v1/events` | 无（SSE，`text/event-stream`） | 200 事件流（见下） | 401/403/429 |

未知的 `/api/v1/*` 路径返回 404 `not_found`。

## 4. DTO schema

### `TorrentSummary`

| 字段 | 类型 | 说明 |
|---|---|---|
| `id` | u64 | 会话内唯一 id（正整数） |
| `name` | string | torrent 名称 |
| `info_hash` | string | 40 位小写 hex |
| `state` | string | `queued` / `verifying` / `downloading` / `done` / `error` / `paused` / `seeding`（客户端须容忍未来新增值） |
| `total_bytes` | u64 | 数据流总字节数 |
| `downloaded_bytes` | u64 | 已校验完成字节数 |
| `progress` | number | 0.0–1.0 |
| `down_bps` | u64 | 当前下载速率（字节/秒，1 Hz 差分） |
| `up_bps` | u64 | 当前上传速率（字节/秒） |
| `peers` | u64 | 已连接 peer 数（暂停任务为 0） |
| `error` | string \| null | 错误原因（仅 `error` 状态非空） |

### `TorrentDetail`

包含 `TorrentSummary` 全部字段（flatten）外加：

| 字段 | 类型 | 说明 |
|---|---|---|
| `files` | `FileDto[]` | 文件列表（按 metainfo 顺序） |
| `max_down_bps` | u64 | 每 torrent 下载限速（0 = 仅全局） |
| `max_up_bps` | u64 | 每 torrent 上传限速（0 = 仅全局） |
| `out_dir` | string | 保存路径（默认下载目录） |
| `trackers` | `TrackerDto[]` | 配置的 tracker（不含实时 announce 状态） |
| `peer_list` | `PeerDto[]` | 当前活跃 peer 连接（1 Hz 采样；字段名避开摘要的 `peers`） |

- `FileDto`：`path`（string，`/` 连接的相对路径）、`length`（u64）、`priority`（`skip` / `normal` / `high`）。
- `TrackerDto`：`url`（string）、`tier`（u32，从 1 开始）。
- `PeerDto`：`addr`（string，`ip:port`）、`direction`（`outbound` / `inbound`）、`transport`（`tcp` / `utp`）、`encrypted`（bool，是否 MSE/RC4 消息流）、`down_bytes`（u64）、`up_bytes`（u64）、`down_bps`（u64）、`up_bps`（u64；新出现的 peer 首秒为 0）。

### `SessionInfo`

`version`（string，软件 SemVer）、`default_out_dir`（string）、`max_down_bps`（u64）、`max_up_bps`（u64）、`max_active_downloads`（u64）、`max_active_seeds`（u64）。

### `TransferInfo`（`GET /transfer` 与 SSE `transfer` 事件）

| 字段 | 类型 | 说明 |
|---|---|---|
| `down_bps` | u64 | 全局下载速率（所有 torrent 之和） |
| `up_bps` | u64 | 全局上传速率 |
| `connections` | u64 | 已连接 peer 数之和（暂停任务计 0） |
| `downloaded_bytes` | u64 | 累计已下载字节之和 |
| `uploaded_bytes` | u64 | 累计已上传字节之和 |
| `counts` | `TorrentCounts` | 各状态数量 |
| `max_down_bps` | u64 | 全局下载限速（0 = 不限） |
| `max_up_bps` | u64 | 全局上传限速（0 = 不限） |
| `max_active_downloads` | u64 | 最大同时下载任务数（0 = 不限） |
| `max_active_seeds` | u64 | 最大同时做种任务数（0 = 不限） |

`TorrentCounts`：`all`、`queued`、`verifying`、`downloading`、`paused`、`done`、`seeding`、`error`（均为 u64）。

### 请求体

- `POST /torrents` JSON：字段 `link`（string，`{"link": "..."}`；trim 后非空、≤ 8192 字节；以 `magnet:` 或 `http://`/`https://` 开头）。
- `PATCH /session` JSON：`max_down_bps`、`max_up_bps`、`max_active_downloads`、`max_active_seeds` 均可选；未知字段忽略。
- `PATCH /torrents/{id}/files` JSON：字段 `priorities`（string[]，`{"priorities": ["normal", "skip", ...]}`）。
- `PATCH /torrents/{id}/limits` JSON：`{"max_down_bps": u64, "max_up_bps": u64}`。
- `DELETE /torrents/{id}` 查询参数：`delete_files`（bool，默认 `false`）。

## 5. 错误响应

所有 `/api/*` 错误响应体统一为 `{"code": string, "message": string}`（`message` 为中文人类可读说明，不保证逐字稳定；`code` 稳定）。

| HTTP | `code` | 场景 |
|---|---|---|
| 401 | `unauthorized` | 启用 `--token` 后缺少/错误令牌 |
| 403 | `forbidden` | Host/Origin 校验失败 |
| 429 | `rate_limited` | 超过每 IP 限流（带 `Retry-After: 1`） |
| 400 | `invalid_request` | 参数/JSON/链接/优先级非法，或 torrent id 非正整数 |
| 400 | `invalid_torrent` | `.torrent` 内容非法（上传、链接下载或 JSON 无法解析） |
| 413 | `torrent_too_large` | `.torrent` 或上传请求体/链接下载超过 10 MiB 上限 |
| 409 | `duplicate_info_hash` | 已存在相同 `info_hash` 的 torrent |
| 404 | `not_found` | torrent id 或 API 路径不存在 |
| 409 | `invalid_state` | 当前状态不允许该操作（如暂停已完成/出错任务、运行中修改文件选择） |
| 502 / 504 | `metadata_failed` | magnet 元数据获取失败 / 整体超时（60 s） |
| 502 / 504 | `torrent_fetch_failed` | `.torrent` 链接下载失败 / 超时（20 s） |

## 6. SSE 事件（`GET /api/v1/events`）

`Content-Type: text/event-stream`；每条事件为 `event: <名称>` + `data: <JSON>`（单行）。客户端断线重连后以新的 `snapshot`/`transfer` 覆盖状态。

| 事件 | data（JSON） | 触发 |
|---|---|---|
| `snapshot` | `TorrentSummary[]` | 每 1 Hz 广播全部摘要 |
| `transfer` | `TransferInfo` | 每 1 Hz 随 `snapshot` 广播 |
| `added` | `TorrentSummary` | 添加 torrent（上传或链接）成功 |
| `completed` | `TorrentSummary` | 下载完成（校验通过进入 `seeding`/`done`） |
| `error` | `TorrentSummary` | 任务进入 `error` 状态 |
| `paused` | `TorrentSummary` | 暂停成功 |
| `resumed` | `TorrentSummary` | 恢复成功 |
| `removed` | `{"id": u64}` | 删除成功 |

## 7. CLI 输出契约

- 退出码（稳定）：0 成功；1 可处理失败（stderr 以 `error:` 开头）；2 用法错误（clap 解析失败、`UsageError`，如缺少 `--out`）。
- 流约定：结果写 stdout；进度行（`download` 每秒 `progress: <done>/<total> pieces, <bytes>/<total> bytes, peers=<n>`）、tracing 日志与错误写 stderr。
- `--json` 覆盖：`info`、`peers`、`probe`、`download`、`doctor`；`serve`（`btd serve`）是长驻守护进程，不提供 `--json`。启用时 stdout 只输出一个合法 JSON 文档（`info`、`doctor` 为 pretty；`peers`、`probe`、`download` 为单行 compact），不混入进度或日志。兼容变更规则同第 2 节（新增字段兼容，删除/重命名需大版本）。
- 人类可读输出（稳定，由快照测试保护）：`info` 文本、`peers` 文本、`probe` 文本（`Connected:` / `Peer ID:` / `Reserved:` / `Extensions:` / `Pieces:` / `Have:` 行）、`download` 完成行 `Downloaded <name> (<total_bytes> bytes, <pieces> pieces) to <out_dir>`、`doctor` 每行 `[ok|warn|fail] <name>: <detail>`。

### CLI JSON 字段

| 子命令 | 字段 |
|---|---|
| `info --json` | `name`、`info_hash`、`single_file`、`total_length`、`piece_length`、`piece_count`、`private`、`trackers`（string[]）、`files`（`{path, length}`[]） |
| `peers --json` | `peers`（string[]）、`trackers`（每项 `url`、`ok`、`interval`、`peers`、`error`） |
| `probe --json` | `addr`、`peer_id`、`reserved`、`extensions`（`extended`、`dht`、`fast`）、`pieces`（`have`、`total`）\| null、`have`（u32[]） |
| `download --json` | `name`、`info_hash`、`out_dir`、`total_bytes`、`piece_count`、`resumed_pieces`、`downloaded_pieces`、`peers_used`、`seeding` |
| `doctor --json` | `ok`（bool）、`version`、`checks`（每项 `name`、`status`、`detail`；`status` 为 `ok`/`warn`/`fail`） |

## 8. 契约测试与变更记录

- 契约测试：`serve::tests::api_contract_dto_field_sets_match_documented_schema`（字段集合快照）、`serve::tests::contract_docs_cover_dto_fields_error_codes_events_and_cli_json`（文档覆盖全部字段/错误码/事件/子命令/CLI JSON 字段）、`crates/btd/tests/cli.rs` 全部快照与退出码用例。
- 变更记录：
  - 2027-01-02（M32）：首次定稿 `/api/v1` 与 CLI 输出/JSON 契约（依据 M6–M31 实现，无行为改动）。
