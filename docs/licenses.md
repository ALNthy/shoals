# 第三方依赖与许可证声明

> 对应 `docs/plan.md` §6 M35 任务单。项目自身以 **GPL-3.0-only** 许可（见根 `Cargo.toml` 的 `[workspace.package] license` 与仓库 `LICENSE`（若未提供，请以 GPL-3.0 全文随发布分发））。

## 1. 直接依赖（Rust workspace）

| crate | 版本 | 许可证 | 用途 |
|---|---|---|---|
| `anyhow` | 1.0 | MIT OR Apache-2.0 | `btd` 错误处理 |
| `axum` | 0.8 | MIT | `btd` HTTP 服务（API/SSE；multipart）；`btd-core` dev（mock tracker） |
| `clap` | 4.6 | MIT OR Apache-2.0 | CLI 参数解析 |
| `criterion` | 0.8 | Apache-2.0 OR MIT | 基准（dev） |
| `hex` | 0.4 | MIT OR Apache-2.0 | hex 编解码 |
| `proptest` | 1.11 | MIT OR Apache-2.0 | 属性测试（dev） |
| `rand` | 0.8 / 0.9 / 0.10 | MIT OR Apache-2.0 | 随机数（peer_id、事务 id、DHT node id 等） |
| `reqwest` | 0.12 | MIT OR Apache-2.0 | HTTP 客户端（tracker/web seed/magnet 链接下载；rustls-tls + socks） |
| `serde` | 1.0 | MIT OR Apache-2.0 | 序列化/反序列化 |
| `serde_json` | 1.0 | MIT OR Apache-2.0 | JSON API 与 `--json` 输出 |
| `sha1` | 0.10 | MIT OR Apache-2.0 | v1 piece/info_hash 校验 |
| `sha2` | 0.10 | MIT OR Apache-2.0 | v2 Merkle/btmh 校验 |
| `tempfile` | 3.27 | MIT OR Apache-2.0 | 测试临时目录（dev） |
| `thiserror` | 2.0 | MIT OR Apache-2.0 | `btd-core` 错误枚举 |
| `tokio` | 1.55 | MIT | 异步运行时/网络/同步原语（含 fuzz crate） |
| `tokio-stream` | 0.1 | MIT | SSE 流适配 |
| `tokio-util` | 0.7 | MIT | `CancellationToken`/`SyncIoBridge` |
| `toml` | 1.2 | MIT OR Apache-2.0 | `btd serve --config` TOML 配置 |
| `tower-http` | 0.6 | MIT | 静态文件服务（`ServeDir`/`ServeFile`） |
| `tracing` | 0.1 | MIT | 结构化日志事件 |
| `tracing-subscriber` | 0.3 | MIT | 日志输出（stderr、`EnvFilter`） |
| `url` | 2.5 | MIT OR Apache-2.0 | URL 解析 |
| `libfuzzer-sys` | 0.4 | Apache-2.0 OR MIT | `fuzz/` 目标（不加入主 workspace/发布二进制） |

工作区内部 crate：`btd-core`、`btd`、`fixturegen` 均为 GPL-3.0-only（`version.workspace = true` 继承根 `Cargo.toml`）。

## 2. 直接依赖（前端 npm）

| 包 | 版本 | 许可证 | 用途 |
|---|---|---|---|
| `vue` | 3.5.49 | MIT | 前端框架 |
| `naive-ui` | 2.45.3 | MIT | UI 组件库 |
| `pinia` | 4.1.1 | MIT | 状态管理 |
| `vite` | 8.4.6 | MIT | 构建/开发服务器（dev） |
| `@vitejs/plugin-vue` | 6.1.2 | MIT | Vite Vue 插件（dev） |
| `typescript` | 6.0.3 | Apache-2.0 | 类型检查（dev） |
| `vue-tsc` | 3.4.5 | MIT | Vue 类型检查（dev） |
| `@playwright/test` | 1.66.1 | Apache-2.0 | E2E 测试（dev） |

## 3. 间接依赖许可证统计（Rust）

`cargo metadata --format-version 1` 解析结果（2027-01-02，workspace 依赖闭包共 254 个包，含 3 个自身 GPL-3.0-only crate）：

| 许可证表达式 | 包数 |
|---|---|
| MIT OR Apache-2.0 | 134 |
| MIT | 41 |
| Unicode-3.0 | 18 |
| Apache-2.0 OR MIT | 17 |
| MIT/Apache-2.0 | 9 |
| Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT | 5 |
| Apache-2.0 | 4 |
| GPL-3.0-only | 3 |
| Unlicense OR MIT | 3 |
| Unlicense/MIT | 2 |
| Apache-2.0 OR ISC OR MIT | 2 |
| MIT OR Apache-2.0 OR LGPL-2.1-or-later | 2 |
| BSD-2-Clause OR Apache-2.0 OR MIT | 2 |
| ISC | 2 |
| BSD-3-Clause、Apache-2.0 OR BSL-1.0、Apache-2.0 / MIT、CDLA-Permissive-2.0、MIT AND BSD-3-Clause、MIT OR Apache-2.0 OR Zlib、Zlib OR Apache-2.0 OR MIT、Apache-2.0 AND ISC、(MIT OR Apache-2.0) AND Unicode-3.0、(Apache-2.0 OR MIT) AND BSD-3-Clause | 各 1 |

全部为宽松/ copyleft 兼容许可（GPL-3.0-only 的 3 个为本项目自身 crate）；未发现与 GPL-3.0-only 不兼容的强制 copyleft 依赖（`LGPL-2.1-or-later` 仅作为多选之一出现）。

## 4. 生成完整清单

```bash
# Rust：列出闭包内每个包的 name/version/license
cargo metadata --format-version 1 --offline | python -c "import json,sys; m=json.load(sys.stdin); [print(p['name'], p['version'], p.get('license') or 'UNKNOWN') for p in sorted(m['packages'], key=lambda p: p['name'])]"
# 前端直接依赖：查看 web/node_modules/<pkg>/package.json 的 license 字段（或 `npm ls --all`）
npm ls --prefix web --all
```

> 说明：上表统计为依赖闭包（含 dev/bench/fuzz 相关 crate 的并集近似：workspace `cargo metadata` 闭包）；发布二进制只包含运行时依赖。GPL-3.0-only 要求分发二进制时同时提供对应源代码；发布包（`scripts/release-package.sh` / GitHub Release）提供二进制与源码仓库链接。
