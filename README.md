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

## 运行

```bash
cargo run -p btd -- --help
```

子命令：`info`（M1）、`peers`（M2）、`probe`（M3）、`download`（M4/M5：多 peer、多文件、续传）、`serve`（M6：本地守护进程 + HTTP API）——均已实现。

下载（M5：多 peer、多文件、续传；`--peer` 可重复且可选，候选与 tracker 返回的 peers 合并）：

```bash
cargo run -p btd -- download <torrent> --out <dir> [--peer 127.0.0.1:6881 ...]
```

- 输出目录已有数据时会先重校验（续传），只下载缺失/损坏的 piece；
- 进度行与 tracing 日志写 stderr，完成时 stdout 输出一行结果；Ctrl-C 取消后已落盘的 piece 保留，可再次运行续传。

## 守护进程与 HTTP API（serve）

```bash
cargo run -p btd -- serve --port 3030 --out <dir>
```

- 只监听 `127.0.0.1`（默认端口 3030；`--port 0` 由系统分配，启动时 stderr 打印 `listening on http://127.0.0.1:<port>`）；`--out` 为默认下载目录；同时托管 `web/dist` 静态资源（未知路径回退 `index.html`）。
- API（前缀 `/api/v1`）：
  - `GET /session`：版本与默认下载目录；
  - `GET /torrents`：摘要列表；`POST /torrents`：multipart 上传 `.torrent`（字段 `file`，≤ 10 MiB）；
  - `GET /torrents/{id}`：详情（摘要 + 文件列表）；`DELETE /torrents/{id}?delete_files=false`：移除；
  - `GET /events`：SSE（1 Hz `snapshot` + 即时 `added`/`completed`/`error`/`removed`）。
- pause/resume 尚未实现（`POST /torrents/{id}/pause|resume` 返回 501）；错误统一为 `{code, message}` JSON；校验 `Host`/`Origin` 只允许本机；Ctrl-C 优雅退出并取消所有任务。

## Web 前端（web）

- 技术栈：Vue 3 + Vite + TypeScript；不引 UI 组件库与状态管理库。依赖源在 `web/.npmrc` 中设为 npmmirror 镜像。
- 开发：先在一个终端运行 `cargo run -p btd -- serve --port 3030 --out <dir>`，再在另一个终端：

```bash
cd web
npm install
npm run dev   # Vite 把 /api（含 SSE）代理到 127.0.0.1:3030
```

- 构建与校验：`cd web && npm ci && npx vue-tsc --noEmit && npm run build`（产物在 `web/dist`，已 gitignore）；生产环境由 `btd serve` 托管 `web/dist`（SPA 回退 `index.html`；`/assets/` 下 hash 资源长缓存，HTML `no-cache`）。
- 功能：列表页（进度条、速度、状态、错误；添加按钮与拖拽上传 `.torrent`；带确认的删除，可选同时删除文件）；详情页（进度、速率、peer 数、文件列表）；1 Hz SSE 快照实时更新；断线时提示并以指数退避自动重连（期间回退轮询）。

## 生成测试夹具（fixturegen）

```bash
cargo run -p fixturegen -- --out /tmp/btd-fx --name sample --size 40000 --piece-length 16384
```

生成确定性的 `<out>/<name>.bin` 与对应的单文件 `<out>/<name>.torrent`（`info.name` 为 `<name>.bin`；可加 `--announce <url>`）。

## 与 rqbit 互通测试

M3 起可用 [rqbit](https://github.com/ikatson/rqbit) 作为真实对端做手动或 ignored 的互通测试（见 `docs/plan.md` §5）：

- 做种：`rqbit download -o <dir> <file>.torrent`（数据已在目录中；若需 overwrite 相关开关，以 `rqbit --help` 为准），监听地址看日志。
- 注意：rqbit 默认 HTTP API 也使用 `127.0.0.1:3030`，与 `btd serve` 默认端口冲突，测试时错开端口。
- 互通测试需要本机安装 rqbit，不进 CI；CI 只跑离线测试。

## 许可证

本项目采用 [GNU General Public License v3.0](LICENSE)（SPDX：`GPL-3.0-only`）。
