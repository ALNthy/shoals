# CLAUDE.md

## 项目

项目名 **shoals**：从零实现的 BitTorrent 下载器（命令行二进制 `btd`）。Rust workspace（`crates/btd-core` 协议与引擎、`crates/btd` CLI + 守护进程、`crates/fixturegen` 测试夹具工具，M3 起）+ `web/`（Vue 3 + Vite + TypeScript，M7 起）。测试夹具在 `fixtures/`，CI 在 `.github/workflows/ci.yml`。

**唯一规范来源：`docs/plan.md`**。按 M0–M10 顺序推进，一次只交一个里程碑（任务单见 plan §6），不提前实现后续内容；每个任务单假定之前的里程碑已验收；规范有歧义时先列问题，不要自行假设。

## 常用命令

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo run -p btd -- <子命令> ...
# 前端（M7 起）
npm ci && vue-tsc --noEmit && npm run build
```

每个里程碑完成后逐条运行任务单里的验收命令，并贴出真实输出。

## 硬约束

- Rust：edition 2024，stable ≥ 1.85（`rust-toolchain.toml`），提交 `Cargo.lock`，`#![forbid(unsafe_code)]`。
- 依赖：不引 BT 库、bencode 库；新增依赖不超出对应任务单列出的清单。
- 错误处理：`btd-core` 用 `thiserror` 枚举（解析错误尽量带字节偏移），`btd` 用 `anyhow`；不可信输入不 panic；库代码对网络/文件输入不 `unwrap`/`expect`。
- CLI 约定：退出码 0 成功 / 1 可处理失败（stderr 以 `error:` 开头）/ 2 用法错误；`--json` 时 stdout 只输出 JSON；人类可读输出格式稳定，测试做快照。
- 日志：`tracing` 写 stderr，字段带 `info_hash`、`peer`、`piece` 等；core 只发事件，由 `btd` 初始化 subscriber。
- 平台：Linux + Windows 双平台（含 CI）；存储 I/O 与路径校验按 plan §3.7 覆盖 Windows 规则。
- 配置与接口：以 CLI 参数为主，无配置文件；HTTP API 只监听 `127.0.0.1:3030`（`--port` 可改），REST + SSE。
- 前端（M7 起；M28 起按用户要求放开）：允许 UI 组件库（naive-ui）与状态管理库（pinia）；图标用内联 SVG（不引图标库）。
- 范围外（至少到 v0.5）：v2/hybrid、MSE 加密、uTP、web seed、限速、UPnP/NAT-PMP、暂停/恢复、远程访问、桌面端（Tauri/Electron）。

## 测试

- 测试禁公网；网络集成测试用 `#[ignore]` 或环境变量开关，CI 只跑离线测试。
- 本地用 `axum` mock tracker；端口一律用 0，不假设 6881/3030 可用。
- 先写测试再实现；不删除、跳过或弱化测试。

## 注释与语言

- 思考过程与回复用中文；代码标识符用英文。
- 注释用中文且完整：每个模块、公共类型与公共函数写文档注释（职责、参数、返回值、错误、边界条件，以及对应的 `docs/plan.md` 条目）。
- 协议细节、关键不变量（plan §3.4）与并发逻辑必须在实现处注明「为什么」；注释随代码同步更新，不保留失效注释。

## 提交信息格式

Conventional Commits 风格，摘要与正文用中文：

- 标题一行：`<type>(<scope>): <中文摘要>`，不加句号，动词开头、尽量简短。
  - `type` 用小写英文：`feat`（新功能/里程碑）、`fix`（修复）、`docs`（文档）、`test`（测试）、`refactor`（重构）、`perf`（性能）、`chore`（杂项）、`ci`（CI/构建）。
  - `scope`：里程碑提交用 `mNN`（如 `m12`）；其余提交用模块或子系统名（`core`、`engine`、`serve`、`web`、`cli`、`interop`、`plan`、`ci`、`process` 等）。
  - 破坏性变更在 type/scope 后加 `!`，并在正文写明 `BREAKING CHANGE: ...`。
- 标题空一行后列正文要点（`- ...`）：改了什么、为什么，可附验证结果。Claude 协助提交时末尾保留 `Co-Authored-By: Claude Code <noreply@anthropic.com>`。
- 一个里程碑一个提交。标题示例：`feat(m12): 守护进程做种（btd serve 共享监听）`、`feat(serve): 支持 --no-seed 关闭完成后做种`、`fix(ci): web job Type check 改用 npm run typecheck`、`docs(plan): 新增 v0.6–v1.0 后续路线图`、`test(interop): 添加 rqbit 互通 ignored 测试`。

## 工作方式

这些准则偏向谨慎而非速度；琐碎任务自行判断。

- **先想清楚再动手**：动手前明确写出假设；有歧义先列问题或列出可选解释，不要沉默地选一个；有更简单的方案就直说，该反对就反对；不清楚就停下，指出哪里不清楚。
- **最小实现**：只写解决问题所需的代码——不加未要求的功能，不为一次性代码做抽象，不加未要求的灵活性或可配置性，不为不可能的场景写错误处理；如果写了 200 行而 50 行就够，重写。自问：资深工程师会觉得这过度复杂吗？
- **最小改动**：只改必须改的，每行改动都应能直接追溯到用户请求。不「顺手改进」相邻代码、注释或格式，不重构没坏的东西，匹配现有风格；发现无关死代码只提及、不删除。自己改动造成的未使用 import/变量/函数要清理，原有的死代码不删（除非被要求）。
- **目标驱动执行**：把任务转成可验证的目标，例如「加校验」→ 先写非法输入的测试，再让它通过；「修 bug」→ 先写复现测试，再让它通过。多步任务先列简短计划，每步写明验证方式；验证通过再进入下一步。
- **提交与汇报**：一个里程碑一个提交（提交信息格式见「提交信息格式」小节）；不改写历史，不推送；破坏性操作（删除文件、重置、迁移、发布等）先说明影响并征得同意；完成后汇报改了什么、为什么、验证结果、遗留风险，引用 `路径:行号`。

准则生效的标志：diff 中无关改动变少，因过度设计导致的返工变少，澄清问题出现在实现之前。
