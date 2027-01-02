# 性能基准与 soak 记录

M26（性能与磁盘 I/O，`docs/plan.md` §6 M26）的基准与压测记录。

- 环境：Windows 10 Pro 19045（x64），rustc 1.101.0；`cargo bench` 默认 `bench` 配置（release 优化）。
- 参数：`--warm-up-time 0.5 --measurement-time 2`；下表中每个基准给出 criterion 的 `[下界 中位数 上界]`（以中位数为准）。
- 基准不进 CI；数据为单机样本，机器负载不同会有波动。

## 基准对比 v0.5 → M26

v0.5 基线：临时 `git worktree` 检出 v0.5 提交 `62e71a0`，临时加入 criterion dev-dependency、`[[bench]] name = "core"` 与本仓库的 `crates/btd-core/benches/core.rs`（仅使用 v0.5 与 M26 均存在的公开 API），运行后删除 worktree（未提交任何临时文件）。

命令（两侧一致）：

```bash
cargo bench -p btd-core --bench core -- --warm-up-time 0.5 --measurement-time 2
```

| 基准 | v0.5（`62e71a0`） | M26 | 说明 |
| --- | --- | --- | --- |
| `message/read_have_frame`（自由 `read_message`） | 92.6 / 95.2 / 98.9 ns | 99.6 / 100.5 / 101.6 ns | 持平（≤ 噪声范围）；自由函数保持「不预读」语义 |
| `message/read_piece_frame_16k`（自由 `read_message`） | 850 / 855 / 860 ns | 738 / 755 / 774 ns | 约 −12%（载荷统一读出后单次解码、单缓冲编码） |
| `storage/write_piece_16k`（单 piece 写） | 77.0 / 78.0 / 79.4 µs | 80.0 / 81.8 / 83.9 µs | 约 +5%（委托批量写路径的轻微开销；主要成本是 open/close） |
| `storage/write_piece_x4`（逐个写 4×16 KiB） | 313 / 323 / 337 µs | 325 / 336 / 352 µs | 对照下一行的批量写 |
| `storage/write_pieces_batch4`（M26 批量写 4×16 KiB） | — | 84.7 / 85.6 / 87.1 µs | 约为逐个写（323 µs）的 1/3.8；每文件只打开一次 |
| `storage/read_piece_16k` | 30.0 / 30.1 / 30.2 µs | 31.5 / 32.2 / 33.0 µs | 基本持平（单次读取波动） |
| `piece/assemble_one_piece`（收齐 64 KiB piece） | 92.8 / 93.1 / 93.3 µs | 7.00 / 7.13 / 7.26 µs | 约 13×：v0.5 在 `on_block_received` 内同步计算 SHA-1；M26 主循环不再哈希（见下） |

SHA-1 移出主循环（M26 `benches/io.rs`，同一 64 KiB piece）：

| 基准 | M26 | 说明 |
| --- | --- | --- |
| `piece/hash_piece_64k`（单独 `verify_piece`） | 83.1 / 83.6 / 84.1 µs | 在 `spawn_blocking` 阻塞线程池执行，不阻塞 PieceManager actor 主循环 |
| `piece/complete_piece_two_phase`（收齐 + 校验回调 + 写盘完成回调） | 4.10 / 4.17 / 4.25 µs | 主循环只做状态迁移；总校验成本（≈ 87.8 µs）与 v0.5 相当，但从主循环移至阻塞池 |

## M26 新路径基准（`benches/io.rs`）

命令：

```bash
cargo bench -p btd-core --bench io -- --warm-up-time 0.5 --measurement-time 2
```

| 基准 | M26 | 说明 |
| --- | --- | --- |
| `message_reader/stream_haves_100` | 10.9 / 11.2 / 11.5 µs | 持久 `MessageReader` 读取 100 条 have（一次底层 `read` 读入缓冲，约 112 ns/条） |
| `message_reader/piece_frame_16k` | 1.40 / 1.42 / 1.44 µs | 单帧场景每次新建 reader（含缓冲初始化），不代表连接热路径 |
| `message_reader/piece_stream_10` | 10.2 / 10.3 / 10.5 µs | 同一持久 reader 连续读 10 条 16 KiB piece 帧，均摊约 1.03 µs/帧 |
| `storage/write_pieces_batch4` | 84.7 / 85.6 / 87.1 µs | 批量写（同 core 对比表） |
| `storage/read_piece_cached_hit` | 25.8 / 26.0 / 26.2 ns | 读缓存命中（返回共享 `Arc`，不读盘）；未命中 `read_piece` 约 32 µs |
| `storage/verify_pieces_4mib` | 7.10 / 7.31 / 7.57 ms | 4 MiB / 64 个 64 KiB piece 窗口批量读 + 校验（每个涉及文件每窗口只打开一次） |
| `storage/verify_read_piece_loop_4mib` | 7.77 / 7.81 / 7.86 ms | 逐 piece `read_piece` + 校验（旧实现路径）；SHA-1 占主要开销，批量读约 −6.5% |
| `piece/hash_piece_64k` | 83.1 / 83.6 / 84.1 µs | 见上表 |
| `piece/complete_piece_two_phase` | 4.10 / 4.17 / 4.25 µs | 见上表 |

## 大种 / 高并发 / soak（`#[ignore]` 手动压测）

实现位于 `crates/btd-core/src/engine.rs` 测试模块（`soak_large_torrent_download`、`soak_many_peers_concurrent_download`、`soak_repeated_sessions_bounded_memory`），全部使用本地回环 mock 做种端，不触公网；CI 不运行。

```bash
cargo test -p btd-core --release soak -- --ignored --nocapture --test-threads=1
# soak 时长可用 BTD_SOAK_SECONDS 覆盖（默认 30）
```

本机 release 运行结果：

- `soak_large_torrent_download`（大种）：32 MiB / 16 KiB piece = 2048 piece 单文件，本地 mock 做种端完整下载，请求 2048 次，耗时 0.88 s（约 36.3 MiB/s，含 mock 做种端与落盘/校验）。
- `soak_many_peers_concurrent_download`（高并发）：16 MiB / 1024 piece，8 个 mock 做种端并发供片，8 个做种端都被使用，请求 1052 次，耗时 0.54 s，文件逐字节一致。
- `soak_repeated_sessions_bounded_memory`（soak）：每轮 2 个并发会话（1 MiB / 64 piece，下载 → 校验 → 删除临时目录），每 2 秒采样进程 RSS（Windows PowerShell `Get-Process WorkingSet64`；Linux 读 `/proc/self/status` VmRSS）；每轮结束清空 mock 做种端的请求/have 统计（统计 Vec 属于测试夹具自身的累积，清空后只观测被测引擎）。测试断言末段峰值 ≤ 前段峰值 + 32 MiB。

| 时长 | 完成轮数 | RSS 起点 → 终点 | 备注 |
| --- | --- | --- | --- |
| 30 s | 376 轮（752 个会话） | 8.6 → 9.0 MiB | +0.4 MiB；第 10 s 起稳定在 9.0–9.1 MiB，通过 |
| 120 s | 1547 轮（3094 个会话） | 8.0 → 9.8 MiB | 单独运行；前 30 s 升至 8.7 MiB，后 90 s 缓升 1.1 MiB 并趋稳，通过 |

> 说明：soak 最初版本未清空 mock 做种端的统计 Vec（请求/have 记录随连接无限追加），180 s 时 RSS 从 7.9 MiB 升至 17.1 MiB；定位为测试夹具累积后清空统计，修正后的 30 s/120 s 曲线如上（增长 < 2 MiB 并趋于平台），确认引擎无明显泄漏。

## M34（v1.0）压测与基准复测（2027-01-02）

环境：Windows 10 x64，Rust stable 1.101.0，release 构建。快速参数仅作 v1.0 现状记录（正式 v0.5 对比数据见上文 M26 节）。

命令：

```text
cargo bench -p btd-core --bench core -- --warm-up-time 0.5 --measurement-time 1
cargo bench -p btd-core --bench io -- --warm-up-time 0.5 --measurement-time 1
```

核心基准（中位数）：

| 基准 | 时间 |
|---|---|
| `message/read_have_frame` | 43.8 ns |
| `message/read_piece_frame_16k` | 676.7 ns |
| `storage/write_piece_16k` | 132.9 µs |
| `storage/write_piece_x4` | 526.8 µs |
| `storage/read_piece_16k` | 33.1 µs |
| `piece/assemble_one_piece` | 4.32 µs |

IO 基准（中位数）：

| 基准 | 时间 |
|---|---|
| `message_reader/stream_haves_100` | 5.83 µs |
| `message_reader/piece_frame_16k` | 1.39 µs |
| `message_reader/piece_stream_10` | 10.10 µs |
| `storage/write_pieces_batch4` | 143.3 µs |
| `storage/read_piece_cached_hit` | 29.4 ns |
| `storage/verify_pieces_4mib` | 7.57 ms |
| `storage/verify_read_piece_loop_4mib` | 8.54 ms |
| `piece/hash_piece_64k` | 94.0 µs |
| `piece/complete_piece_two_phase` | 4.49 µs |

短时 soak（30 s；`BTD_SOAK_SECONDS=30 cargo test -p btd-core --release --lib -- --ignored soak --nocapture --test-threads=1`）：

```text
soak_large_torrent_download: 32 MiB / 2048 piece，请求 2048 次，耗时 1.01s，31.6 MiB/s
soak_many_peers_concurrent_download: 16 MiB / 1024 piece / 8 peers，使用 8 个做种端，请求 1052 次，耗时 0.69s
soak_repeated_sessions_bounded_memory: 时长 30s，完成 358 轮（每轮 2 个并发会话），RSS 采样 13 次
  t=0.4s RSS=17.0 MiB
  t=2.8s RSS=17.1 MiB
  t=5.2s RSS=17.2 MiB
  t=7.5s RSS=17.2 MiB
  t=9.9s RSS=17.2 MiB
  t=12.3s RSS=17.3 MiB
  t=14.6s RSS=17.3 MiB
  t=16.9s RSS=17.3 MiB
  t=19.2s RSS=17.3 MiB
  t=21.5s RSS=17.4 MiB
  t=23.8s RSS=17.7 MiB
  t=26.2s RSS=18.2 MiB
  t=28.6s RSS=18.1 MiB
```

24 小时 soak：`scripts/soak-24h.sh`（默认 86400 s，release，日志写 `logs/`）；本环境未运行 24h，需在专用环境手动执行（见 `docs/interop.md` §5）。
