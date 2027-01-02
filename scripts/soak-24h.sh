#!/usr/bin/env bash
# 24 小时浸泡测试脚本（M34；不进 CI，手动在专用环境运行）。
#
# 用法：
#   scripts/soak-24h.sh            # 默认 86400 秒（24h）
#   scripts/soak-24h.sh 3600       # 自定义时长（秒）
#
# 以 release 模式运行三个 ignored soak 测试（大种下载 / 8 peer 并发 / 重复会话内存边界，
# 后者按 BTD_SOAK_SECONDS 持续循环并采样 RSS，断言稳态后无持续增长），日志写入 logs/。
set -euo pipefail

cd "$(dirname "$0")/.."
seconds="${1:-${BTD_SOAK_SECONDS:-86400}}"
mkdir -p logs
log="logs/soak-24h-$(date +%Y%m%d-%H%M%S).log"
echo "soak 时长：${seconds}s，日志：${log}"
BTD_SOAK_SECONDS="${seconds}" cargo test -p btd-core --release --lib -- \
  --ignored soak --nocapture --test-threads=1 2>&1 | tee "${log}"
echo "soak 完成，日志：${log}"
