#!/usr/bin/env bash
# 发布打包脚本（M33）：构建 release 版 btd（内嵌 web/dist）并生成压缩包与 SHA256SUMS。
#
# 用法：
#   scripts/release-package.sh              # 构建前端 + btd 并打包到 dist/
#   scripts/release-package.sh --skip-web   # 跳过前端构建（CI 已单独构建 web/dist）
#
# 产物：
#   dist/shoals-<version>-<rust-host>.tar.gz（Linux）
#   dist/shoals-<version>-<rust-host>.zip   （Windows，含 btd.exe）
#   dist/SHA256SUMS.txt
#
# 校验和验证：cd dist && sha256sum -c SHA256SUMS.txt
set -euo pipefail

cd "$(dirname "$0")/.."
repo_root="$(pwd)"

version="$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -n1)"
if [[ -z "${version}" ]]; then
  echo "error: 无法从 Cargo.toml 读取 version" >&2
  exit 1
fi

if [[ "${1:-}" != "--skip-web" ]]; then
  if command -v npm >/dev/null 2>&1; then
    (cd web && npm ci --no-audit --no-fund && npm run build)
  else
    echo "warn: 未找到 npm，跳过前端构建（web/dist 若不存在则 btd 不会内嵌 Web UI）" >&2
  fi
fi

cargo build --release -p btd

host="$(rustc -vV | sed -n 's/^host: //p')"
bin="target/release/btd"
if [[ -f "${bin}.exe" ]]; then
  bin="${bin}.exe"
fi

stage="$(mktemp -d)"
trap 'rm -rf "${stage}"' EXIT
cp "${bin}" "${stage}/"
cp README.md CHANGELOG.md "${stage}/"

mkdir -p dist
rm -f dist/SHA256SUMS.txt
if [[ "${bin}" == *.exe ]]; then
  artifact="dist/shoals-${version}-${host}.zip"
  rm -f "${artifact}"
  if command -v zip >/dev/null 2>&1; then
    (cd "${stage}" && zip -q -r "${repo_root}/${artifact}" .)
  else
    # Git Bash on Windows 通常没有 zip：用 PowerShell 的 Compress-Archive。
    stage_win="$(cygpath -w "${stage}")"
    artifact_win="$(cygpath -w "${repo_root}/${artifact}")"
    powershell.exe -NoProfile -Command \
      "Compress-Archive -Path '${stage_win}\\*' -DestinationPath '${artifact_win}' -Force"
  fi
else
  artifact="dist/shoals-${version}-${host}.tar.gz"
  tar -czf "${artifact}" -C "${stage}" .
fi

(cd dist && sha256sum "$(basename "${artifact}")" > SHA256SUMS.txt)
echo "已生成："
ls -l "${artifact}" dist/SHA256SUMS.txt
cat dist/SHA256SUMS.txt
