#!/usr/bin/env bash
# 构建随服务交付的自有 Linux ELF 样例（静态链接 x86-64）。
# 用法: scripts/build_sample.sh [cc]
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# 注意：部分沙箱镜像里 /usr/local/bin/cc 是任务入口包装器而非编译器，
# 因此默认显式使用 /usr/bin/gcc（可通过第一个参数覆盖）。
CC_BIN="${1:-gcc}"
SRC="$ROOT/sample/recorder_sample.c"
OUT="$ROOT/sample/recorder"

echo "[build] $CC_BIN -> $OUT"
"$CC_BIN" -std=c11 -O2 -Wall -Wextra -Wpedantic -pthread -static \
    "$SRC" -o "$OUT"

chmod +x "$OUT"
echo "[build] done:"
file "$OUT" 2>/dev/null || true
ls -lh "$OUT"
sha256sum "$OUT"
