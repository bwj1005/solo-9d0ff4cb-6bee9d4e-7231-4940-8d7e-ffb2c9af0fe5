#!/usr/bin/env bash
# 一键全量验证：
#   1. 编译自有 Linux ELF 样例
#   2. 运行 unittest 端到端套件（真实跑 ELF 两轮 + HTTP  wiring + 单核限制）
#   3. CLI 跑 both 并用 scripts/check_report.py 校验契约
#   4. 启动 HTTP API，curl 验证 health/cores/控制台/两种迁移
#   5. 在 taskset -c 0 单核亲和性下启动第二个实例，验证“无法试跑”
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

PORT="${VERIFY_PORT:-18080}"
PORT_ONE="${VERIFY_PORT_ONE:-18081}"
WORK="$(mktemp -d /tmp/recorder-verify.XXXXXX)"
SERVER_PID=""
ONE_PID=""

cleanup() {
  [[ -z "$SERVER_PID" ]] || kill "$SERVER_PID" 2>/dev/null || true
  [[ -z "$ONE_PID" ]] || kill "$ONE_PID" 2>/dev/null || true
  wait 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT

echo "==================================================================="
echo "[1/6] 编译 ELF 样例"
echo "==================================================================="
bash scripts/build_sample.sh gcc

echo "==================================================================="
echo "[2/6] unittest 端到端套件"
echo "==================================================================="
python3 -m unittest discover -s tests -v

echo "==================================================================="
echo "[3/6] CLI 两种模式实跑 + 契约校验"
echo "==================================================================="
python3 -m service.cli --mode both --quiet > "$WORK/both.json" 2>"$WORK/cli.err"
python3 scripts/check_report.py "$WORK/both.json"

echo "==================================================================="
echo "[4/6] 启动 HTTP API 并 curl 验证"
echo "==================================================================="
python3 -m service.server --host 127.0.0.1 --port "$PORT" \
    >"$WORK/server.log" 2>&1 &
SERVER_PID=$!

for i in $(seq 1 60); do
  if curl -sf "http://127.0.0.1:$PORT/api/health" >"$WORK/health.json" 2>/dev/null; then
    break
  fi
  sleep 0.1
done
python3 -c "import json;d=json.load(open('$WORK/health.json'));assert d['status']=='ok' and d['elf_sample']['exists'];print('health OK:',d['elf_sample']['elf_class'],d['elf_sample']['elf_machine'])"

curl -sf "http://127.0.0.1:$PORT/api/cores" > "$WORK/cores.json"
python3 -c "import json;d=json.load(open('$WORK/cores.json'));assert d['runnable'] and d['available_count']>=2;print('cores OK:',d['available_cpus'])"

curl -sf "http://127.0.0.1:$PORT/" | grep -q "录波台" && echo "dashboard OK"

curl -sf -X POST "http://127.0.0.1:$PORT/api/diagnose" \
  -H 'Content-Type: application/json' \
  -d '{"mode":"main_only"}' > "$WORK/http_main.json"
python3 scripts/check_report.py "$WORK/http_main.json"

curl -sf -X POST "http://127.0.0.1:$PORT/api/diagnose/run" \
  -H 'Content-Type: application/json' \
  -d '{"mode":"group"}' > "$WORK/http_group.json"
python3 scripts/check_report.py "$WORK/http_group.json"

# GET 方式触发（query 参数）也应可用
curl -sf "http://127.0.0.1:$PORT/api/diagnose?mode=main_only" > "$WORK/http_get.json"
python3 scripts/check_report.py "$WORK/http_get.json" | head -1

echo "==================================================================="
echo "[5/6] 单核亲和性实例：必须报告无法试跑"
echo "==================================================================="
if command -v taskset >/dev/null 2>&1; then
  taskset -c 0 python3 -m service.server --host 127.0.0.1 --port "$PORT_ONE" \
      >"$WORK/one.log" 2>&1 &
  ONE_PID=$!
  for i in $(seq 1 60); do
    if curl -sf "http://127.0.0.1:$PORT_ONE/api/health" >/dev/null 2>&1; then break; fi
    sleep 0.1
  done
  curl -sf -X POST "http://127.0.0.1:$PORT_ONE/api/diagnose" \
    -H 'Content-Type: application/json' -d '{"mode":"both"}' > "$WORK/one.json"
  python3 - "$WORK/one.json" <<'PY'
import json, sys
r = json.load(open(sys.argv[1]))
assert r["runnable"] is False and r["status"] == "not_runnable", r
assert r["available_cpus"] == [0], r
assert "无法试跑" in r["message_zh"]
print("single-core OK:", r["message_zh"][:80], "...")
PY
  curl -sf "http://127.0.0.1:$PORT_ONE/api/cores" | python3 -c \
    "import json,sys;d=json.load(sys.stdin);assert d['available_count']==1 and not d['runnable'];print('single-core /api/cores OK')"
else
  echo "taskset 不可用，跳过单核实例验证（单元测试中已覆盖亲和性收缩路径）"
fi

echo "==================================================================="
echo "[6/6] 多批复核诊断：CLI 两条标准 trial + HTTP 全流程"
echo "==================================================================="
# 6a. CLI 原样试跑（10/5）：48MiB 上限下复现首个失败批号与实测阈值
python3 -m service.review_cli --profile as_is --quiet \
    > "$WORK/review_asis.json" 2>"$WORK/review_asis.err"
python3 scripts/check_review_report.py "$WORK/review_asis.json"

# 6b. CLI 稳态试跑（30/150）：8 批和值齐全、采样≤500ms、峰值≤48MiB
python3 -m service.review_cli --profile steady --quiet \
    > "$WORK/review_steady.json" 2>"$WORK/review_steady.err"
python3 scripts/check_review_report.py "$WORK/review_steady.json"

# 6c. 对步骤 4 起的主 API 实例跑 HTTP 全流程校验
#     （as_is 同步断言 + steady 异步 round_id/进度/并发 /api/diagnose）
python3 scripts/verify_review_api.py --base-url "http://127.0.0.1:$PORT"

echo ""
echo "==================================================================="
echo "ALL VERIFICATION CHECKS PASSED"
echo "==================================================================="
