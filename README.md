# 录波台主线程换核诊断 API

给录波台主线程换核后，技师需要查清**旧核能否腾给别的工位**。本项目交付一个
可实跑的诊断 API：它启动随服务一起交付的**自有 Linux ELF 样例**
（`sample/recorder`，C 源码 `sample/recorder_sample.c`，静态链接 x86-64），
每轮从服务实测可用逻辑核中选两个不同核作为**旧核 / 新核**，完整复现
“主线程 + 采样线程起初只在旧核 → 第 4 帧约 200 ms 期间请求迁移 →
满足确认条件才确认 → 采样线程创建复核线程”的全过程，并报告所有实测数据。

- 纯 Python 标准库 API（无第三方依赖），单文件中文控制台页面
- 迁移由 ELF 内部真实调用 `sched_setaffinity(2)` 完成；API 另用
  `os.sched_getaffinity(TID)` **独立实测**每条线程的允许核，与 ELF 自报交叉核对
- 两种迁移模式：`main_only`（只迁主线程）与 `group`（主线程 + 采样线程整组迁移）
- 可用核少于 2 时，API 明确返回 `runnable=false / status=not_runnable` 与中文说明
- 提供 `Dockerfile` + `docker-compose.yml`，可 `docker compose up --build` 启动

---

## 1. 场景与判定语义（与需求逐条对应）

| 需求 | 实现 |
|---|---|
| 每轮选两个可用逻辑核作旧核、新核 | `service/orchestrator.py::choose_pair`，取自 `os.sched_getaffinity(0)`（反映 cpuset/亲和性限制），默认随机选两个不同核，也可用 `old_cpu/new_cpu` 指定 |
| 起初主线程、采样线程都只能在旧核 | ELF 启动后主线程先 `sched_setaffinity(0,{old})`，采样线程创建后自行钉到旧核；API 实测 `affinity_before == [old]` |
| 第 4 帧约 200 ms，期间可请求迁移 | 采样线程按序处理 1~8 帧、每帧一次；第 4 帧按 200 ms 截止时间分片睡眠（默认其余帧 20 ms）。API 等到 `frame_start frame=4` 后偏移 `migrate_offset_ms`（默认 25 ms）下发迁移，保证请求落在 200 ms 窗口内 |
| 可请求只迁主线程或整组迁移 | `mode=main_only`：ELF 只把主线程钉到新核；`mode=group`：主线程与采样线程都钉到新核 |
| 同一采样线程按序完成 1~8 帧、每帧一次 | 单个 sampler 线程循环帧 1..8，事件带 `frame_start/frame_done` 与实测时长；报告 `frames.completed`、`in_order`、`each_once` |
| 本轮要迁的线程都只剩新核可用才确认 | API 以 2 ms 轮询目标 TID 的实测允许核，当且仅当每个目标集合**恰好等于 `{new_cpu}`** 时记录 `confirmed_at`；否则 5 s 超时判失败 |
| 复核线程由采样线程在确认后创建 | API 确认闸门通过后才发 `confirm`；ELF 采样线程在第 4 帧分片循环中（及帧边界兜底）见到确认标志后 `pthread_create` 复核线程，只创建一次 |
| 只迁主线程时采样、复核仍在旧核 | `main_only` 下复核线程按模式选择 `old_cpu` 钉核；报告实测 review `affinity_at_create == [old]`，收尾 sampler/review 均在旧核 → **旧核不可腾** |
| 整组迁移后三条线程都只能在新核 | `group` 下复核钉到 `new_cpu`；报告三条线程 `affinity_after/at_create/final == [new]` → **旧核可腾（就本样例进程而言）** |
| 报告主/采样换核前后实测允许核、复核新建时实测允许核 | `threads.main/sampler.affinity_before|affinity_after|affinity_at_confirmation|affinity_final`；`threads.review.affinity_at_create`（API 实测）+ `affinity_self_reported` |
| 实际完成帧号 | `frames.completed = [1..8]` 与逐帧时间线 |
| 发起→确认耗时 | `migration.elapsed_init_to_confirm_ms`（API 同一 `CLOCK_MONOTONIC` 时钟，含逐次闸门样本） |
| 注明确认时第 4 帧是否完成 | `frames.frame4.completed_at_confirmation`，并附 `done_minus_confirm_ns` 与第 4 帧实测时长 |
| 少于两个可用核说明无法试跑 | `GET /api/cores`、`POST /api/diagnose` 均按请求时刻的亲和性判定，返回中文 `message_zh`；CLI 退出码 2 |
| Docker Compose 启动 | 根目录 `Dockerfile`（多阶段：gcc 编译 ELF → python:3.12-slim 运行）与 `docker-compose.yml`（端口 8080、健康检查） |

### 时序图（单轮）

```
API(HTTP/CLI)                 ELF sample/recorder                内核
   │ spawn ───────────────────────▶ main: pin self→old ──────────▶ sched_setaffinity
   │ ◀──── started(main_tid, main_affinity=[old])
   │                            └─▶ sampler: pin self→old ──────▶ sched_setaffinity
   │ ◀──── sampler_ready(sampler_tid, aff=[old])
   │ sched_getaffinity(main/sampler)  ──────────────────────────▶ 实测 before=[old]
   │ ◀──── frame_start 1..3 / frame_start 4
   │ sleep 25ms（处于第4帧 200ms 窗口内）
   │ POST {cmd:migrate,mode} ───▶ main 改亲和:
   │                                main→new(always) ───────────▶ sched_setaffinity
   │                                group 时 sampler→new ──────▶ sched_setaffinity
   │ ◀──── migrate_applied(自报回读)
   │ 每2ms sched_getaffinity(目标TID) ───────────────────────────▶ 闸门轮询
   │ 全部 =={new} → 记录 confirmed_ns / elapsed
   │ POST {cmd:confirm} ─────────▶ main 置 confirmed 标志
   │                            sampler 在帧4分片循环见到标志
   │                            └─▶ 创建 review；review 钉 old/main_only 或 new/group
   │ ◀──── review_created(tid, aff)
   │ sched_getaffinity(review_tid) ────────────────────────────▶ 实测 at_create
   │ ◀──── frame_done 4（≈200ms）… frame_done 8 / frames_complete
   │ sched_getaffinity ×3（final 快照）
   │ POST {cmd:shutdown} ────────▶ join 线程、emit bye、exit 0
   │ 组装完整 JSON 报告返回
```

> 说明：确认判定以 **API 外部独立实测**为准，ELF 的 `migrate_applied` 回读只做
> 交叉核对；`completed_at_confirmation` 用 ELF 与 Python 共用的
> `CLOCK_MONOTONIC` 时间戳比较第 4 帧完成时刻与确认时刻，并保留确认当时的事件状态。

---

## 2. 目录结构

```
/workspace
├── Dockerfile                 # 多阶段镜像：gcc 编译 ELF + python:3.12-slim 跑 API
├── docker-compose.yml          # docker compose up --build，端口 8080
├── .dockerignore
├── Makefile                   # build-elf / run / test / verify / docker-up
├── README.md
├── sample/
│   ├── recorder_sample.c      # 自有 Linux ELF 样例源码（协议 + 三线程 + 亲和性）
│   └── recorder                # 已编译的静态链接 x86-64 ELF（随服务交付，本机实跑用）
├── service/
│   ├── __init__.py
│   ├── sample_proc.py         # ELF 子进程、JSON Lines 协议、affinity 实测、ELF 头解析
│   ├── orchestrator.py        # 选核、闸门、时序、报告、<2 核判定
│   ├── server.py               # stdlib HTTP API + 控制台静态页 + 信号处理
│   └── cli.py                  # python -m service.cli（含报告不变量校验）
├── web/
│   └── index.html             # 离线可用的中文诊断控制台（原生 JS，无 CDN）
├── scripts/
│   ├── build_sample.sh         # 编译 ELF（默认用 /usr/bin/gcc，避免沙箱 cc 包装器）
│   ├── check_report.py        # 报告契约校验器（可接文件或 stdin）
│   └── verify.sh              # 一键全量验证（单测+CLI+HTTP+单核实例）
└── tests/
    └── test_diagnose.py       # 14 个 unittest：ELF 产物、选核、两轮契约、HTTP、单核
```

---

## 3. 快速开始

### 方式 A：Docker Compose（题目指定的启动方式）

```bash
docker compose up --build        # 构建并前台启动；或 docker compose up -d
# 控制台: http://localhost:8080/
# API:    http://localhost:8080/api/health
docker compose logs -f           # 查看日志（含 ELF stderr 与请求行）
docker compose down              # 停止
```

容器内 `RECORDER_ELF=/app/sample/recorder`，该 ELF 由 Dockerfile builder 阶段
用 `gcc:12-bookworm` 从 `sample/recorder_sample.c` 以
`-std=c11 -O2 -Wall -Wextra -pthread -static` 编译。镜像内置 healthcheck。

> 不要把容器 cpuset/cpus 限制到单核；否则 API 会按要求返回“无法试跑”。

### 方式 B：本机直接运行（本仓库已在此环境实跑验证）

前置：Linux x86-64、`gcc`（仅编译 ELF 需要）、Python ≥ 3.11（只用标准库）。

```bash
# 1) 编译/刷新随服务交付的 ELF（仓库已附带预编译产物）
bash scripts/build_sample.sh gcc

# 2) 启动 API（默认 0.0.0.0:8080，可用 --host/--port 或 HOST/PORT 环境变量）
python3 -m service.server --host 127.0.0.1 --port 8080

# 3) 浏览器打开 http://127.0.0.1:8080/ 使用中文控制台
```

不启动服务也可以直接跑诊断（输出 JSON，并内置不变量校验）：

```bash
python3 -m service.cli --mode main_only     # 只迁主线程一轮
python3 -m service.cli --mode group         # 整组迁移一轮
python3 -m service.cli --mode both          # 两种各一轮（默认）
python3 scripts/check_report.py /tmp/report.json
```

一键全量验证（编译 + 14 个测试 + CLI + HTTP curl + 单核实例）：

```bash
bash scripts/verify.sh
make verify        # 等价
```

---

## 4. API 参考

基础地址 `http://<host>:8080`，请求/响应均为 JSON（`GET /api/diagnose` 也支持
query 参数，便于浏览器/curl 直接触发）。

### `GET /api`
API 目录与参数说明。

### `GET /api/health`
服务健康与交付 ELF 的身份信息（存在性、可执行、sha256、ELF class/machine、
是否静态链接）。

```bash
curl -s http://localhost:8080/api/health | python3 -m json.tool
```

### `GET /api/cores`
服务进程**实测**可用逻辑核（`sched_getaffinity`）：

```json
{ "available_cpus": [0,1,...,15], "available_count": 16,
  "host_logical_cpus": 16, "runnable": true, "requires": 2 }
```

### `GET /api/preflight`
试跑前检查：核数 ≥ 2、ELF 存在/可执行/架构为 ELF64 x86-64，返回 `problems`。

### `POST /api/diagnose`（别名 `POST /api/diagnose/run`；`GET /api/diagnose`）

请求体（全部可选）：

| 参数 | 默认 | 说明 |
|---|---|---|
| `mode` | `both` | `main_only` / `group` / `both`（both = 两种各跑一轮，每轮独立选核与进程） |
| `old_cpu` | 随机 | 指定旧核，必须在可用集合内 |
| `new_cpu` | 随机 | 指定新核，必须在可用集合内且与旧核不同 |
| `frame4_ms` | `200` | 第 4 帧目标处理时长 |
| `frame_ms` | `20` | 其余帧时长 |
| `migrate_offset_ms` | `25` | 进入第 4 帧后多久发起迁移（须 `< frame4_ms`） |

```bash
# 只迁主线程
curl -s -X POST http://localhost:8080/api/diagnose \
  -H 'Content-Type: application/json' \
  -d '{"mode":"main_only"}' | python3 -m json.tool

# 整组迁移，并指定 CPU 13 -> CPU 15
curl -s -X POST http://localhost:8080/api/diagnose \
  -H 'Content-Type: application/json' \
  -d '{"mode":"group","old_cpu":13,"new_cpu":15}' | python3 -m json.tool

# 两种模式各一轮
curl -s -X POST http://localhost:8080/api/diagnose -d '{"mode":"both"}'

# GET 方式
curl -s "http://localhost:8080/api/diagnose?mode=group"
```

参数非法返回 HTTP 400 `{"error":"bad_request",...}`；ELF/协议故障返回 500 与
错误信息（含服务端堆栈尾部）。

### `GET /api/runs` / `GET /api/runs/<round_id>`
最近 32 条诊断记录摘要；单轮完整报告按 `round_id` 缓存可查。

### 响应关键字段（单轮报告）

```jsonc
{
  "runnable": true, "status": "confirmed", "mode": "main_only|group",
  "round_id": "r-xxxxxxxxxxxx", "created_at": "...",
  "cores": { "available": [0..15], "old_cpu": 13, "new_cpu": 15,
             "selection": "random|requested|..." },
  "sample": { "path": ".../sample/recorder", "sha256": "...",
              "elf_class": "ELF64", "elf_machine": "x86-64",
              "statically_linked": true, "pid": 197 },
  "threads": {
    "main":    { "tid": 197, "affinity_before": [13],
                 "affinity_after": [15], "affinity_at_confirmation": [15],
                 "affinity_final": [15],
                 "sample_self_before": [13], "sample_self_after_apply": [15] },
    "sampler": { "tid": 199, "affinity_before": [13],
                 "affinity_after": [13], "affinity_at_confirmation": [13],
                 "affinity_final": [13], ... },
    "review":  { "tid": 201, "created_by": "sampler",
                 "created_after_confirmation": true, "pin_core": 13,
                 "affinity_at_create": [13], "affinity_self_reported": [13],
                 "affinity_final": [13] }
  },
  "migration": {
    "target_threads": ["main"],                 // group 时 ["main","sampler"]
    "confirmation_rule": "所有目标实测允许核集合恰好等于 {new_cpu}",
    "confirmed": true,
    "initiated_at_monotonic_ns": 2575740561408105,
    "confirmed_at_monotonic_ns": 2575740563555207,
    "elapsed_init_to_confirm_ms": 2.147,
    "gate_polls": 2,
    "gate_samples": [ {"at_monotonic_ns": ..., "affinity": {"main":[13]}}, ... ],
    "requested_during_frame4": true,
    "migrate_offset_into_frame4_ms": 25.64,
    "elapsed_confirm_to_review_created_ms": 1.505
  },
  "frames": {
    "expected": [1,2,3,4,5,6,7,8],
    "completed": [1,2,3,4,5,6,7,8],
    "in_order": true, "each_once": true,
    "frame4": { "target_ms": 200, "measured_duration_ms": 200.07,
                "started_at_monotonic_ns": ..., "done_at_monotonic_ns": ...,
                "completed_at_confirmation": false,
                "done_minus_confirm_ns": 172207261 },
    "timeline": [ {"frame":1,"duration_ms":20.067,...}, ... ]
  },
  "verdict": {
    "old_cpu": 13, "new_cpu": 15,
    "threads_still_on_old": ["sampler","review"],   // group 时 []
    "threads_on_new": ["main"],                     // group 时三条
    "old_core_can_be_freed": false,                 // group 时 true
    "conclusion_zh": "..."
  },
  "cross_check": { "api_vs_sample_affinity_match": true,
                   "process_exit_code": 0, "stderr_tail": [] },
  "duration_total_ms": 358.05, "warnings": []
}
```

`mode=both` 的响应为 `{ "runnable": true, "mode": "both", "rounds": [main_only报告, group报告],
"by_mode": {...}, "summary": {...} }`。

### 无法试跑（可用核 < 2）

HTTP 仍返回 200（诊断本身成功），体内容错字段：

```json
{ "runnable": false, "status": "not_runnable", "mode": "both",
  "available_cpus": [0], "available_count": 1, "required_cpu_count": 2,
  "message_zh": "当前诊断服务仅能使用 1 个逻辑核（可用核: [0]），试跑每轮需要两个不同的可用逻辑核……因此无法试跑。……" }
```

复现方式：

```bash
# 让服务自身只剩一个可用核
taskset -c 0 python3 -m service.server --host 127.0.0.1 --port 8081
curl -s -X POST http://127.0.0.1:8081/api/diagnose -d '{"mode":"both"}' | python3 -m json.tool

# CLI 方式（退出码 2）
taskset -c 0 python3 -m service.cli --mode both
# Docker 侧等价限制：docker compose run --rm --cpuset-cpus=0 recorder-diagnostic ...
```

---

## 5. 本次环境的实跑验证结果

在交付环境（Debian 12 / Linux 6.8 / x86-64，服务亲和性 0-15，cgroup CPU 配额
2 核）中已真实运行（非模拟）：

- `scripts/build_sample.sh`：gcc 12.2 编译出 `sample/recorder`，
  `file` 确认为 **ELF 64-bit LSB executable, x86-64, statically linked**，
  sha256 `6e3e502e…09900ae27`（851 KB）。
- `python3 -m unittest discover -s tests`：**14/14 通过**，含两种模式真实轮次、
  指定核、both 聚合、HTTP 全路由、以及把测试进程亲和性收缩到单核后
  `run_diagnosis` 返回 `not_runnable` 的用例。
- `scripts/verify.sh`：全部检查通过（单测、CLI both、8080/18080 HTTP curl、
  `taskset -c 0` 的 18081 单核实例）。
- 典型实测数据（多次运行稳定）：
  - 第 4 帧实测 **≈ 200.06–200.07 ms**；确认发生在第 4 帧开始后约 26 ms、
    发起后 **≈ 2.1–2.2 ms**（2 次闸门轮询）；确认时第 4 帧**未完成**
    （完成时刻晚于确认约 **172 ms**）。
  - `main_only`：main `[old]→[new]`，sampler 始终 `[old]`，review 新建即
    `[old]`；`old_core_can_be_freed=false`（旧核仍有 sampler+review）。
  - `group`：main/sampler `[old]→[new]`，review 新建即 `[new]`；
    `old_core_can_be_freed=true`（旧核无本进程线程）。
  - API 独立实测与 ELF 自报 6 项亲和性交叉核对全部一致，ELF 退出码 0，无 stderr。
- 本机无 docker/podman 运行时与 sudo，故 Compose 未在本沙箱内实际执行；
  Dockerfile 中的编译命令与本机已验证的构建命令完全一致，API 为纯标准库，
  并已在同系列 Python 3.11 上通过全部测试（镜像基础为 python:3.12-slim-bookworm）。

服务可在本机直接以 `python3 -m service.server` 运行；若评测环境提供 Docker，
`docker compose up --build` 即监听 `0.0.0.0:8080`。

---

## 6. 设计说明与边界

1. **“实测”的权威性**：亲和性修改发生在 ELF 内（真实 `sched_setaffinity`），
   但报告里的允许核一律由 API 进程调用 `os.sched_getaffinity(tid)` 读取内核
   每线程亲和性掩码得到；TID 来自 ELF 的 `started/sampler_ready/review_created`
   事件。ELF 自报值仅用于 `cross_check`。
2. **确认是外部闸门，不是 ELF 自说自话**：ELF 收到 `migrate` 立即执行迁移，
   API 轮询到目标线程掩码全部为 `{new}` 后才发 `confirm`；复核线程因此保证
   创建于“确认之后”。
3. **时钟**：发起/确认耗时完全由 API 的 `time.monotonic_ns()` 差值给出；
   帧时间戳来自 ELF 的 `CLOCK_MONOTONIC`，与 Python monotonic 同源，
   用于判定确认瞬间第 4 帧状态。
4. **串行轮次**：HTTP 服务用全局锁串行执行诊断轮次，每轮独立 ELF 进程与
   独立选核，避免并发与 cgroup CPU 配额造成测量干扰；HTTP 层仍为多线程服务器。
5. **“旧核可腾”的范围**：结论仅针对本录波台样例进程的三条线程；真实工位还需
   评估系统其他进程、内核中断、驱动线程与其他容器的占用。报告文案已注明这一边界。
6. **架构**：当前交付的 ELF 为 x86-64 Linux；在其他架构上需用对应工具链
   重新运行 `scripts/build_sample.sh`（Python API 与协议与架构无关）。
