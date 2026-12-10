# 录波台诊断 API：主线程换核 + 多批复核内存上限

本项目交付一个**可实跑的诊断 API**，它启动随服务一起交付的**自有 Linux ELF 样例**
（`sample/recorder`，C 源码 `sample/recorder_sample.c`，静态链接 x86-64），
包含两条相互独立、都在本仓库真实跑通的诊断主线：

1. **主线程换核诊断**（原有能力）：每轮从服务实测可用逻辑核中选两个不同核作为
   **旧核 / 新核**，完整复现“主线程 + 采样线程起初只在旧核 → 第 4 帧约 200 ms
   期间请求迁移 → 满足确认条件才确认 → 采样线程创建复核线程”的全过程，并报告
   所有实测数据。迁移由 ELF 内部真实调用 `sched_setaffinity(2)` 完成；API 另用
   `os.sched_getaffinity(TID)` **独立实测**每条线程的允许核，与 ELF 自报交叉核对。
   两种迁移模式：`main_only` / `group`；可用核少于 2 时明确返回
   `runnable=false / status=not_runnable`。

2. **多批复核诊断（新增）**：针对“录波台常驻进程虚拟内存上限设为 **48 MiB** 后，
   复核线程算完每批 **4 个整数的和值**即退、驻留内存未涨，连跑几批却建不出新复核
   线程”的现场，新增 `service/review.py` 与 ELF 的 `--review-batches` 场景：
   每轮传 **8 批帧值**与采样/复核耗时，同一采样线程逐批采样后启动复核；API 以
   `setrlimit(RLIMIT_AS, 48MiB)` 给 ELF 子进程施加真实上限，并独立轮询
   `/proc/<pid>/status`。
   - **原样试跑**（`sample_ms=10, review_ms=5, lifecycle=as_is`，同步接口）：
     稳定复现前 4 批出和值、**第 5 批 `pthread_create` 失败**，失败当时 API 实测
     **存活线程 2 条（≤3）、RSS ≈ 0.98 MiB（<16）、VmSize ≈ 41.2 MiB（>36 且
     ≤48）**，返回 `first_failed_batch` 与完整实测快照。
   - **稳态试跑**（`sample_ms=30, review_ms=150, lifecycle=steady`，异步 run）：
     8 批采完（实测 ≈ 241 ms ≤ 500 ms）即返回 `round_id`；慢复核在途时
     `GET /api/runs/<round_id>` 逐批区分 `sum_ready / reviewing / sampled /
     create_failed`；在途期间 `POST /api/diagnose` 仍 ≈ 0.37 s 立即返回；收尾后
     8 批和值齐全，虚拟内存峰值 ≈ **17.2 MiB（≤48）**，ELF 退出码 0、无残留进程。

- 纯 Python 标准库 API（无第三方依赖），单文件中文控制台页面（含多批复核面板）
- 提供 `Dockerfile` + `docker-compose.yml`，可 `docker compose up --build` 启动
- 全部结论均为真实进程/真实内核调用实测，不是模拟数据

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
├── Makefile                   # build-elf / run / test / verify / review-as-is / review-steady / docker-up
├── README.md
├── sample/
│   ├── recorder_sample.c      # 自有 Linux ELF 样例源码（换核协议 + --review-batches 多批复核场景）
│   └── recorder                # 已编译的静态链接 x86-64 ELF（随服务交付，本机实跑用）
├── service/
│   ├── __init__.py
│   ├── sample_proc.py         # 换核场景：ELF 子进程、JSON Lines 协议、affinity 实测、ELF 头解析
│   ├── orchestrator.py        # 换核编排：选核、闸门、时序、报告、<2 核判定
│   ├── review.py              # 多批复核：RLIMIT_AS 48MiB、/proc 内存实测、失败快照、异步 run 注册表、契约校验
│   ├── review_cli.py          # 多批复核 CLI：python3 -m service.review_cli --profile as_is|steady
│   ├── review_runner.py       # review.py 兼容 re-export 入口
│   ├── batch_review.py        # review.py 兼容 re-export 入口（run_review_batches 等别名）
│   ├── server.py               # stdlib HTTP API + 控制台静态页 + 信号处理（含复核路由与 /api/runs 进度）
│   └── cli.py                  # python -m service.cli（换核报告不变量校验）
├── web/
│   └── index.html             # 离线可用的中文诊断控制台（原生 JS，无 CDN；含多批复核面板）
├── scripts/
│   ├── build_sample.sh         # 编译 ELF（默认用 /usr/bin/gcc，避免沙箱 cc 包装器）
│   ├── check_report.py        # 换核报告契约校验器（可接文件或 stdin）
│   ├── check_review_report.py # 多批复核报告契约校验器（as_is/steady 两套阈值）
│   ├── verify_review_api.py   # 对已启动服务跑两条 trial 的 HTTP 全流程断言
│   └── verify.sh              # 一键全量验证（编译 + 27 个 unittest + CLI + HTTP + 单核 + 多批复核）
└── tests/
    ├── test_diagnose.py       # 15 个 unittest：ELF 产物、选核、两轮契约、HTTP、单核
    └── test_review_batches.py # 12 个 unittest：as_is 阈值、steady 8 和值/峰值、异步进度、并发、别名、400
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

# 多批复核诊断（48MiB 虚拟内存上限，详见第 7 节）
python3 -m service.review_cli --profile as_is    # 原样 10/5：复现第 5 批建线程失败
python3 -m service.review_cli --profile steady    # 稳态 30/150：8 批和值齐全
python3 scripts/check_review_report.py /tmp/review_asis.json
```

一键全量验证（编译 + 27 个 unittest + 换核 CLI/HTTP + 单核实例 + 多批复核 CLI/HTTP）：

```bash
bash scripts/verify.sh
make verify        # 等价（verify.sh 第 6 阶段会跑 scripts/verify_review_api.py）
```

只校验已启动服务上的多批复核 API（两条 trial + 并发）：

```bash
python3 scripts/verify_review_api.py --base-url http://127.0.0.1:8080
make verify-review BASE_URL=http://127.0.0.1:8080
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
**多批复核 run 也注册在同一存储**：异步复核 run 在途时
`GET /api/runs/<round_id>` 返回 `kind=review_run_live` 的逐批实时进度
（`batches[].state ∈ pending/sampling/sampled/reviewing/sum_ready/create_failed`
与 `counts`/`reviewing_batches`/`sum_ready_batches`/当前与峰值内存），收尾后返回
`kind=review_batches_report` 完整报告。多批复核的专用端点与字段见**第 7 节**。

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

- `scripts/build_sample.sh`：gcc 12.2 编译出 `sample/recorder`（含换核与
  `--review-batches` 两套场景），`file` 确认为 **ELF 64-bit LSB executable,
  x86-64, statically linked**，当前交付产物 sha256
  `782122e5…1381b55db`（959 KiB / 981664 字节）。
- `python3 -m unittest discover -s tests`：**27/27 通过**
  （`test_diagnose.py` 15 个 + `test_review_batches.py` 12 个），含两种换核模式
  真实轮次、指定核、both 聚合、HTTP 全路由、单核收缩 `not_runnable`，以及
  多批复核 as_is 阈值、steady 8 和值/48MiB 峰值、异步轮询状态混合、慢复核期间
  `/api/diagnose` 并发可用、路由别名与 400/404。
- `scripts/verify.sh`：6 个阶段全部通过（编译、27 个单测、换核 CLI both 与
  check_report、18080 HTTP curl、`taskset -c 0` 的 18081 单核实例、第 6 阶段
  多批复核 CLI 两条 trial + `verify_review_api.py` 27 项 HTTP 断言），退出码 0，
  收尾后无残留 `recorder` / `service.server` 进程。
- 多批复核场景的典型实测数据（多次运行稳定，详见第 7 节）：
  - **as_is（10/5，48 MiB RLIMIT_AS）**：前 4 批和值 40/70/100/130 正确；
    首个失败批号恒为 **第 5 批**（errno=11）；失败当时 API 独立实测
    **Threads=2、VmRSS≈0.98 MiB、VmSize≈41.19 MiB**，与 ELF 自报差 ≤8 KiB；
    内存峰值 41.20 MiB；ELF 退出码 0、无残留。
  - **steady（30/150）**：8 批采样段实测 **≈240.7 ms（≤500）**，POST
    `/api/review-runs` 约 0.25 s 即返回 `round_id`；轮询完整观察到
    “第 k 批复核中 + 前 k-1 批已出和值”的推进；8 批和值 40…250 齐全；
    虚拟内存峰值 **17.176 MiB（≤48）**；在途并发 `POST /api/diagnose
    main_only` 约 **0.37 s** 返回 confirmed；收尾 exit_code=0、残留进程 0。
- 换核场景典型实测数据（多次运行稳定）：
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

---

## 7. 多批复核诊断 API（48 MiB 虚拟内存上限，新增）

### 7.1 现场与根因（本仓库用真实线程/真实 rlimit 复现）

录波台常驻进程把虚拟内存上限设为 **48 MiB**（等价
`setrlimit(RLIMIT_AS, {48MiB,48MiB})`）后：复核线程每批只算 4 个整数的和、
算完即退；`VmRSS`（驻留）几乎不涨；但连跑几批后 `pthread_create` 开始失败，
新复核线程建不出来。

根因是**线程栈虚拟地址空间的累积保留**，与驻留内存无关：

- glibc 对每个 `pthread_create` 按默认栈大小（x86-64 约 8 MiB）`mmap` 一块
  栈虚拟映射（含 guard 页），这部分立即计入 `VmSize` 并受 `RLIMIT_AS` 约束；
  栈页只有真正触碰的部分才计入 `VmRSS`（复核只做一次 4 整数求和，故 RSS < 2 MiB）。
- 原样录波台代码创建的是**可 join** 复核线程，采样线程每批创建后**从不
  `pthread_join`**。线程函数返回后内核任务消失（`/proc/<pid>/status` 的
  `Threads` 回落为 main+sampler=2），但栈/TCB 的虚拟映射要等到
  `pthread_join` 才回收 —— 于是 `VmSize` 每批近似 +8 MiB：

  | 时点（as_is，10/5 ms，48 MiB 上限） | VmSize | VmRSS | Threads |
  |---|---|---|---|
  | 主线程启动 | ≈ 1.1 MiB | ≈ 0.8 MiB | 1 |
  | 采样线程建好 | ≈ 9.2 MiB | ≈ 0.8 MiB | 2 |
  | 第 1~4 批复核各建 1 个未 join 线程后 | 17.2 / 25.2 / 33.2 / 41.2 MiB | ≈ 0.9 MiB | 2（复核均已退出） |
  | **第 5 批 `pthread_create` 失败（errno=11 EAGAIN）当时** | **41.19 MiB** | **0.98 MiB** | **2** |
  | 第 6~8 批继续尝试 | 同样失败，指标不变 | — | 2 |

  题目给出的三条现场判据因此全部成立且有余量：存活线程 **≤ 3**（实测 2）、
  驻留内存 **< 16 MiB**（实测 ≈ 0.98）、虚拟内存 **> 36 MiB**（实测 ≈ 41.2，
  且未越 48 MiB 上限）。
- **修复稳态**（`lifecycle=steady`）：同一采样线程先把 8 批全部采完
  （`sample_ms=30` 时实测采样段 ≈ **241 ms ≤ 500 ms**），再逐批创建复核线程并
  **立即 `pthread_join`**；栈映射被回收或进入 glibc 栈缓存复用，`VmSize` 稳定在
  ≈ **17.2 MiB**，8 批和值全部正确，峰值远低于 48 MiB。

> 说明：本场景与第 1 节换核场景共用同一个 `sample/recorder` ELF，通过
> `--review-batches` 进入独立场景；两条路径的代码互不影响，原有 15 个换核测试
> 与 `scripts/verify.sh` 全部保持通过。

### 7.2 ELF 协议（`sample/recorder_sample.c` 内 `rb_*`）

```bash
sample/recorder --review-batches \
  --batches 8 --sample-ms 10 --review-ms 5 \
  --lifecycle as_is|steady \
  --vmem-limit-mib 48 \
  --values "10,20,7,3;20,40,7,3;...;80,160,7,3"   # 8 批 × 4 整数，; 分批 , 分整数；缺省内置确定性帧值
```

- 服务端在 `subprocess.Popen(..., preexec_fn=setrlimit(RLIMIT_AS,48MiB))`
  中给 ELF 子进程施加真实上限；ELF 的 `review_ready` 事件回读
  `rlimit_as_soft/hard_kib=49152` 自证上限存在（脱离 API 直接跑 ELF 时，
  `--vmem-limit-mib` 也会自行 `setrlimit`）。
- stdout JSONL 事件：`review_ready`、`rb_sampler_ready`、
  `batch_sample_start/done`（带本批帧值与实测采样时长）、
  `sampling_complete`（steady 的“8 批采完”边界，带 `total_ms/within_budget`）、
  `review_create_attempt`、`review_created`、`review_start`（复核 TID）、
  `review_sum`（本批 4 值、**和值**、实测复核时长 —— 和值已出信号）、
  `review_create_failed`（`batch/errno/error` + 失败当时 ELF 自读
  `/proc/self/status` 的 `snapshot{vsize_kib,vsize_mib,rss_kib,rss_mib,threads}`）、
  `review_run_complete`（各批成功/失败列表、`sums`、`first_failed_batch`、末态快照）、
  `bye`。stdin 仍收 `{"cmd":"shutdown"}` 优雅退出。

### 7.3 API 端点

基础地址同为 `http://<host>:8080`，请求/响应均为 JSON；所有新端点也支持
GET + query（数组参数可传 JSON 字符串或 `a,b,c,d;...` 文本）。

| 方法/路径 | 语义 |
|---|---|
| `POST /api/review-diagnose` | **同步**跑完整轮并返回完整报告；默认 `lifecycle=as_is`（原样复现）。别名：`/api/review-diagnose/run`、`/api/review`、`/api/reviews`、`/api/batch-review`、`/api/batch-reviews`、`/api/review-batches`、`/api/review/batches`、`/api/diagnose/review`、`/api/diagnose/review-batches`、`/api/diagnose/batch-review` |
| `POST /api/review-runs` | **异步**稳态 run：后台执行，等待“8 批采样全部完成”边界后立即返回带 `round_id` 的实时快照（默认 `lifecycle=steady`）。别名：`/api/review/runs`、`/api/review/start`、`/api/review/run`、`/api/review-batches/run`、`/api/batch-review/run`、`/api/batch-runs`、`/api/batch-review-runs`、`/api/review-batch-runs`、`/api/diagnose/review-runs`；**`POST /api/runs` 同义** |
| `GET /api/runs/<round_id>` | 既有记录查询统一增强：复核 run 在途返回 `kind=review_run_live` 实时批次视图，收尾后返回完整报告 `kind=review_batches_report`。额外别名前缀：`/api/review-runs/<id>`、`/api/review/runs/<id>`、`/api/review-batch-runs/<id>` |
| `GET /api/runs` | 列表合并换核历史与复核 run（含在途 live 摘要） |
| `POST /api/diagnose` | 原换核接口不变；当请求带 `scenario=review_batches`（或 `sample_ms/review_ms/batches/frame_values` 等复核专属键）时自动转入复核诊断；带 `async=true` 或 `wait=sampling` 时走异步 run |

请求参数（全部可选，非法值返回 HTTP 400 `{"error":"bad_request",...}`）：

| 参数 | 默认 | 说明 |
|---|---|---|
| `batches`（别名 `frame_values`/`values`/`batch_values`/`frames`） | 内置 8×4 确定性帧值 | 8 批、每批 4 个整数；可传 `[[..4],...]`、32 整数扁平数组、JSON 字符串或 `"a,b,c,d;..."` 文本 |
| `sample_ms` | as_is 10 / steady 30 | 同一采样线程每批采样耗时（1..10000） |
| `review_ms` | as_is 5 / steady 150 | 每批复核计算/模拟耗时（1..10000） |
| `lifecycle` | 同步入口 `as_is`；异步入口 `steady` | `as_is`（别名 leak/buggy/unjoined/original…）或 `steady`（别名 fixed/joined/detached/sequential/two_phase…） |
| `profile` | 无 | `as_is` = 10/5 预设；`steady` = 30/150 预设（显式时长仍可覆盖） |
| `vmem_limit_mib`（或 `vmem_limit_bytes`） | `48` | 施加给 ELF 子进程的 `RLIMIT_AS` 上限 |

### 7.4 两条标准 trial 的调用与实测结果

**原样试跑（题目给定参数，同步）**

```bash
curl -s -X POST http://localhost:8080/api/review-diagnose \
  -H 'Content-Type: application/json' \
  -d '{"sample_ms":10,"review_ms":5}' | python3 -m json.tool
```

关键响应（本交付环境多次实跑稳定）：

```jsonc
{
  "feature": "multi_batch_review", "status": "failure_reproduced",
  "round_id": "rv-47395dc263f7", "lifecycle": "as_is",
  "parameters": {"batch_count": 8, "integers_per_batch": 4,
                 "sample_ms": 10, "review_ms": 5, "vmem_limit_mib": 48},
  "vmem_limit": {"limit_mib": 48, "elf_reported_soft_kib": 49152,
                 "elf_reported_hard_kib": 49152},
  "sums": {"1": 40, "2": 70, "3": 100, "4": 130},
  "succeeded_batches": [1, 2, 3, 4],
  "failed_batches": [5, 6, 7, 8],
  "first_failed_batch": 5,
  "first_failure": {
    "batch": 5, "errno": 11, "error": "Resource temporarily unavailable",
    "api_measured": {"threads_alive": 2, "rss_mib": 0.977, "vsz_mib": 41.191},
    "sample_self_reported": {"threads": 2, "rss_mib": 0.984, "vsize_mib": 41.199},
    "checks": {"threads_le_3": true, "rss_lt_16_mib": true,
               "vsz_gt_36_mib": true, "vsz_at_or_below_48_mib_cap": true,
               "api_sample_metrics_consistent": true}
  },
  "memory": {"peak_vsz_mib": 41.199, "peak_rss_mib": 0.984},
  "process": {"pid": 490, "exit_code": 0, "residual_process_count": 0}
}
```

**稳态试跑（题目给定参数，异步 + 轮询）**

```bash
# 1) 发起：约 0.25 s 返回，此时 8 批采样已完成（sampling.total_ms≈241 ≤ 500）
curl -s -X POST http://localhost:8080/api/review-runs \
  -H 'Content-Type: application/json' \
  -d '{"sample_ms":30,"review_ms":150}'
# -> {"round_id":"rv-cd489d217653","status":"sampling_complete",
#     "counts":{"sampled":8,"reviewing":0,"sum_ready":0}, ...}

# 2) 慢复核在途时轮询：批次状态随时间推进
watch -n 0.1 'curl -s http://localhost:8080/api/runs/rv-cd489d217653 | jq ".status,.counts,.reviewing_batches,.sum_ready_batches"'
#    实测轨迹：第1批复核中(0 和值) → 第2批复核中(1 和值) → … → 第8批复核中(7 和值) → 全部 sum_ready

# 3) 在途期间原换核诊断立即执行（实测 ≈ 0.37 s，未被后台 run 阻塞）
curl -s -X POST http://localhost:8080/api/diagnose \
  -H 'Content-Type: application/json' -d '{"mode":"main_only"}'

# 4) 收尾后再查：8 批和值齐全、峰值 ≤48、退出干净
curl -s http://localhost:8080/api/runs/rv-cd489d217653 | python3 -m json.tool
```

最终报告关键字段：`status=completed_all_sums`、`sums={1:40,...,8:250}`
（与每批 `[k*10,k*20,7,3]` 求和一致；调用方传任意帧值时按实际值核对）、
`sampling.total_ms≈240.7`、`memory.peak_vsz_mib=17.176`、
`criteria.steady_all_8_sums/sampling_total_le_500ms/vmem_peak_le_48_mib/
sample_exit_code_zero/no_residual_process` 全部为 true、
`process.exit_code=0 / residual_process_count=0`。

### 7.5 CLI、校验脚本与测试

```bash
# CLI 两条标准 trial（输出完整 JSON，并用 service.review.check_review_report 自检）
python3 -m service.review_cli --profile as_is     # 10/5 原样复现
python3 -m service.review_cli --profile steady     # 30/150 稳态
python3 -m service.review_cli --sample-ms 10 --review-ms 5 --lifecycle as_is \
  --batches-json '[[1,2,3,4],[5,6,7,8],[9,10,11,12],[1,1,1,1],[2,2,2,2],[3,3,3,3],[4,4,4,4],[5,5,5,5]]'

# 报告契约校验（as_is 校失败阈值；steady 校 8 和值/500ms/48MiB/退出）
python3 scripts/check_review_report.py /tmp/review_as_is.json

# 对已启动服务做 27 项 HTTP 断言（两条 trial + 并发 /api/diagnose + 别名 + 400/404）
python3 scripts/verify_review_api.py --base-url http://127.0.0.1:8080

make review-as-is          # = python3 -m service.review_cli --profile as_is
make review-steady         # = python3 -m service.review_cli --profile steady
make verify-review BASE_URL=http://127.0.0.1:8080
```

- `tests/test_review_batches.py`（12 个用例）：ELF review 模式帮助、as_is
  阈值与前缀和、steady 全和值/采样预算/峰值、profile 预设、自定义/扁平/文本帧值、
  参数 400、HTTP 同步别名、异步 round_id 与在途状态混合观察、慢复核期间
  `/api/diagnose` 并发成功、`/api/diagnose` 场景分发与 400、未知 run 404。
- `scripts/verify.sh` 已扩为 6 个阶段，第 6 阶段执行上述 CLI 两条 trial 与
  `verify_review_api.py`；本交付环境全量 **27/27 unittest 通过、verify.sh 退出 0**。

### 7.6 Docker Compose

`Dockerfile` 的 builder 阶段用与本机完全相同的
`gcc -std=c11 -O2 -Wall -Wextra -Wpedantic -pthread -static` 从
`sample/recorder_sample.c` 编译含 `--review-batches` 场景的 ELF；runtime 镜像
`python:3.12-slim-bookworm` 复制整个 `service/`（含 `review.py` 等新模块，纯标准库）
与 `web/`。启动后第 7 节所有 curl 即可直接使用：

```bash
docker compose up --build -d
docker compose logs -f recorder-diagnostic
python3 scripts/verify_review_api.py --base-url http://localhost:8080
docker compose down
```

> 本沙箱无 docker/podman 运行时，Compose 未在沙箱内实际执行；但镜像内编译命令与
> 本机已验证的 `scripts/build_sample.sh` 一致，Python 侧仅用标准库且已在
> Python 3.11 全量通过（镜像基础为 3.12，所用语法均带 `from __future__ import
> annotations` 或为 3.11 兼容写法）。评测环境若提供 Docker，`docker compose up
> --build` 后即可按 7.4 复现。
