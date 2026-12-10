/*
 * recorder_sample.c — 录波台换核诊断所用的“自有 Linux ELF 样例”
 *
 * 行为契约（与 service/orchestrator.py 通过 stdin/stdout 上的 JSON Lines 通信）：
 *
 *   启动参数:
 *     --old-cpu N      旧核：主线程与采样线程初始只允许运行在该核
 *     --new-cpu M      新核：迁移目标核
 *     --frame4-ms 200  第 4 帧处理时长（约 200ms）
 *     --frame-ms 20    其余各帧处理时长
 *     --help           用法
 *
 *   stdout 事件（每行一个 JSON）:
 *     started          进程/主线程启动并已把主线程钉到旧核
 *     sampler_ready    采样线程已启动并钉到旧核（携带 tid 与实测允许核）
 *     frame_start/frame_done   采样线程按序处理第 1..8 帧（每帧一次）
 *     migrate_applied  收到 migrate 命令后，本 ELF 亲自执行 sched_setaffinity 的回读结果
 *     confirm_received 收到外部“确认换核”闸门命令
 *     review_created   采样线程在确认后创建复核线程；复核线程按模式钉到旧/新核
 *     frames_complete  8 帧全部完成
 *     bye              优雅退出
 *
 *   stdin 命令（每行一个 JSON）:
 *     {"cmd":"migrate","mode":"main_only"}  只迁主线程到新核
 *     {"cmd":"migrate","mode":"group"}      主线程 + 采样线程整组迁到新核
 *     {"cmd":"confirm"}                     外部实测满足确认条件后下发
 *     {"cmd":"shutdown"}                    结束
 *
 *   多批复核诊断场景（--review-batches，与换核场景共用同一 ELF）:
 *     启动参数:
 *       --review-batches            进入多批复核场景（不再走换核时序）
 *       --batches 8                 批次数（契约固定 8）
 *       --sample-ms 10              同一采样线程每批采样耗时
 *       --review-ms 5               每条复核线程计算 4 个整数和值的耗时
 *       --lifecycle as_is|steady    as_is=原样缺陷：可 join 复核线程创建后
 *                                   从不 join，已退出线程的栈虚拟映射保留，
 *                                   在 RLIMIT_AS=48MiB 下连跑几批后第 5 批
 *                                   pthread_create 失败；steady=修复态：
 *                                   8 批先采完，再逐批创建复核线程并 join，
 *                                   栈映射回收/复用，8 批和值齐全。
 *       --vmem-limit-mib 48         若外部未施加更低 RLIMIT_AS，则自行设置
 *       --values "a,b,c,d;..."      8 批 × 每批 4 个帧值（; 分批 , 分整数）；
 *                                   缺省使用确定性默认值
 *     stdout 事件:
 *       review_ready / rb_sampler_ready
 *       batch_sample_start / batch_sample_done（含本批 4 个帧值与实测采样时长）
 *       sampling_complete（steady：8 批采完的边界，API 据此先返回 round_id）
 *       review_create_attempt / review_created / review_start（复核线程 TID）
 *       review_sum（本批 4 值与和值、实测复核耗时 = 和值已出）
 *       review_create_failed（含 errno 与当时 /proc/self/status 的
 *                            VmSize/VmRSS/Threads 实测快照）
 *       review_run_complete（各批状态、sums、first_failed_batch、末态内存）
 *       bye
 *
 * 所有亲和性修改都通过 Linux sched_setaffinity(2) 完成；所有“实测允许核”
 * 由调用方（诊断 API）另行通过 sched_getaffinity(tid) 独立测量，本程序的
 * 回读仅用于交叉核对。内存指标同理：API 另读 /proc/<pid>/status 独立实测。
 *
 * 构建: scripts/build_sample.sh （产出静态链接的 x86-64 Linux ELF）
 */

#define _GNU_SOURCE
#include <errno.h>
#include <poll.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#ifndef SYS_gettid
#define SYS_gettid 186 /* x86_64 */
#endif

#define MODE_NONE 0
#define MODE_MAIN_ONLY 1
#define MODE_GROUP 2

/* ---------------- 时间 / 线程 ---------------- */

static long long now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000000000LL + ts.tv_nsec;
}

static pid_t my_tid(void) { return (pid_t)syscall(SYS_gettid); }

/* ---------------- 全局状态 ---------------- */

static atomic_int g_stop = 0;
static atomic_int g_confirmed = 0;      /* 外部确认闸门已通过 */
static atomic_int g_mode = MODE_NONE;   /* 本轮迁移模式 */
static atomic_int g_sampler_tid = 0;    /* 采样线程 TID */

static int g_old_cpu = 0;
static int g_new_cpu = 1;
static int g_frame4_ms = 200;
static int g_frame_ms = 20;

static pthread_mutex_t g_emit_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_t g_review_thread;
static int g_review_started = 0; /* 仅采样线程读写 */

/* ---------------- JSON 输出 ---------------- */

static void emit_json_locked(const char *json) {
    fputs(json, stdout);
    fputc('\n', stdout);
    fflush(stdout);
}

static void emitf(const char *fmt, ...) {
    char buf[4096];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(buf, sizeof(buf), fmt, ap);
    va_end(ap);
    pthread_mutex_lock(&g_emit_lock);
    emit_json_locked(buf);
    pthread_mutex_unlock(&g_emit_lock);
}

/* ---------------- 亲和性封装 ---------------- */

/* 返回 tid 当前允许运行的 CPU 列表，写入 cpus，返回个数；失败返回 -1 */
static int affinity_list(pid_t tid, int *cpus, int max) {
    cpu_set_t set;
    CPU_ZERO(&set);
    if (sched_getaffinity(tid, sizeof(set), &set) != 0) {
        fprintf(stderr, "[recorder] sched_getaffinity tid=%d failed: %s\n",
                (int)tid, strerror(errno));
        return -1;
    }
    int n = 0;
    for (int c = 0; c < CPU_SETSIZE && n < max; c++) {
        if (CPU_ISSET(c, &set)) cpus[n++] = c;
    }
    return n;
}

/* 把 tid 的允许核精确收缩为单个 cpu */
static int pin_to_cpu(pid_t tid, int cpu) {
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(cpu, &set);
    if (sched_setaffinity(tid, sizeof(set), &set) != 0) {
        fprintf(stderr,
                "[recorder] sched_setaffinity tid=%d cpu=%d failed: %s\n",
                (int)tid, cpu, strerror(errno));
        return -1;
    }
    return 0;
}

static void cpu_array_str(char *out, size_t sz, const int *cpus, int n) {
    size_t off = 0;
    off += (size_t)snprintf(out + off, sz - off, "[");
    for (int i = 0; i < n && off < sz; i++) {
        off += (size_t)snprintf(out + off, sz - off, "%s%d", i ? "," : "",
                                cpus[i]);
    }
    snprintf(out + off, sz - off, "]");
}

/* ---------------- 极小 JSON 字段提取（协议由本服务自己生成） ---------------- */

static int json_string_field(const char *s, const char *key, char *out,
                             size_t outsz) {
    char pat[80];
    snprintf(pat, sizeof(pat), "\"%s\"", key);
    const char *p = strstr(s, pat);
    if (!p) return -1;
    p += strlen(pat);
    while (*p && (*p == ' ' || *p == '\t' || *p == ':' || *p == '\r' ||
                  *p == '\n'))
        p++;
    if (*p != '"') return -1;
    p++;
    size_t i = 0;
    while (*p && *p != '"' && i + 1 < outsz) {
        if (*p == '\\' && p[1]) p++;
        out[i++] = *p++;
    }
    out[i] = '\0';
    return 0;
}

/* ---------------- 复核线程（采样线程在确认后创建） ---------------- */

static void *review_main(void *arg) {
    (void)arg;
    pid_t rt = my_tid();
    int mode = atomic_load(&g_mode);
    /* 只迁主线程：复核仍在旧核；整组迁移：复核随组到新核 */
    int core = (mode == MODE_GROUP) ? g_new_cpu : g_old_cpu;

    if (pin_to_cpu(rt, core) != 0) {
        emitf("{\"event\":\"review_failed\",\"tid\":%d,\"pin_core\":%d,"
              "\"error\":\"sched_setaffinity failed\",\"t_ns\":%lld}",
              (int)rt, core, now_ns());
        return NULL;
    }

    int cpus[64];
    int n = affinity_list(rt, cpus, 64);
    char arr[256];
    cpu_array_str(arr, sizeof(arr), cpus, n > 0 ? n : 0);

    emitf("{\"event\":\"review_created\",\"tid\":%d,\"pin_core\":%d,"
          "\"affinity\":%s,\"created_by\":\"sampler\",\"t_ns\":%lld}",
          (int)rt, core, arr, now_ns());

    /* 模拟复核计算约 60ms（分片睡眠，及时响应停止） */
    long long work_deadline = now_ns() + 60LL * 1000000LL;
    while (!atomic_load(&g_stop) && now_ns() < work_deadline) {
        struct timespec ts = {0, 5 * 1000000L};
        nanosleep(&ts, NULL);
    }
    emitf("{\"event\":\"review_work_done\",\"tid\":%d,\"t_ns\":%lld}",
          (int)rt, now_ns());

    /* 保持存活到本轮结束，便于 API 在收尾前再次实测三条线程的允许核 */
    while (!atomic_load(&g_stop)) {
        struct timespec ts = {0, 20 * 1000000L};
        nanosleep(&ts, NULL);
    }
    return NULL;
}

/* 仅由采样线程调用：确认后创建且只创建一次复核线程 */
static void maybe_create_review(void) {
    if (atomic_load(&g_confirmed) && !g_review_started) {
        g_review_started = 1;
        int rc = pthread_create(&g_review_thread, NULL, review_main, NULL);
        if (rc != 0) {
            g_review_started = 0;
            emitf("{\"event\":\"review_create_failed\",\"errno\":%d,"
                  "\"t_ns\":%lld}",
                  rc, now_ns());
        }
    }
}

/* ---------------- 采样线程：按序完成第 1~8 帧 ---------------- */

static void *sampler_main(void *arg) {
    (void)arg;
    pid_t st = my_tid();
    atomic_store(&g_sampler_tid, (int)st);

    /* 初始只能在旧核上 */
    if (pin_to_cpu(st, g_old_cpu) != 0) {
        emitf("{\"event\":\"sampler_failed\",\"tid\":%d,\"t_ns\":%lld}",
              (int)st, now_ns());
        return NULL;
    }
    int cpus[64];
    int n = affinity_list(st, cpus, 64);
    char arr[256];
    cpu_array_str(arr, sizeof(arr), cpus, n > 0 ? n : 0);
    emitf("{\"event\":\"sampler_ready\",\"tid\":%d,\"affinity\":%s,"
          "\"old_cpu\":%d,\"t_ns\":%lld}",
          (int)st, arr, g_old_cpu, now_ns());

    double durations_ms[9] = {0};

    for (int frame = 1; frame <= 8; frame++) {
        long long start = now_ns();
        emitf("{\"event\":\"frame_start\",\"frame\":%d,\"t_ns\":%lld}",
              frame, start);

        int want_ms = (frame == 4) ? g_frame4_ms : g_frame_ms;
        long long deadline = start + (long long)want_ms * 1000000LL;

        /* 分片处理：第 4 帧期间每 2ms 检查一次确认标志，
           确认一到就由本采样线程创建复核线程 */
        while (now_ns() < deadline) {
            long long rem = deadline - now_ns();
            long long slice_ns = 2LL * 1000000LL;
            long long sl = rem < slice_ns ? rem : slice_ns;
            if (sl > 0) {
                struct timespec ts = {0, (long)sl};
                nanosleep(&ts, NULL);
            }
            maybe_create_review();
        }
        maybe_create_review();

        long long done = now_ns();
        durations_ms[frame] = (double)(done - start) / 1.0e6;
        emitf("{\"event\":\"frame_done\",\"frame\":%d,\"duration_ms\":%.3f,"
              "\"t_ns\":%lld}",
              frame, durations_ms[frame], done);

        /* 兜底：若确认恰好落在帧边界，也在此立即创建复核线程 */
        maybe_create_review();
    }

    char dmap[640];
    size_t off = 0;
    off += (size_t)snprintf(dmap + off, sizeof(dmap) - off, "{");
    for (int f = 1; f <= 8; f++) {
        off += (size_t)snprintf(dmap + off, sizeof(dmap) - off,
                                "\"%d\":%.3f%s", f, durations_ms[f],
                                f < 8 ? "," : "");
    }
    snprintf(dmap + off, sizeof(dmap) - off, "}");

    emitf("{\"event\":\"frames_complete\",\"completed\":[1,2,3,4,5,6,7,8],"
          "\"durations_ms\":%s,\"t_ns\":%lld}",
          dmap, now_ns());

    /* 帧全部完成后保持存活，直到主线程收到 shutdown */
    while (!atomic_load(&g_stop)) {
        struct timespec ts = {0, 10 * 1000000L};
        nanosleep(&ts, NULL);
        maybe_create_review();
    }
    return NULL;
}

/* ---------------- 命令处理（主线程） ---------------- */

static void handle_migrate(const char *line) {
    char mode_s[24] = {0};
    if (json_string_field(line, "mode", mode_s, sizeof(mode_s)) != 0) {
        emitf("{\"event\":\"migrate_failed\",\"reason\":\"missing mode\","
              "\"t_ns\":%lld}", now_ns());
        return;
    }
    int mode;
    if (strcmp(mode_s, "main_only") == 0) mode = MODE_MAIN_ONLY;
    else if (strcmp(mode_s, "group") == 0) mode = MODE_GROUP;
    else {
        emitf("{\"event\":\"migrate_failed\",\"reason\":\"unknown mode\","
              "\"mode\":\"%s\",\"t_ns\":%lld}",
              mode_s, now_ns());
        return;
    }
    atomic_store(&g_mode, mode);

    pid_t main_tid = my_tid();
    pid_t samp_tid = (pid_t)atomic_load(&g_sampler_tid);

    int before_main[64], nbm = affinity_list(main_tid, before_main, 64);
    int before_samp[64], nbs =
        samp_tid ? affinity_list(samp_tid, before_samp, 64) : 0;

    /* 执行迁移：主线程总是迁到新核 */
    if (pin_to_cpu(main_tid, g_new_cpu) != 0) {
        emitf("{\"event\":\"migrate_failed\",\"reason\":\"main pin failed\","
              "\"t_ns\":%lld}", now_ns());
        return;
    }
    /* 整组迁移时，采样线程一并迁到新核 */
    int samp_migrated = 0;
    if (mode == MODE_GROUP && samp_tid) {
        if (pin_to_cpu(samp_tid, g_new_cpu) != 0) {
            emitf("{\"event\":\"migrate_failed\",\"reason\":\"sampler pin "
                  "failed\",\"t_ns\":%lld}", now_ns());
            return;
        }
        samp_migrated = 1;
    }

    int after_main[64], nam = affinity_list(main_tid, after_main, 64);
    int after_samp[64], nas =
        samp_tid ? affinity_list(samp_tid, after_samp, 64) : 0;

    char bm[256], am[256], bs[256], as[256];
    cpu_array_str(bm, sizeof(bm), before_main, nbm > 0 ? nbm : 0);
    cpu_array_str(am, sizeof(am), after_main, nam > 0 ? nam : 0);
    cpu_array_str(bs, sizeof(bs), before_samp, nbs > 0 ? nbs : 0);
    cpu_array_str(as, sizeof(as), after_samp, nas > 0 ? nas : 0);

    emitf("{\"event\":\"migrate_applied\",\"mode\":\"%s\","
          "\"sampler_migrated\":%d,\"t_ns\":%lld,"
          "\"main\":{\"tid\":%d,\"affinity_before\":%s,\"affinity_after\":%s},"
          "\"sampler\":{\"tid\":%d,\"affinity_before\":%s,\"affinity_after\":"
          "%s}}",
          mode_s, samp_migrated, now_ns(), (int)main_tid, bm, am,
          (int)samp_tid, bs, as);
}

static void handle_command(const char *line) {
    char cmd[32] = {0};
    if (json_string_field(line, "cmd", cmd, sizeof(cmd)) != 0) {
        emitf("{\"event\":\"error\",\"reason\":\"missing cmd\",\"line\":"
              "\"%.200s\",\"t_ns\":%lld}",
              line, now_ns());
        return;
    }
    if (strcmp(cmd, "migrate") == 0) {
        handle_migrate(line);
    } else if (strcmp(cmd, "confirm") == 0) {
        atomic_store(&g_confirmed, 1);
        emitf("{\"event\":\"confirm_received\",\"t_ns\":%lld}", now_ns());
    } else if (strcmp(cmd, "shutdown") == 0) {
        atomic_store(&g_stop, 1);
        emitf("{\"event\":\"shutdown_received\",\"t_ns\":%lld}", now_ns());
    } else {
        emitf("{\"event\":\"error\",\"reason\":\"unknown command\",\"cmd\":"
              "\"%s\",\"t_ns\":%lld}",
              cmd, now_ns());
    }
}

static void on_signal(int sig) {
    (void)sig;
    atomic_store(&g_stop, 1);
}

static void print_usage(FILE *out) {
    fprintf(out,
            "usage: recorder_sample --old-cpu N --new-cpu M "
            "[--frame4-ms 200] [--frame-ms 20]\n"
            "       recorder_sample --review-batches "
            "[--batches 8] [--sample-ms 10] [--review-ms 5] "
            "[--lifecycle as_is|steady] [--vmem-limit-mib 48] "
            "[--values \"a,b,c,d;...\"]\n");
}

/* ================================================================== */
/* 多批复核诊断场景（review-batches）                                  */
/*                                                                     */
/* 复现的现场：录波台常驻进程把虚拟内存上限设为 48 MiB（RLIMIT_AS）。 */
/* 每批帧值是 4 个整数，采样线程逐批采样；复核线程算完和值即退出。    */
/* 原样代码用 pthread_create 创建的是可 join 复核线程，却从不 join：   */
/* 线程函数返回后内核任务消失（/proc Threads 回落），但 glibc 为      */
/* 每个线程 mmap 的约 8 MiB 栈虚拟映射要等到 pthread_join 才回收，     */
/* 于是 VmSize 每批上涨约 8 MiB、VmRSS 几乎不涨（栈页大多未触碰），    */
/* 累计约 4 个栈后第 5 批 pthread_create 因 RLIMIT_AS 失败。          */
/* steady 修复态：8 批先由同一采样线程采完，再逐批创建复核线程并       */
/* pthread_join，栈映射回收/复用，8 批和值齐全且 VmSize 峰值很低。    */
/* ================================================================== */

#define RB_MAX_BATCHES 16
#define RB_INTS_PER_BATCH 4
#define RB_VALUES_BUFSZ 2048

static int g_rb_enabled = 0;
static int g_rb_batches = 8;
static int g_rb_sample_ms = 10;
static int g_rb_review_ms = 5;
/* 0 = as_is（原样缺陷：joinable 且不 join，栈虚拟映射泄漏式保留）
   1 = steady（两阶段：先采完 8 批，再逐批 create+join） */
static int g_rb_lifecycle = 0;
static int g_rb_vmem_mib = 48;
static const char *g_rb_values_arg = NULL;

static int g_rb_values[RB_MAX_BATCHES][RB_INTS_PER_BATCH];
static atomic_int g_rb_sums[RB_MAX_BATCHES];
static atomic_int g_rb_review_done = 0;

/* as_is 下保留复核线程句柄，进程收尾时统一 join（测量已完成） */
static pthread_t g_rb_review_handles[RB_MAX_BATCHES];
static int g_rb_handle_count = 0;

typedef struct {
    long vsize_kib;
    long rss_kib;
    long threads;
    int ok;
} rb_mem_t;

static rb_mem_t rb_read_mem(void) {
    rb_mem_t m;
    memset(&m, 0, sizeof(m));
    FILE *f = fopen("/proc/self/status", "r");
    if (!f) return m;
    char line[512];
    while (fgets(line, (int)sizeof(line), f)) {
        if (strncmp(line, "VmSize:", 7) == 0) {
            sscanf(line + 7, "%ld", &m.vsize_kib);
        } else if (strncmp(line, "VmRSS:", 6) == 0) {
            sscanf(line + 6, "%ld", &m.rss_kib);
        } else if (strncmp(line, "Threads:", 8) == 0) {
            sscanf(line + 8, "%ld", &m.threads);
        }
    }
    fclose(f);
    m.ok = 1;
    return m;
}

static void rb_mem_json(char *out, size_t sz, const rb_mem_t *m) {
    snprintf(out, sz,
             "{\"vsize_kib\":%ld,\"vsize_mib\":%.3f,\"rss_kib\":%ld,"
             "\"rss_mib\":%.3f,\"threads\":%ld,\"proc_status_ok\":%s}",
             m->vsize_kib, m->vsize_kib / 1024.0, m->rss_kib,
             m->rss_kib / 1024.0, m->threads, m->ok ? "true" : "false");
}

static void rb_rlimit_as_kib(long *soft_kib, long *hard_kib) {
    struct rlimit rl;
    *soft_kib = *hard_kib = -1;
    if (getrlimit(RLIMIT_AS, &rl) == 0) {
        *soft_kib = (rl.rlim_cur == RLIM_INFINITY) ? -1
                                                    : (long)(rl.rlim_cur / 1024U);
        *hard_kib = (rl.rlim_max == RLIM_INFINITY) ? -1
                                                    : (long)(rl.rlim_max / 1024U);
    }
}

/* 外部（诊断 API 的 preexec）通常已经施加 RLIMIT_AS；此处仅在没有更严
   上限时按 --vmem-limit-mib 自行设置，保证 ELF 也可脱离 API 单独复现。 */
static void rb_apply_vmem_limit(int mib) {
    if (mib <= 0) return;
    struct rlimit cur;
    long long want = (long long)mib * 1024 * 1024;
    if (getrlimit(RLIMIT_AS, &cur) == 0 &&
        cur.rlim_cur != RLIM_INFINITY &&
        (long long)cur.rlim_cur <= want) {
        return; /* 外部已施加不高于该值的虚拟内存上限，沿用 */
    }
    struct rlimit rl;
    rl.rlim_cur = (rlim_t)want;
    rl.rlim_max = (rlim_t)want;
    if (setrlimit(RLIMIT_AS, &rl) != 0) {
        fprintf(stderr,
                "[recorder-review] setrlimit(RLIMIT_AS=%dMiB) failed: %s\n",
                mib, strerror(errno));
    }
}

static void rb_default_values(void) {
    for (int b = 0; b < RB_MAX_BATCHES; b++) {
        int k = b + 1;
        g_rb_values[b][0] = k * 10;
        g_rb_values[b][1] = k * 20;
        g_rb_values[b][2] = 7;
        g_rb_values[b][3] = 3;
    }
}

/* 解析 "b1i1,b1i2,b1i3,b1i4;b2..."; 解析前先填默认值，缺批/缺值用默认。 */
static void rb_parse_values(const char *s) {
    rb_default_values();
    if (!s || !*s) return;
    char buf[RB_VALUES_BUFSZ];
    snprintf(buf, sizeof(buf), "%s", s);
    char *save_batch = NULL;
    char *batch_tok = strtok_r(buf, ";", &save_batch);
    int b = 0;
    while (batch_tok && b < RB_MAX_BATCHES) {
        char *save_val = NULL;
        char *val_tok = strtok_r(batch_tok, ",", &save_val);
        int i = 0;
        while (val_tok && i < RB_INTS_PER_BATCH) {
            g_rb_values[b][i] = atoi(val_tok);
            i++;
            val_tok = strtok_r(NULL, ",", &save_val);
        }
        b++;
        batch_tok = strtok_r(NULL, ";", &save_batch);
    }
}

static void rb_values_json(int batch_1based, char *out, size_t sz) {
    int b = batch_1based - 1;
    size_t off = 0;
    off += (size_t)snprintf(out + off, sz - off, "[");
    for (int i = 0; i < RB_INTS_PER_BATCH; i++) {
        off += (size_t)snprintf(out + off, sz - off, "%s%d", i ? "," : "",
                                g_rb_values[b][i]);
    }
    snprintf(out + off, sz - off, "]");
}

static void rb_sums_json(char *out, size_t sz, int n) {
    size_t off = 0;
    off += (size_t)snprintf(out + off, sz - off, "{");
    for (int b = 1; b <= n; b++) {
        off += (size_t)snprintf(out + off, sz - off, "\"%d\":%d%s", b,
                                atomic_load(&g_rb_sums[b - 1]),
                                b < n ? "," : "");
    }
    snprintf(out + off, sz - off, "}");
}

static void rb_int_list_json(const int *arr, int n, char *out, size_t sz) {
    size_t off = 0;
    off += (size_t)snprintf(out + off, sz - off, "[");
    for (int i = 0; i < n; i++) {
        off += (size_t)snprintf(out + off, sz - off, "%s%d", i ? "," : "",
                                arr[i]);
    }
    snprintf(out + off, sz - off, "]");
}

/* 可被停止标志打断的毫秒睡眠（5ms 分片） */
static void rb_sleep_interruptible(int ms) {
    long long deadline = now_ns() + (long long)ms * 1000000LL;
    while (!atomic_load(&g_stop) && now_ns() < deadline) {
        long long rem = deadline - now_ns();
        long long slice = 5LL * 1000000LL;
        long long sl = rem < slice ? rem : slice;
        if (sl <= 0) break;
        struct timespec ts;
        ts.tv_sec = 0;
        ts.tv_nsec = (long)sl;
        nanosleep(&ts, NULL);
    }
}

/* 复核线程：算本批 4 个整数的和，模拟复核耗时后带着和值事件退出 */
static void *rb_review_main(void *arg) {
    int batch = (int)(long)arg; /* 1-based */
    pid_t tid = my_tid();
    emitf("{\"event\":\"review_start\",\"batch\":%d,\"tid\":%d,\"t_ns\":%lld}",
          batch, (int)tid, now_ns());

    long long t0 = now_ns();
    int sum = 0;
    for (int i = 0; i < RB_INTS_PER_BATCH; i++) {
        sum += g_rb_values[batch - 1][i];
    }
    atomic_store(&g_rb_sums[batch - 1], sum);

    rb_sleep_interruptible(g_rb_review_ms);
    double dur_ms = (double)(now_ns() - t0) / 1.0e6;

    char vals[128];
    rb_values_json(batch, vals, sizeof(vals));
    emitf("{\"event\":\"review_sum\",\"batch\":%d,\"tid\":%d,\"values\":%s,"
          "\"sum\":%d,\"review_ms_target\":%d,\"duration_ms\":%.3f,"
          "\"t_ns\":%lld}",
          batch, (int)tid, vals, sum, g_rb_review_ms, dur_ms, now_ns());
    atomic_fetch_add(&g_rb_review_done, 1);
    return NULL;
}

/* 采样线程完成一批采样并发出事件，返回实测采样时长 ms */
static double rb_do_sample(int batch) {
    long long t0 = now_ns();
    emitf("{\"event\":\"batch_sample_start\",\"batch\":%d,"
          "\"sample_ms_target\":%d,\"t_ns\":%lld}",
          batch, g_rb_sample_ms, now_ns());
    rb_sleep_interruptible(g_rb_sample_ms);
    double dur_ms = (double)(now_ns() - t0) / 1.0e6;
    char vals[128];
    rb_values_json(batch, vals, sizeof(vals));
    emitf("{\"event\":\"batch_sample_done\",\"batch\":%d,\"values\":%s,"
          "\"duration_ms\":%.3f,\"t_ns\":%lld}",
          batch, vals, dur_ms, now_ns());
    return dur_ms;
}

/* 创建一批的复核线程；失败时附带当时 /proc 实测快照 */
static int rb_create_review(int batch, pthread_t *out_t) {
    emitf("{\"event\":\"review_create_attempt\",\"batch\":%d,\"t_ns\":%lld}",
          batch, now_ns());
    pthread_t t;
    int rc = pthread_create(&t, NULL, rb_review_main, (void *)(long)batch);
    if (rc != 0) {
        rb_mem_t m = rb_read_mem();
        char mj[320];
        rb_mem_json(mj, sizeof(mj), &m);
        emitf("{\"event\":\"review_create_failed\",\"batch\":%d,\"errno\":%d,"
              "\"error\":\"%s\",\"snapshot\":%s,\"t_ns\":%lld}",
              batch, rc, strerror(rc), mj, now_ns());
        return rc;
    }
    if (out_t) *out_t = t;
    emitf("{\"event\":\"review_created\",\"batch\":%d,\"t_ns\":%lld}",
          batch, now_ns());
    return 0;
}

static void rb_wait_review_done(int expected, int timeout_ms) {
    long long deadline = now_ns() + (long long)timeout_ms * 1000000LL;
    while (atomic_load(&g_rb_review_done) < expected && now_ns() < deadline) {
        struct timespec ts = {0, 2 * 1000000L};
        nanosleep(&ts, NULL);
    }
}

static void rb_emit_complete(const char *lifecycle, int first_failed,
                              const int *ok, int nok, const int *fail,
                              int nfail) {
    char sums[1024], okj[512], fj[512], mj[320];
    rb_sums_json(sums, sizeof(sums), g_rb_batches);
    rb_int_list_json(ok, nok, okj, sizeof(okj));
    rb_int_list_json(fail, nfail, fj, sizeof(fj));
    rb_mem_t m = rb_read_mem();
    rb_mem_json(mj, sizeof(mj), &m);
    emitf("{\"event\":\"review_run_complete\",\"scenario\":\"review_batches\","
          "\"lifecycle\":\"%s\",\"batch_count\":%d,"
          "\"succeeded_batches\":%s,\"failed_batches\":%s,"
          "\"sums\":%s,\"first_failed_batch\":%d,"
          "\"review_sum_count\":%d,\"end_snapshot\":%s,\"exit_code\":0,"
          "\"t_ns\":%lld}",
          lifecycle, g_rb_batches, okj, fj, sums, first_failed,
          atomic_load(&g_rb_review_done), mj, now_ns());
}

/* as_is 原样路径：每批“采样 → 创建可 join 复核线程 → 不 join” */
static void *rb_sampler_asis(void *arg) {
    (void)arg;
    emitf("{\"event\":\"rb_sampler_ready\",\"tid\":%d,\"lifecycle\":\"as_is\","
          "\"stack_policy\":\"joinable_never_joined\",\"t_ns\":%lld}",
          (int)my_tid(), now_ns());

    int first_failed = 0;
    int ok[RB_MAX_BATCHES], fail[RB_MAX_BATCHES];
    int nok = 0, nfail = 0;

    for (int b = 1; b <= g_rb_batches; b++) {
        rb_do_sample(b);
        pthread_t t;
        int rc = rb_create_review(b, &t);
        if (rc != 0) {
            if (first_failed == 0) first_failed = b;
            fail[nfail++] = b;
        } else {
            ok[nok++] = b;
            /* 原样缺陷：句柄留存但从不 pthread_join；线程退出后其栈
               虚拟映射仍被进程保留，直到进程退出（此处收尾才 join）。 */
            if (g_rb_handle_count < RB_MAX_BATCHES) {
                g_rb_review_handles[g_rb_handle_count++] = t;
            }
        }
    }

    /* 等已创建的短复核线程把和值事件发出（不 join，仅等计数） */
    rb_wait_review_done(nok, 3000);
    rb_emit_complete("as_is", first_failed, ok, nok, fail, nfail);

    while (!atomic_load(&g_stop)) {
        struct timespec ts = {0, 10 * 1000000L};
        nanosleep(&ts, NULL);
    }
    return NULL;
}

/* steady 修复路径：同一采样线程先逐批采完 8 批，再逐批 create+join */
static void *rb_sampler_steady(void *arg) {
    (void)arg;
    emitf("{\"event\":\"rb_sampler_ready\",\"tid\":%d,\"lifecycle\":\"steady\","
          "\"stack_policy\":\"sequential_create_and_join\",\"t_ns\":%lld}",
          (int)my_tid(), now_ns());

    long long phase_start = now_ns();
    double sample_sleep_sum_ms = 0.0;
    for (int b = 1; b <= g_rb_batches; b++) {
        sample_sleep_sum_ms += rb_do_sample(b);
    }
    double sample_total_wall_ms = (double)(now_ns() - phase_start) / 1.0e6;
    emitf("{\"event\":\"sampling_complete\",\"batch_count\":%d,"
          "\"total_ms\":%.3f,\"sleep_sum_ms\":%.3f,\"budget_ms\":500,"
          "\"within_budget\":%s,\"t_ns\":%lld}",
          g_rb_batches, sample_total_wall_ms, sample_sleep_sum_ms,
          sample_total_wall_ms <= 500.0 ? "true" : "false", now_ns());

    int first_failed = 0;
    int ok[RB_MAX_BATCHES], fail[RB_MAX_BATCHES];
    int nok = 0, nfail = 0;

    for (int b = 1; b <= g_rb_batches; b++) {
        pthread_t t;
        int rc = rb_create_review(b, &t);
        if (rc != 0) {
            if (first_failed == 0) first_failed = b;
            fail[nfail++] = b;
            continue;
        }
        ok[nok++] = b;
        /* 修复关键：等待复核线程算完和值并退出，join 回收（或交由
           glibc 栈缓存复用）该线程约 8MiB 的栈虚拟映射。 */
        pthread_join(t, NULL);
    }

    rb_emit_complete("steady", first_failed, ok, nok, fail, nfail);

    while (!atomic_load(&g_stop)) {
        struct timespec ts = {0, 10 * 1000000L};
        nanosleep(&ts, NULL);
    }
    return NULL;
}

/* 复核场景的 stdin 控制循环：只认 shutdown / EOF */
static void rb_stdin_loop(void) {
    char rbuf[4096];
    char linebuf[8192];
    size_t llen = 0;
    while (!atomic_load(&g_stop)) {
        struct pollfd pfd;
        pfd.fd = STDIN_FILENO;
        pfd.events = POLLIN;
        pfd.revents = 0;
        int pr = poll(&pfd, 1, 100);
        if (pr < 0) {
            if (errno == EINTR) continue;
            fprintf(stderr, "[recorder-review] poll failed: %s\n",
                    strerror(errno));
            break;
        }
        if (pr == 0) continue;
        ssize_t r = read(STDIN_FILENO, rbuf, sizeof(rbuf));
        if (r < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (r == 0) break; /* 输入关闭（EOF）→ 收尾 */
        for (ssize_t i = 0; i < r; i++) {
            char ch = rbuf[i];
            if (ch == '\n') {
                linebuf[llen] = '\0';
                if (llen > 0 && strstr(linebuf, "\"shutdown\"") != NULL) {
                    atomic_store(&g_stop, 1);
                    emitf("{\"event\":\"shutdown_received\",\"t_ns\":%lld}",
                          now_ns());
                }
                llen = 0;
            } else if (ch != '\r' && llen + 1 < sizeof(linebuf)) {
                linebuf[llen++] = ch;
            }
        }
    }
}

static int rb_main(void) {
    rb_parse_values(g_rb_values_arg);
    rb_apply_vmem_limit(g_rb_vmem_mib);

    long soft_kib, hard_kib;
    rb_rlimit_as_kib(&soft_kib, &hard_kib);

    emitf("{\"event\":\"review_ready\",\"program\":\"recorder_sample\","
          "\"scenario\":\"review_batches\",\"version\":\"2.0.0\","
          "\"pid\":%d,\"main_tid\":%d,\"batch_count\":%d,"
          "\"integers_per_batch\":%d,\"sample_ms\":%d,\"review_ms\":%d,"
          "\"lifecycle\":\"%s\",\"vmem_limit_mib\":%d,"
          "\"rlimit_as_soft_kib\":%ld,\"rlimit_as_hard_kib\":%ld,"
          "\"values_source\":\"%s\",\"t_ns\":%lld}",
          (int)getpid(), (int)my_tid(), g_rb_batches, RB_INTS_PER_BATCH,
          g_rb_sample_ms, g_rb_review_ms,
          g_rb_lifecycle == 1 ? "steady" : "as_is", g_rb_vmem_mib, soft_kib,
          hard_kib, g_rb_values_arg ? "argv" : "default", now_ns());

    pthread_t sampler;
    void *(*worker)(void *) =
        (g_rb_lifecycle == 1) ? rb_sampler_steady : rb_sampler_asis;
    int rc = pthread_create(&sampler, NULL, worker, NULL);
    if (rc != 0) {
        fprintf(stderr, "[recorder-review] pthread_create(sampler) failed: %s\n",
                strerror(rc));
        return 1;
    }

    rb_stdin_loop();
    atomic_store(&g_stop, 1);
    pthread_join(sampler, NULL);
    if (g_rb_lifecycle == 0) {
        /* 收尾时回收所有原样路径留存的复核线程句柄（线程均已退出） */
        for (int i = 0; i < g_rb_handle_count; i++) {
            pthread_join(g_rb_review_handles[i], NULL);
        }
    }

    emitf("{\"event\":\"bye\",\"exit_code\":0,\"scenario\":\"review_batches\","
          "\"t_ns\":%lld}", now_ns());
    return 0;
}

/* ---------------- 入口：主线程即控制线程 ---------------- */

int main(int argc, char **argv) {
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--help") == 0 || strcmp(argv[i], "-h") == 0) {
            print_usage(stdout);
            return 0;
        } else if (strcmp(argv[i], "--old-cpu") == 0 && i + 1 < argc) {
            g_old_cpu = atoi(argv[++i]);
        } else if (strcmp(argv[i], "--new-cpu") == 0 && i + 1 < argc) {
            g_new_cpu = atoi(argv[++i]);
        } else if (strcmp(argv[i], "--frame4-ms") == 0 && i + 1 < argc) {
            g_frame4_ms = atoi(argv[++i]);
        } else if (strcmp(argv[i], "--frame-ms") == 0 && i + 1 < argc) {
            g_frame_ms = atoi(argv[++i]);
        } else if (strcmp(argv[i], "--review-batches") == 0) {
            g_rb_enabled = 1;
        } else if (strcmp(argv[i], "--batches") == 0 && i + 1 < argc) {
            g_rb_batches = atoi(argv[++i]);
        } else if (strcmp(argv[i], "--sample-ms") == 0 && i + 1 < argc) {
            g_rb_sample_ms = atoi(argv[++i]);
        } else if (strcmp(argv[i], "--review-ms") == 0 && i + 1 < argc) {
            g_rb_review_ms = atoi(argv[++i]);
        } else if (strcmp(argv[i], "--vmem-limit-mib") == 0 && i + 1 < argc) {
            g_rb_vmem_mib = atoi(argv[++i]);
        } else if (strcmp(argv[i], "--values") == 0 && i + 1 < argc) {
            g_rb_values_arg = argv[++i];
        } else if (strcmp(argv[i], "--lifecycle") == 0 && i + 1 < argc) {
            const char *lc = argv[++i];
            if (strcmp(lc, "steady") == 0 || strcmp(lc, "fixed") == 0 ||
                strcmp(lc, "joined") == 0) {
                g_rb_lifecycle = 1;
            } else if (strcmp(lc, "as_is") == 0 || strcmp(lc, "leak") == 0 ||
                       strcmp(lc, "buggy") == 0 ||
                       strcmp(lc, "unjoined") == 0) {
                g_rb_lifecycle = 0;
            } else {
                fprintf(stderr,
                        "[recorder] unknown lifecycle: %s "
                        "(want as_is|steady)\n", lc);
                return 2;
            }
        } else {
            fprintf(stderr, "[recorder] unknown or incomplete argument: %s\n",
                    argv[i]);
            print_usage(stderr);
            return 2;
        }
    }

    /* 多批复核诊断场景：参数与换核场景完全独立，直接进入 */
    if (g_rb_enabled) {
        if (g_rb_batches < 1 || g_rb_batches > RB_MAX_BATCHES) {
            fprintf(stderr, "[recorder] --batches must be in 1..%d\n",
                    RB_MAX_BATCHES);
            return 2;
        }
        if (g_rb_sample_ms < 1 || g_rb_review_ms < 1) {
            fprintf(stderr,
                    "[recorder] --sample-ms/--review-ms must be positive\n");
            return 2;
        }
        struct sigaction sa_rb;
        memset(&sa_rb, 0, sizeof(sa_rb));
        sa_rb.sa_handler = on_signal;
        sigemptyset(&sa_rb.sa_mask);
        sigaction(SIGTERM, &sa_rb, NULL);
        sigaction(SIGINT, &sa_rb, NULL);
        signal(SIGPIPE, SIG_IGN);
        return rb_main();
    }

    if (g_old_cpu < 0 || g_new_cpu < 0 || g_old_cpu == g_new_cpu) {
        fprintf(stderr,
                "[recorder] invalid cores: old=%d new=%d (need two distinct "
                "non-negative CPUs)\n",
                g_old_cpu, g_new_cpu);
        print_usage(stderr);
        return 2;
    }
    if (g_frame4_ms < 1 || g_frame_ms < 1) {
        fprintf(stderr, "[recorder] frame durations must be positive\n");
        return 2;
    }

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_signal;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);

    pid_t main_tid = my_tid();
    if (pin_to_cpu(main_tid, g_old_cpu) != 0) {
        return 1;
    }
    int mc[64];
    int nm = affinity_list(main_tid, mc, 64);
    char marr[256];
    cpu_array_str(marr, sizeof(marr), mc, nm > 0 ? nm : 0);

    emitf("{\"event\":\"started\",\"program\":\"recorder_sample\","
          "\"version\":\"1.0.0\",\"pid\":%d,\"main_tid\":%d,"
          "\"old_cpu\":%d,\"new_cpu\":%d,\"frame4_ms\":%d,\"frame_ms\":%d,"
          "\"main_affinity\":%s,\"t_ns\":%lld}",
          (int)getpid(), (int)main_tid, g_old_cpu, g_new_cpu, g_frame4_ms,
          g_frame_ms, marr, now_ns());

    pthread_t sampler;
    int rc = pthread_create(&sampler, NULL, sampler_main, NULL);
    if (rc != 0) {
        fprintf(stderr, "[recorder] pthread_create(sampler) failed: %s\n",
                strerror(rc));
        return 1;
    }

    /* 主线程控制循环：poll 标准输入，按行解析 JSON 命令 */
    char rbuf[4096];
    char linebuf[8192];
    size_t llen = 0;

    while (!atomic_load(&g_stop)) {
        struct pollfd pfd;
        pfd.fd = STDIN_FILENO;
        pfd.events = POLLIN;
        pfd.revents = 0;
        int pr = poll(&pfd, 1, 100);
        if (pr < 0) {
            if (errno == EINTR) continue;
            fprintf(stderr, "[recorder] poll failed: %s\n", strerror(errno));
            break;
        }
        if (pr == 0) continue;

        ssize_t r = read(STDIN_FILENO, rbuf, sizeof(rbuf));
        if (r < 0) {
            if (errno == EINTR) continue;
            fprintf(stderr, "[recorder] read stdin failed: %s\n",
                    strerror(errno));
            break;
        }
        if (r == 0) break; /* 输入关闭（EOF）→ 收尾 */

        for (ssize_t i = 0; i < r; i++) {
            char ch = rbuf[i];
            if (ch == '\n') {
                linebuf[llen] = '\0';
                if (llen > 0) handle_command(linebuf);
                llen = 0;
            } else if (ch != '\r' && llen + 1 < sizeof(linebuf)) {
                linebuf[llen++] = ch;
            }
        }
    }

    atomic_store(&g_stop, 1);
    pthread_join(sampler, NULL);
    if (g_review_started) pthread_join(g_review_thread, NULL);

    emitf("{\"event\":\"bye\",\"exit_code\":0,\"t_ns\":%lld}", now_ns());
    return 0;
}
