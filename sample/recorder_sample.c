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
 * 所有亲和性修改都通过 Linux sched_setaffinity(2) 完成；所有“实测允许核”
 * 由调用方（诊断 API）另行通过 sched_getaffinity(tid) 独立测量，本程序的
 * 回读仅用于交叉核对。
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
            "[--frame4-ms 200] [--frame-ms 20]\n");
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
        } else {
            fprintf(stderr, "[recorder] unknown or incomplete argument: %s\n",
                    argv[i]);
            print_usage(stderr);
            return 2;
        }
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
