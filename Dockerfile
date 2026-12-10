# syntax=docker/dockerfile:1
# 多阶段构建：先用 gcc 从随服务交付的 C 源码编译自有 Linux ELF 样例（静态链接），
# 再把 ELF 与仅依赖 Python 标准库的诊断 API 放入精简运行镜像。

FROM gcc:12-bookworm AS builder
WORKDIR /build
COPY sample/recorder_sample.c ./recorder_sample.c
RUN gcc -std=c11 -O2 -Wall -Wextra -Wpedantic -pthread -static \
        recorder_sample.c -o recorder \
    && chmod +x recorder \
    && sha256sum recorder > recorder.sha256

FROM python:3.12-slim-bookworm AS runtime
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    RECORDER_ELF=/app/sample/recorder \
    HOST=0.0.0.0 \
    PORT=8080
WORKDIR /app

# 诊断 API（纯标准库）与控制台页面
COPY service ./service
COPY web ./web

# 随服务交付的自有 Linux ELF 样例（在本镜像构建时由源码编译）
COPY --from=builder /build/recorder ./sample/recorder
COPY --from=builder /build/recorder.sha256 ./sample/recorder.sha256
RUN chmod +x /app/sample/recorder \
    && python -c "import os; print('ELF size', os.path.getsize('/app/sample/recorder'))"

EXPOSE 8080

HEALTHCHECK --interval=5s --timeout=3s --start-period=3s --retries=5 \
    CMD python -c "import json,urllib.request; d=json.load(urllib.request.urlopen('http://127.0.0.1:8080/api/health', timeout=3)); raise SystemExit(0 if d.get('status')=='ok' and d['elf_sample']['exists'] else 1)"

# 容器内默认以 root 运行，具备 sched_setaffinity 所需权限；
# 即便以普通用户运行，对本进程自身线程调用 sched_setaffinity 也在允许范围内。
CMD ["python", "-m", "service.server", "--host", "0.0.0.0", "--port", "8080"]
