"""与随服务交付的 Linux ELF 样例 ``sample/recorder`` 的 JSON Lines 协议封装。

该模块只负责：
  * 启动 ELF 子进程（独立进程组，便于收尾）；
  * 后台线程读取 stdout 的 JSON 事件与 stderr 日志；
  * 发送 JSON 命令；
  * 用 ``os.sched_getaffinity(tid)`` 对线程的“实测允许核”做独立测量
    （Linux 上 TID 即任务 ID，可直接作为 sched_getaffinity 的 pid 参数）；
  * 优雅 shutdown / 超时杀进程。

亲和性的“修改”由 ELF 内部通过 sched_setaffinity(2) 完成；本模块只做
独立实测，保证报告中的允许核不是 ELF 自报数据的转述。
"""

from __future__ import annotations

import collections
import hashlib
import json
import os
import signal
import subprocess
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Optional


class SampleProtocolError(RuntimeError):
    """ELF 协议或进程异常。"""


@dataclass
class ElfInfo:
    path: Path
    exists: bool
    executable: bool
    sha256: Optional[str]
    elf_class: Optional[str]      # ELF64 / ELF32
    elf_machine: Optional[str]    # x86-64 / ...
    statically_linked: Optional[bool]
    size_bytes: Optional[int]

    def to_dict(self) -> dict[str, Any]:
        return {
            "path": str(self.path),
            "exists": self.exists,
            "executable": self.executable,
            "sha256": self.sha256,
            "elf_class": self.elf_class,
            "elf_machine": self.elf_machine,
            "statically_linked": self.statically_linked,
            "size_bytes": self.size_bytes,
        }


def inspect_elf(path: str | os.PathLike[str]) -> ElfInfo:
    """解析 ELF 头并计算 sha256，证明交付物是真实 Linux ELF。"""
    p = Path(path)
    if not p.exists():
        return ElfInfo(p, False, False, None, None, None, None, None)
    data = p.read_bytes()
    sha = hashlib.sha256(data).hexdigest()
    elf_class = elf_machine = None
    static = None
    if len(data) >= 20 and data[:4] == b"\x7fELF":
        ei_class = data[4]
        elf_class = {1: "ELF32", 2: "ELF64"}.get(ei_class, f"ELF?({ei_class})")
        if len(data) >= 19:
            e_machine = int.from_bytes(data[18:20], "little")
            elf_machine = {
                3: "x86",
                62: "x86-64",
                40: "ARM",
                183: "AArch64",
                243: "RISC-V",
            }.get(e_machine, f"machine#{e_machine}")
        # 静态链接判定：程序头中不存在 PT_INTERP(=3) 段
        try:
            if ei_class == 2 and len(data) >= 64:
                e_phoff = int.from_bytes(data[32:40], "little")
                e_phentsize = int.from_bytes(data[54:56], "little")
                e_phnum = int.from_bytes(data[56:58], "little")
                static = True
                for i in range(e_phnum):
                    off = e_phoff + i * e_phentsize
                    if off + 8 > len(data):
                        break
                    p_type = int.from_bytes(data[off:off + 4], "little")
                    if p_type == 3:  # PT_INTERP
                        static = False
                        break
        except Exception:
            static = None
    return ElfInfo(
        path=p,
        exists=True,
        executable=os.access(p, os.X_OK),
        sha256=sha,
        elf_class=elf_class,
        elf_machine=elf_machine,
        statically_linked=static,
        size_bytes=len(data),
    )


def measured_affinity(tid: int) -> list[int]:
    """API 侧独立实测某线程当前允许运行的逻辑核列表（升序）。"""
    return sorted(int(c) for c in os.sched_getaffinity(int(tid)))


class RecorderSample:
    """一个录波台 ELF 样例进程的会话。"""

    def __init__(
        self,
        elf_path: str | os.PathLike[str],
        old_cpu: int,
        new_cpu: int,
        frame4_ms: int = 200,
        frame_ms: int = 20,
        stderr_sink: Optional[Callable[[str], None]] = None,
    ) -> None:
        self.elf_path = Path(elf_path)
        self.old_cpu = int(old_cpu)
        self.new_cpu = int(new_cpu)
        self.frame4_ms = int(frame4_ms)
        self.frame_ms = int(frame_ms)
        self._stderr_sink = stderr_sink

        self.proc: Optional[subprocess.Popen[bytes]] = None
        self.pid: Optional[int] = None
        self.returncode: Optional[int] = None

        # (API 收到事件的 monotonic_ns, 事件 dict)
        self.events: list[tuple[int, dict[str, Any]]] = []
        self._cond = threading.Condition(threading.Lock())
        self._reader_thread: Optional[threading.Thread] = None
        self._stderr_thread: Optional[threading.Thread] = None
        self.stderr_lines: collections.deque[str] = collections.deque(maxlen=200)
        self._write_lock = threading.Lock()

    # ---------- 生命周期 ----------

    def start(self, timeout: float = 5.0) -> None:
        if not self.elf_path.exists():
            raise SampleProtocolError(f"ELF 样例不存在: {self.elf_path}")
        if not os.access(self.elf_path, os.X_OK):
            raise SampleProtocolError(f"ELF 样例不可执行: {self.elf_path}")

        cmd = [
            str(self.elf_path),
            "--old-cpu", str(self.old_cpu),
            "--new-cpu", str(self.new_cpu),
            "--frame4-ms", str(self.frame4_ms),
            "--frame-ms", str(self.frame_ms),
        ]
        # start_new_session=True：子进程自成进程组，收尾时可整组终止
        self.proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
            start_new_session=True,
        )
        self.pid = self.proc.pid
        self._reader_thread = threading.Thread(
            target=self._read_stdout, name="elf-stdout-reader", daemon=True
        )
        self._stderr_thread = threading.Thread(
            target=self._read_stderr, name="elf-stderr-reader", daemon=True
        )
        self._reader_thread.start()
        self._stderr_thread.start()

        # 等待 started 事件，确认 ELF 确实是我们交付的样例并已钉住主线程
        recv_ns, started = self.wait_event("started", timeout=timeout)
        if started.get("program") != "recorder_sample":
            raise SampleProtocolError(
                f"ELF 启动事件身份不符: {started!r}"
            )
        if int(started.get("main_tid", -1)) <= 0:
            raise SampleProtocolError(f"started 事件缺少 main_tid: {started!r}")
        self._started_recv_ns = recv_ns  # type: ignore[attr-defined]

    def close(self, wait_timeout: float = 6.0) -> None:
        """优雅关闭：发 shutdown，等待退出；超时则 TERM/KILL 整个进程组。"""
        if self.proc is None:
            return
        if self.proc.poll() is None:
            try:
                self.send({"cmd": "shutdown"})
            except (BrokenPipeError, OSError, SampleProtocolError):
                pass
            try:
                self.proc.wait(timeout=wait_timeout)
            except subprocess.TimeoutExpired:
                self._kill_group(signal.SIGTERM)
                try:
                    self.proc.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    self._kill_group(signal.SIGKILL)
                    self.proc.wait(timeout=3.0)
        self.returncode = self.proc.returncode
        # 等待读线程排空
        if self._reader_thread is not None:
            self._reader_thread.join(timeout=2.0)
        if self._stderr_thread is not None:
            self._stderr_thread.join(timeout=2.0)
        # 显式关闭管道，避免 FileIO ResourceWarning
        for stream in (self.proc.stdin, self.proc.stdout, self.proc.stderr):
            try:
                if stream is not None:
                    stream.close()
            except OSError:
                pass

    def _kill_group(self, sig: int) -> None:
        if self.proc is None or self.pid is None:
            return
        try:
            os.killpg(self.pid, sig)
        except ProcessLookupError:
            try:
                self.proc.kill()
            except OSError:
                pass

    def __enter__(self) -> "RecorderSample":
        self.start()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    # ---------- 读取线程 ----------

    def _read_stdout(self) -> None:
        assert self.proc is not None and self.proc.stdout is not None
        stream = self.proc.stdout
        for raw in iter(stream.readline, b""):
            line = raw.decode("utf-8", errors="replace").strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
                if not isinstance(obj, dict):
                    obj = {"event": "_unparsed", "raw": line}
            except json.JSONDecodeError:
                obj = {"event": "_unparsed", "raw": line}
            with self._cond:
                self.events.append((time.monotonic_ns(), obj))
                self._cond.notify_all()
        # stdout 关闭意味着进程退出
        with self._cond:
            self._cond.notify_all()

    def _read_stderr(self) -> None:
        assert self.proc is not None and self.proc.stderr is not None
        for raw in iter(self.proc.stderr.readline, b""):
            text = raw.decode("utf-8", errors="replace").rstrip()
            if text:
                self.stderr_lines.append(text)
                if self._stderr_sink is not None:
                    try:
                        self._stderr_sink(text)
                    except Exception:
                        pass

    # ---------- 事件查询 ----------

    def wait_event(
        self,
        event_name: str,
        timeout: float = 10.0,
        predicate: Optional[Callable[[dict[str, Any]], bool]] = None,
    ) -> tuple[int, dict[str, Any]]:
        """等待指定事件（可加谓词），返回 (API 接收 monotonic_ns, 事件)。"""
        deadline = time.monotonic() + timeout
        with self._cond:
            while True:
                for recv_ns, obj in self.events:
                    if obj.get("event") == event_name and (
                        predicate is None or predicate(obj)
                    ):
                        return recv_ns, obj
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    names = [o.get("event") for _, o in self.events]
                    raise SampleProtocolError(
                        f"等待事件 {event_name} 超时({timeout}s)；"
                        f"已收到事件: {names}"
                    )
                self._cond.wait(remaining)

    def find_event(
        self,
        event_name: str,
        predicate: Optional[Callable[[dict[str, Any]], bool]] = None,
    ) -> Optional[tuple[int, dict[str, Any]]]:
        with self._cond:
            for recv_ns, obj in self.events:
                if obj.get("event") == event_name and (
                    predicate is None or predicate(obj)
                ):
                    return recv_ns, obj
        return None

    def all_events(self) -> list[tuple[int, dict[str, Any]]]:
        with self._cond:
            return list(self.events)

    # ---------- 命令 ----------

    def send(self, command: dict[str, Any]) -> int:
        """发送一行 JSON 命令，返回写入前的 monotonic_ns 时间戳。"""
        if self.proc is None or self.proc.stdin is None:
            raise SampleProtocolError("进程未启动")
        payload = (json.dumps(command, separators=(",", ":")) + "\n").encode(
            "utf-8"
        )
        stamped = time.monotonic_ns()
        with self._write_lock:
            try:
                self.proc.stdin.write(payload)
                self.proc.stdin.flush()
            except (BrokenPipeError, OSError) as exc:
                raise SampleProtocolError(f"向 ELF 发送命令失败: {exc}") from exc
        return stamped

    # ---------- 实测亲和性 ----------

    @staticmethod
    def affinity(tid: int) -> list[int]:
        return measured_affinity(tid)
