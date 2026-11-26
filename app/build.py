"""Per-build supervisor.

A *build* is a process group created with ``start_new_session=True``.  One
supervisor thread per build owns the whole lifecycle:

* registers stdout/stderr with the service-wide :class:`~app.pump.LogPump`
  (the whole service uses only two reader threads, one per stream, instead of
  two threads per build); data lands in separate 32 KiB tail buffers and
  reading continues for as long as any group member holds the pipe open;
* waits for either natural group exit or a cancellation request;
* on cancellation: notifies the whole group (SIGTERM), waits out a grace
  period, then force-kills survivors (SIGKILL);
* finishes only after the whole group has exited *and* every pipe that did not
  hit a read error reached EOF.  A failed read keeps the bytes already read,
  marks the stream incomplete, and never blocks terminal reporting.

Cancellation is idempotent: the API may be called any number of times but the
shutdown sequence runs exactly once, and every caller observes the same
shared progress record.
"""
from __future__ import annotations

import fcntl
import logging
import os
import signal
import subprocess
import sys
import threading
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from .buffers import TailBuffer
from .procfs import group_alive, group_pids
from .pump import Channel, LogPump
from .reaper import Reaper, describe_status

logger = logging.getLogger("buildsvc.build")

TAIL_MAX = 32 * 1024
POLL_INTERVAL = 0.05
PIPE_DRAIN_TIMEOUT = 10.0
KILL_WAIT_TIMEOUT = 10.0
READY_TIMEOUT = 15.0
READY_MARKER = b"READY"

# Build lifecycle states.
RUNNING = "running"
CANCELLING = "cancelling"
SUCCEEDED = "succeeded"
FAILED = "failed"
CANCELLED = "cancelled"
TERMINAL_STATES = {SUCCEEDED, FAILED, CANCELLED}


def _set_nonblocking(fd: int) -> None:
    flags = fcntl.fcntl(fd, fcntl.F_GETFL)
    fcntl.fcntl(fd, fcntl.F_SETFL, flags | os.O_NONBLOCK)


@dataclass
class CancellationInfo:
    grace_seconds: float
    requested_at: float
    notified_at: Optional[float] = None
    force_killed_at: Optional[float] = None
    forced: Optional[bool] = None  # None = sequence not finished yet
    note: Optional[str] = None


@dataclass
class Build:
    build_id: str
    scenario: str
    command: list[str]
    reaper: Reaper
    pump: LogPump
    grace_default: float = 5.0
    stdout: TailBuffer = field(default_factory=lambda: TailBuffer(TAIL_MAX))
    stderr: TailBuffer = field(default_factory=lambda: TailBuffer(TAIL_MAX))
    state: str = RUNNING
    pid: Optional[int] = None
    pgid: Optional[int] = None
    started_at: Optional[float] = None
    finished_at: Optional[float] = None
    leader_exit: Optional[dict] = None
    error: Optional[str] = None
    cancel: Optional[CancellationInfo] = None

    def __post_init__(self) -> None:
        self._proc: Optional[subprocess.Popen] = None
        # Keep the detached raw FileIO objects alive for the whole build: if
        # they are garbage collected their destructors close the pipe fds,
        # which the shared log pump only holds as bare integers.  The pump
        # closes the fds itself on EOF/error; until then these references must
        # stay reachable.
        self._out_raw = None
        self._err_raw = None
        self._out_fd: Optional[int] = None
        self._err_fd: Optional[int] = None
        self._cancel_event = threading.Event()
        self._ready_event = threading.Event()
        self._ready_lock = threading.Lock()
        self._ready_count = 0
        self._done_event = threading.Event()
        self._supervisor: Optional[threading.Thread] = None
        # Per-pipe completion: EOF means fully drained; a read error instead
        # marks the buffer incomplete.  Terminal state waits only on EOF, so a
        # broken pipe never hangs shutdown while other pipes keep collecting.
        self._eof: dict[str, threading.Event] = {
            "stdout": threading.Event(),
            "stderr": threading.Event(),
        }
        self._incomplete: dict[str, bool] = {"stdout": False, "stderr": False}
        self._completion_lock = threading.Lock()

    # ------------------------------------------------------------------ start
    def start(self) -> None:
        self.started_at = time.time()
        self._proc = subprocess.Popen(
            self.command,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,  # new process group, group id == leader pid
            close_fds=True,
        )
        self.pid = self._proc.pid
        self.pgid = self._proc.pid
        # Detach the Python buffered wrappers and read at the OS level instead:
        # BufferedReader.read() on a pipe performs an internal readahead that
        # asks for more bytes than are currently available and blocks inside
        # pipe_read until EOF, so a reader would observe nothing while the
        # process is alive even though data is sitting in the pipe.
        # The shared LogPump uses select + non-blocking os.read, which returns
        # data as soon as it arrives.  The raw objects stay referenced on this
        # Build so GC cannot close the fds out from under the pump.
        self._out_raw = self._proc.stdout.detach()
        self._err_raw = self._proc.stderr.detach()
        self._out_fd = self._out_raw.fileno()
        self._err_fd = self._err_raw.fileno()
        _set_nonblocking(self._out_fd)
        _set_nonblocking(self._err_fd)
        self.pump.register(
            Channel(
                fd=self._out_fd,
                label=f"{self.build_id}-stdout",
                on_data=self._on_stdout_data,
                on_eof=lambda: self._on_pipe_eof("stdout"),
                on_error=lambda exc: self._on_pipe_error("stdout", exc),
                stream="stdout",
                on_finish=lambda: self._release_raw("stdout"),
            )
        )
        self.pump.register(
            Channel(
                fd=self._err_fd,
                label=f"{self.build_id}-stderr",
                on_data=self.stderr.append,
                on_eof=lambda: self._on_pipe_eof("stderr"),
                on_error=lambda exc: self._on_pipe_error("stderr", exc),
                stream="stderr",
                on_finish=lambda: self._release_raw("stderr"),
            )
        )
        self._supervisor = threading.Thread(
            target=self._supervise, name=f"{self.build_id}-supervisor", daemon=True
        )
        self._supervisor.start()

    def _release_raw(self, label: str) -> None:
        """The pump has closed this pipe fd.

        Flip the retained FileIO to ``closefd=False`` so that when this Build
        is eventually garbage collected the wrapper cannot close the (possibly
        already reused) fd number a second time.
        """
        raw = self._out_raw if label == "stdout" else self._err_raw
        if raw is not None:
            try:
                raw.closefd = False
            except (AttributeError, ValueError):  # pragma: no cover
                pass

    # ------------------------------------------------------- pump pipe events
    def _on_stdout_data(self, data: bytes) -> None:
        self.stdout.append(data)
        if self._ready_event.is_set():
            return
        # Count READY markers seen across the whole stream so that every group
        # member (leader plus any same-group children) must announce
        # readiness.  A member only prints READY after installing its own
        # SIGTERM handler, so signalling cannot hit a process still running
        # with default disposition.
        new_markers = data.count(READY_MARKER)
        if new_markers:
            with self._ready_lock:
                self._ready_count += new_markers
            if self._is_group_ready():
                self._ready_event.set()

    def _on_pipe_eof(self, label: str) -> None:
        # The pump already closed the fd.  If the process died before printing
        # READY, unblock any cancellation waiter.
        self._eof[label].set()
        self._ready_event.set()

    def _on_pipe_error(self, label: str, exc: OSError) -> None:
        # Keep everything already read; flag the stream as incomplete and let
        # the other pipe (and every other build) keep collecting normally.
        buffer = self.stdout if label == "stdout" else self.stderr
        buffer.mark_incomplete(error=str(exc))
        with self._completion_lock:
            self._incomplete[label] = True
        logger.warning(
            "build %s: %s log stream incomplete after read error: %s",
            self.build_id, label, exc,
        )
        self._eof[label].set()
        self._ready_event.set()

    # ------------------------------------------------------------- supervision
    def _is_group_ready(self) -> bool:
        """Every currently-live group member has announced readiness.

        The READY count is cumulative over the group's stdout, and the leader
        prints READY before spawning any child, so:

        * simple build: one member, one READY -> 1 >= 1;
        * main-exits-early: once the child prints READY there are two markers
          for (briefly) two members; after the leader exits, two markers still
          cover the single survivor.  A cancel can therefore never reach a
          member whose SIGTERM handler is not yet installed.
        """
        if self.pgid is None:
            return False
        return self._ready_count >= len(group_pids(self.pgid))

    def _supervise(self) -> None:
        try:
            assert self.pgid is not None
            while group_alive(self.pgid):
                if self._cancel_event.is_set():
                    self._shutdown_group()
                    break
                self._cancel_event.wait(POLL_INTERVAL)

            # Whole group is gone: wait for each pipe that did not fail to
            # reach EOF, so all output (including teardown errors) is captured
            # before reporting a terminal state.  A build that exits straight
            # after startup is covered the same way: its short output is read
            # to the end before _finalize() runs.  A stream that hit a read
            # error is marked incomplete instead of waited on, so one broken
            # pipe can never hang the build while the other keeps collecting.
            for label in ("stdout", "stderr"):
                if self._incomplete.get(label):
                    continue
                if not self._eof[label].wait(timeout=PIPE_DRAIN_TIMEOUT):
                    logger.warning(
                        "build %s: %s did not reach EOF within %ss; "
                        "marking stream incomplete",
                        self.build_id, label, PIPE_DRAIN_TIMEOUT,
                    )
                    buffer = self.stdout if label == "stdout" else self.stderr
                    buffer.mark_incomplete(
                        error="EOF not observed before drain timeout"
                    )
                    with self._completion_lock:
                        self._incomplete[label] = True
        except Exception:
            logger.exception("supervisor crashed for %s", self.build_id)
            self.error = "supervisor error: " + traceback_text()
        finally:
            self._finalize()

    def _shutdown_group(self) -> None:
        """Run exactly once per build: graceful notify, grace, then SIGKILL."""
        assert self.cancel is not None
        pgid = self.pgid
        now = time.time()
        self.cancel.notified_at = now
        logger.info("build %s: notifying group %s (SIGTERM)", self.build_id, pgid)
        try:
            os.killpg(pgid, signal.SIGTERM)
        except ProcessLookupError:
            # Every member exited between the liveness check and the signal.
            self.cancel.forced = False
            self.cancel.note = "group already gone at notify"
            return

        deadline = time.monotonic() + self.cancel.grace_seconds
        while time.monotonic() < deadline:
            if not group_alive(pgid):
                self.cancel.forced = False
                logger.info("build %s: group exited within grace", self.build_id)
                return
            time.sleep(POLL_INTERVAL)

        if not group_alive(pgid):
            self.cancel.forced = False
            return

        # Grace expired with live members: force-kill the whole group.
        self.cancel.forced = True
        self.cancel.force_killed_at = time.time()
        logger.warning(
            "build %s: grace expired, force-killing group %s", self.build_id, pgid
        )
        try:
            os.killpg(pgid, signal.SIGKILL)
        except ProcessLookupError:
            self.cancel.forced = False
            return

        kill_deadline = time.monotonic() + KILL_WAIT_TIMEOUT
        while time.monotonic() < kill_deadline:
            if not group_alive(pgid):
                return
            time.sleep(POLL_INTERVAL)
        self.cancel.note = "group still visible in /proc after SIGKILL wait"

    def _finalize(self) -> None:
        raw = self.reaper.exit_status(self.pid) if self.pid is not None else None
        if raw is not None:
            self.leader_exit = describe_status(raw)
            # Stop Popen from complaining about an un-waited child; the global
            # reaper is the designated waiter for every PID.
            if self._proc is not None:
                if os.WIFEXITED(raw):
                    self._proc.returncode = os.WEXITSTATUS(raw)
                elif os.WIFSIGNALED(raw):
                    self._proc.returncode = -os.WTERMSIG(raw)
        self.finished_at = time.time()
        if self._cancel_event.is_set():
            self.state = CANCELLED
        elif self.leader_exit is not None and self.leader_exit.get("kind") == "exit" \
                and self.leader_exit.get("code") == 0:
            self.state = SUCCEEDED
        else:
            self.state = FAILED
        self._done_event.set()
        logger.info("build %s finished: %s", self.build_id, self.state)

    # ------------------------------------------------------------------- API
    def request_cancel(self, grace_seconds: Optional[float] = None) -> CancellationInfo:
        """First call arms cancellation; later calls share its record.

        Blocks briefly until the build announced readiness (signal handlers
        installed); a cancel racing process startup must not hit the default
        SIGTERM disposition.
        """
        if self._cancel_event.is_set():
            return self.cancel  # type: ignore[return-value]
        ready = self._ready_event.wait(timeout=READY_TIMEOUT)
        note = None
        if not ready:
            if self.state in TERMINAL_STATES:
                # Build exited (e.g. crashed) before READY: nothing to shut
                # down; keep the record for observability without signalling.
                return CancellationInfo(
                    grace_seconds=float(
                        self.grace_default if grace_seconds is None else grace_seconds
                    ),
                    requested_at=time.time(),
                    note="build finished before readiness",
                )
            note = "ready marker not seen within timeout; proceeding anyway"
            logger.warning("build %s: %s", self.build_id, note)
        grace = self.grace_default if grace_seconds is None else grace_seconds
        self.cancel = CancellationInfo(
            grace_seconds=float(grace), requested_at=time.time(), note=note
        )
        if self.state not in TERMINAL_STATES:
            self.state = CANCELLING
        self._cancel_event.set()
        return self.cancel

    @property
    def cancellation_requested(self) -> bool:
        return self._cancel_event.is_set()

    def force_cancel(self, grace_seconds: Optional[float] = None) -> CancellationInfo:
        """Arm cancellation without the readiness handshake (shutdown path)."""
        if self._cancel_event.is_set():
            return self.cancel  # type: ignore[return-value]
        grace = self.grace_default if grace_seconds is None else grace_seconds
        self.cancel = CancellationInfo(
            grace_seconds=float(grace), requested_at=time.time(),
            note="service shutdown",
        )
        if self.state not in TERMINAL_STATES:
            self.state = CANCELLING
        self._cancel_event.set()
        return self.cancel

    def wait_done(self, timeout: Optional[float] = None) -> bool:
        return self._done_event.wait(timeout)

    def snapshot(self) -> dict:
        return {
            "build_id": self.build_id,
            "scenario": self.scenario,
            "command": self.command,
            "state": self.state,
            "pid": self.pid,
            "pgid": self.pgid,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "duration_seconds": (
                round((self.finished_at or time.time()) - (self.started_at or 0.0), 3)
            ),
            "leader_exit": self.leader_exit,
            "error": self.error,
            "cancellation": _cancel_snapshot(self.cancel),
        }


def _cancel_snapshot(info: Optional[CancellationInfo]) -> Optional[dict]:
    if info is None:
        return None
    return {
        "requested_at": info.requested_at,
        "notified_at": info.notified_at,
        "grace_seconds": info.grace_seconds,
        "force_killed_at": info.force_killed_at,
        "forced": info.forced,
        "note": info.note,
    }


def traceback_text() -> str:
    import traceback

    return traceback.format_exc(limit=3)


# --------------------------------------------------------------------- manager
class BuildManager:
    def __init__(self, reaper: Reaper, worker_path: Path) -> None:
        self._reaper = reaper
        self._worker_path = worker_path
        # One service-wide multiplexer: exactly two reader threads regardless
        # of how many builds run concurrently.
        self._pump = LogPump()
        self._pump.start()
        self._builds: dict[str, Build] = {}
        self._lock = threading.Lock()

    @property
    def pump(self) -> LogPump:
        return self._pump

    def create(
        self, scenario: list[str], grace_default: float, name: Optional[str]
    ) -> Build:
        build_id = name or f"build-{uuid.uuid4().hex[:12]}"
        command = [sys.executable, str(self._worker_path), *scenario]
        build = Build(
            build_id=build_id,
            scenario="+".join(scenario),
            command=command,
            reaper=self._reaper,
            pump=self._pump,
            grace_default=grace_default,
        )
        with self._lock:
            if build_id in self._builds:
                raise KeyError(build_id)
            self._builds[build_id] = build
        build.start()
        return build

    def get(self, build_id: str) -> Optional[Build]:
        return self._builds.get(build_id)

    def list_builds(self) -> list[Build]:
        return list(self._builds.values())

    def shutdown_all(self) -> None:
        """Best-effort cleanup on service shutdown.

        Does not wait on the readiness handshake: the process is going away
        anyway and a stuck READY must not delay process teardown.
        """
        for build in self._builds.values():
            if build.state in TERMINAL_STATES:
                continue
            build.force_cancel(grace_seconds=1.0)
        for build in self._builds.values():
            build.wait_done(timeout=KILL_WAIT_TIMEOUT + 5)
        # All builds have drained (or marked their pipes incomplete) first, so
        # the pump threads have no registered channels left when they stop.
        self._pump.shutdown()
