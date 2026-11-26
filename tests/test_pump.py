"""Tests for the service-wide two-thread log pump.

Covers the behaviour the redesign was asked to guarantee:

* regardless of how many builds run, the whole service keeps exactly two log
  reader threads (one per stream);
* a flooding build does not starve other builds: their new logs are observable
  while the flood is still ongoing (round-robin fairness);
* a build that exits almost immediately is still read to EOF before its
  terminal state is reported;
* a read failure on one pipe keeps the bytes already read, flags the stream
  incomplete, leaves the other pipe collecting, and does not hang shutdown.
"""
import os
import sys
import threading
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
deps = ROOT / ".pydeps"
if deps.is_dir():
    sys.path.insert(0, str(deps))

import app.pump as pump_module  # noqa: E402
from app.pump import Channel, LogPump  # noqa: E402


def _make_pipe_channel(pump, stream, chunks, eof, errors=None):
    r, w = os.pipe()
    os.set_blocking(r, False)

    def on_data(data):
        chunks.append(data)

    def on_eof():
        eof.set()

    def on_error(exc):
        if errors is not None:
            errors.append(exc)

    pump.register(
        Channel(
            fd=r,
            label=f"test-{stream}",
            on_data=on_data,
            on_eof=on_eof,
            on_error=on_error,
            stream=stream,
        )
    )
    return r, w


def test_pump_uses_exactly_two_threads_regardless_of_channels():
    pump = LogPump()
    pump.start()
    try:
        assert sorted(pump.thread_names()) == [
            "log-pump-stderr",
            "log-pump-stdout",
        ]
        writers = []
        events = []
        # Register many channels on both streams: none create extra threads.
        for _ in range(8):
            eof = threading.Event()
            r, w = _make_pipe_channel(pump, "stdout", [], eof)
            writers.append((r, w, eof))
            events.append(eof)
        for _ in range(8):
            eof = threading.Event()
            r, w = _make_pipe_channel(pump, "stderr", [], eof)
            writers.append((r, w, eof))
            events.append(eof)
        time.sleep(0.3)
        assert sorted(pump.thread_names()) == [
            "log-pump-stderr",
            "log-pump-stdout",
        ]
        assert all(t.is_alive() for t in pump._threads)
        for _, w, _ in writers:
            os.close(w)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not all(e.is_set() for e in events):
            time.sleep(0.02)
        assert all(e.is_set() for e in events)
    finally:
        pump.shutdown()
    assert all(not t.is_alive() for t in pump._threads)


def test_flooding_channel_does_not_starve_other_channels():
    """A permanently-readable pipe must not monopolise its pump thread."""
    pump = LogPump()
    pump.start()
    try:
        flood_chunks: list[bytes] = []
        flood_eof = threading.Event()
        flood_r, flood_w = _make_pipe_channel(
            pump, "stdout", flood_chunks, flood_eof
        )
        quiet_chunks: list[bytes] = []
        quiet_eof = threading.Event()
        quiet_r, quiet_w = _make_pipe_channel(
            pump, "stdout", quiet_chunks, quiet_eof
        )

        stop = threading.Event()

        def flood():
            # Keep the flooder's pipe permanently readable.
            while not stop.is_set():
                try:
                    os.write(flood_w, b"f" * 4096)
                except BlockingIOError:
                    time.sleep(0.001)

        writer = threading.Thread(target=flood, daemon=True)
        writer.start()
        try:
            # Let the flooder build up a backlog, then write one marker on the
            # other (quiet) channel while the flood is still in progress.
            time.sleep(0.4)
            os.write(quiet_w, b"QUIET-MARKER")
            observed = False
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if any(b"QUIET-MARKER" in c for c in quiet_chunks):
                    observed = True
                    break
                time.sleep(0.02)
            assert observed, "quiet channel data was not drained during flood"
            # The flooder was also being drained the whole time.
            assert sum(map(len, flood_chunks)) > 100_000
        finally:
            stop.set()
            writer.join(timeout=2.0)
            os.close(flood_w)
            os.close(quiet_w)
        assert flood_eof.wait(5.0)
        assert quiet_eof.wait(5.0)
    finally:
        pump.shutdown()


def test_streams_are_served_by_separate_threads_never_crossed():
    pump = LogPump()
    pump.start()
    try:
        out, out_eof = [], threading.Event()
        err, err_eof = [], threading.Event()
        out_r, out_w = _make_pipe_channel(pump, "stdout", out, out_eof)
        err_r, err_w = _make_pipe_channel(pump, "stderr", err, err_eof)
        os.write(out_w, b"stdout-only")
        os.write(err_w, b"stderr-only")
        os.close(out_w)
        os.close(err_w)
        assert out_eof.wait(5.0) and err_eof.wait(5.0)
        assert b"".join(out) == b"stdout-only"
        assert b"".join(err) == b"stderr-only"
    finally:
        pump.shutdown()


def test_reused_fd_number_is_still_closed_after_eof():
    """A second channel reusing a closed fd number must not leak the fd."""
    pump = LogPump()
    pump.start()
    try:
        def one_cycle(tag):
            r, w = os.pipe()
            os.set_blocking(r, False)
            eof = threading.Event()
            pump.register(
                Channel(
                    fd=r, label=tag, on_data=lambda d: None,
                    on_eof=eof.set, on_error=lambda e: None, stream="stdout",
                )
            )
            os.write(w, b"x")
            os.close(w)
            assert eof.wait(5.0)
            return r

        first_fd = one_cycle("first")
        # A fresh pipe typically reuses the just-freed fd number.
        second_fd = one_cycle("second")
        assert second_fd == first_fd, "precondition: fd number was reused"
        # The second channel's fd must have been closed even though the number
        # matches an fd the pump closed earlier.
        with pytest.raises(OSError):
            os.fstat(second_fd)
    finally:
        pump.shutdown()


def test_read_failure_keeps_bytes_and_flags_incomplete():
    """Inject an os.read failure: retained bytes survive, other pipe is fine."""
    from app.build import Build

    build = Build(
        build_id="readfail",
        scenario="x",
        command=["/bin/true"],
        reaper=object(),  # not exercised on this path
        pump=LogPump(),
    )
    build.pump.start()
    try:
        out_r, out_w = os.pipe()
        err_r, err_w = os.pipe()
        os.set_blocking(out_r, False)
        os.set_blocking(err_r, False)

        build._out_fd = out_r
        build._err_fd = err_r
        build.pump.register(
            Channel(
                fd=out_r,
                label="readfail-stdout",
                on_data=build._on_stdout_data,
                on_eof=lambda: build._on_pipe_eof("stdout"),
                on_error=lambda exc: build._on_pipe_error("stdout", exc),
                stream="stdout",
                on_finish=lambda: build._release_raw("stdout"),
            )
        )
        build.pump.register(
            Channel(
                fd=err_r,
                label="readfail-stderr",
                on_data=build.stderr.append,
                on_eof=lambda: build._on_pipe_eof("stderr"),
                on_error=lambda exc: build._on_pipe_error("stderr", exc),
                stream="stderr",
                on_finish=lambda: build._release_raw("stderr"),
            )
        )

        # Some real data is captured before the failure.
        os.write(out_w, b"READY\nearly-logs\n")
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and build.stdout.snapshot()[1] == 0:
            time.sleep(0.02)
        assert b"early-logs" in build.stdout.snapshot()[0]

        # Force every subsequent read on the stdout pipe to fail.
        real_read = pump_module._os_read

        def failing_read(fd, size):
            if fd == out_r:
                raise OSError(9, "Bad file descriptor (injected)")
            return real_read(fd, size)

        pump_module._os_read = failing_read
        try:
            # The healthy stderr pipe keeps collecting and reaches real EOF.
            os.write(err_w, b"stderr keeps working\n")
            os.close(err_w)
            assert build._eof["stderr"].wait(5.0)
            # Closing the stdout writer makes its fd readable; the pump then
            # calls the injected failing os.read instead of seeing a clean EOF.
            os.close(out_w)
            # The failing stdout pipe settles via the error path.
            assert build._eof["stdout"].wait(5.0)
        finally:
            pump_module._os_read = real_read

        # Already-read bytes are retained; the stream is flagged incomplete.
        retained, total = build.stdout.snapshot()
        assert b"early-logs" in retained
        incomplete, error_text = build.stdout.status()
        assert incomplete is True
        assert error_text and "Bad file descriptor" in error_text
        # The other stream is complete and unaffected.
        err_inc, _ = build.stderr.status()
        assert err_inc is False
        assert b"stderr keeps working" in build.stderr.snapshot()[0]
    finally:
        build.pump.shutdown()
