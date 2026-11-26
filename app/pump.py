"""Service-wide log pump.

Historically every build spawned two dedicated reader threads (one per pipe),
so N parallel builds consumed 2 * N threads.  A build that flooded one of its
pipes could also keep "its" reader busy such that other builds' freshly
written logs were not observed until the burst ended.

The pump replaces that model with exactly two threads for the whole service:

* one thread multiplexes every build's **stdout** pipe;
* one thread multiplexes every build's **stderr** pipe.

Each thread owns a private channel table and a private wake pipe, and runs a
single ``select`` over its registered non-blocking fds.  It services every
ready channel once per wakeup (at most one ``os.read`` per channel per loop);
round-robin fairness is therefore structural: a build that keeps its pipe
permanently readable still consumes one read per cycle like everybody else,
so other builds' new data is drained while the flood is still ongoing instead
of after it.

Channels are registered by the per-build supervisors.  A channel carries
callbacks (``on_data`` / ``on_eof`` / ``on_error`` / ``on_finish``) so all
build-specific policy (tail buffers, READY accounting, incomplete flags) stays
in ``build.py``; this module only knows about fds and fairness.
"""
from __future__ import annotations

import logging
import os
import select
import threading
from dataclasses import dataclass
from typing import Callable

logger = logging.getLogger("buildsvc.pump")

# select() timeout doubles as the registry poll cadence and the shutdown
# responsiveness bound.  A newly registered pipe is therefore picked up within
# at most this interval, which also caps how long a pump thread lingers when
# the service stops.
SELECT_TIMEOUT = 0.2

# Stream identifiers; each gets its own pump thread.
STDOUT = "stdout"
STDERR = "stderr"
STREAMS = (STDOUT, STDERR)


@dataclass
class Channel:
    """One pipe endpoint plus the callbacks for everything read from it.

    ``stream`` routes the channel to exactly one of the two pump threads, so
    a stdout fd is never touched by the stderr thread (and vice versa).
    ``on_finish`` is invoked once, after EOF or a read error, once the pump
    has closed the fd.
    """

    fd: int
    label: str
    on_data: Callable[[bytes], None]
    on_eof: Callable[[], None]
    on_error: Callable[[OSError], None]
    stream: str = STDOUT
    on_finish: Callable[[], None] = lambda: None


def _os_read(fd: int, size: int) -> bytes:
    """Module-level wrapper so tests can inject read failures."""
    return os.read(fd, size)


class _StreamPump:
    """One reader thread multiplexing every channel of a single stream."""

    def __init__(self, stream: str, read_size: int) -> None:
        self.stream = stream
        self._read_size = read_size
        # fd -> Channel.  Touched by the pump thread and, during
        # register/unregister, by API/supervisor threads, hence the lock.
        self._channels: dict[int, Channel] = {}
        self._lock = threading.Lock()
        self._wake_r, self._wake_w = os.pipe()
        # Both ends must be non-blocking: the pump drains the wake pipe in a
        # loop and relies on BlockingIOError to stop; a blocking read would
        # park the thread forever after the first wakeup.
        os.set_blocking(self._wake_r, False)
        os.set_blocking(self._wake_w, False)
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._thread = threading.Thread(
            target=self._run, name=f"log-pump-{self.stream}", daemon=True
        )
        self._thread.start()

    def shutdown(self) -> None:
        self._stop.set()
        self._kick()
        if self._thread is not None:
            self._thread.join(timeout=5.0)
        with self._lock:
            for channel in list(self._channels.values()):
                self._channels.pop(channel.fd, None)
                try:
                    os.close(channel.fd)
                except OSError:
                    pass
        for fd in (self._wake_r, self._wake_w):
            try:
                os.close(fd)
            except OSError:
                pass

    def register(self, channel: Channel) -> None:
        with self._lock:
            self._channels[channel.fd] = channel
        self._kick()

    def unregister(self, fd: int) -> None:
        with self._lock:
            self._channels.pop(fd, None)

    # ------------------------------------------------------------------ loop
    def _kick(self) -> None:
        try:
            os.write(self._wake_w, b"\x00")
        except OSError:  # pragma: no cover - pipe full/closed is harmless
            pass

    def _drain_wake(self) -> None:
        while True:
            try:
                if not os.read(self._wake_r, 4096):  # pragma: no cover
                    return
            except BlockingIOError:
                return
            except OSError:  # pragma: no cover
                return

    def _run(self) -> None:
        # poll() has no select()'s FD_SETSIZE ceiling, which matters if many
        # builds register pipes at higher fd numbers.
        poller = select.poll()
        # Registered mask per fd, so the poll set can be rebuilt cheaply when
        # channels come and go.  The wake pipe is always registered.
        registered: dict[int, int] = {}

        def ensure(fd: int) -> None:
            if fd not in registered:
                poller.register(fd, select.POLLIN)
                registered[fd] = select.POLLIN

        ensure(self._wake_r)
        while not self._stop.is_set():
            with self._lock:
                fds = list(self._channels)
                channels = dict(self._channels)
            for fd in fds:
                ensure(fd)
            # Drop fds no longer present (closed channels).
            for fd in list(registered):
                if fd != self._wake_r and fd not in channels:
                    try:
                        poller.unregister(fd)
                    except (KeyError, OSError):
                        pass
                    registered.pop(fd, None)
            try:
                events = poller.poll(SELECT_TIMEOUT * 1000)
            except InterruptedError:
                continue
            except OSError as exc:
                # An fd closed out from under poll makes the call fail; drop
                # any dead fds and retry instead of spinning.
                logger.warning(
                    "log pump %s: poll failed: %s; pruning dead fds",
                    self.stream, exc,
                )
                self._prune_dead_fds()
                continue
            readable = {fd for fd, _ in events}
            if self._wake_r in readable:
                self._drain_wake()
            # One read per ready channel per wakeup: with a flooder this still
            # leaves room for every other channel in each cycle, so no build's
            # new logs wait behind another build's endless output.
            for fd in fds:
                if fd not in readable:
                    continue
                channel = channels.get(fd)
                if channel is None:
                    continue
                self._service(channel)
        logger.info("log pump %s stopped", self.stream)

    def _prune_dead_fds(self) -> None:
        with self._lock:
            dead = [fd for fd in self._channels if not _fd_open(fd)]
            for fd in dead:
                channel = self._channels.pop(fd)
                try:
                    os.close(fd)
                except OSError:
                    pass
                try:
                    channel.on_error(OSError("fd vanished before read"))
                except Exception:  # pragma: no cover - defensive
                    logger.exception("on_error callback failed for %s", channel.label)

    def _service(self, channel: Channel) -> None:
        try:
            data = _os_read(channel.fd, self._read_size)
        except BlockingIOError:
            return
        except OSError as exc:
            logger.warning(
                "read error on %s (fd=%s): %s", channel.label, channel.fd, exc
            )
            self._finish(channel)
            self._notify_error(channel, exc)
            return
        if data:
            try:
                channel.on_data(data)
            except Exception:  # pragma: no cover - defensive
                logger.exception("on_data callback failed for %s", channel.label)
            return
        # EOF: every writer (all group members that inherited the pipe) closed
        # this stream.  The supervisor waits on the EOF callback before
        # reporting a terminal build state.
        self._finish(channel)
        channel.on_eof()

    def _notify_error(self, channel: Channel, exc: OSError) -> None:
        try:
            channel.on_error(exc)
        except Exception:  # pragma: no cover - defensive
            logger.exception("on_error callback failed for %s", channel.label)

    def _finish(self, channel: Channel) -> None:
        """Remove a channel from rotation and close its fd.

        A Channel reaches this exactly once (on EOF or read error): afterwards
        it is no longer in ``_channels``, so it cannot be serviced or closed a
        second time even if the OS later reuses the same fd number for a newly
        registered channel.
        """
        with self._lock:
            self._channels.pop(channel.fd, None)
            try:
                os.close(channel.fd)
            except OSError:
                pass
        try:
            channel.on_finish()
        except Exception:  # pragma: no cover - defensive
            logger.exception("on_finish callback failed for %s", channel.label)


def _fd_open(fd: int) -> bool:
    try:
        os.fstat(fd)
    except OSError:
        return False
    return True


class LogPump:
    """Two-thread multiplexer for all builds' stdout/stderr pipes."""

    def __init__(self, read_size: int = 65536) -> None:
        self._pumps = {
            stream: _StreamPump(stream, read_size) for stream in STREAMS
        }
        self._threads: list[threading.Thread] = []

    # ------------------------------------------------------------- lifecycle
    def start(self) -> None:
        for stream in STREAMS:
            self._pumps[stream].start()
        self._threads = [p._thread for p in self._pumps.values()]  # type: ignore[list-item]

    def shutdown(self) -> None:
        """Stop both pump threads.

        Build supervisors are torn down first (``BuildManager.shutdown_all``),
        so by the time this runs every channel has normally reached EOF/error
        and unregistered itself; any straggler's fd is closed as a last resort.
        """
        for stream in STREAMS:
            self._pumps[stream].shutdown()

    # ------------------------------------------------------------ registration
    def register(self, channel: Channel) -> None:
        if channel.stream not in STREAMS:
            raise ValueError(f"unknown stream {channel.stream!r}")
        self._pumps[channel.stream].register(channel)

    def unregister(self, fd: int, stream: str) -> None:
        self._pumps[stream].unregister(fd)

    def thread_names(self) -> list[str]:
        return [t.name for t in self._threads if t is not None]
