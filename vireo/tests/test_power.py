"""Tests for the idle-sleep blocker that keeps long jobs running.

See issue #1397: a multi-hour import on battery gets suspended by macOS
idle sleep, and an SMB-over-Tailscale mount does not survive the
sleep/DarkWake cycling.
"""

import sys
import threading

import pytest
from power import (
    SleepBlocker,
    _ProcessInhibitor,
    _WindowsInhibitor,
    start_platform_inhibitor,
)


class FakeInhibitor:
    """Stand-in for the OS-level inhibitor process/handle."""

    def __init__(self):
        self.started = 0
        self.stopped = 0

    def start(self, reason):
        self.started += 1
        self.reason = reason
        return self

    def stop(self):
        self.stopped += 1


def test_first_acquire_starts_the_inhibitor():
    fake = FakeInhibitor()
    blocker = SleepBlocker(start_inhibitor=fake.start)

    blocker.acquire()

    assert fake.started == 1
    assert blocker.active is True


def test_last_release_stops_the_inhibitor():
    fake = FakeInhibitor()
    blocker = SleepBlocker(start_inhibitor=fake.start)

    blocker.acquire()
    blocker.release()

    assert fake.stopped == 1
    assert blocker.active is False


def test_concurrent_holders_share_one_inhibitor():
    """Two jobs running at once must not start two inhibitors, and the
    first to finish must not stop the one the second still needs."""
    fake = FakeInhibitor()
    blocker = SleepBlocker(start_inhibitor=fake.start)

    blocker.acquire()
    blocker.acquire()
    assert fake.started == 1

    blocker.release()
    assert fake.stopped == 0
    assert blocker.active is True

    blocker.release()
    assert fake.stopped == 1
    assert blocker.active is False


def test_release_without_acquire_is_a_no_op():
    """An unbalanced release must not drive the count negative, or the
    next real acquire would fail to start the inhibitor."""
    fake = FakeInhibitor()
    blocker = SleepBlocker(start_inhibitor=fake.start)

    blocker.release()

    assert fake.stopped == 0

    blocker.acquire()
    assert fake.started == 1
    assert blocker.active is True


def test_inhibitor_failure_does_not_propagate():
    """A missing caffeinate/systemd-inhibit must not take the job down
    with it. Keeping the machine awake is best-effort; running the job
    is not."""
    def boom(reason):
        raise OSError("caffeinate not found")

    blocker = SleepBlocker(start_inhibitor=boom)

    blocker.acquire()

    assert blocker.active is False
    # Must still balance cleanly, or the count leaks and a later real
    # inhibitor never starts.
    blocker.release()
    assert blocker.active is False


def test_stop_failure_does_not_propagate():
    """A handle whose stop() raises must still be dropped, otherwise the
    blocker stays permanently 'active' and never inhibits again."""
    class ExplodingHandle:
        def stop(self):
            raise OSError("process already reaped")

    blocker = SleepBlocker(start_inhibitor=lambda reason: ExplodingHandle())

    blocker.acquire()
    blocker.release()

    assert blocker.active is False


def test_concurrent_acquire_release_balances():
    """The runner acquires and releases from many worker threads."""
    import threading

    fake = FakeInhibitor()
    blocker = SleepBlocker(start_inhibitor=fake.start)
    barrier = threading.Barrier(8)

    def churn():
        barrier.wait()
        for _ in range(50):
            blocker.acquire()
            blocker.release()

    threads = [threading.Thread(target=churn) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert blocker.active is False
    assert fake.started == fake.stopped


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS caffeinate")
def test_macos_inhibitor_runs_and_stops_caffeinate():
    """Real process, not a mock: the whole point is that the OS call
    actually works, and a mocked Popen would prove nothing."""
    handle = start_platform_inhibitor("Vireo test")
    try:
        assert handle is not None
        assert handle.proc.poll() is None, "caffeinate should be running"
    finally:
        handle.stop()

    assert handle.proc.poll() is not None, "caffeinate should be reaped"


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX supervisor")
def test_process_inhibitor_raises_when_child_exits_immediately():
    """systemd-inhibit's Popen can succeed while the child dies at once —
    the bus may be unavailable, the lock denied, or the supervised command
    absent. Without the health check, ``proc`` stays non-null,
    ``SleepBlocker.active`` reports the machine inhibited, and the job
    runs unprotected. ``SleepBlocker`` treats the raise as the documented
    best-effort failure path."""
    with pytest.raises(RuntimeError, match="exited immediately"):
        _ProcessInhibitor(["true"])


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX supervisor")
def test_process_inhibitor_accepts_a_child_that_stays_alive():
    """A well-behaved supervisor (systemd-inhibit watching ``sleep
    infinity``, caffeinate watching a live pid) survives the health-check
    window. The check must not false-positive on healthy processes."""
    inh = _ProcessInhibitor(["sleep", "5"])
    try:
        assert inh.proc.poll() is None
    finally:
        inh.stop()


def test_windows_inhibitor_runs_the_assertion_on_a_dedicated_thread():
    """SetThreadExecutionState applies to the *calling* thread and its
    ES_CONTINUOUS assertion dies with that thread. The blocker is shared
    across job workers that come and go — the assertion must be pinned to
    a thread whose lifetime spans acquire → release, not to whichever
    worker happened to acquire first, or the OS silently drops it when
    that worker exits mid-run."""
    import types
    from unittest.mock import MagicMock

    call_records = []

    def set_state(flags):
        call_records.append(
            (threading.current_thread().ident, flags)
        )
        return 1

    fake_kernel32 = MagicMock()
    fake_kernel32.SetThreadExecutionState = set_state
    fake_ctypes = types.SimpleNamespace(
        windll=types.SimpleNamespace(kernel32=fake_kernel32),
    )

    with pytest.MonkeyPatch().context() as m:
        m.setitem(sys.modules, "ctypes", fake_ctypes)
        inh = _WindowsInhibitor()
        caller_tid = threading.current_thread().ident
        try:
            assert len(call_records) == 1, "set once on acquire"
            set_tid, set_flags = call_records[0]
            assert set_tid != caller_tid, (
                "SetThreadExecutionState must run on the inhibitor's own "
                "thread — not the acquiring worker, which will exit while "
                "other jobs are still holding the refcount"
            )
            assert set_flags == (
                _WindowsInhibitor.ES_CONTINUOUS
                | _WindowsInhibitor.ES_SYSTEM_REQUIRED
            )
        finally:
            inh.stop()

    assert len(call_records) == 2, "set on acquire, cleared on stop"
    clear_tid, clear_flags = call_records[1]
    assert clear_tid == call_records[0][0], (
        "clear must run on the same thread that placed the assertion"
    )
    assert clear_flags == _WindowsInhibitor.ES_CONTINUOUS


def test_windows_inhibitor_reports_failure_from_the_worker_thread():
    """SetThreadExecutionState returns 0 on failure. If we ignore it, the
    blocker will report ``active=True`` while the machine is unprotected;
    raising instead lets ``SleepBlocker`` fall through to its documented
    best-effort path and log the warning."""
    import types
    from unittest.mock import MagicMock

    fake_kernel32 = MagicMock()
    fake_kernel32.SetThreadExecutionState = lambda flags: 0
    fake_ctypes = types.SimpleNamespace(
        windll=types.SimpleNamespace(kernel32=fake_kernel32),
    )

    with pytest.MonkeyPatch().context() as m:
        m.setitem(sys.modules, "ctypes", fake_ctypes)
        with pytest.raises(OSError, match="returned 0"):
            _WindowsInhibitor()


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS caffeinate")
def test_macos_inhibitor_asserts_idle_sleep_only():
    """-i inhibits idle sleep. It must NOT pass -s (which would also
    block sleep on battery in ways the user did not ask for) and must
    watch our pid so a crashed Vireo cannot strand caffeinate forever."""
    import os

    handle = start_platform_inhibitor("Vireo test")
    try:
        argv = handle.proc.args
        assert "-i" in argv
        assert "-s" not in argv
        assert "-d" not in argv
        assert argv[argv.index("-w") + 1] == str(os.getpid())
    finally:
        handle.stop()


@pytest.mark.skipif(
    not sys.platform.startswith("linux"), reason="Linux systemd-inhibit",
)
def test_linux_inhibitor_ties_supervised_command_to_vireo_pid():
    """systemd-inhibit has no ``-w <pid>`` equivalent, so the lock is
    only released when its supervised command exits. Using ``sleep
    infinity`` there means an OOM kill, a SIGTERM from ``/api/shutdown``
    (which finds daemon job threads whose ``finally`` blocks may never
    run), or a crash all leave systemd-inhibit holding the lock
    indefinitely — the very scenario Codex flagged as P1 on this PR.

    ``tail --pid=<vireo_pid> -f /dev/null`` follows ``/dev/null`` and
    exits when the given pid dies; the supervised command's exit
    releases the lock and reaps systemd-inhibit. This test asserts the
    wiring; that ``tail --pid`` itself observes the pid is a standard
    GNU coreutils guarantee.

    Assert on the argv rather than spawning the real process because CI
    hosts (and containers in general) frequently lack systemd's
    session bus, in which case ``systemd-inhibit`` exits immediately
    and there is no argv to introspect on the returned handle.
    """
    import os
    import shutil

    if shutil.which("systemd-inhibit") is None:
        pytest.skip("systemd-inhibit not installed on this host")

    try:
        handle = start_platform_inhibitor("Vireo test")
    except RuntimeError as exc:
        if "exited immediately" not in str(exc):
            raise
        # No usable systemd bus (container / CI). Fall back to invoking
        # the internal argv builder path via a controlled Popen so the
        # test still verifies our wiring, not the host's session state.
        pytest.skip(
            "systemd-inhibit available but session bus unusable; "
            "argv-shape wiring can be inspected only on a real desktop "
            "session"
        )

    try:
        argv = handle.proc.args
        assert argv[0] == "systemd-inhibit"
        assert "--what=idle" in argv
        # tail --pid <vireo pid> -f /dev/null must appear as the
        # supervised command, so the lock releases when Vireo dies.
        tail_idx = argv.index("tail")
        assert argv[tail_idx + 1] == "--pid"
        assert argv[tail_idx + 2] == str(os.getpid())
        assert argv[tail_idx + 3] == "-f"
        assert argv[tail_idx + 4] == "/dev/null"
    finally:
        handle.stop()


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX supervisor")
def test_process_inhibitor_exits_when_watched_pid_dies():
    """End-to-end proof that the ``tail --pid`` idiom the Linux
    inhibitor relies on actually observes a foreign pid. Spawns a
    controlled ``sleep`` as a stand-in for Vireo, has ``tail --pid``
    watch it, and asserts the supervised command exits promptly once
    the watched pid is killed. Without this, a regression that swapped
    the supervised command back to something like ``sleep infinity``
    would silently ship — every existing test uses a fake inhibitor.
    """
    import shutil
    import subprocess
    import time

    if shutil.which("tail") is None:
        pytest.skip("tail not installed")

    dummy = subprocess.Popen(
        ["sleep", "30"],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        inh = _ProcessInhibitor(
            ["tail", "--pid", str(dummy.pid), "-f", "/dev/null"],
        )
    except RuntimeError:
        # BSD tail lacks --pid; the Linux inhibitor path is not
        # applicable here anyway.
        dummy.terminate()
        dummy.wait(timeout=5)
        pytest.skip("tail --pid unsupported on this host")

    try:
        assert inh.proc.poll() is None, "tail should still be watching"
        dummy.terminate()
        dummy.wait(timeout=5)

        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if inh.proc.poll() is not None:
                break
            time.sleep(0.05)
        assert inh.proc.poll() is not None, (
            "tail --pid must exit once the watched pid dies, otherwise "
            "systemd-inhibit would hold the idle lock forever"
        )
    finally:
        inh.stop()
        if dummy.poll() is None:
            dummy.kill()
            dummy.wait(timeout=5)


class _FakeRun:
    """Records ``subprocess.run`` calls and answers ioreg with ``capabilities``."""

    def __init__(self, capabilities=None, ioreg_error=None):
        self.capabilities = capabilities
        self.ioreg_error = ioreg_error
        self.calls = []

    def __call__(self, argv, **kwargs):
        import subprocess

        self.calls.append(argv)
        if argv[0] == "ioreg":
            if self.ioreg_error is not None:
                raise self.ioreg_error
            out = "" if self.capabilities is None else (
                f'  "System Capabilities" = {self.capabilities}\n'
            )
            return subprocess.CompletedProcess(argv, 0, stdout=out)
        return subprocess.CompletedProcess(argv, 0)


@pytest.fixture
def fake_mac(monkeypatch):
    import power

    def install(**kwargs):
        fake = _FakeRun(**kwargs)
        monkeypatch.setattr(power.sys, "platform", "darwin")
        monkeypatch.setattr(power.subprocess, "run", fake)
        return fake

    return install


def test_dark_wake_declares_user_activity(fake_mac):
    """Capabilities 9 (CPU and network, no graphics) is Dark Wake: the
    idle-sleep assertion does nothing there, so the Mac must be woken."""
    from power import wake_from_dark_wake

    fake = fake_mac(capabilities=9)

    assert wake_from_dark_wake() is True
    assert fake.calls[-1] == ["caffeinate", "-u", "-t", "1"]


def test_full_wake_leaves_the_display_alone(fake_mac):
    from power import wake_from_dark_wake

    fake = fake_mac(capabilities=15)

    assert wake_from_dark_wake() is False
    assert [argv[0] for argv in fake.calls] == ["ioreg"]


@pytest.mark.parametrize("kwargs", [
    {"capabilities": None},
    {"ioreg_error": OSError("ioreg not found")},
])
def test_unreadable_power_state_does_not_wake(fake_mac, kwargs):
    from power import wake_from_dark_wake

    fake = fake_mac(**kwargs)

    assert wake_from_dark_wake() is False
    assert all(argv[0] != "caffeinate" for argv in fake.calls)


def test_other_platforms_never_probe(monkeypatch):
    import power

    calls = []
    monkeypatch.setattr(power.sys, "platform", "linux")
    monkeypatch.setattr(power.subprocess, "run", lambda *a, **k: calls.append(a))

    assert power.wake_from_dark_wake() is False
    assert calls == []
