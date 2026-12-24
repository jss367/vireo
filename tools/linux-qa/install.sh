#!/bin/bash
# Run from a reviewed copy on the Linux machine after provisioning dependencies.
set -eu
umask 077
cd "$(dirname "$0")"
base="$HOME/.local/share/vireo-qa"
units="$HOME/.config/systemd/user"
mkdir -p "$base/bin" "$HOME/.local/state/vireo-qa/runs" "$units"
test -x "$base/venv/bin/python"
test -d "$base/source.git"
for file in sandbox.py agent.py report.py qa.py trip.py explore.py quality.py smoke.txt journeys.txt storage.txt ../../tests/e2e/test_library_inflight.py; do
    install -m 600 "$file" "$base/bin/"
done
cat >"$units/vireo-qa@.service" <<'UNIT'
[Unit]
Description=Vireo testing (%i)

[Service]
Type=oneshot
ExecStart=/usr/bin/python3 -B %h/.local/share/vireo-qa/bin/qa.py %i
Environment=GIT_TERMINAL_PROMPT=0
UMask=0077
Nice=12
CPUQuota=600%
MemoryMax=10G
TasksMax=768
TimeoutStartSec=100min
TimeoutStopSec=15s
UNIT

schedule() {
    cat >"$units/vireo-qa-$1.timer" <<UNIT
[Unit]
Description=Schedule Vireo testing ($1)

[Timer]
Unit=vireo-qa@$1.service
OnCalendar=$2
Persistent=true
AccuracySec=10s

[Install]
WantedBy=timers.target
UNIT
}
schedule smoke '*-*-* *:00/3:00'
schedule stress '*-*-* *:02/10:00'
schedule journeys '*-*-* 01:10:00'
schedule storage '*-*-* 02:30:00'
schedule performance '*-*-* 04:15:00'
schedule quality '*-*-* 05:15:00'
schedule explore '*-*-* 00,09,17:35:00'
schedule digest '*-*-* 07:30:00'
systemctl --user daemon-reload
systemctl --user enable --now vireo-qa-{smoke,stress,journeys,storage,performance,quality,explore,digest}.timer
