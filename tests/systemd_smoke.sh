#!/bin/sh
# Run as root on the disposable Linux CI VM with a system manager.
set -eu
binary=${1:?Supply the absolute path to the built executable}
work=$(mktemp -d)
job=jobharbour-smoke.service
blocker=jobharbour-smoke-blocker.service
anchor=jobharbour-smoke-anchor.timer
cleanup() {
    systemctl stop "$anchor" "$job" "$blocker" || true
    rm -f "/run/systemd/system/$job" "/run/systemd/system/$blocker" "/run/systemd/system/$anchor"
    systemctl daemon-reload
    rm -rf "$work"
}
trap cleanup EXIT
cat > "/run/systemd/system/$job" <<UNIT
[Service]
Type=oneshot
ExecStart=/usr/bin/touch $work/ran
UNIT
cat > "/run/systemd/system/$blocker" <<'UNIT'
[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/usr/bin/true
UNIT
cat > "/run/systemd/system/$anchor" <<UNIT
[Unit]
Before=$job
[Timer]
OnActiveSec=1d
Unit=$blocker
UNIT
cat > "$work/config.json" <<CONFIG
{"jobs":{"$job":{"block_units":["$blocker"]}}}
CONFIG
run() {
    "$binary" --config "$work/config.json" --state-dir "$work/state" "$@"
}
systemctl daemon-reload
systemctl start "$anchor" "$blocker"
run request "$job"
run tick | python3 -c 'import json,sys; assert "protected unit" in next(iter(json.load(sys.stdin).values()))["reason"]'
test ! -e "$work/ran"
systemctl stop "$blocker"
run tick
for attempt in 1 2 3 4 5; do
    run tick > "$work/result.json"
    if python3 -c 'import json,sys; sys.exit(next(iter(json.load(sys.stdin).values()))["state"] != "succeeded")' < "$work/result.json"; then
        test -f "$work/ran"
        exit 0
    fi
    sleep 1
done
cat "$work/result.json"
systemctl show "$job" -p ActiveState -p Result -p ExecMainStartTimestampMonotonic -p ExecMainCode -p ExecMainStatus
exit 1
