#!/bin/sh
# Run as root on the disposable Linux CI VM with a system manager.
set -eu
binary=${1:?Supply the absolute path to the built executable}
work=$(mktemp -d /run/jobharbour-smoke.XXXXXX)
job=jobharbour-smoke.service
blocker=jobharbour-smoke-blocker.service
anchor=jobharbour-smoke-anchor.timer
request="jobharbour-request@$job"
template=jobharbour-request@.service
cleanup() {
    systemctl stop "$anchor" "$request" "$job" "$blocker" || true
    rm -f "/run/systemd/system/$job" "/run/systemd/system/$blocker" "/run/systemd/system/$anchor" "/run/systemd/system/$template"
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
OnActiveSec=1s
AccuracySec=100ms
Unit=$request
UNIT
cat > "$work/config.json" <<CONFIG
{"jobs":{"$job":{"block_units":["$blocker"]}}}
CONFIG
run() {
    "$binary" --config "$work/config.json" --state-dir "$work/state" "$@"
}
install -m 755 "$binary" "$work/jobharbour"
cat > "$work/submit" <<WRAPPER
#!/bin/sh
exec $work/jobharbour --config $work/config.json --state-dir $work/state "\$@"
WRAPPER
chmod 755 "$work/submit"
sed -e "s|/usr/local/bin/jobharbour|$work/submit|" -e '/^StateDirectory/d' \
    examples/jobharbour-request@.service > "/run/systemd/system/$template"
printf 'ReadWritePaths=%s\n' "$work" >> "/run/systemd/system/$template"
systemctl daemon-reload
systemctl start "$blocker"
systemctl start "$anchor"
for attempt in 1 2 3 4 5; do
    test ! -f "$work/state/queue.json" || break
    sleep 1
done
if ! test -f "$work/state/queue.json"; then
    journalctl -u "$request" --no-pager -n 12
    exit 1
fi
run tick | python3 -c 'import json,sys; assert "protected unit" in next(iter(json.load(sys.stdin).values()))["reason"]'
test ! -e "$work/ran"
systemctl stop "$blocker"
run tick
for attempt in 1 2 3 4 5; do
    run tick > "$work/result.json"
    if python3 -c 'import json,sys; sys.exit(next(iter(json.load(sys.stdin).values()))["state"] != "succeeded")' < "$work/result.json"; then
        test -f "$work/ran"
        run inventory | python3 -c 'import json,sys; jobs=json.load(sys.stdin)["jobs"]; assert any(job["unit"] == "jobharbour-smoke.service" and job["managed"] and job["timers"] for job in jobs)'
        exit 0
    fi
    sleep 1
done
cat "$work/result.json"
systemctl show "$job" -p ActiveState -p Result -p ExecMainStartTimestampMonotonic -p ExecMainCode -p ExecMainStatus
exit 1
