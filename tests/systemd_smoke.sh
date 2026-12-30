#!/bin/sh
# Run as root on the disposable Linux CI VM with a system manager.
set -eu
binary=${1:?Supply the absolute path to the built executable}
work=$(mktemp -d /run/jobmarshal-smoke.XXXXXX)
job=jobmarshal-smoke.service
blocker=jobmarshal-smoke-blocker.service
anchor=jobmarshal-smoke-anchor.timer
request="jobmarshal-request@$job"
template=jobmarshal-request@.service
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
ExecStart=/usr/bin/cp /etc/hostname $work/ran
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
{"jobs":{"$job":{"block_units":["$blocker"],"receipt":{"path":"$work/ran"}}}}
CONFIG
run() {
    "$binary" --config "$work/config.json" --state-dir "$work/state" "$@"
}
install -m 755 "$binary" "$work/jobmarshal"
cat > "$work/submit" <<WRAPPER
#!/bin/sh
exec $work/jobmarshal --config $work/config.json --state-dir $work/state "\$@"
WRAPPER
chmod 755 "$work/submit"
sed -e "s|/usr/local/bin/jobmarshal|$work/submit|" -e '/^StateDirectory/d' \
    examples/jobmarshal-request@.service > "/run/systemd/system/$template"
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
run shadow --record | python3 -c 'import json,sys; assert json.load(sys.stdin)["decisions"]["jobmarshal-smoke.service"]["decision"] == "hold"'
test ! -e "$work/ran"
systemctl stop "$blocker"
run tick
for attempt in 1 2 3 4 5; do
    run tick > "$work/result.json"
    if python3 -c 'import json,sys; sys.exit(next(iter(json.load(sys.stdin).values()))["state"] != "succeeded")' < "$work/result.json"; then
        test -s "$work/ran"
        run feedback --limit 1 | python3 -c 'import json,sys; assert json.load(sys.stdin)["events"][0]["verification"] == "verified"'
        run inventory | python3 -c 'import json,sys; jobs=json.load(sys.stdin)["jobs"]; assert any(job["unit"] == "jobmarshal-smoke.service" and job["managed"] and job["timers"] for job in jobs)'
        exit 0
    fi
    sleep 1
done
cat "$work/result.json"
systemctl show "$job" -p ActiveState -p Result -p ExecMainStartTimestampMonotonic -p ExecMainCode -p ExecMainStatus
exit 1
