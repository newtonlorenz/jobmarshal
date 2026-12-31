#!/bin/sh
# Run as root on the disposable Linux CI VM with a system manager.
set -eu
binary=${1:?Supply the absolute path to the built executable}
work=$(mktemp -d /run/jobmarshal-smoke.XXXXXX)
job=jobmarshal-smoke.service
blocker=jobmarshal-smoke-blocker.service
anchor=jobmarshal-smoke-anchor.timer
calendar=jobmarshal-smoke-calendar.timer
request="jobmarshal-request@$job"
template=jobmarshal-request@.service
dispatcher=jobmarshal-smoke-dispatch.service
recovery=jobmarshal-smoke-dispatch.timer
cleanup() {
    systemctl stop "$anchor" "$request" "$job" "$blocker" "$recovery" "$dispatcher" || true
    rm -f "/run/systemd/system/$calendar"
    rm -f "/run/systemd/system/$dispatcher" "/run/systemd/system/$recovery"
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
# Expand the loaded rule without activating this timer or its service.
printf '[Timer]\nOnCalendar=*-*-* *:00/5:00 UTC\nUnit=%s\n' "$job" > "/run/systemd/system/$calendar"
systemctl daemon-reload
run calendar --timer "$calendar" --since 1704067200 --before 1704153600 |
    python3 -c 'import json,sys; assert json.load(sys.stdin) == list(range(1704067200,1704153600,300))'
run calendar --on-calendar '04:00 Europe/Berlin' --since 1711756800 --before 1711929600 |
    python3 -c 'import json,sys; assert json.load(sys.stdin) == [1711767600,1711850400]'
install -m 755 "$binary" "$work/jobmarshal"
cat > "$work/submit" <<WRAPPER
#!/bin/sh
exec $work/jobmarshal --config $work/config.json --state-dir $work/state "\$@"
WRAPPER
chmod 755 "$work/submit"
sed -e "s|/usr/local/bin/jobmarshal|$work/submit|" -e '/^StateDirectory/d' \
    examples/jobmarshal-request@.service > "/run/systemd/system/$template"
printf 'ReadWritePaths=%s\n' "$work" >> "/run/systemd/system/$template"
# Exercise the opt-in request wake under a private dispatcher name. A one-hour
# periodic tick makes it impossible for polling to explain an immediate start.
sed "s/jobmarshal.service/$dispatcher/" examples/fast-wake/request.conf >> "/run/systemd/system/$template"
sed -e "s|/usr/local/bin/jobmarshal|$work/submit|" -e '/^StateDirectory/d' \
    examples/jobmarshal.service > "/run/systemd/system/$dispatcher"
printf 'ReadWritePaths=%s\n' "$work" >> "/run/systemd/system/$dispatcher"
sed "s/jobmarshal.timer/$recovery/" examples/fast-wake/dispatcher.conf >> "/run/systemd/system/$dispatcher"
cat > "/run/systemd/system/$recovery" <<UNIT
[Timer]
OnActiveSec=1h
UNIT
systemctl daemon-reload
systemctl start "$recovery"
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
for attempt in 1 2 3 4 5; do
    grep -q 'protected unit' "$work/state/queue.json" && break
    sleep 1
done
grep -q 'protected unit' "$work/state/queue.json"
test ! -e "$work/ran"
run shadow --record | python3 -c 'import json,sys; assert json.load(sys.stdin)["decisions"]["jobmarshal-smoke.service"]["decision"] == "hold"'
test ! -e "$work/ran"
# Pausing the timer for maintenance must also inhibit a successful request wake.
systemctl stop "$recovery"
systemctl stop "$blocker"
systemctl start "$request"
sleep 1
test ! -e "$work/ran"
systemctl start "$recovery"
systemctl start "$request"
for attempt in 1 2 3 4 5; do
    test ! -s "$work/ran" || break
    sleep 1
done
test -s "$work/ran"
for attempt in 1 2 3 4 5; do
    run tick > "$work/result.json"
    if python3 -c 'import json,sys; sys.exit(next(iter(json.load(sys.stdin).values()))["state"] != "succeeded")' < "$work/result.json"; then
        python3 -c 'import json,sys; assert next(iter(json.load(sys.stdin).values()))["attempts"] == 1' < "$work/result.json"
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
