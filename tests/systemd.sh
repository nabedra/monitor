#!/usr/bin/env bash
# Run only on a disposable systemd host with a writable test OLAP target.
set -euo pipefail

binary=$(realpath "${1:?pass the nabedra-monitor binary}")
: "${NABEDRA_MONITOR_TEST_URL:?set the disposable OLAP origin}"
: "${NABEDRA_MONITOR_TEST_TOKEN_FILE:?set the path of a disposable data token}"
export NABEDRA_MONITOR_TEST_URL NABEDRA_MONITOR_TEST_TOKEN_FILE
for path in /etc/nabedra-monitor /etc/systemd/system/nabedra-monitor.service \
    /etc/systemd/system/nabedra-monitor.service.d /usr/local/lib/nabedra-monitor \
    /var/lib/nabedra-monitor /var/lib/private/nabedra-monitor; do
    if sudo -n test -e "$path" || sudo -n test -L "$path"; then
        printf 'Existing monitor path %s\n' "$path" >&2
        exit 1
    fi
done

config=$(mktemp)
prefix="systemd_$(date +%s)_"
export prefix
cleanup() {
    if sudo -n test -f /etc/systemd/system/nabedra-monitor.service; then
        sudo -n "$binary" uninstall --purge
    fi
    rm -f -- "$config"
}
trap cleanup EXIT

python3 - <<'PY' > "$config"
import json
import os

target = {
    "url": os.environ["NABEDRA_MONITOR_TEST_URL"],
    "token_file": os.environ["NABEDRA_MONITOR_TEST_TOKEN_FILE"],
}
if ca := os.environ.get("NABEDRA_MONITOR_TEST_CA_FILE"):
    target["ca_file"] = ca
config = {
    "target": target,
    "host": "systemd-fixture",
    "cloud_labels": False,
    "preset": "minimal",
    "flush": "1s",
    "tables": {"prefix": os.environ["prefix"], "retention": "0"},
    "collectors": {
        "cpu": False, "pressure": False, "system": False, "fs": False,
        "memory": {"interval": "1s", "fields": ["used_b"]},
    },
}
print(json.dumps(config))
PY

await_rows() {
    local previous=$1 status
    for attempt in {1..40}; do
        status=$(sudo -n "$binary" status --json)
        if jq -e --argjson previous "$previous" \
            '.running and .rows_sent > $previous and .rows_dropped == 0' <<<"$status" >/dev/null; then
            jq -r '.rows_sent' <<<"$status"
            return
        fi
        sleep 0.25
    done
    printf '%s\n' "$status" >&2
    sudo -n journalctl -u nabedra-monitor.service -n 25 --no-pager >&2
    return 1
}

"$binary" --config "$config" doctor
sudo -n "$binary" install "$config"
first=$(await_rows 0)
pid=$(systemctl show -p MainPID --value nabedra-monitor.service)
test "$(sudo -n stat -c '%a' /etc/nabedra-monitor/token)" = 600
! sudo -n "$binary" install "$config"

sudo -n "$binary" columns memory --rename used_b=ram_used_b
renamed=$(await_rows "$first")
test "$pid" = "$(systemctl show -p MainPID --value nabedra-monitor.service)"
for attempt in {1..20}; do
    if sudo -n "$binary" tables | jq -e 'any(.[]; .columns | fromjson | has("ram_used_b"))' >/dev/null; then
        break
    fi
    sleep 0.25
done
sudo -n "$binary" tables | jq -e 'any(.[]; .columns | fromjson | has("ram_used_b"))'

previous=$(sudo -n jq -r '.target.credential_id' /etc/nabedra-monitor/config.json)
target_args=(--url "$NABEDRA_MONITOR_TEST_URL" --token-file "$NABEDRA_MONITOR_TEST_TOKEN_FILE")
if [[ -n ${NABEDRA_MONITOR_TEST_CA_FILE:-} ]]; then
    target_args+=(--ca-file "$NABEDRA_MONITOR_TEST_CA_FILE")
fi
sudo -n "$binary" target set "${target_args[@]}"
test "$previous" != "$(sudo -n jq -r '.target.credential_id' /etc/nabedra-monitor/config.json)"
test "$pid" = "$(systemctl show -p MainPID --value nabedra-monitor.service)"
rotated=$(await_rows "$renamed")

sudo -n "$binary" stop
! systemctl is-enabled --quiet nabedra-monitor.service
sudo -n "$binary" status --json | jq -e '.running == false'
sudo -n "$binary" start
await_rows "$rotated"
sudo -n "$binary" uninstall --purge
! sudo -n test -e /etc/nabedra-monitor
! sudo -n test -e /var/lib/nabedra-monitor
