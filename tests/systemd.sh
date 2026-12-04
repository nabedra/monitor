#!/usr/bin/env bash
# Run only on a disposable systemd host with a writable test OLAP target (database 0.5.1).
# Needs passwordless sudo, systemd, curl and jq.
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
table="systemd_$(date +%s)"
export table
token=$(< "$NABEDRA_MONITOR_TEST_TOKEN_FILE")
curl_args=(--silent --show-error --fail-with-body)
if [[ -n ${NABEDRA_MONITOR_TEST_CA_FILE:-} ]]; then
    curl_args+=(--cacert "$NABEDRA_MONITOR_TEST_CA_FILE")
fi

# One database operation with the test token. Prints the reply.
operation() {
    local request
    request=$(jq -cn --arg id "$(< /proc/sys/kernel/random/uuid)" --arg op "$1" --argjson payload "$2" \
        '{request_id: $id, operation: $op, payload: $payload}')
    curl "${curl_args[@]}" -X POST "$NABEDRA_MONITOR_TEST_URL/v1/operations" \
        -H "Authorization: Bearer $token" -H 'Content-Type: application/json' --data "$request"
}

cleanup() {
    if sudo -n test -f /etc/systemd/system/nabedra-monitor.service || sudo -n test -e /etc/nabedra-monitor; then
        sudo -n "$binary" uninstall --purge
    fi
    rm -f -- "$config"
    # Best effort: remove the table this run created.
    local id
    if id=$(operation table.describe "$(jq -cn --arg name "$table" '{name: $name}')" 2>/dev/null | jq -er .data.id); then
        operation table.drop "$(jq -cn --arg id "$id" '{table_id: $id}')" >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT

# `! command` does not stop a script under set -e, so negative checks use this.
absent() {
    if "$@"; then
        printf 'unexpected success: %s\n' "$*" >&2
        exit 1
    fi
}

# A mounted-secret style file: `init FILE` copies the token into the managed credential store.
python3 - <<'PY' > "$config"
import json
import os

target = {
    "url": os.environ["NABEDRA_MONITOR_TEST_URL"],
    "token_file": os.environ["NABEDRA_MONITOR_TEST_TOKEN_FILE"],
    "table": os.environ["table"],
}
if ca := os.environ.get("NABEDRA_MONITOR_TEST_CA_FILE"):
    target["ca_file"] = ca
config = {
    "target": target,
    "name": "systemd-fixture",
    "host": "systemd-fixture",
    "cloud_labels": False,
    "preset": "minimal",
    "every": "1s",
    "collect": {
        "cpu": False, "pressure": False, "system": False, "fs": False,
        "memory": {"only": ["memory_used_b"]},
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

# The newest stored row holds a value in `column`.
newest_has() {
    local id reply
    id=$(operation table.describe "$(jq -cn --arg name "$table" '{name: $name}')" | jq -er .data.id)
    for attempt in {1..40}; do
        reply=$(operation query.collect "$(jq -cn --arg id "$id" --arg column "$1" '{
            table_id: $id,
            query: {select: null, filter: null, group_by: null, aggregates: null,
                    order_by: {column: "ts", desc: true}, limit: 1}}')")
        if jq -e --arg column "$1" '.data[0][$column] != null' <<<"$reply" >/dev/null; then
            return
        fi
        sleep 0.25
    done
    printf '%s\n' "$reply" >&2
    return 1
}

# init checks the file before it asks for root: a broken one is a config error (exit 2).
broken=$(mktemp)
printf '%s' '{"flush": "1s"}' > "$broken"
status=0
output=$("$binary" init "$broken" 2>&1) || status=$?
rm -f -- "$broken"
test "$status" = 2
grep -qF 'unknown key "flush"' <<<"$output"
absent grep -qF 'requires root' <<<"$output"

"$binary" --config "$config" doctor
sudo -n "$binary" init "$config"
first=$(await_rows 0)
pid=$(systemctl show -p MainPID --value nabedra-monitor.service)
sudo -n test -f /etc/nabedra-monitor/monitor.json
test "$(sudo -n stat -c '%a' /etc/nabedra-monitor/token)" = 600
absent sudo -n "$binary" init "$config"

# One category, one table: only id/ts/host/category, name and memory columns are written.
newest_has memory_used_b
operation table.describe "$(jq -cn --arg name "$table" '{name: $name}')" |
    jq -e '.data.key == "id" and (.data.schema | has("memory_used_b") and (has("cpu_user_pct") | not))'

# Renaming a column and changing the clock reload the running service in place.
sudo -n "$binary" rename memory_used_b ram_used_b
renamed=$(await_rows "$first")
test "$pid" = "$(systemctl show -p MainPID --value nabedra-monitor.service)"
newest_has ram_used_b
sudo -n "$binary" every 2s
every=$(await_rows "$renamed")
test "$pid" = "$(systemctl show -p MainPID --value nabedra-monitor.service)"

# A refused change leaves the running setup untouched. The table has a metric column of
# another type, so enabling cpu (cpu_user_pct is float64) must be refused.
operation table.add_column "$(jq -cn --arg id "$(operation table.describe "$(jq -cn --arg name "$table" '{name: $name}')" | jq -er .data.id)" \
    '{table_id: $id, column: "cpu_user_pct", type: "utf8"}')" >/dev/null
before=$(sudo -n sha256sum /etc/nabedra-monitor/monitor.json)
absent sudo -n "$binary" enable cpu
test "$before" = "$(sudo -n sha256sum /etc/nabedra-monitor/monitor.json)"
test "$pid" = "$(systemctl show -p MainPID --value nabedra-monitor.service)"

# NABEDRA_TOKEN alone does not change the stored credential: only --token does.
previous=$(sudo -n jq -r '.target.credential_id' /etc/nabedra-monitor/monitor.json)
target_args=(--url "$NABEDRA_MONITOR_TEST_URL")
if [[ -n ${NABEDRA_MONITOR_TEST_CA_FILE:-} ]]; then
    target_args+=(--ca-file "$NABEDRA_MONITOR_TEST_CA_FILE")
fi
output=$(sudo -n --preserve-env=NABEDRA_TOKEN env NABEDRA_TOKEN="$token" "$binary" target "${target_args[@]}" 2>&1)
absent grep -qF -- "$token" <<<"$output"
test "$previous" = "$(sudo -n jq -r '.target.credential_id' /etc/nabedra-monitor/monitor.json)"
test "$pid" = "$(systemctl show -p MainPID --value nabedra-monitor.service)"

# --token stores a new credential and reloads without a restart. The value is never printed.
output=$(sudo -n "$binary" target "${target_args[@]}" --token "$token" 2>&1)
absent grep -qF -- "$token" <<<"$output"
test "$previous" != "$(sudo -n jq -r '.target.credential_id' /etc/nabedra-monitor/monitor.json)"
test "$pid" = "$(systemctl show -p MainPID --value nabedra-monitor.service)"
rotated=$(await_rows "$every")

sudo -n "$binary" stop
absent systemctl is-enabled --quiet nabedra-monitor.service
sudo -n "$binary" status --json | jq -e '.running == false'
sudo -n "$binary" start
await_rows "$rotated"

# A plain uninstall keeps the config. init with options then refuses
# to guess: it points to the kept file or to --purge, and changes nothing. (A bare init
# has no terminal here and fails earlier on usage.)
sudo -n "$binary" uninstall
absent sudo -n systemctl cat nabedra-monitor.service >/dev/null 2>&1
sudo -n test -f /etc/nabedra-monitor/monitor.json
kept=$(sudo -n sha256sum /etc/nabedra-monitor/monitor.json)
for args in "--url $NABEDRA_MONITOR_TEST_URL --token $token" "--url $NABEDRA_MONITOR_TEST_URL --table other"; do
    # shellcheck disable=SC2086
    if output=$(sudo -n "$binary" init $args </dev/null 2>&1); then
        printf 'init succeeded over a kept config\n' >&2
        exit 1
    fi
    grep -qF 'init /etc/nabedra-monitor/monitor.json' <<<"$output"
    grep -qF 'uninstall --purge' <<<"$output"
    absent grep -qF -- "$token" <<<"$output"
    test "$kept" = "$(sudo -n sha256sum /etc/nabedra-monitor/monitor.json)"
    absent sudo -n test -f /etc/systemd/system/nabedra-monitor.service
done

# --purge works with nothing installed, and a second one is harmless.
sudo -n "$binary" uninstall --purge
absent sudo -n test -e /etc/nabedra-monitor
absent sudo -n test -e /var/lib/nabedra-monitor
sudo -n "$binary" uninstall --purge
