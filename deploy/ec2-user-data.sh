#!/bin/sh
set -eu

# Provision the release binary and AWS CLI before this fragment.
binary=/usr/local/bin/nabedra-monitor
dir=$(mktemp -d)
trap 'rm -rf -- "$dir"' EXIT
config="$dir/monitor.json"
cat > "$config" <<'JSON'
{
  "target": {
    "url": "https://example.db.nabedra.com",
    "database": "ops",
    "token": "${NABEDRA_TOKEN}"
  },
  "labels": { "env": "prod", "service": "api" }
}
JSON
NABEDRA_TOKEN="$(aws ssm get-parameter --name /ops/nabedra-token --with-decryption --query Parameter.Value --output text)" \
  "$binary" init "$config"
