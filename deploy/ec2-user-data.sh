#!/bin/sh
set -eu

# Provision the release binary and AWS CLI before this fragment.
binary=/usr/local/bin/nabedra-monitor
config=$(mktemp)
trap 'rm -f -- "$config"' EXIT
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
  "$binary" install "$config"
