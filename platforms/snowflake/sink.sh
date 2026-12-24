#!/usr/bin/env bash
# Stores everything that is in the topic, then exits.
# Needs SNOWFLAKE_ACCOUNT, SINK_USER, SINK_ROLE, SINK_PRIVATE_KEY and SNOWFLAKE_DATABASE.
set -euo pipefail

private=$(mktemp -d)
trap 'rm -rf "$private"' EXIT
printf '%s\n' "$SINK_PRIVATE_KEY" > "$private/rsa_key.p8"
# Host names cannot contain an underscore, account names can
jq -n --arg key "$private/rsa_key.p8" '{
  account: env.SNOWFLAKE_ACCOUNT, user: env.SINK_USER, role: env.SINK_ROLE, private_key_file: $key,
  url: "https://\(env.SNOWFLAKE_ACCOUNT | gsub("_"; "-")).snowflakecomputing.com:443"
}' > "$private/profile.json"

SNOWFLAKE_SCHEMA=ORDERS SNOWFLAKE_TABLE=ORDERS_EVENTS SNOWFLAKE_PROFILE_JSON="$private/profile.json" \
  python "$(dirname "$0")/../../src/cli/pipeline_cli.py" sink snowflake --mode kafka --drain
