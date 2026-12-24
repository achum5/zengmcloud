#!/usr/bin/env bash
# A made-up league on Google that plays by itself, with 30 robot GMs making
# moves. Run by .github/workflows/server-trial.yml after deploy.sh.
set -euo pipefail

cd "$(dirname "$0")/../.."
source server/trial/shared.sh

echo "== A league 40 days in, with a day every minute, and 30 robot GMs at once"
node build/trial/league.mjs /tmp/league.gz 40 | quiet
newRoom /tmp/league.gz 1
SINCE=$(date -u +%Y-%m-%dT%H:%M:%SZ)
node build/trial/robots.mjs "$ROOM" 1 1 1 | quiet
sleep 90
node build/trial/robots.mjs "$ROOM" 30 3 60 | quiet
sleep 60
node build/trial/check.mjs "$ROOM" /tmp/league.gz | quiet

echo "== What the server says it did"
sleep 15
said "$SINCE" 'jsonPayload.message="up" OR jsonPayload.message="sim" OR jsonPayload.message="wake" OR severity>=WARNING' |
	jq -r '.[] | .timestamp[11:23] + " " + ((.jsonPayload // {text: (.textPayload // .protoPayload.status.message // "")}) | del(.code) | tojson)'
