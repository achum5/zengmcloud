#!/usr/bin/env bash
# How long a server that Google has put to sleep takes to answer a GM's move
# (about 45 minutes, nearly all of it waiting: Google does that after some 15
# quiet minutes). Run by .github/workflows/server-trial.yml after deploy.sh.
set -euo pipefail

cd "$(dirname "$0")/../.."
source server/trial/shared.sh

endOldLeagues
SINCE=$(date -u +%Y-%m-%dT%H:%M:%SZ)
node build/trial/league.mjs /tmp/league.gz 40 | quiet
newRoom /tmp/league.gz off
echo "== A first move, awake"
node build/trial/robots.mjs "$ROOM" 1 1 1 | quiet
for ROUND in 1 2; do
	sleep 1200
	echo "== After 20 quiet minutes, $ROUND"
	GOOGLE_TOKEN=$(gcloud auth print-access-token) node build/trial/robots.mjs "$ROOM" 1 1 1 | quiet
done

echo "== What the server says it did"
sleep 20
said "$SINCE" 'jsonPayload.message="up" OR jsonPayload.message="sim" OR jsonPayload.message="wake" OR textPayload:"Starting new instance" OR severity>=WARNING' |
	jq -r '.[] | .timestamp[11:23] + " " + ((.jsonPayload // {text: (.textPayload // .protoPayload.status.message // "")}) | del(.code) | tojson)'
