#!/usr/bin/env bash
# What the trial tries on Google, made-up leagues only. Run by
# .github/workflows/server-trial.yml after deploy.sh. (This repository's logs
# are public: a room's code never goes in them.)
#
# Needs PROJECT and NUMBER, gcloud signed in, and build/server and build/trial.
set -euo pipefail

REGION=us-central1
SERVICE=league-server
export CLOUDSDK_CORE_PROJECT=$PROJECT CLOUDSDK_CORE_DISABLE_PROMPTS=1
export BUCKET="$PROJECT-copies" WAKE_URL="https://$SERVICE-$NUMBER.$REGION.run.app"
export GAME_DATA_DIR="$PWD/build/server/data"
GOOGLE_TOKEN=$(gcloud auth print-access-token)
APPS="https://firebase.googleapis.com/v1beta1/projects/$PROJECT/webApps"
ask() { curl -sS --fail-with-body -H "Authorization: Bearer $GOOGLE_TOKEN" -H "x-goog-user-project: $PROJECT" "$@"; }
API_KEY=$(ask "$APPS/$(ask "$APPS" | jq -r '.apps[0].appId')/config" | jq -r .apiKey)
export GOOGLE_TOKEN API_KEY

quiet() { grep -v -e '^\[sync-debug\]' -e '^  ' -e '^}' || true; }
newRoom() {
	ROOM="trial-$(tr -dc 'a-z0-9' </dev/urandom | head -c 20 || true)"
	echo "::add-mask::$ROOM"
	node build/trial/room.mjs "$ROOM" "$1" "$2"
}
# What the server wrote down since then.
said() {
	gcloud logging read "resource.type=cloud_run_revision AND resource.labels.service_name=$SERVICE AND timestamp>=\"$1\" AND ($2)" \
		--order=asc --limit=400 --format=json
}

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
