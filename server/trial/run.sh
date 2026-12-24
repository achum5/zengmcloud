#!/usr/bin/env bash
# Two made-up leagues on Google: one that plays by itself, with 30 robot GMs
# making moves, and one a commissioner sims, on a server that takes in an update
# meanwhile. Run by .github/workflows/server-trial.yml after deploy.sh.
set -euo pipefail

cd "$(dirname "$0")/../.."
source server/trial/shared.sh

echo "== Leagues of earlier tries end"
# (Not the one there is to open in the game.)
gcloud run services list --region=$REGION --format="value(metadata.name)" | grep '^cold-' | while read -r OLD; do
	gcloud run services delete "$OLD" --region=$REGION
done || true
gcloud tasks list --queue=wakes --location=$REGION --filter="httpRequest.url~cold-" --format="value(name)" 2>/dev/null | while read -r OLD; do
	gcloud tasks delete "$OLD" --queue=wakes --location=$REGION >/dev/null 2>&1
done || true
DOCUMENTS="https://firestore.googleapis.com/v1/projects/$PROJECT/databases/(default)/documents"
ask "$DOCUMENTS/leagues?pageSize=100&showMissing=true" | jq -r '.documents[]?.name | split("/")[-1]' | while read -r CODE; do
	echo "::add-mask::$CODE"
	case "$(ask "$DOCUMENTS/leagues/$CODE/control/host" 2>/dev/null | jq -r '.fields.json.stringValue | fromjson | .autoPlay.rules[0] | "\(.mode) \(.everyMinutes)"')" in
	"clock 1" | "every 1" | "every 20" | "null null") ask -X DELETE "$DOCUMENTS/leagues/$CODE/control/host" >/dev/null && echo "One" ;;
	esac
done

echo "== A league 40 days in, with a day every minute, and 30 robot GMs at once"
node build/trial/league.mjs /tmp/league.gz 40 | quiet
newRoom /tmp/league.gz 1
SINCE=$(date -u +%Y-%m-%dT%H:%M:%SZ)
node build/trial/robots.mjs "$ROOM" 1 1 1 | quiet
sleep 90
node build/trial/robots.mjs "$ROOM" 30 3 60 | quiet
sleep 60
node build/trial/check.mjs "$ROOM" /tmp/league.gz | quiet

echo "== A league with a commissioner"
# (An update is there for its server from the start: the same build with one
# more line.)
export SITE="https://storage.googleapis.com/$FILES/site-$(tr -dc 'a-z0-9' </dev/urandom | head -c 12 || true)"
putFiles
mkdir -p /tmp/site
{ cat build/server/server.mjs && echo "// (Newer.)"; } >/tmp/newer.mjs
NEWER=$(sha256sum /tmp/newer.mjs | cut -d' ' -f1)
gzip -c /tmp/newer.mjs >"/tmp/site/$NEWER.mjs.gz"
jq -c --arg id "$NEWER" '.id = $id' build/server/build.json >/tmp/site/latest.json
gcloud storage cp /tmp/site/* "gs://$FILES/${SITE##*/}/league-server/" --quiet 2>/dev/null
SERVICE=league-commissioner
WAKE_URL=$(urlOf $SERVICE)
putServer $SERVICE
newRoom /tmp/league.gz off
node build/trial/commissioner.mjs "$ROOM" | quiet
node build/trial/check.mjs "$ROOM" /tmp/league.gz | quiet
echo "Its server's build: $(gcloud storage cat "gs://$BUCKET/builds/$SERVICE.json")"
echo "The update:         $NEWER"

echo "== What the servers say they did"
sleep 15
for SERVICE in league-server league-commissioner; do
	echo "-- $SERVICE"
	said "$SINCE" 'jsonPayload.message="update" OR jsonPayload.message="no update" OR jsonPayload.message="up" OR jsonPayload.message="sim" OR jsonPayload.message="wake" OR severity>=WARNING' |
		jq -r '.[] | .timestamp[11:23] + " " + ((.jsonPayload // {text: (.textPayload // .protoPayload.status.message // "")}) | del(.code) | tojson)'
done
