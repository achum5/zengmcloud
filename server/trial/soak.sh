#!/usr/bin/env bash
# How run.sh's league has got on by itself since: how far it is, whether a copy
# made from all its versions is the server's own, and what went wrong on the
# way. Run by .github/workflows/server-trial.yml after deploy.sh.
set -euo pipefail

cd "$(dirname "$0")/../.."
source server/trial/shared.sh

DOCUMENTS="https://firestore.googleapis.com/v1/projects/$PROJECT/databases/(default)/documents"
ask "$DOCUMENTS/leagues?pageSize=100&showMissing=true" | jq -r '.documents[].name | split("/")[-1]' >/tmp/rooms
while read -r CODE; do
	echo "::add-mask::$CODE"
	HOST=$(ask "$DOCUMENTS/leagues/$CODE/control/host" | jq -r '.fields.json.stringValue')
	[ "$(jq -r '.autoPlay.rules[0] | "\(.mode) \(.everyMinutes)"' <<<"$HOST")" = "clock 1" ] || continue
	echo "== A league on a day a minute"
	jq -c '{next: (.wakeAt / 1000 | todate), held: .autoPlay.held, paused: .autoPlay.paused, trying, copyAt: .copy.version}' <<<"$HOST"
	# (Old copies are dropped as new ones are made: from the one before the last.)
	BEFORE=$(jq -r '.copy.before // .copy.path' <<<"$HOST")
	gcloud storage cp "gs://$BUCKET/$BEFORE" /tmp/before.gz --quiet 2>/dev/null
	node build/trial/check.mjs "$CODE" /tmp/before.gz | quiet || true
done </tmp/rooms

echo "== What the server had to say in all that time"
said "$USED_SINCE" 'severity>=WARNING' | jq -r '.[] | .timestamp[11:19] + " " + (.textPayload // .jsonPayload.message // .protoPayload.status.message // "" | .[0:200])' | sort -k2 | uniq -c -f1 | head -20
for LONG in 'jsonPayload.openedInMs>0' 'jsonPayload.message="sim" AND jsonPayload.late>3000'; do
	echo "-- $LONG"
	said "$USED_SINCE" "$LONG" | jq -r '.[] | .timestamp[11:19] + " " + (.jsonPayload | del(.code, .did) | tojson)' | tail -30
done
