#!/usr/bin/env bash
# A server that reaches what it may cost: a limit so low that a minute's use is
# over it. It shuts, GMs' devices hear till when, nobody gets in, and opens
# again with a new allowance, as if nothing had been. On a server of its own,
# which goes after. Run by .github/workflows/server-trial.yml after deploy.sh.
set -euo pipefail

cd "$(dirname "$0")/../.."
source server/trial/shared.sh
SINCE=$(date -u +%Y-%m-%dT%H:%M:%SZ)
RUNNER="league-server@$PROJECT.iam.gserviceaccount.com"
DOCUMENTS="https://firestore.googleapis.com/v1/projects/$PROJECT/databases/(default)/documents"

cleanUp() {
	echo "== What the server says it did"
	sleep 20
	said "$SINCE" 'jsonPayload.message="spending" OR jsonPayload.message="shut" OR jsonPayload.message="open" OR jsonPayload.message="failed" OR jsonPayload.message="no counts" OR jsonPayload.message="no look" OR jsonPayload.message="brought down" OR jsonPayload.message="up" OR severity>=WARNING' |
		jq -r '.[] | .timestamp[11:23] + " " + ((.jsonPayload // {text: (.textPayload // .protoPayload.status.message // "")}) | del(.code) | tojson)' || true
	echo "== What went to devices, as Google counts it"
	ask -G "https://monitoring.googleapis.com/v3/projects/$PROJECT/timeSeries" \
		--data-urlencode 'filter=metric.type="serviceruntime.googleapis.com/api/response_sizes" AND resource.type="consumed_api" AND resource.labels.service="firestore.googleapis.com"' \
		--data-urlencode "interval.startTime=$SINCE" --data-urlencode "interval.endTime=$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
		--data-urlencode "aggregation.alignmentPeriod=3600s" --data-urlencode "aggregation.perSeriesAligner=ALIGN_DELTA" \
		--data-urlencode "aggregation.crossSeriesReducer=REDUCE_SUM" --data-urlencode "aggregation.groupByFields=resource.labels.method" |
		jq -r '.timeSeries[]? | .resource.labels.method + " " + ([.points[].value.distributionValue | ((.count // "0") | tonumber) * (.mean // 0)] | add | round | tostring)' || true
	echo "== It all goes"
	curl -s -o /dev/null -X POST -d "{\"key\": \"$COMMISSIONER\"}" "$WAKE_URL/end/$ROOM" || true
	gcloud run services delete "$SERVICE" --region="$REGION" || true
	# (Its queue stays: Google takes no new one by the same name for days.)
	gcloud storage rm --recursive "gs://$BUCKET" >/dev/null || true
	ask -X PATCH "$DOCUMENTS/game/app?updateMask.fieldPaths=${CALLED}Server" -H "Content-Type: application/json" -d '{"fields": {}}' >/dev/null || true
}
setup() {
	BBGM_LIMIT=$1 BBGM_PROJECT=$PROJECT BBGM_SPORT=$CALLED timeout 300 python3 public/multiplayer_setup.py "$SITE" "$REGION" https://bbgmcloud.vercel.app >/tmp/setup.txt 2>&1 || tail -5 /tmp/setup.txt
}
knock() { curl -s -o /dev/null -w '%{http_code}' -X POST "$WAKE_URL/wake/$ROOM"; }
resting() { ask "$DOCUMENTS/leagues/$ROOM/control/authority" | jq -r '.fields.server.mapValue.fields.resting.integerValue // "no"'; }
rules() { ask "https://firebaserules.googleapis.com/v1/$(ask "https://firebaserules.googleapis.com/v1/projects/$PROJECT/releases/cloud.firestore" | jq -r .rulesetName)" | jq -r '.source.files[0].content | split("\n")[0]'; }
shut() { gcloud storage cat "gs://$BUCKET/resting.json" 2>/dev/null || echo "not shut"; }
now() { echo "$(date -u +%T) door $(knock), devices told $(resting), $(shut)"; }
# Its own timer's call, which the shut door lets in.
check() {
	gcloud tasks create-http-task --queue="$QUEUE" --location="$REGION" --url="$WAKE_URL/check" --method=POST \
		--oidc-service-account-email="$RUNNER" --oidc-token-audience="$WAKE_URL" >/dev/null 2>&1
}

node build/trial/league.mjs /tmp/league.gz 40 | quiet
newRoom /tmp/league.gz off
trap cleanUp EXIT
node build/trial/robots.mjs "$ROOM" 1 1 1 | quiet
echo "== Within its limit"
now
node server/trial/download.ts "$ROOM" 5

echo "== A limit of a tenth of a cent"
setup 0.001
for TRY in $(seq 1 15); do
	curl -s -o /dev/null -X POST -d "{\"key\": \"$OWNER_KEY\"}" "$WAKE_URL/key"
	[ "$(shut)" = "not shut" ] || break
	sleep 40
done
now
for TRY in $(seq 1 12); do
	[ "$(knock)" != 403 ] || break
	sleep 15
done
now

echo "== The database costs too, says somebody"
RULES=$(rules)
shut | jq -c '.database = true' >/tmp/resting.json
gcloud storage cp /tmp/resting.json "gs://$BUCKET/resting.json" --quiet 2>/dev/null
sleep 45
check
for TRY in $(seq 1 12); do
	[ "$(rules)" = "$RULES" ] || break
	sleep 5
done
echo "The rules were \"$RULES\", and are \"$(rules)\""
now

echo "== A new allowance"
setup 5
for TRY in $(seq 1 20); do
	[ "$(resting)" != no ] || break
	sleep 10
done
now
echo "The rules are \"$(rules)\""
node build/trial/robots.mjs "$ROOM" 1 1 1 | quiet
node build/trial/check.mjs "$ROOM" /tmp/league.gz | quiet
