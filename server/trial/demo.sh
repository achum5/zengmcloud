#!/usr/bin/env bash
# (Branch only.) The league there is to open in the game gets the server as it
# is made now, and the servers of tries before go.
set -euo pipefail
export CLOUDSDK_CORE_PROJECT=$PROJECT CLOUDSDK_CORE_DISABLE_PROMPTS=1
R=us-central1
SITE=https://bbgmcloud.vercel.app
ask() { curl -sS --fail-with-body -H "Authorization: Bearer $(gcloud auth print-access-token)" -H "x-goog-user-project: $PROJECT" "$@"; }
DOCUMENTS="https://firestore.googleapis.com/v1/projects/$PROJECT/databases/(default)/documents"

echo "== The new setup's server"
for KEY in "$OWNER_KEY" nobody; do
	curl -s -o /dev/null -w '%{http_code}\n' -X POST -d "{\"key\": \"$KEY\"}" "https://basketball-server-$NUMBER.$R.run.app/key"
done
gcloud storage cat "gs://$PROJECT-basketball/builds/basketball-server.json"; echo
curl -fsSL $SITE/league-server/latest.json; echo

echo "== Rooms, and whose they are"
ask "$DOCUMENTS/leagues?pageSize=100&showMissing=true" | jq -r '.documents[]?.name | split("/")[-1]' >/tmp/rooms
while read -r CODE; do
	echo "::add-mask::$CODE"
	HOST=$(ask "$DOCUMENTS/leagues/$CODE/control/host" 2>/dev/null || true)
	echo "${CODE%%-*}: $(echo "$HOST" | grep -o 'https://[a-z0-9-]*\.us-central1\.run\.app' | sort -u | tr '\n' ' ')"
	echo "$HOST" | grep -o 'https://[a-z0-9-]*\.us-central1\.run\.app' >>/tmp/used || true
done </tmp/rooms
touch /tmp/used

echo "== Servers"
gcloud run services list --region=$R --format="value(metadata.name)" | while read -r NAME; do
	if grep -q "https://$NAME-$NUMBER\." /tmp/used || [ "$NAME" = basketball-server ]; then
		echo "$NAME stays"
	else
		case "$NAME" in
		cold-* | league-server | league-commissioner | league-demo) gcloud run services delete "$NAME" --region=$R 2>&1 | tail -1 ;;
		*) echo "$NAME: nobody's" ;;
		esac
	fi
done

echo "== The one to open in the game"
NAME=league-demo-2
API="https://run.googleapis.com/v2/projects/$PROJECT/locations/$R/services/$NAME"
curl -fsSL $SITE/league-server/start.mjs >/tmp/start.mjs
ask "$API" | jq --rawfile code /tmp/start.mjs --arg key "$OWNER_KEY" --arg site "$SITE" '
	{template: (.template | del(.revision) | .containers[0] |= (
		.image = "docker.io/library/node:24-slim" | .command = ["node"]
		| .args = ["--max-old-space-size=3072", "--input-type=module", "-e", $code]
		| .resources.limits.memory = "4Gi"
		| .env = ([.env[] | select(.name != "GAME_SITE" and .name != "OWNER_KEY" and .name != "GAME_DATA_DIR")]
			+ [{name: "GAME_SITE", value: $site}, {name: "OWNER_KEY", value: $key}])))}' >/tmp/body.json
gcloud storage rm "gs://$PROJECT-copies/builds/$NAME.json" 2>&1 | tail -1 || true
SINCE=$(date -u +%Y-%m-%dT%H:%M:%SZ)
OPERATION=$(ask -X PATCH -H "Content-Type: application/json" "$API" -d @/tmp/body.json | jq -r .name)
for _ in $(seq 40); do
	STATE=$(ask "https://run.googleapis.com/v2/$OPERATION")
	[ "$(echo "$STATE" | jq -r .done)" != true ] || break
	sleep 3
done
echo "$STATE" | jq -c '{done, error}'
ROOM=$(grep '^demo-' /tmp/rooms | head -1)
RUNNER="league-server@$PROJECT.iam.gserviceaccount.com"
gcloud tasks create-http-task --queue=wakes --location=$R --url="https://$NAME-$NUMBER.$R.run.app/wake/$ROOM" --method=POST \
	--oidc-service-account-email="$RUNNER" --oidc-token-audience="https://$NAME-$NUMBER.$R.run.app" >/dev/null 2>&1 && echo "Woken"
sleep 25
gcloud logging read "resource.type=cloud_run_revision AND resource.labels.service_name=$NAME AND timestamp>=\"$SINCE\"" --order=asc --limit=40 --format=json |
	jq -r '.[] | .timestamp[11:23] + " " + ((.jsonPayload // {text: (.textPayload // .protoPayload.status.message // "")}) | del(.code) | tojson)' | cut -c1-400
gcloud storage cat "gs://$PROJECT-copies/builds/$NAME.json"; echo
