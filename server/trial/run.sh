#!/usr/bin/env bash
# Two made-up leagues on Google, on one server: one that plays by itself, with
# 30 robot GMs making moves, and one a commissioner sims, while an update comes
# in. Then the second one ends. Run by .github/workflows/server-trial.yml after
# deploy.sh.
set -euo pipefail

cd "$(dirname "$0")/../.."
source server/trial/shared.sh

endOldLeagues
SINCE=$(date -u +%Y-%m-%dT%H:%M:%SZ)

echo "== A league 40 days in, with a day every minute, and 30 robot GMs at once"
node build/trial/league.mjs /tmp/league.gz 40 | quiet
newRoom /tmp/league.gz 1
FIRST=$ROOM
node build/trial/robots.mjs "$FIRST" 1 1 1 | quiet
sleep 60
node build/trial/robots.mjs "$FIRST" 30 3 60 | quiet

echo "== And one with a commissioner"
# (An update is there from now on: the same build with one more line.)
{ cat build/server/server.mjs && echo "// (Newer.)"; } >/tmp/newer.mjs
NEWER=$(sha256sum /tmp/newer.mjs | cut -d' ' -f1)
gzip -c /tmp/newer.mjs >"/tmp/$NEWER.mjs.gz"
jq -c --arg id "$NEWER" '.id = $id' build/server/site/league-server/latest.json >/tmp/latest.json
gcloud storage cp "/tmp/$NEWER.mjs.gz" /tmp/latest.json "$SITE_FILES/league-server/" --quiet 2>&1 | tail -1
newRoom /tmp/league.gz off
node build/trial/commissioner.mjs "$ROOM" | quiet
echo "== Somebody tries to break into it, and to cheat in it"
node build/trial/attack.mjs "$ROOM" | quiet
node build/trial/check.mjs "$ROOM" /tmp/league.gz | quiet
node build/trial/check.mjs "$FIRST" /tmp/league.gz | quiet
echo "The server's build: $(gcloud storage cat "gs://$BUCKET/builds/$SERVICE.json")"
echo "The update:         $NEWER"

echo "== Its saves, to somebody without the owner's account"
SAVE=$(gcloud storage ls "gs://$BUCKET/saves/$ROOM/" | head -1)
for METHOD in GET DELETE; do
	echo "$METHOD: $(curl -s -o /dev/null -w '%{http_code}' -X "$METHOD" "https://storage.googleapis.com/${SAVE#gs://}")"
done

echo "== The second one ends"
LEAGUE="https://firestore.googleapis.com/v1/projects/$PROJECT/databases/(default)/documents/leagues/$ROOM"
left() {
	echo "$(ask "$LEAGUE/control?pageSize=300" | jq '.documents | length') documents, $(gcloud storage ls "gs://$BUCKET/rooms/$ROOM/" 2>/dev/null | wc -l) copies"
}
end() { curl -s -o /dev/null -w '%{http_code}' -X POST -d "{\"key\": \"$1\"}" "$WAKE_URL/end/$ROOM"; }
echo "Before: $(left). For a stranger: $(end nobody). For its commissioner: $(end "$COMMISSIONER"). After: $(left), $(gcloud storage ls "gs://$BUCKET/saves/$ROOM/" | wc -l) files of saves"

echo "== What the server says it did"
sleep 15
said "$SINCE" 'jsonPayload.message="update" OR jsonPayload.message="no update" OR jsonPayload.message="up" OR jsonPayload.message="rules" OR jsonPayload.message="door" OR jsonPayload.message="end" OR jsonPayload.message="sim" OR jsonPayload.message="wake" OR severity>=WARNING' |
	jq -r '.[] | .timestamp[11:23] + " " + ((.jsonPayload // {text: (.textPayload // .protoPayload.status.message // "")}) | del(.code) | tojson)'
