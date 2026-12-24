# What the tries share. (This repository's logs are public: a room's code never
# goes in them.)
#
# Needs PROJECT and NUMBER, gcloud signed in, build/server and build/trial, and
# what deploy.sh leaves (OWNER_KEY, SITE_FILES).

REGION=us-central1
CALLED=${CALLED:-basketball}
SERVICE=$CALLED-server
QUEUE=$CALLED-wakes
export CLOUDSDK_CORE_PROJECT=$PROJECT CLOUDSDK_CORE_DISABLE_PROMPTS=1
export BUCKET="$PROJECT-$CALLED" WAKE_URL="https://$SERVICE-$NUMBER.$REGION.run.app"
export GAME_DATA_DIR="$PWD/build/server/site/gen"
GOOGLE_TOKEN=$(gcloud auth print-access-token)
APPS="https://firebase.googleapis.com/v1beta1/projects/$PROJECT/webApps"
ask() { curl -sS --fail-with-body -H "Authorization: Bearer $GOOGLE_TOKEN" -H "x-goog-user-project: $PROJECT" "$@"; }
API_KEY=$(ask "$APPS/$(ask "$APPS" | jq -r '.apps[0].appId')/config" | jq -r .apiKey)
export GOOGLE_TOKEN API_KEY

quiet() { grep -v -e '^\[sync-debug\]' -e '^  ' -e '^}' || true; }
# newRoom COPY SCHEDULE: a league put online, as the game does it.
newRoom() {
	ROOM="trial-$(tr -dc 'a-z0-9' </dev/urandom | head -c 20 || true)"
	echo "::add-mask::$ROOM"
	export COMMISSIONER=$(openssl rand -hex 32)
	echo "::add-mask::$COMMISSIONER"
	node build/trial/room.mjs "$ROOM" "$1" "$2" | quiet
}
endOldLeagues() {
	echo "== Leagues of earlier tries end"
	DOCUMENTS="https://firestore.googleapis.com/v1/projects/$PROJECT/databases/(default)/documents"
	ask "$DOCUMENTS/leagues?pageSize=100&showMissing=true" | jq -r '.documents[]?.name | split("/")[-1]' | while read -r CODE; do
		echo "::add-mask::$CODE"
		[[ "$CODE" == trial-* ]] || continue
		ask -X DELETE "$DOCUMENTS/leagues/$CODE/control/host" >/dev/null
	done
}
# What the server wrote down since then.
said() {
	gcloud logging read "resource.type=cloud_run_revision AND resource.labels.service_name=$SERVICE AND timestamp>=\"$1\" AND ($2)" \
		--order=asc --limit=400 --format=json
}
