# What run.sh and cold.sh share. (This repository's logs are public: a room's
# code never goes in them.)
#
# Needs PROJECT and NUMBER, gcloud signed in, and build/server and build/trial.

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

