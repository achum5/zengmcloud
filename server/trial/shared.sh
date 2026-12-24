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

# One more copy of the server, for one league: putServer NAME [ANYTHING ELSE]
urlOf() { echo "https://$1-$NUMBER.$REGION.run.app"; }
putServer() {
	local NAME=$1 RUNNER="league-server@$PROJECT.iam.gserviceaccount.com"
	shift
	gcloud run deploy "$NAME" --region=$REGION --service-account="$RUNNER" \
		--image="$(gcloud run services describe league-server --region=$REGION --format="value(spec.template.spec.containers[0].image)")" \
		--allow-unauthenticated --min-instances=0 --max-instances=1 --concurrency=80 \
		--cpu=1 --memory=2Gi --timeout=1800 --quiet "$@" \
		--set-env-vars="GOOGLE_CLOUD_PROJECT=$PROJECT,COPIES_BUCKET=$BUCKET,QUEUE_LOCATION=$REGION,QUEUE_NAME=wakes,WAKE_URL=$(urlOf "$NAME"),SERVICE_ACCOUNT=$RUNNER" 2>&1 | tail -1
}
