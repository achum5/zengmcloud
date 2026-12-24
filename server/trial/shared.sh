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
	export COMMISSIONER=$(openssl rand -hex 32)
	echo "::add-mask::$COMMISSIONER"
	node build/trial/room.mjs "$ROOM" "$1" "$2"
}
# What the server wrote down since then.
said() {
	gcloud logging read "resource.type=cloud_run_revision AND resource.labels.service_name=$SERVICE AND timestamp>=\"$1\" AND ($2)" \
		--order=asc --limit=400 --format=json
}

# One more copy of the server, for one league: putServer NAME [ANYTHING ELSE].
# SITE: where it takes its updates from, when not the game's own site.
urlOf() { echo "https://$1-$NUMBER.$REGION.run.app"; }
putServer() {
	local NAME=$1 RUNNER="league-server@$PROJECT.iam.gserviceaccount.com"
	shift
	gcloud run deploy "$NAME" --region=$REGION --service-account="$RUNNER" \
		--image="$(gcloud run services describe league-server --region=$REGION --format="value(spec.template.spec.containers[0].image)")" \
		--allow-unauthenticated --min-instances=0 --max-instances=1 --concurrency=80 \
		--cpu=1 --cpu-boost --memory=2Gi --timeout=1800 --quiet "$@" \
		--set-env-vars="GOOGLE_CLOUD_PROJECT=$PROJECT,COPIES_BUCKET=$BUCKET,QUEUE_LOCATION=$REGION,QUEUE_NAME=wakes,WAKE_URL=$(urlOf "$NAME"),SERVICE_ACCOUNT=$RUNNER${SITE:+,GAME_SITE=$SITE}" 2>&1 | tail -1
	# (Google turns everybody away from one just made for its first minute.)
	for _ in $(seq 60); do
		[ "$(curl -s -o /dev/null -w '%{http_code}' -X OPTIONS "$(urlOf "$NAME")/wake/up")" = 204 ] && return
		sleep 3
	done
	echo "$NAME doesn't answer"
	return 1
}

# Where files anybody may fetch are, by their names only: none can be listed.
export FILES="$PROJECT-files"
putFiles() {
	if ! gcloud storage buckets describe "gs://$FILES" >/dev/null 2>&1; then
		gcloud storage buckets create "gs://$FILES" --location=$REGION --uniform-bucket-level-access
		gcloud storage buckets add-iam-policy-binding "gs://$FILES" --member=allUsers --role=roles/storage.legacyObjectReader >/dev/null
	fi
	echo '[{"origin": ["*"], "method": ["GET", "HEAD"], "responseHeader": ["Content-Type", "Content-Length"], "maxAgeSeconds": 3600}]' >/tmp/cors.json
	gcloud storage buckets update "gs://$FILES" --cors-file=/tmp/cors.json
}
