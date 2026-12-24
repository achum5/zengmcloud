#!/usr/bin/env bash
# Puts the server on the trial's Google project (setup.sh made it), with all it
# needs around it. What is there already is left as it is, so it can run again
# after any change. Run by .github/workflows/server-trial.yml.
#
# Needs PROJECT and NUMBER, gcloud signed in, and build/server built.
set -euo pipefail

REGION=us-central1
SERVICE=league-server
URL="https://$SERVICE-$NUMBER.$REGION.run.app"
RUNNER="league-server@$PROJECT.iam.gserviceaccount.com"
BUCKET="$PROJECT-copies"
IMAGE="$REGION-docker.pkg.dev/$PROJECT/server/league-server:$(git rev-parse --short HEAD)"
export CLOUDSDK_CORE_PROJECT=$PROJECT CLOUDSDK_CORE_DISABLE_PROMPTS=1

there() { "$@" >/dev/null 2>&1; }
api() {
	curl -sS --fail-with-body -H "Authorization: Bearer $(gcloud auth print-access-token)" \
		-H "x-goog-user-project: $PROJECT" -H "Content-Type: application/json" "$@"
}

echo "== The database"
there gcloud firestore databases describe --database="(default)" ||
	gcloud firestore databases create --database="(default)" --location=$REGION --type=firestore-native
# Old versions and answered moves clear themselves away.
for GROUP in control orders; do
	gcloud firestore fields ttls update ttlAt --collection-group=$GROUP --enable-ttl --async >/dev/null
done

echo "== Its rules"
node server/trial/rules.ts "${RUNNER_TEMP:-/tmp}/trial.rules"
RULES="https://firebaserules.googleapis.com/v1/projects/$PROJECT"
RULESET=$(jq -n --rawfile rules "${RUNNER_TEMP:-/tmp}/trial.rules" \
	'{source: {files: [{name: "firestore.rules", content: $rules}]}}' | api "$RULES/rulesets" -d @- | jq -r .name)
RELEASE=$(jq -n --arg name "projects/$PROJECT/releases/cloud.firestore" --arg ruleset "$RULESET" '{name: $name, rulesetName: $ruleset}')
if there api "$RULES/releases/cloud.firestore"; then
	api -X PATCH "$RULES/releases/cloud.firestore" -d "{\"release\": $RELEASE}" >/dev/null
else
	api "$RULES/releases" -d "$RELEASE" >/dev/null
fi

echo "== Signing in, as the game's devices do"
AUTH="https://identitytoolkit.googleapis.com"
there api "$AUTH/admin/v2/projects/$PROJECT/config" ||
	api -X POST "$AUTH/v2/projects/$PROJECT/identityPlatform:initializeAuth" -d '{}' >/dev/null
api -X PATCH "$AUTH/admin/v2/projects/$PROJECT/config?updateMask=signIn.anonymous.enabled" \
	-d '{"signIn": {"anonymous": {"enabled": true}}}' >/dev/null
APPS="https://firebase.googleapis.com/v1beta1/projects/$PROJECT/webApps"
if [ "$(api "$APPS" | jq '.apps | length')" = 0 ]; then
	api "$APPS" -d '{"displayName": "BBGM room trial"}' >/dev/null
	for _ in $(seq 12); do
		sleep 5
		[ "$(api "$APPS" | jq '.apps | length')" = 0 ] || break
	done
fi

echo "== Where full copies of a league are kept"
there gcloud storage buckets describe "gs://$BUCKET" ||
	gcloud storage buckets create "gs://$BUCKET" --location=$REGION --uniform-bucket-level-access --public-access-prevention

echo "== The timer"
there gcloud tasks queues describe wakes --location=$REGION ||
	gcloud tasks queues create wakes --location=$REGION --max-attempts=-1 --min-backoff=1s --max-backoff=300s

echo "== Who the server is, and what it may do: these three things"
if ! there gcloud iam service-accounts describe "$RUNNER"; then
	gcloud iam service-accounts create league-server --display-name="The league's server"
	sleep 10
fi
gcloud projects add-iam-policy-binding "$PROJECT" --member="serviceAccount:$RUNNER" --role=roles/datastore.user --condition=None >/dev/null
gcloud projects add-iam-policy-binding "$PROJECT" --member="serviceAccount:$RUNNER" --role=roles/cloudtasks.enqueuer --condition=None >/dev/null
gcloud storage buckets add-iam-policy-binding "gs://$BUCKET" --member="serviceAccount:$RUNNER" --role=roles/storage.objectAdmin >/dev/null
# (Its own wake-ups come signed as itself.)
gcloud iam service-accounts add-iam-policy-binding "$RUNNER" --member="serviceAccount:$RUNNER" --role=roles/iam.serviceAccountUser >/dev/null

echo "== The server"
there gcloud artifacts repositories describe server --location=$REGION ||
	gcloud artifacts repositories create server --location=$REGION --repository-format=docker
gcloud auth print-access-token | docker login -u oauth2accesstoken --password-stdin "https://$REGION-docker.pkg.dev" >/dev/null 2>&1
docker build -q -t "$IMAGE" build/server
docker push -q "$IMAGE"
# (Never more than one, so that nothing gone wrong can run up a bill. Open to
# the web: it checks who calls by itself, callers.ts.)
gcloud run deploy $SERVICE --image="$IMAGE" --region=$REGION --service-account="$RUNNER" \
	--allow-unauthenticated --min-instances=0 --max-instances=1 --concurrency=80 \
	--cpu=1 --cpu-boost --memory=2Gi --timeout=1800 --quiet \
	--set-env-vars="GOOGLE_CLOUD_PROJECT=$PROJECT,COPIES_BUCKET=$BUCKET,QUEUE_LOCATION=$REGION,QUEUE_NAME=wakes,WAKE_URL=$URL,SERVICE_ACCOUNT=$RUNNER"
