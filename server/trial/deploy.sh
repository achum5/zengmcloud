#!/usr/bin/env bash
# Sets the trial's Google project (setup.sh made it) up as the game has anybody
# set up theirs, with public/multiplayer_setup.py - but from this branch's
# build, put where anybody may fetch it. It can run again after any change. Run
# by .github/workflows/server-trial.yml.
#
# Needs PROJECT and NUMBER, gcloud signed in, and build/server built.
set -euo pipefail

cd "$(dirname "$0")/../.."
export CLOUDSDK_CORE_PROJECT=$PROJECT CLOUDSDK_CORE_DISABLE_PROMPTS=1

echo "== This branch's build of the server, where a deploy of the game would have it"
FILES="$PROJECT-files"
if ! gcloud storage buckets describe "gs://$FILES" >/dev/null 2>&1; then
	gcloud storage buckets create "gs://$FILES" --location=us-central1 --uniform-bucket-level-access
	# (By their names only: none can be listed.)
	gcloud storage buckets add-iam-policy-binding "gs://$FILES" --member=allUsers --role=roles/storage.legacyObjectReader >/dev/null
fi
SITE_FILES="gs://$FILES/site-$(tr -dc 'a-z0-9' </dev/urandom | head -c 12 || true)"
SITE="https://storage.googleapis.com/${SITE_FILES#gs://}"
gcloud storage cp --recursive build/server/site/gen build/server/site/league-server "$SITE_FILES/" --quiet 2>&1 | tail -1

echo "== The setup"
SECONDS=0
DONE=0
# (Nor is whose card it is anybody's business.)
CARD=$(gcloud billing projects describe "$PROJECT" --format="value(billingAccountName.basename())")
[ -z "$CARD" ] || echo "::add-mask::$CARD"
BBGM_PROJECT=$PROJECT BBGM_SPORT=${CALLED:-} python3 public/multiplayer_setup.py "$SITE" us-central1 https://bbgmcloud.vercel.app >/tmp/setup.txt 2>&1 || DONE=$?
# (This repository's logs are public, and the key is in the name it gives.)
OWNER_KEY=$(sed -n "s/^    $PROJECT-\([a-z0-9]\{8\}\)$/\1/p" /tmp/setup.txt)
[ -z "$OWNER_KEY" ] || echo "::add-mask::$OWNER_KEY"
cat /tmp/setup.txt
echo "It took $SECONDS s"
[ "$DONE" = 0 ]
{
	echo "OWNER_KEY=$OWNER_KEY"
	echo "SITE_FILES=$SITE_FILES"
	echo "SITE=$SITE"
} >>"$GITHUB_ENV"
