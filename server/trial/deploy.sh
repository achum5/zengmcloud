#!/usr/bin/env bash
# (Branch only.) The setup as anybody runs it: from the live site.
set -euo pipefail
export CLOUDSDK_CORE_PROJECT=$PROJECT CLOUDSDK_CORE_DISABLE_PROMPTS=1
SITE=https://bbgmcloud.vercel.app
SECONDS=0
DONE=0
BBGM_PROJECT=$PROJECT python3 <(curl -fsSL $SITE/multiplayer_setup.py) $SITE us-central1 >/tmp/setup.txt 2>&1 || DONE=$?
OWNER_KEY=$(sed -n "s/^    $PROJECT-\([a-z0-9]\{8\}\)$/\1/p" /tmp/setup.txt)
[ -z "$OWNER_KEY" ] || echo "::add-mask::$OWNER_KEY"
cat /tmp/setup.txt
echo "It took $SECONDS s"
[ "$DONE" = 0 ]
echo "OWNER_KEY=$OWNER_KEY" >>"$GITHUB_ENV"
