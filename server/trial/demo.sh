#!/usr/bin/env bash
# The name of the trial's server, for starting leagues on it from the game
# itself. Run by .github/workflows/server-trial.yml after deploy.sh.
#
# It is written out locked (server/trial/demo.pub's other half opens it), as
# this repository's logs are public.
set -euo pipefail

cd "$(dirname "$0")/../.."
echo "LOCKED $(printf '%s' "$PROJECT-$OWNER_KEY" |
	openssl pkeyutl -encrypt -pubin -inkey server/trial/demo.pub -pkeyopt rsa_padding_mode:oaep | base64 -w0)"
