#!/usr/bin/env bash
# A made-up league to open in the game itself: a league file, and a room for it
# where a server of its own plays a day every 20 minutes. Run by
# .github/workflows/server-trial.yml after deploy.sh.
#
# What it takes to get in is written out locked (KEY opens it), as this
# repository's logs are public.
set -euo pipefail

cd "$(dirname "$0")/../.."
source server/trial/shared.sh

KEY='-----BEGIN PUBLIC KEY-----
MIIBojANBgkqhkiG9w0BAQEFAAOCAY8AMIIBigKCAYEAzSFiOqYL7MA0wVGKTewW
1g83Lo99CNeffyj8Ltsx1SBlZRMPj2IlfHLm1fAufQ1nk9APDjuCtDSUC2FAMu44
dxWMicUXj9LYi0qsrRsCVxIo0vkFIjcIMETxbDnBLQYqCmGpDR6Jtxzg1iXIaP/e
M4c9o4l9XzpCzRP6CigilH9L/JYUoxkld2CX5oJeTsRzjgi3vyPQer5KHlaXRA+L
XaZDgzblFWeBgsqz7tPJP0rxoQdwLsZHUZs6tVzzXjc6h7n7ufXaitpdSNfSV939
gm454ozRLhr/rmEMhLwgREElck9K+eVVm5ToI4Cs9omW7ufTK8tBBJ+z9xynUneX
zz9z+yCu+yfOYG34IlqVLU7uShqyqCMTp6tz7NpQnnGN8yhmuaRfYDqfmpUz4cqR
GrOxGJ1psT6/QTNUNKBlsFnz9+RFtT4EvO9awNSDB1k/iXfH9pmksYzmDi7zM4sq
x1VEdhcqKyVA9elJpL1I8RtB65Jm7sIHsB2cDpJ5o0yhAgMBAAE=
-----END PUBLIC KEY-----'
FILES="gs://$PROJECT-files"

echo "== The league, as a room's copy and as a league file"
node build/trial/league.mjs /tmp/league.gz 40 | quiet
node build/trial/file.mjs /tmp/league.gz /tmp/league.json.gz "Google server trial" | quiet

echo "== Where the game fetches the file (by its name only: it can't be guessed or listed)"
if ! gcloud storage buckets describe "$FILES" >/dev/null 2>&1; then
	gcloud storage buckets create "$FILES" --location=$REGION --uniform-bucket-level-access
	gcloud storage buckets add-iam-policy-binding "$FILES" --member=allUsers --role=roles/storage.legacyObjectReader >/dev/null
fi
echo '[{"origin": ["*"], "method": ["GET", "HEAD"], "responseHeader": ["Content-Type", "Content-Length"], "maxAgeSeconds": 3600}]' >/tmp/cors.json
gcloud storage buckets update "$FILES" --cors-file=/tmp/cors.json
FILE="$(tr -dc 'a-z0-9' </dev/urandom 2>/dev/null | head -c 24 || true).json.gz"
echo "::add-mask::$FILE"
gcloud storage cp /tmp/league.json.gz "$FILES/$FILE" --content-type=application/gzip --quiet 2>/dev/null

echo "== Its room, on a server of its own"
SERVICE=league-demo
export WAKE_URL
WAKE_URL=$(urlOf $SERVICE)
putServer $SERVICE --cpu-boost
newRoom /tmp/league.gz 20
node build/trial/robots.mjs "$ROOM" 1 1 1 | quiet

echo "== What it takes to get in"
openssl rand -hex 32 >/tmp/lock
ask "$APPS/$(ask "$APPS" | jq -r '.apps[0].appId')/config" |
	jq -c --arg code "$ROOM" --arg file "https://storage.googleapis.com/$PROJECT-files/$FILE" '{code: $code, file: $file, config: .}' |
	openssl enc -aes-256-cbc -pbkdf2 -pass file:/tmp/lock -base64 -A >/tmp/locked
echo "LOCK $(openssl pkeyutl -encrypt -pubin -inkey <(echo "$KEY") -pkeyopt rsa_padding_mode:oaep -in /tmp/lock | base64 -w0)"
echo "LOCKED $(cat /tmp/locked)"
