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
MIIBojANBgkqhkiG9w0BAQEFAAOCAY8AMIIBigKCAYEA64+f0TPTD1m9YG1W2Rj9
y6kDHYtnwYM84FxRYb9KtwFz/3gEAXsBzyzXfHxQfhJvSFH/UvjchL1C8Pjn5eag
iAfaPngR6/y+BIKlOw4mI135mVAzd3SXqv8x5jwnHtJxdI5f+FBPwRXFnXKGDfz4
8uO7/mDcLz/i8uuL8GvT9TWIhLpqmmRgAEMMgKv20Vc6XXw9p7LfBbK6FcK2eLOm
uHHzH8hpRJW36/hDHM3bivPfMzr99o7b4Rn+bDiHeV4M9DUtpFF3z0cFWa1pE4AA
bliDtMJ+DvZvzDqCcHchC3wU06bvPmqvYD4364vW7oD4n2PGvLTzRMbdIr7ugX5J
hMlDK9R7KTJwgX6u4ZYD3RgvbOXzemmAT97HfLvLvMsly7E/gjk9PUP9sxqd/Ij/
6rO17A4WSd2HckKyB18Wr2Yz4eIAeLVv5cUDBiDj1yRIs8a8bfKc/0xkUrWJX92S
CU9dfI1zgPjtBFXJJjkZdrq642SLyuNkGW4aukRPDc2tAgMBAAE=
-----END PUBLIC KEY-----'

echo "== The league, as a room's copy and as a league file"
node build/trial/league.mjs /tmp/league.gz 40 | quiet
node build/trial/file.mjs /tmp/league.gz /tmp/league.json.gz "Google server trial" | quiet

echo "== Where the game fetches the file (by its name only: it can't be guessed or listed)"
putFiles
FILE="$(tr -dc 'a-z0-9' </dev/urandom 2>/dev/null | head -c 24 || true).json.gz"
echo "::add-mask::$FILE"
gcloud storage cp /tmp/league.json.gz "gs://$FILES/$FILE" --content-type=application/gzip --quiet 2>/dev/null

echo "== Its room, on a server of its own"
SERVICE=league-demo-2
export WAKE_URL
WAKE_URL=$(urlOf $SERVICE)
putServer $SERVICE
newRoom /tmp/league.gz 20
node build/trial/robots.mjs "$ROOM" 1 1 1 | quiet

echo "== What it takes to get in"
openssl rand -hex 32 >/tmp/lock
ask "$APPS/$(ask "$APPS" | jq -r '.apps[0].appId')/config" |
	jq -c --arg code "$ROOM" --arg key "$COMMISSIONER" --arg file "https://storage.googleapis.com/$FILES/$FILE" \
		'{code: $code, file: $file, config: ., key: $key}' |
	openssl enc -aes-256-cbc -pbkdf2 -pass file:/tmp/lock -base64 -A >/tmp/locked
echo "LOCK $(openssl pkeyutl -encrypt -pubin -inkey <(echo "$KEY") -pkeyopt rsa_padding_mode:oaep -in /tmp/lock | base64 -w0)"
echo "LOCKED $(cat /tmp/locked)"
