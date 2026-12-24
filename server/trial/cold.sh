#!/usr/bin/env bash
# How long a server that Google has put to sleep takes to answer (about 45
# minutes, nearly all of it waiting: Google does that after some 15 quiet
# minutes). Four copies of the server, each with a made-up league of its own:
# two are woken by the timer for the next day, two by a GM's move; one of each
# has the faster start Google offers. Run by .github/workflows/server-trial.yml
# after deploy.sh.
set -euo pipefail

cd "$(dirname "$0")/../.."
source server/trial/shared.sh

WHO=(timer timer-boost move move-boost)
declare -A ROOMS

echo "== Four servers, each with a league 40 days in"
node build/trial/league.mjs /tmp/league.gz 40 | quiet
for NAME in "${WHO[@]}"; do
	BOOST=--no-cpu-boost
	[[ $NAME == *-boost ]] && BOOST=--cpu-boost
	putServer "cold-$NAME" $BOOST &
done
wait
trap 'for NAME in "${WHO[@]}"; do gcloud run services delete "cold-$NAME" --region=$REGION; done' EXIT
for NAME in "${WHO[@]}"; do
	SCHEDULE=off
	[[ $NAME == timer* ]] && SCHEDULE=every:20
	newRoom /tmp/league.gz $SCHEDULE
	ROOMS[$NAME]=$ROOM
done
SINCE=$(date -u +%Y-%m-%dT%H:%M:%SZ)

one() {
	GOOGLE_TOKEN=$(gcloud auth print-access-token)
	export GOOGLE_TOKEN
	for NAME in "$@"; do
		echo "$NAME $(WAKE_URL=$(urlOf "cold-$NAME") node build/trial/robots.mjs "${ROOMS[$NAME]}" 1 1 1 | quiet)" &
	done
	wait
}
echo "== A first move for each, awake"
one "${WHO[@]}"
for ROUND in 1 2; do
	sleep 1200
	echo "== After 20 quiet minutes, $ROUND"
	one move move-boost
done

echo "== What the servers say they did"
sleep 20
for NAME in "${WHO[@]}"; do
	echo "-- $NAME"
	SERVICE="cold-$NAME"
	said "$SINCE" 'jsonPayload.message="up" OR jsonPayload.message="sim" OR jsonPayload.message="wake" OR textPayload:"Starting new instance" OR severity>=WARNING' |
		jq -r '.[] | .timestamp[11:23] + " " + ((.jsonPayload // {text: (.textPayload // .protoPayload.status.message // "")}) | del(.code) | tojson)'
done
