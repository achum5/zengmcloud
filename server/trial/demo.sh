#!/usr/bin/env bash
# (Branch only.) A league left over from a try goes.
set -uo pipefail
export CLOUDSDK_CORE_PROJECT=$PROJECT CLOUDSDK_CORE_DISABLE_PROMPTS=1
TOKEN=$(gcloud auth print-access-token)
ask() { curl -sS -H "Authorization: Bearer $TOKEN" -H "x-goog-user-project: $PROJECT" "$@"; }
DOCUMENTS="https://firestore.googleapis.com/v1/projects/$PROJECT/databases/(default)/documents"
rooms() { ask "$DOCUMENTS/leagues?pageSize=100&showMissing=true" | jq -r '.documents[]?.name | split("/")[-1]'; }
rooms >/tmp/rooms
while read -r CODE; do echo "::add-mask::$CODE"; done </tmp/rooms
grep '^eager-' /tmp/rooms | while read -r CODE; do
	for C in $(ask -X POST "$DOCUMENTS/leagues/$CODE:listCollectionIds" -H "Content-Type: application/json" -d '{}' | jq -r '.collectionIds[]?'); do
		ask "$DOCUMENTS/leagues/$CODE/$C?pageSize=300&mask.fieldPaths=none" | jq -r '.documents[]?.name' | while read -r DOC; do
			ask -X DELETE "https://firestore.googleapis.com/v1/$DOC" >/dev/null && echo "one of $C"
		done
	done
	ask -X DELETE "$DOCUMENTS/leagues/$CODE" >/dev/null
	gcloud storage rm -r "gs://$PROJECT-basketball/rooms/$CODE/" 2>&1 | tail -1 | cut -c1-20
done
echo "Left:"; rooms | sed 's/-.*//' | sort | uniq -c
