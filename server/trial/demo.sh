#!/usr/bin/env bash
# (Branch only.) Only looks: what is in each room, without its name.
set -uo pipefail
export CLOUDSDK_CORE_PROJECT=$PROJECT CLOUDSDK_CORE_DISABLE_PROMPTS=1
TOKEN=$(gcloud auth print-access-token)
ask() { curl -sS -H "Authorization: Bearer $TOKEN" -H "x-goog-user-project: $PROJECT" "$@"; }
DOCUMENTS="https://firestore.googleapis.com/v1/projects/$PROJECT/databases/(default)/documents"
ask "$DOCUMENTS/leagues?pageSize=100&showMissing=true" >/tmp/all
jq -r '.documents[]?.name | split("/")[-1]' /tmp/all >/tmp/rooms
while read -r CODE; do echo "::add-mask::$CODE"; done </tmp/rooms
while read -r CODE; do
	echo "== ${CODE%%-*} itself: $(jq -r --arg c "/$CODE" '.documents[] | select(.name|endswith($c)) | .createTime // "gone"' /tmp/all)"
	for C in $(ask -X POST "$DOCUMENTS/leagues/$CODE:listCollectionIds" -H "Content-Type: application/json" -d '{}' | jq -r '.collectionIds[]?'); do
		ask "$DOCUMENTS/leagues/$CODE/$C?pageSize=300&mask.fieldPaths=none" | jq -r --arg c "$C" '"   \($c): \(.documents|length) docs, made \([.documents[].createTime]|min) to \([.documents[].createTime]|max), last written \([.documents[].updateTime]|max)"'
	done
done </tmp/rooms
echo "Copies:"; gcloud storage ls "gs://$PROJECT-basketball/rooms/" 2>&1 | sed -E 's#.*/rooms/([a-z]+)-.*#\1#' | sort | uniq -c
