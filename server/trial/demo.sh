#!/usr/bin/env bash
# (Branch only.) What is left in the trial's rooms, and which servers they name.
set -uo pipefail
export CLOUDSDK_CORE_PROJECT=$PROJECT CLOUDSDK_CORE_DISABLE_PROMPTS=1
TOKEN=$(gcloud auth print-access-token)
ask() { curl -sS -H "Authorization: Bearer $TOKEN" -H "x-goog-user-project: $PROJECT" "$@"; }
DOCUMENTS="https://firestore.googleapis.com/v1/projects/$PROJECT/databases/(default)/documents"
ask "$DOCUMENTS/leagues?pageSize=100&showMissing=true" | jq -r '.documents[]?.name | split("/")[-1]' >/tmp/rooms
while read -r CODE; do echo "::add-mask::$CODE"; done </tmp/rooms
while read -r CODE; do
	echo "${CODE%%-*}, room $(ask "$DOCUMENTS/leagues/$CODE" | jq -r 'if .error then "gone" else "there, made " + .createTime end')"
	for C in $(ask -X POST "$DOCUMENTS/leagues/$CODE:listCollectionIds" -d '{}' | jq -r '.collectionIds[]?'); do
		ask "$DOCUMENTS/leagues/$CODE/$C?pageSize=300" | jq -r --arg c "$C" '"   " + $c + ": " + ([.documents[]? | .name | split("/")[-1] | .[0:10]] | "\(length) " + (.[0:14] | join(" "))) + " last " + ([.documents[]?.updateTime] | max // "")'
		ask "$DOCUMENTS/leagues/$CODE/$C?pageSize=300" | grep -oE 'https:[^" ]*run\.app' | sort | uniq -c
	done
done </tmp/rooms
gcloud run services list --region=us-central1 --format="value(metadata.name)"
gcloud logging read 'resource.type=cloud_run_revision AND httpRequest.requestUrl!="" AND timestamp>="2026-12-24T02:00:00Z"' --limit=3000 --format='value(resource.labels.service_name,timestamp.date("%H"),httpRequest.status)' | sort | uniq -c
