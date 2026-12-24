#!/usr/bin/env bash
# (Branch only.) What today's tests left goes: the three ended leagues' last
# documents, and the robots' league of 11:26.
set -uo pipefail
export CLOUDSDK_CORE_PROJECT=$PROJECT CLOUDSDK_CORE_DISABLE_PROMPTS=1
TOKEN=$(gcloud auth print-access-token)
ask() { curl -sS -H "Authorization: Bearer $TOKEN" -H "x-goog-user-project: $PROJECT" "$@"; }
ROOT="projects/$PROJECT/databases/(default)/documents"
DOCUMENTS="https://firestore.googleapis.com/v1/$ROOT"
list() { ask "$DOCUMENTS/leagues?pageSize=100&showMissing=true"; }
list >/tmp/all
jq -r '.documents[]?.name | split("/")[-1]' /tmp/all | while read -r CODE; do echo "::add-mask::$CODE"; done
jq -r '.documents[]? | (.name | split("/")[-1]) as $c
	| select(($c | test("^(quiet|upbeat|zesty)-")) or (($c | startswith("trial-")) and ((.createTime // "") | startswith("2026-12-24T11:26:")))) | $c' /tmp/all >/tmp/mine
echo "Mine: $(wc -l </tmp/mine)"
while read -r CODE; do
	for C in control orders members notifications changes; do
		while :; do
			NAMES=$(ask "$DOCUMENTS/leagues/$CODE/$C?pageSize=300&mask.fieldPaths=none" | jq -c '[.documents[]?.name | {delete: .}]')
			[ "$NAMES" = "[]" ] && break
			[ -z "$NAMES" ] && { echo "couldn't list"; break; }
			ask -X POST "$DOCUMENTS:commit" -H "Content-Type: application/json" -d "{\"writes\": $NAMES}" | jq -r 'if .error then "refused: \(.error.status)" else "\(.writeResults|length) gone" end' | tee /tmp/said
			grep -q refused /tmp/said && break
		done
	done
	ask -X DELETE "$DOCUMENTS/leagues/$CODE" >/dev/null
	gcloud storage rm -r "gs://$PROJECT-basketball/rooms/$CODE/" >/dev/null 2>&1 && echo "and its copies"
done </tmp/mine
echo "Left:"; list | jq -r '.documents[]?.name | split("/")[-1]' | sed 's/-.*//' | sort | uniq -c
gcloud run services list --format='value(metadata.name)'
