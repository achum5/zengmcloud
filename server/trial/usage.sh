#!/usr/bin/env bash
# What the server has used since a time, as Google counts it (it counts a few
# minutes behind). Run by .github/workflows/server-trial.yml after run.sh.
#
# usage.sh SINCE   (needs PROJECT, and gcloud signed in)
set -euo pipefail

SINCE=$1
NOW=$(date -u +%Y-%m-%dT%H:%M:%SZ)
TOKEN=$(gcloud auth print-access-token)
SECONDS_AGO=$(($(date -d "$NOW" +%s) - $(date -d "$SINCE" +%s) + 60))

# What one of Google's counters added up to.
total() {
	curl -sS -G -H "Authorization: Bearer $TOKEN" "https://monitoring.googleapis.com/v3/projects/$PROJECT/timeSeries" \
		--data-urlencode "filter=metric.type=\"$1\"" \
		--data-urlencode "interval.startTime=$SINCE" --data-urlencode "interval.endTime=$NOW" \
		--data-urlencode "aggregation.alignmentPeriod=${SECONDS_AGO}s" \
		--data-urlencode "aggregation.perSeriesAligner=ALIGN_$2" \
		--data-urlencode "aggregation.crossSeriesReducer=REDUCE_$3" |
		jq -r 'if .error then .error.message else ([.timeSeries[]?.points[].value | (.doubleValue // (.int64Value | tonumber?) // 0)] | add // 0) end'
}

echo "Since $SINCE"
echo "Paid seconds:        $(total run.googleapis.com/container/billable_instance_time DELTA SUM)"
echo "Requests:            $(total run.googleapis.com/request_count DELTA SUM)"
echo "Most memory (share): $(total run.googleapis.com/container/memory/utilizations PERCENTILE_99 MAX)"
echo "Start, half (ms):    $(total run.googleapis.com/container/startup_latencies PERCENTILE_50 MAX)"
echo "Start, slowest (ms): $(total run.googleapis.com/container/startup_latencies PERCENTILE_99 MAX)"
echo "Database reads:      $(total firestore.googleapis.com/document/read_count DELTA SUM)"
echo "Database writes:     $(total firestore.googleapis.com/document/write_count DELTA SUM)"
echo "Timer calls:         $(total cloudtasks.googleapis.com/queue/task_attempt_count DELTA SUM)"
