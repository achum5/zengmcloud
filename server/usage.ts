// What the project has used, as Google counts it (Cloud Monitoring, a few
// minutes behind): the same numbers its bills are made from.

import { call } from "./googleCalls.ts";
import type { Use } from "./spending.ts";

const API = "https://monitoring.googleapis.com";
const HOUR_MS = 60 * 60_000;
const MINUTE_MS = 60_000;
const FIRESTORE = "firestore.googleapis.com";

const COUNTS: Record<
	Exclude<keyof Use, "at" | "ms">,
	{ metric: string; only?: string; held?: true }
> = {
	seconds: { metric: "run.googleapis.com/container/billable_instance_time" },
	calls: { metric: "run.googleapis.com/request_count" },
	reads: { metric: `${FIRESTORE}/document/read_ops_count` },
	writes: { metric: `${FIRESTORE}/document/write_ops_count` },
	deletes: { metric: `${FIRESTORE}/document/delete_ops_count` },
	// (What went to devices, and to the server, which is free.)
	sentBytes: {
		metric: "serviceruntime.googleapis.com/api/response_sizes",
		only: `resource.type="consumed_api" AND resource.labels.service="${FIRESTORE}"`,
	},
	heldBytes: {
		metric: `${FIRESTORE}/storage/data_and_index_storage_bytes`,
		held: true,
	},
	fileBytes: {
		metric: "storage.googleapis.com/storage/v2/total_bytes",
		held: true,
	},
};

const numberIn = ({ value }: any): number =>
	value.distributionValue
		? Number(value.distributionValue.count ?? 0) *
			(value.distributionValue.mean ?? 0)
		: Number(value.doubleValue ?? value.int64Value ?? 0);

// Up to now, the oldest first: by the hour, or by the minute at first. (Nothing
// from before it began to count is in it.)
export const readUsage = async (
	project: string,
	from: number,
	now: number,
	ask: (path: string) => Promise<any> = async (path) =>
		(await call(API, false, path)).json(),
): Promise<Use[]> => {
	const ms = now - from < 24 * HOUR_MS ? MINUTE_MS : HOUR_MS;
	const length = Math.max(1, Math.floor((now - from) / ms));
	const uses: Use[] = Array.from({ length }, (_, i) => ({
		at: now - (length - 1 - i) * ms,
		ms,
		seconds: 0,
		calls: 0,
		reads: 0,
		writes: 0,
		deletes: 0,
		sentBytes: 0,
		heldBytes: 0,
		fileBytes: 0,
	}));
	await Promise.all(
		Object.entries(COUNTS).map(async ([key, { metric, only, held }]) => {
			const query = new URLSearchParams({
				filter: [`metric.type="${metric}"`, ...(only ? [only] : [])].join(
					" AND ",
				),
				"interval.startTime": new Date(now - length * ms).toISOString(),
				"interval.endTime": new Date(now).toISOString(),
				"aggregation.alignmentPeriod": `${ms / 1000}s`,
				"aggregation.perSeriesAligner": held ? "ALIGN_MEAN" : "ALIGN_DELTA",
				"aggregation.crossSeriesReducer": "REDUCE_SUM",
			});
			const { timeSeries = [] } = await ask(
				`/v3/projects/${project}/timeSeries?${query}`,
			);
			for (const { points } of timeSeries) {
				for (const point of points) {
					const ago = Math.round(
						(now - Date.parse(point.interval.endTime)) / ms,
					);
					const use = uses[length - 1 - ago];
					if (use) {
						use[key as keyof Use] += numberIn(point);
					}
				}
			}
		}),
	);
	return uses;
};
