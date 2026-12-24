import { assert, test } from "vitest";
import {
	billOf,
	monthStart,
	spendingOf,
	WINDOW_MS,
	type Use,
} from "./spending.ts";
import { readUsage } from "./usage.ts";

// WHAT THE SERVER MAY COST: whatever is used, no month over the limit.

const HOUR_MS = 60 * 60_000;
const START = Date.parse("2026-12-01T08:00:00Z");
const LIMIT = 5;
const WHERE = { limit: LIMIT, place: "us-central1" };
// (Of a server up all hour, by Google's list.)
const HOUR_UP = 3600 * (0.000024 + 4 * 0.0000025);

const hour = (i: number, used: Partial<Use> = {}): Use => ({
	at: START + (i + 1) * HOUR_MS,
	ms: HOUR_MS,
	seconds: 0,
	calls: 0,
	reads: 0,
	writes: 0,
	deletes: 0,
	sentBytes: 0,
	putBytes: 0,
	goneBytes: 0,
	heldBytes: 0,
	fileBytes: 0,
	...used,
});
const spend = (hours: Use[], where = WHERE) =>
	spendingOf(hours, { ...where, now: hours.at(-1)!.at });

// Months of somebody using all they can whenever it's open, as the keeper
// opens and shuts it. What each hour cost.
const worst = (used: Partial<Use>, cost: number, days = 100) => {
	const hours: Use[] = [];
	const costs: number[] = [];
	let shut = false;
	for (let i = 0; i < days * 24; i++) {
		hours.push(hour(i, shut ? {} : used));
		costs.push(shut ? 0 : cost);
		const now = hours.at(-1)!.at;
		const { left, backAt } = spend(
			hours.filter(({ at }) => at > now - WINDOW_MS),
		);
		shut = left <= 0 || (shut && now < backAt);
	}
	const month = WINDOW_MS / HOUR_MS;
	let most = 0;
	for (let i = 0; i + month <= costs.length; i++) {
		most = Math.max(
			most,
			costs.slice(i, i + month).reduce((sum, n) => sum + n, 0),
		);
	}
	return { most, costs };
};

test("a server that never stops costs no more than the limit in any month", () => {
	const { most, costs } = worst({ seconds: 3600 }, HOUR_UP);
	// (An hour is as fine as this goes.)
	assert.isAtMost(most, LIMIT + HOUR_UP);
	assert.isAbove(most, LIMIT * 0.8);
	// It's shut the first day, and back about a day later each time.
	assert.isBelow(costs.indexOf(0), 12);
	const shutFor = costs
		.map((cost) => (cost === 0 ? "-" : "x"))
		.join("")
		.split(/x+/);
	assert.isAtMost(Math.max(...shutFor.map(({ length }) => length)), 30);
});

test("a league's ordinary day is nowhere near it", () => {
	const hours = Array.from({ length: 24 * 31 }, (_, i) =>
		// Twenty minutes a day, and thirty phones.
		hour(i, { seconds: 50, calls: 100, reads: 1500, writes: 300 }),
	);
	const { left, database } = spend(hours);
	assert.isAbove(left, 0.9);
	assert.isFalse(database);
});

test("the database counts too, past what is free each day", () => {
	assert.closeTo(spend([hour(0, { reads: 50_000 })]).left, 1, 1e-9);
	const { left, database } = spend([hour(0, { reads: 2_050_000 })]);
	assert.closeTo(left, 1 - 0.6, 1e-9);
	assert(database);
	// (Google's day starts anew at midnight on the Pacific.)
	const days = [hour(23, { reads: 50_000 }), hour(24, { reads: 50_000 })];
	assert.closeTo(spend(days).left, 1, 1e-9);
	const day = [hour(22, { reads: 50_000 }), hour(23, { reads: 50_000 })];
	assert.isBelow(spend(day).left, 1);
	// What is sent, past 10 GB.
	assert.closeTo(spend([hour(0, { sentBytes: 15 * 2 ** 30 })]).left, 0.4, 1e-9);
});

test("what somebody fills the database with counts right away", () => {
	const GB = 2 ** 30;
	const { left, database } = spend(
		Array.from({ length: 24 }, (_, i) =>
			hour(i, i === 0 ? { putBytes: 101 * GB } : {}),
		),
	);
	assert.closeTo(left, 1 - (24 * 100 * 0.15) / 730 + (24 * 4) / 744, 0.01);
	assert(database);
	// Not what is taken away again, as a league's own is.
	const kept = Array.from({ length: 24 * 31 }, (_, i) =>
		hour(i, { putBytes: GB / 10, goneBytes: GB / 10 }),
	);
	assert.closeTo(spend(kept).left, 1, 1e-9);
});

test("where Google charges more, it lasts less", () => {
	const used = [hour(0, { seconds: 3600 })];
	assert.isBelow(
		spend(used, { ...WHERE, place: "asia-southeast1" }).left,
		spend(used).left,
	);
});

test("Google's counts, hour by hour", async () => {
	const from = START - 48 * HOUR_MS;
	const now = START + 3 * HOUR_MS;
	const asked: string[] = [];
	const hours = await readUsage("a-project", from, now, async (path) => {
		asked.push(path);
		const point = (hoursAgo: number, value: object) => ({
			interval: { endTime: new Date(now - hoursAgo * HOUR_MS).toISOString() },
			value,
		});
		if (path.includes("billable_instance_time")) {
			return {
				timeSeries: [
					{
						points: [
							point(0, { doubleValue: 12.5 }),
							point(2, { doubleValue: 7 }),
						],
					},
				],
			};
		}
		if (path.includes("read_sizes")) {
			return {
				timeSeries: [
					{
						points: [
							point(1, { distributionValue: { count: "4", mean: 250 } }),
						],
					},
				],
			};
		}
		return path.includes("read_ops_count")
			? { timeSeries: [{ points: [point(0, { int64Value: "42" })] }] }
			: {};
	});
	assert.deepEqual(
		hours
			.slice(-3)
			.map(({ seconds, sentBytes, reads }) => [seconds, sentBytes, reads]),
		[
			[7, 0, 0],
			[0, 1400, 0],
			[12.5, 0, 42],
		],
	);
	assert.equal(hours.length, 51);
	assert(asked.every((path) => path.startsWith("/v3/projects/a-project/")));
});

test("what was used before it began to count isn't in it", async () => {
	const now = START + 90_000;
	const starts = new Set<string | null>();
	const [use, ...more] = await readUsage("a", START, now, async (path) => {
		const query = new URLSearchParams(path.split("?")[1]);
		starts.add(query.get("interval.startTime"));
		return {};
	});
	assert.equal(use!.ms, 60_000);
	assert.isEmpty(more);
	assert.deepEqual([...starts], [new Date(now - 60_000).toISOString()]);
});

test("a month's bill, with what is free taken off", () => {
	const month = (used: Partial<Use>, place = "us-central1") =>
		billOf(
			Array.from({ length: 24 * 30 }, (_, i) => hour(i, used)),
			{ limit: LIMIT, place },
		);
	const GB = 2 ** 30;

	// An ordinary league: nothing to pay.
	const ordinary = month({
		seconds: 50,
		calls: 100,
		reads: 1000,
		writes: 300,
		fileBytes: GB,
	});
	assert.equal(ordinary.server.cost, 0);
	assert.equal(ordinary.database.cost, 0);
	assert.equal(ordinary.files.cost, 0);
	// (Its 4 GiB run out before its processor: 90,000 seconds of them.)
	assert.closeTo(ordinary.server.freeUsed!, (50 * 720) / 90_000, 1e-9);
	assert.closeTo(ordinary.database.freeUsed!, (1000 * 24) / 50_000, 1e-9);
	assert.closeTo(ordinary.files.freeUsed!, (1 / 5) * (720 / 730), 1e-9);

	// Up all month.
	const { server } = month({ seconds: 3600 });
	const seconds = 3600 * 720;
	assert.closeTo(
		server.cost,
		(seconds - 180_000) * 0.000024 + (4 * seconds - 360_000) * 0.0000025,
		1e-6,
	);
	assert.closeTo(server.freeUsed!, seconds / 90_000, 1e-6);

	// Files are free in some places only.
	const { files } = month({ fileBytes: GB }, "europe-west1");
	assert.isUndefined(files.freeUsed);
	assert.closeTo(files.cost, 0.02 * (720 / 730), 1e-9);
});

test("a month starts at midnight on the Pacific", () => {
	const starts = Date.parse("2026-12-01T08:00:00Z");
	assert.equal(monthStart(starts), starts);
	assert.equal(monthStart(Date.parse("2027-01-01T07:59:00Z")), starts);
	assert.equal(monthStart(starts - 1), Date.parse("2026-11-01T08:00:00Z"));
});
