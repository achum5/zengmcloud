import { assert, describe, test } from "vitest";
import {
	hasPassedStop,
	nextFires,
	projectFires,
	projectSchedule,
	projectScheduleRows,
	type PreviewDay,
	type ScheduleRow,
} from "./autoPlayPreview.ts";
import {
	newRule,
	type AutoPlayAmount,
	type ScheduleRule,
} from "./scheduleTime.ts";

const rule = (patch: Partial<ScheduleRule>): ScheduleRule => ({
	...newRule(),
	...patch,
});

const amountDays = { day: 1, week: 7, month: 30 };

describe("nextFires", () => {
	test("returns fires in chronological order across rules", () => {
		// Every 60 min all day, sim day.
		const r = rule({
			mode: "every",
			everyMinutes: 60,
			start: "00:00",
			end: "23:59",
			amount: "day",
		});
		const from = new Date("2026-01-01T00:10:00");
		const fires = nextFires([r], from, 3);
		assert.strictEqual(fires.length, 3);
		assert.ok(fires[0]!.at < fires[1]!.at);
		assert.ok(fires[1]!.at < fires[2]!.at);
		// ~1 hour apart.
		assert.ok(fires[1]!.at - fires[0]!.at >= 59 * 60_000);
	});

	test("interleaves two rules and carries each rule's amount", () => {
		const daily = rule({ mode: "at", times: ["09:00"], amount: "week" });
		const nightly = rule({ mode: "at", times: ["21:00"], amount: "day" });
		const from = new Date("2026-01-01T06:00:00");
		const fires = nextFires([daily, nightly], from, 2);
		assert.strictEqual(fires[0]!.amount, "week"); // 9am comes first
		assert.strictEqual(fires[1]!.amount, "day"); // then 9pm
	});

	test("carries each rule's custom day count and id", () => {
		const custom = rule({
			mode: "at",
			times: ["09:00"],
			amount: "days",
			numDays: 5,
			label: "Morning burst",
		});
		const fires = nextFires([custom], new Date("2026-01-01T06:00:00"), 1);
		assert.strictEqual(fires[0]!.amount, "days");
		assert.strictEqual(fires[0]!.numDays, 5);
		assert.strictEqual(fires[0]!.ruleId, custom.id);
		assert.strictEqual(fires[0]!.label, "Morning burst");
	});

	test("ignores disabled rules", () => {
		const off = rule({ enabled: false, mode: "at", times: ["09:00"] });
		assert.strictEqual(
			nextFires([off], new Date("2026-01-01T00:00:00"), 5).length,
			0,
		);
	});
});

describe("projectFires", () => {
	const fire = (amount: AutoPlayAmount, at = 0, numDays = 1) => ({
		at,
		amount,
		numDays,
		ruleId: "r",
	});

	const days = (n: number, from = 1): PreviewDay[] =>
		Array.from({ length: n }, (_, i) => ({ day: from + i, numGames: 5 }));

	test("a day sim covers exactly one league day", () => {
		const p = projectFires([fire("day")], days(10), amountDays, undefined);
		assert.strictEqual(p.length, 1);
		assert.strictEqual(p[0]!.fromDay, 1);
		assert.strictEqual(p[0]!.toDay, 1);
		assert.strictEqual(p[0]!.numLeagueDays, 1);
		assert.strictEqual(p[0]!.numGames, 5);
	});

	test("a week sim covers seven days and sums their games", () => {
		const p = projectFires([fire("week")], days(10), amountDays, undefined);
		assert.strictEqual(p[0]!.fromDay, 1);
		assert.strictEqual(p[0]!.toDay, 7);
		assert.strictEqual(p[0]!.numLeagueDays, 7);
		assert.strictEqual(p[0]!.numGames, 35);
	});

	test("consecutive fires advance the cursor without overlap", () => {
		const p = projectFires(
			[fire("day"), fire("day"), fire("week")],
			days(20),
			amountDays,
			undefined,
		);
		assert.deepEqual(
			p.map((f) => [f.fromDay, f.toDay]),
			[
				[1, 1],
				[2, 2],
				[3, 9],
			],
		);
	});

	test("caps the last sim at the end of the schedule and flags the phase end", () => {
		// 3 days left, a week sim should only cover those 3 and note the transition.
		const p = projectFires(
			[fire("week")],
			days(3),
			amountDays,
			"Regular season ends, playoffs begin",
		);
		assert.strictEqual(p.length, 1);
		assert.strictEqual(p[0]!.numLeagueDays, 3);
		assert.ok(p[0]!.endsPhase);
		assert.ok(p[0]!.events.includes("Regular season ends, playoffs begin"));
	});

	test("a custom N-day sim covers exactly N league days", () => {
		// The whole point of "sim N days": a rule can pick any length, not just
		// the three Play Menu presets.
		const p = projectFires(
			[fire("days", 0, 3), fire("days", 1, 3)],
			days(10),
			amountDays,
			undefined,
		);
		assert.deepEqual(
			p.map((f) => [f.fromDay, f.toDay]),
			[
				[1, 3],
				[4, 6],
			],
		);
		assert.strictEqual(p[0]!.numGames, 15);
	});

	test("a custom count below 1 still advances one day", () => {
		const p = projectFires(
			[fire("days", 0, 0)],
			days(5),
			amountDays,
			undefined,
		);
		assert.strictEqual(p[0]!.numLeagueDays, 1);
	});

	test("stops projecting once the schedule is exhausted", () => {
		// Two day-sims but only one day left → only one projected fire.
		const p = projectFires(
			[fire("day"), fire("day")],
			days(1),
			amountDays,
			undefined,
		);
		assert.strictEqual(p.length, 1);
	});

	test("surfaces trade-deadline and All-Star days within a sim's range", () => {
		const calendar: PreviewDay[] = [
			{ day: 40, numGames: 6 },
			{ day: 41, numGames: 0, tradeDeadline: true },
			{ day: 42, numGames: 4, allStar: true },
		];
		const p = projectFires([fire("week")], calendar, amountDays, undefined);
		assert.ok(p[0]!.events.includes("Trade deadline"));
		assert.ok(p[0]!.events.includes("All-Star Game"));
		assert.strictEqual(p[0]!.numGames, 10);
	});
});

describe("hasPassedStop", () => {
	const target = { season: 2026, day: 86 };

	test("not passed while the next day is at or before the target", () => {
		assert.strictEqual(hasPassedStop(target, 2026, 85), false);
		assert.strictEqual(hasPassedStop(target, 2026, 86), false);
	});

	test("passed once the next day is beyond the target", () => {
		assert.strictEqual(hasPassedStop(target, 2026, 87), true);
	});

	test("passed when the schedule has run dry (no next day)", () => {
		assert.strictEqual(hasPassedStop(target, 2026, undefined), true);
	});

	test("passed once the season has moved on", () => {
		assert.strictEqual(hasPassedStop(target, 2027, 1), true);
	});
});

describe("projectSchedule", () => {
	// 20 min before the trade deadline, 15 after, 9 AM to 11:59 PM.
	const before = rule({
		id: "before",
		everyMinutes: 20,
		start: "09:00",
		end: "23:59",
		season: "before",
	});
	const after = rule({
		id: "after",
		everyMinutes: 15,
		start: "09:00",
		end: "23:59",
		season: "after",
	});
	const days: PreviewDay[] = [
		{ day: 1, numGames: 5 },
		{ day: 2, numGames: 5, tradeDeadline: true },
		{ day: 3, numGames: 5 },
		{ day: 4, numGames: 5 },
	];
	const project = (afterDeadline: boolean) =>
		projectSchedule({
			rules: [before, after],
			from: new Date("2026-01-05T09:00:00"),
			max: 10,
			upcomingDays: days,
			amountDays,
			phaseEndNote: undefined,
			afterDeadline,
		});
	const clock = (ts: number) => new Date(ts).toTimeString().slice(0, 5);

	test("switches rules after the sim that plays the trade deadline", () => {
		const p = project(false);
		assert.deepStrictEqual(
			p.map((f) => [f.toDay, f.ruleId, clock(f.at)]),
			[
				[1, "before", "09:20"],
				[2, "before", "09:40"],
				[3, "after", "09:45"],
				[4, "after", "10:00"],
			],
		);
	});

	test("already past the deadline, only the after rule runs", () => {
		const p = project(true);
		assert.deepStrictEqual(
			p.map((f) => [f.ruleId, clock(f.at)]),
			[
				["after", "09:15"],
				["after", "09:30"],
				["after", "09:45"],
				["after", "10:00"],
			],
		);
	});
});

describe("projectScheduleRows", () => {
	// 20 min before the trade deadline, 15 after, 9 AM to 11:59 PM.
	const before = rule({
		id: "before",
		everyMinutes: 20,
		start: "09:00",
		end: "23:59",
		season: "before",
	});
	const after = rule({
		id: "after",
		everyMinutes: 15,
		start: "09:00",
		end: "23:59",
		season: "after",
	});
	const clock = (ts: number) => new Date(ts).toTimeString().slice(0, 5);
	const show = (rows: ScheduleRow[]) =>
		rows.map((row) =>
			row.type === "stop"
				? `stop ${row.day.day}`
				: `${row.sim.fromDay} ${clock(row.sim.at)} ${row.sim.numGames}`,
		);
	const project = (days: PreviewDay[], afterDeadline = false) =>
		show(
			projectScheduleRows({
				rules: [before, after],
				from: new Date("2026-01-05T09:00:00"),
				max: 50,
				upcomingDays: days,
				amountDays,
				afterDeadline,
			}),
		);

	test("no stops: the same sims as projectSchedule", () => {
		const days: PreviewDay[] = [
			{ day: 1, numGames: 5 },
			{ day: 2, numGames: 0, tradeDeadline: true },
			{ day: 3, numGames: 5 },
		];
		assert.deepStrictEqual(project(days), [
			"1 09:20 5",
			"2 09:40 0",
			"3 09:45 5",
		]);
	});

	test("a day stop keeps its row and the timer plays on after it", () => {
		const days: PreviewDay[] = [
			{ day: 1, numGames: 5 },
			{ day: 2, numGames: 6, simStop: true },
			{ day: 3, numGames: 7 },
		];
		assert.deepStrictEqual(project(days), [
			"1 09:20 5",
			"stop 2",
			"2 09:40 6",
			"3 10:00 7",
		]);
	});

	test("a trade deadline stop is crossed at the ready-up, with no sim of its own", () => {
		const days: PreviewDay[] = [
			{ day: 1, numGames: 5 },
			{ day: 2, numGames: 0, tradeDeadline: true, simStop: true },
			{ day: 3, numGames: 7 },
			{ day: 4, numGames: 8 },
		];
		assert.deepStrictEqual(project(days), [
			"1 09:20 5",
			"stop 2",
			"2 09:20 0",
			"3 09:30 7",
			"4 09:45 8",
		]);
	});

	test("standing at a stop now, and more than one stop", () => {
		const days: PreviewDay[] = [
			{ day: 1, numGames: 5, simStop: true },
			{ day: 2, numGames: 6 },
			{ day: 3, numGames: 7, simStop: true },
			{ day: 4, numGames: 8 },
		];
		assert.deepStrictEqual(project(days), [
			"stop 1",
			"1 09:20 5",
			"2 09:40 6",
			"stop 3",
			"3 10:00 7",
			"4 10:20 8",
		]);
	});

	test("ends where the rules stop simming", () => {
		const days: PreviewDay[] = [
			{ day: 1, numGames: 5 },
			{ day: 2, numGames: 0, tradeDeadline: true, simStop: true },
			{ day: 3, numGames: 7 },
		];
		assert.deepStrictEqual(
			show(
				projectScheduleRows({
					rules: [before],
					from: new Date("2026-01-05T09:00:00"),
					max: 50,
					upcomingDays: days,
					amountDays,
					afterDeadline: false,
				}),
			),
			["1 09:20 5", "stop 2", "2 09:20 0"],
		);
	});
});
