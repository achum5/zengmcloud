import { assert, describe, test } from "vitest";
import {
	addLogDay,
	changesFrom,
	type HistoryPeriod,
	historyPeriods,
	LOG_KEYS,
	lastLogState,
	logStates,
	newRatingsLog,
	stateThrough,
} from "./ratingsLog.ts";

const row = (base: number) =>
	Object.fromEntries(LOG_KEYS.map((key, i) => [key, base + i]));

describe("the log", () => {
	test("keeps opening night and each day's changes, and plays them back", () => {
		const opening = row(40);
		const log = newRatingsLog(opening);
		assert.strictEqual(log.days, "");
		assert.isUndefined(log.since);

		const now = { ...opening, spd: 50, ovr: 60 };
		const changes = changesFrom(lastLogState(log), now);
		assert.deepStrictEqual(changes, [
			[LOG_KEYS.indexOf("spd"), 50],
			[LOG_KEYS.indexOf("ovr"), 60],
		]);
		addLogDay(log, 3, changes);
		// Nothing changed: nothing written.
		addLogDay(log, 4, changesFrom(lastLogState(log), now));
		// A playoff day (league days), with its round.
		addLogDay(log, 95, [[LOG_KEYS.indexOf("pot"), 70]], 1);
		// More on the same day goes with it.
		addLogDay(log, 95, [
			[LOG_KEYS.indexOf("spd"), 51],
			[LOG_KEYS.indexOf("pot"), 71],
		]);
		assert.strictEqual(log.days, "3:2=50,15=60;95r1:2=51,16=71");

		const { open, days } = logStates(log);
		assert.deepStrictEqual(
			open,
			LOG_KEYS.map((_, i) => 40 + i),
		);
		assert.deepStrictEqual(
			days.map(({ day, round }) => [day, round]),
			[
				[3, undefined],
				[95, 1],
			],
		);
		assert.strictEqual(days[0]!.state[LOG_KEYS.indexOf("spd")], 50);
		assert.strictEqual(days[0]!.state[LOG_KEYS.indexOf("pot")], 56);
		assert.strictEqual(days[1]!.state[LOG_KEYS.indexOf("pot")], 71);
		assert.deepStrictEqual(lastLogState(log), days[1]!.state);
		assert.deepStrictEqual(
			changesFrom(lastLogState(log), { ...now, spd: 51, pot: 71 }),
			[],
		);
	});

	test("a log begun with the season under way says from when", () => {
		assert.strictEqual(newRatingsLog(row(40), 30).since, 30);
		assert.isUndefined(newRatingsLog(row(40), 0).since);
	});
});

const labels = (periods: HistoryPeriod[]) => periods.map(({ label }) => label);

describe("the periods a season opens into", () => {
	test("on the NBA calendar: months, Monday-to-Sunday weeks, days that changed", () => {
		// Opening night Tuesday Oct 20, 2026; through Feb 4, 2027.
		const start = "2026-10-20";
		const through = 107;
		const days = [{ day: 1 }, { day: 6 }, { day: 107 }];
		const periods = historyPeriods({ start, through, days });
		assert.deepStrictEqual(labels(periods), [
			"Preseason",
			"Oct",
			"Nov",
			"Dec",
			"Jan",
			"Feb",
		]);
		const [open, oct, nov, , , feb] = periods;
		assert.strictEqual(open!.to, -1);
		assert.strictEqual(oct!.title, "October 2026");
		assert.strictEqual(oct!.to, 11);
		// Nothing changed in November: nothing to open.
		assert.isUndefined(nov!.children);
		assert.strictEqual(nov!.to, 41);
		// February so far.
		assert.strictEqual(feb!.to, 107);

		// October's weeks: from opening night to Sunday, then to the 31st.
		assert.deepStrictEqual(labels(oct!.children!), ["Oct 20–25", "Oct 26–31"]);
		const [week1, week2] = oct!.children!;
		assert.deepStrictEqual(
			week1!.children!.map(({ label, title, to }) => [label, title, to]),
			[["Oct 21", "Wednesday, October 21", 1]],
		);
		assert.deepStrictEqual(labels(week2!.children!), ["Oct 26"]);
		assert.strictEqual(week2!.to, 11);

		// February's week, so far, opens into its day.
		assert.deepStrictEqual(labels(feb!.children!), ["Feb 1–4"]);
		assert.deepStrictEqual(labels(feb!.children![0]!.children!), ["Feb 4"]);
	});

	test("league days: stretches like months, parts like weeks, days; the playoffs by round", () => {
		const periods = historyPeriods({
			regular: 90,
			through: 101,
			days: [
				{ day: 2 },
				{ day: 20 },
				{ day: 89 },
				{ day: 92, round: 0 },
				{ day: 99, round: 1 },
			],
			roundName: (round) => ["1st round", "Finals"][round]!,
		});
		assert.deepStrictEqual(labels(periods), [
			"Preseason",
			"Days 1–15",
			"Days 16–30",
			"Days 31–45",
			"Days 46–60",
			"Days 61–75",
			"Days 76–90",
			"Playoffs",
		]);
		assert.deepStrictEqual(
			periods[1]!.children!.map(({ label, children }) => [
				label,
				children?.length,
			]),
			[
				["Days 1–4", 1],
				["Days 5–8", undefined],
				["Days 9–12", undefined],
				["Days 13–15", undefined],
			],
		);
		assert.deepStrictEqual(labels(periods[1]!.children![0]!.children!), [
			"Day 3",
		]);
		const playoffs = periods.at(-1)!;
		assert.strictEqual(playoffs.to, 101);
		assert.deepStrictEqual(
			playoffs.children!.map(({ label, to }) => [label, to]),
			[
				["1st round", 98],
				["Finals", 101],
			],
		);
		assert.deepStrictEqual(labels(playoffs.children![1]!.children!), [
			"Day 100",
		]);
	});

	test("a season so far, or begun late, shows only its days", () => {
		assert.deepStrictEqual(
			labels(historyPeriods({ regular: 90, through: undefined, days: [] })),
			["Preseason"],
		);
		const late = historyPeriods({
			regular: 90,
			since: 50,
			through: 70,
			days: [{ day: 50 }],
		});
		assert.deepStrictEqual(labels(late), [
			"Day 51",
			"Days 51–60",
			"Days 61–75",
		]);
		assert.strictEqual(late[0]!.to, 49);
		assert.deepStrictEqual(labels(late[1]!.children!), [
			"Days 51–53",
			"Days 54–57",
			"Days 58–60",
		]);
		assert.strictEqual(late[2]!.to, 70);
		const lateDated = historyPeriods({
			start: "2026-10-20",
			since: 107,
			through: 110,
			days: [],
		});
		assert.deepStrictEqual(labels(lateDated), ["Feb 4", "Feb"]);
	});

	test("a season of more than one row: cut where each later row began, each part before its row", () => {
		// Opening night Tuesday Oct 20, 2026; an injury's row from Jan 8 (day
		// 80); through Feb 4.
		const start = "2026-10-20";
		const periods = historyPeriods({
			start,
			through: 107,
			days: [{ day: 1 }, { day: 77 }, { day: 80 }, { day: 107 }],
			rows: [80],
		});
		assert.deepStrictEqual(
			periods.map(({ label, row, to }) => [label, row, to]),
			[
				["Preseason", 0, -1],
				["Oct", 0, 11],
				["Nov", 0, 41],
				["Dec", 0, 72],
				["Jan 1–7", 0, 79],
				["Jan 8–31", 1, 103],
				["Feb", 1, 107],
			],
		);
		const [, , , , before, after] = periods;
		// The weeks stop at the cut and go on from it.
		assert.deepStrictEqual(labels(before!.children!), ["Jan 1–3", "Jan 4–7"]);
		assert.deepStrictEqual(labels(before!.children![1]!.children!), ["Jan 5"]);
		assert.deepStrictEqual(labels(after!.children!), [
			"Jan 8–10",
			"Jan 11–17",
			"Jan 18–24",
			"Jan 25–31",
		]);
		assert.deepStrictEqual(labels(after!.children![0]!.children!), ["Jan 8"]);
		// (Keys of their own on the far side of a cut.)
		assert.strictEqual(before!.key, "m2027-01");
		assert.strictEqual(after!.key, "b80.m2027-01");
		assert.strictEqual(after!.children![0]!.key, "b80.w80");

		// League days: a stretch cut at day 20 (Day 21 began the row).
		const classic = historyPeriods({
			regular: 90,
			through: 40,
			days: [{ day: 17 }, { day: 20 }],
			rows: [20],
		});
		assert.deepStrictEqual(
			classic.map(({ label, row }) => [label, row]),
			[
				["Preseason", 0],
				["Days 1–15", 0],
				["Days 16–20", 0],
				["Days 21–30", 1],
				["Days 31–45", 1],
			],
		);
		assert.deepStrictEqual(labels(classic[2]!.children!), [
			"Days 16–19",
			"Day 20",
		]);
		assert.deepStrictEqual(labels(classic[3]!.children!), [
			"Days 21–23",
			"Days 24–27",
			"Days 28–30",
		]);

		// A row already there when the log began: everything after it.
		const late = historyPeriods({
			regular: 90,
			since: 50,
			through: 70,
			days: [],
			rows: [49],
		});
		assert.deepStrictEqual(
			late.map(({ label, row }) => [label, row]),
			[
				["Day 51", 1],
				["Days 51–60", 1],
				["Days 61–75", 1],
			],
		);

		// One row: no rows to place, nothing changes.
		for (const period of historyPeriods({ start, through: 107, days: [] })) {
			assert.isUndefined(period.row);
		}
	});

	test("a period shows the last day's ratings on or before its end", () => {
		const open = { day: -1, x: 0 };
		const days = [
			{ day: 3, x: 1 },
			{ day: 9, x: 2 },
		];
		assert.strictEqual(stateThrough(open, days, -1).x, 0);
		assert.strictEqual(stateThrough(open, days, 2).x, 0);
		assert.strictEqual(stateThrough(open, days, 3).x, 1);
		assert.strictEqual(stateThrough(open, days, 8).x, 1);
		assert.strictEqual(stateThrough(open, days, 100).x, 2);
	});
});
