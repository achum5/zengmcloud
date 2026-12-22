import { assert, describe, test } from "vitest";
import {
	CLOCK_CLOSES,
	clockBlockAt,
	clockFrom,
	clockReaches,
	clockTime,
	formatClock,
	planClock,
	type ClockDay,
	type ClockTurn,
	type LeagueClock,
} from "./leagueClock.ts";
import {
	nextFires,
	projectSchedule,
	type PreviewDay,
} from "./autoPlayPreview.ts";
import { newRule, nextFireForRule, type ScheduleRule } from "./scheduleTime.ts";

const MIN = 60_000;

const rule = (patch: Partial<ScheduleRule> = {}): ScheduleRule => ({
	...newRule(),
	mode: "clock",
	everyMinutes: 20,
	...patch,
});

const at = (h: number, m = 0, day = 21) =>
	new Date(2026, 11, day, h, m).getTime();

const blocks = (rules: ScheduleRule[]) => (now: number) =>
	clockBlockAt(rules, now, false);

describe("the clock", () => {
	const clock: LeagueClock = {
		opensAt: at(12),
		closesAt: at(12, 20),
		fromEt: clockFrom([19 * 60, 22 * 60 + 30]),
	};

	test("runs from before the first tip to midnight ET over the stretch", () => {
		assert.strictEqual(formatClock(clock, at(12)), "6:30 PM ET");
		assert.strictEqual(formatClock(clock, at(12, 10)), "9:15 PM ET");
		assert.strictEqual(formatClock(clock, at(12, 20)), "12:00 AM ET");
		assert.strictEqual(formatClock(clock, at(13)), "12:00 AM ET");
		assert.strictEqual(clockTime(clock, at(11)), 18 * 60 + 30);
	});

	test("starts half an hour before the day's first tip, early or late", () => {
		assert.strictEqual(clockFrom([20 * 60, 12 * 60]), 11 * 60 + 30);
		assert.strictEqual(clockFrom([22 * 60 + 30]), 22 * 60);
		// (A day with no games to tip: 5 PM.)
		assert.strictEqual(clockFrom([]), 17 * 60);
	});

	test("a tip is reached when the clock shows its time", () => {
		for (const tip of [19 * 60, 19 * 60 + 30, 22 * 60 + 30, CLOCK_CLOSES]) {
			assert.closeTo(clockTime(clock, clockReaches(clock, tip)), tip, 1e-6);
		}
	});
});

describe("the schedule's stretches", () => {
	test("each is the time up to a sim, and the sims stay where they were", () => {
		const every = rule({ mode: "every" });
		for (let now = at(0); now < at(0, 0, 23); now += 7 * MIN) {
			const block = clockBlockAt([rule()], now, false)!;
			assert.strictEqual(block.closesAt, nextFireForRule(every, new Date(now)));
			assert.strictEqual(block.closesAt - block.opensAt, 20 * MIN);
			assert.isTrue(block.opensAt <= now && now < block.closesAt);
		}
	});

	test("a window that opens later: its first day is up to its first sim", () => {
		const evenings = rule({ start: "20:00", end: "23:00", everyMinutes: 30 });
		assert.deepStrictEqual(clockBlockAt([evenings], at(12), false), {
			opensAt: at(19, 30),
			closesAt: at(20),
		});
		assert.deepStrictEqual(clockBlockAt([evenings], at(23, 5), false), {
			opensAt: at(19, 30, 22),
			closesAt: at(20, 0, 22),
		});
	});

	test("one sim a night still gets its day", () => {
		const nightly = rule({ start: "20:00", end: "20:00", everyMinutes: 60 });
		assert.deepStrictEqual(clockBlockAt([nightly], at(12), false), {
			opensAt: at(19),
			closesAt: at(20),
		});
	});

	test("two rules never have two days on at once", () => {
		const rules = [rule({ everyMinutes: 30 }), rule({ everyMinutes: 45 })];
		let last = clockBlockAt(rules, at(0), false)!;
		for (let i = 0; i < 100; i++) {
			const next = clockBlockAt(rules, last.closesAt, false)!;
			assert.isTrue(next.opensAt >= last.closesAt);
			assert.isTrue(next.closesAt > next.opensAt);
			last = next;
		}
		assert.isUndefined(clockBlockAt([], at(0), false));
	});

	test("the schedule table's days are the clock's", () => {
		const rules = [rule({ start: "10:00", end: "12:00" })];
		const days: PreviewDay[] = Array.from({ length: 9 }, (_, i) => ({
			day: i + 1,
			numGames: 8,
		}));
		const sims = projectSchedule({
			rules,
			from: new Date(at(9)),
			max: 20,
			upcomingDays: days,
			amountDays: { day: 1, week: 7, month: 30 },
			phaseEndNote: undefined,
			afterDeadline: false,
		});
		assert.strictEqual(sims.length, 9);
		let now = at(9);
		for (const sim of sims) {
			const block = clockBlockAt(rules, now, false)!;
			assert.strictEqual(sim.opensAt, block.opensAt);
			assert.strictEqual(sim.at, block.closesAt);
			now = block.closesAt;
		}
		assert.isUndefined(
			nextFires([rule({ mode: "every" })], new Date(at(9)), 1)[0]!.opensAt,
		);
	});
});

// A league of days with games, and a device looking at the clock every so
// often: what gets done, and when the clock says it is.
describe("planClock", () => {
	type Day = { tips: number[]; stop?: boolean };
	const league = (days: Day[]) => {
		const played: { key: string; tip: number; at: number }[] = [];
		const ended: { key: string; at: number }[] = [];
		let left = days.map((day, i) => ({
			key: `1:${i + 1}`,
			tips: [...day.tips],
			all: day.tips,
			stop: day.stop ?? false,
		}));
		const day = (): ClockDay | undefined => {
			const d = left[0];
			return (
				d && {
					key: d.key,
					begun: d.tips.length < d.all.length,
					due: d.all.length > 0 && d.tips.length === 0,
					atStop: d.stop,
					fromEt: clockFrom(d.all),
					tips: d.tips,
				}
			);
		};
		return {
			played,
			ended,
			day,
			ready: () => {
				left[0]!.stop = false;
			},
			tips: (through: number, now: number) => {
				const d = left[0]!;
				for (const tip of d.tips.filter((tip) => tip <= through)) {
					played.push({ key: d.key, tip, at: now });
				}
				d.tips = d.tips.filter((tip) => tip > through);
			},
			close: (now: number) => {
				const d = left[0]!;
				for (const tip of d.tips) {
					played.push({ key: d.key, tip, at: now });
				}
				ended.push({ key: d.key, at: now });
				left = left.slice(1);
			},
		};
	};

	const run = (
		l: ReturnType<typeof league>,
		{
			from,
			to,
			rules = [rule()],
			asleep,
			turn,
			step = 1000,
		}: {
			from: number;
			to: number;
			rules?: ScheduleRule[];
			asleep?: [number, number];
			turn?: ClockTurn;
			step?: number;
		},
	) => {
		for (let now = from; now < to; now += step) {
			if (asleep && now >= asleep[0] && now < asleep[1]) {
				continue;
			}
			for (let i = 0; i < 50; i++) {
				const day = l.day();
				if (!day) {
					return turn;
				}
				const plan = planClock({ now, day, turn, blockAt: blocks(rules) });
				turn = plan.turn;
				if (plan.step.type === "wait") {
					assert.isTrue(
						plan.step.until === undefined || plan.step.until > now,
						"never waits for a time gone by",
					);
					break;
				}
				if (plan.step.type === "tips") {
					l.tips(plan.step.through, now);
				} else {
					l.close(now);
				}
				assert.isBelow(i, 49, "the same thing over and over");
			}
		}
		return turn;
	};

	const NIGHT = [19 * 60, 19 * 60 + 30, 19 * 60 + 30, 22 * 60];

	test("games as they tip, the day's end at midnight, day after day", () => {
		const l = league([{ tips: NIGHT }, { tips: [12 * 60, ...NIGHT] }]);
		run(l, { from: at(12), to: at(12, 41) });
		const first: LeagueClock = {
			opensAt: at(12),
			closesAt: at(12, 20),
			fromEt: 18 * 60 + 30,
		};
		const second: LeagueClock = {
			opensAt: at(12, 20),
			closesAt: at(12, 40),
			fromEt: 11 * 60 + 30,
		};
		assert.strictEqual(l.played.length, 9);
		for (const { key, tip, at: when } of l.played) {
			const due = clockReaches(key === "1:1" ? first : second, tip);
			assert.isAtLeast(when, due - 250);
			assert.isBelow(when, due + 1000);
		}
		assert.deepStrictEqual(l.ended, [
			{ key: "1:1", at: at(12, 20) },
			{ key: "1:2", at: at(12, 40) },
		]);
	});

	test("asleep through some tips: they're simmed at once on waking", () => {
		const l = league([{ tips: NIGHT }]);
		run(l, {
			from: at(12),
			to: at(12, 21),
			asleep: [at(12, 1), at(12, 10)],
		});
		assert.deepStrictEqual(
			l.played.map(({ tip, at: when }) => [tip, when]),
			[
				[19 * 60, at(12, 10)],
				[19 * 60 + 30, at(12, 10)],
				[19 * 60 + 30, at(12, 10)],
				[22 * 60, l.played[3]!.at],
			],
		);
		assert.deepStrictEqual(l.ended, [{ key: "1:1", at: at(12, 20) }]);
	});

	test("asleep past the day's end: it ends, and the next one is on", () => {
		const l = league([{ tips: NIGHT }, { tips: NIGHT }, { tips: NIGHT }]);
		run(l, {
			from: at(12),
			to: at(12, 41),
			asleep: [at(12, 8), at(12, 30)],
		});
		assert.deepStrictEqual(l.ended, [
			{ key: "1:1", at: at(12, 30) },
			{ key: "1:2", at: at(12, 40) },
		]);
	});

	test("asleep for hours before a game was played: no days made up", () => {
		const l = league([{ tips: NIGHT }, { tips: NIGHT }]);
		run(l, {
			from: at(12),
			to: at(16, 21),
			asleep: [at(12, 1), at(16)],
		});
		assert.deepStrictEqual(l.ended, [{ key: "1:1", at: at(16, 20) }]);
	});

	test("a stop: nothing till the room is ready, then the day's stretch", () => {
		const l = league([{ tips: NIGHT, stop: true }, { tips: NIGHT }]);
		const turn = run(l, { from: at(12), to: at(12, 30) });
		assert.lengthOf(l.played, 0);
		l.ready();
		run(l, { from: at(12, 30), to: at(12, 41), turn });
		assert.deepStrictEqual(l.ended, [{ key: "1:1", at: at(12, 40) }]);
	});

	test("the day simmed by hand: the next one waits for its own stretch", () => {
		const l = league([{ tips: NIGHT }, { tips: NIGHT }]);
		const turn = run(l, { from: at(12), to: at(12, 5) });
		l.close(at(12, 5));
		run(l, { from: at(12, 5), to: at(12, 41), turn });
		assert.deepStrictEqual(l.ended, [
			{ key: "1:1", at: at(12, 5) },
			{ key: "1:2", at: at(12, 40) },
		]);
		assert.isTrue(
			l.played
				.filter(({ key }) => key === "1:2")
				.every(({ at: when }) => when >= at(12, 20)),
		);
	});

	test("another device takes over mid-day and goes on from there", () => {
		const l = league([{ tips: NIGHT }, { tips: NIGHT }]);
		run(l, { from: at(12), to: at(12, 3) });
		assert.lengthOf(l.played, 1);
		// (Nothing of the first device's is known to it.)
		run(l, { from: at(12, 3), to: at(12, 21), turn: undefined });
		assert.lengthOf(l.played, 4);
		assert.deepStrictEqual(l.ended, [{ key: "1:1", at: at(12, 20) }]);
	});

	test("a day with nothing to tip (college's, the deadline) ends at midnight", () => {
		const l = league([{ tips: [] }]);
		run(l, { from: at(12), to: at(12, 21) });
		assert.deepStrictEqual(l.ended, [{ key: "1:1", at: at(12, 20) }]);
	});

	test("a day's clock starts where it did, whatever becomes of its games", () => {
		const l = league([{ tips: NIGHT }]);
		const plan = (now: number, turn: ClockTurn | undefined, first: number) =>
			planClock({
				now,
				turn,
				day: { ...l.day()!, fromEt: clockFrom([first]) },
				blockAt: blocks([rule()]),
			});
		const { turn, clock } = plan(at(12), undefined, 19 * 60);
		assert.strictEqual(clock!.fromEt, 18 * 60 + 30);
		// (Its first game taken off the schedule, or an earlier one put on it.)
		for (const first of [20 * 60, 13 * 60]) {
			assert.deepStrictEqual(plan(at(12, 5), turn, first).clock, clock);
			assert.deepStrictEqual(plan(at(12, 20), turn, first).clock, clock);
		}
		// (One kept from before it had a start of its own.)
		const { fromEt, ...old } = turn!;
		assert.isDefined(fromEt);
		assert.deepStrictEqual(plan(at(12, 5), old, 19 * 60).clock, clock);
	});

	test("the interval changed mid-day: the day goes on by the new one", () => {
		const l = league([{ tips: NIGHT }]);
		const turn = run(l, { from: at(12), to: at(12, 8) });
		run(l, {
			from: at(12, 8),
			to: at(13),
			turn,
			rules: [rule({ everyMinutes: 30 })],
		});
		assert.lengthOf(l.played, 4);
		assert.deepStrictEqual(l.ended, [{ key: "1:1", at: at(12, 30) }]);
	});
});
