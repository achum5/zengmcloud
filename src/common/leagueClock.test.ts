import { assert, describe, test } from "vitest";
import {
	CLOCK_CLOSES,
	clockBlockAt,
	clockFrom,
	clockReaches,
	clockTime,
	formatClock,
	goesAtOnce,
	msPerClockMinute,
	planClock,
	playoffClockTo,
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
	type Day = { tips: number[]; stop?: boolean; collegeOnly?: boolean };
	const league = (days: Day[]) => {
		const played: { key: string; tip: number; at: number }[] = [];
		const ended: { key: string; at: number }[] = [];
		let left = days.map((day, i) => ({
			key: `1:${i + 1}`,
			tips: [...day.tips],
			all: day.tips,
			stop: day.stop ?? false,
			collegeOnly: day.collegeOnly ?? false,
		}));
		const day = (): ClockDay | undefined => {
			const d = left[0];
			return (
				d && {
					key: d.key,
					begun: d.tips.length < d.all.length,
					due: d.all.length > 0 && d.tips.length === 0,
					atStop: d.stop,
					...(d.collegeOnly ? { collegeOnly: true } : {}),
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
				const plan = planClock({
					now,
					day,
					turn,
					atOnce: goesAtOnce(day, rules),
					blockAt: blocks(rules),
				});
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

	test("days only college plays on, simmed as they come: the next day takes the stretch", () => {
		const break_ = { tips: [], collegeOnly: true };
		const days = [{ tips: NIGHT }, break_, break_, { tips: NIGHT }];
		const rules = [rule({ collegeAtOnce: true })];
		const l = league(days);
		run(l, { from: at(12), to: at(12, 41), rules });
		assert.deepStrictEqual(l.ended, [
			{ key: "1:1", at: at(12, 20) },
			{ key: "1:2", at: at(12, 20) },
			{ key: "1:3", at: at(12, 20) },
			{ key: "1:4", at: at(12, 40) },
		]);
		assert.lengthOf(
			l.played.filter(({ key, at }) => key === "1:4" && at < l.ended[3]!.at),
			NIGHT.length,
		);

		// Without it, each has a stretch of its own.
		const slow = league(days);
		run(slow, { from: at(12), to: at(13, 21) });
		assert.deepStrictEqual(
			slow.ended.map((day) => day.at),
			[at(12, 20), at(12, 40), at(13), at(13, 20)],
		);
	});

	test("simmed by hand to a day only college plays on: it goes, and the next day waits for its own stretch", () => {
		const l = league([
			{ tips: NIGHT },
			{ tips: [], collegeOnly: true },
			{ tips: NIGHT },
		]);
		const rules = [rule({ collegeAtOnce: true })];
		const turn = run(l, { from: at(12), to: at(12, 5), rules });
		l.close(at(12, 5));
		run(l, { from: at(12, 5), to: at(12, 41), turn, rules });
		assert.deepStrictEqual(l.ended, [
			{ key: "1:1", at: at(12, 5) },
			{ key: "1:2", at: at(12, 5) },
			{ key: "1:3", at: at(12, 40) },
		]);
	});

	test("switched on in the middle of a day only college plays on", () => {
		const l = league([{ tips: [], collegeOnly: true }, { tips: NIGHT }]);
		const turn = run(l, { from: at(12), to: at(12, 5) });
		assert.lengthOf(l.ended, 0);
		run(l, {
			from: at(12, 5),
			to: at(12, 21),
			turn,
			rules: [rule({ collegeAtOnce: true })],
		});
		assert.deepStrictEqual(l.ended, [
			{ key: "1:1", at: at(12, 5) },
			{ key: "1:2", at: at(12, 20) },
		]);
	});

	test("a stop before a day only college plays on holds it too", () => {
		const l = league([{ tips: [], collegeOnly: true, stop: true }]);
		const rules = [rule({ collegeAtOnce: true })];
		const turn = run(l, { from: at(12), to: at(12, 30), rules });
		assert.lengthOf(l.ended, 0);
		l.ready();
		run(l, { from: at(12, 30), to: at(12, 31), turn, rules });
		assert.deepStrictEqual(l.ended, [{ key: "1:1", at: at(12, 30) }]);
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

// Playoff nights: the clock's games, and the users' own, which they play when
// they like. Each game is live from its tip for as long as one takes.
describe("planClock in the playoffs", () => {
	const GAME = 135;
	type Night = {
		tips: number[];
		// The users' own games: whose, and when they play it (never: undefined).
		// live: how long they take over it.
		own?: { tid: number; at?: number; live?: number }[];
	};
	const HAND = [{ tid: 7 }];

	const league = (
		nights: Night[],
		{ liveTill }: { liveTill?: number } = {},
	) => {
		const played: { key: string; tip: number; at: number; tipAt: number }[] =
			[];
		const ended: { key: string; at: number }[] = [];
		const live: number[] = liveTill === undefined ? [] : [liveTill];
		const byHand: number[] = [];
		let i = 0;
		let tips = [...(nights[0]?.tips ?? [])];
		let own = [...(nights[0]?.own ?? [])];
		const key = () => `1:${i + 1}`;
		return {
			played,
			ended,
			// What users have done by now.
			users: (now: number) => {
				for (const game of own) {
					if (game.at !== undefined && now >= game.at) {
						own = own.filter((other) => other !== game);
						if (game.live !== undefined) {
							byHand.push(now + game.live);
						}
					}
				}
			},
			day: (now: number): ClockDay | undefined => {
				const night = nights[i];
				if (!night) {
					return undefined;
				}
				const all = [...night.tips, ...(night.own ?? []).map(() => 20 * 60)];
				const left = tips.length + own.length;
				const clockTill = Math.max(...live.filter((till) => till > now));
				const hand = byHand.some((till) => till > now);
				return {
					key: key(),
					begun: left < all.length,
					due: left === 0,
					atStop: false,
					fromEt: clockFrom(all),
					toEt: playoffClockTo(all),
					tips,
					waits: {
						tids: own.map(({ tid }) => tid),
						live: hand || clockTill > now,
						...(!hand && clockTill > now ? { liveTill: clockTill } : {}),
					},
				};
			},
			tips: (through: number, now: number, clock: LeagueClock) => {
				for (const tip of tips.filter((tip) => tip <= through)) {
					const tipAt = clockReaches(clock, tip);
					played.push({ key: key(), tip, at: now, tipAt });
					live.push(tipAt + GAME * msPerClockMinute(clock));
				}
				tips = tips.filter((tip) => tip > through);
			},
			close: (now: number) => {
				assert.lengthOf(tips, 0, "ended with games still to tip");
				assert.lengthOf(own, 0, "ended with a user's game not played");
				assert.isFalse(
					[...live, ...byHand].some((till) => till > now),
					"ended with a game still live",
				);
				ended.push({ key: key(), at: now });
				i += 1;
				tips = [...(nights[i]?.tips ?? [])];
				own = [...(nights[i]?.own ?? [])];
			},
			// One Day, pressed by whoever is in charge of simming.
			oneDay: (now: number) => {
				ended.push({ key: key(), at: now });
				i += 1;
				tips = [...(nights[i]?.tips ?? [])];
				own = [...(nights[i]?.own ?? [])];
			},
		};
	};

	const run = (
		l: ReturnType<typeof league>,
		{
			from,
			to,
			turn,
			asleep,
			rules = [rule()],
		}: {
			from: number;
			to: number;
			turn?: ClockTurn;
			asleep?: [number, number];
			rules?: ScheduleRule[];
		},
	) => {
		const shown: { now: number; clock: LeagueClock | undefined }[] = [];
		for (let now = from; now < to; now += 1000) {
			l.users(now);
			if (asleep && now >= asleep[0] && now < asleep[1]) {
				continue;
			}
			for (let i = 0; i < 20; i++) {
				const day = l.day(now);
				if (!day) {
					return { turn, shown };
				}
				const plan = planClock({ now, day, turn, blockAt: blocks(rules) });
				turn = plan.turn;
				if (plan.step.type === "wait") {
					assert.isTrue(
						plan.step.until === undefined || plan.step.until > now,
						"never waits for a time gone by",
					);
					shown.push({ now, clock: plan.clock });
					break;
				}
				if (plan.step.type === "tips") {
					l.tips(plan.step.through, now, plan.clock!);
				} else {
					l.close(now);
				}
				assert.isBelow(i, 19, "the same thing over and over");
			}
		}
		return { turn, shown };
	};

	// Every game was simmed as the clock got to its tip.
	const onTime = (l: ReturnType<typeof league>) => {
		for (const { at: when, tipAt } of l.played) {
			assert.isAtLeast(when, tipAt - 250);
			assert.isBelow(when, tipAt + 1000);
		}
	};

	const NIGHT = [19 * 60, 19 * 60 + 30, 21 * 60 + 30, 22 * 60 + 30];

	test("the clock goes on till the last game is over", () => {
		assert.strictEqual(playoffClockTo(NIGHT), 25 * 60);
		// (Afternoon games only: midnight, as any day.)
		assert.strictEqual(playoffClockTo([15 * 60]), CLOCK_CLOSES);
		const clock: LeagueClock = {
			opensAt: at(12),
			closesAt: at(12, 20),
			fromEt: 18 * 60 + 30,
			toEt: 25 * 60,
		};
		assert.strictEqual(formatClock(clock, at(12)), "6:30 PM ET");
		assert.strictEqual(formatClock(clock, at(12, 20)), "1:00 AM ET");
		assert.strictEqual(formatClock(clock, at(15)), "1:00 AM ET");
		assert.closeTo(clockTime(clock, clockReaches(clock, 1450)), 1450, 1e-6);
	});

	test("night after night when nobody is waited for", () => {
		const l = league([{ tips: NIGHT }, { tips: NIGHT }, { tips: [15 * 60] }]);
		run(l, { from: at(12), to: at(13, 1) });
		onTime(l);
		assert.lengthOf(l.played, 9);
		assert.deepStrictEqual(l.ended, [
			{ key: "1:1", at: at(12, 20) },
			{ key: "1:2", at: at(12, 40) },
			{ key: "1:3", at: at(13) },
		]);
	});

	test("a user's own game played in time: the night ends on time", () => {
		const l = league([
			{ tips: NIGHT, own: [{ tid: 7, at: at(12, 6), live: 5 * MIN }] },
			{ tips: NIGHT },
		]);
		const { turn } = run(l, { from: at(12), to: at(12, 41) });
		onTime(l);
		assert.isUndefined(turn!.waiting);
		assert.deepStrictEqual(l.ended, [
			{ key: "1:1", at: at(12, 20) },
			{ key: "1:2", at: at(12, 40) },
		]);
	});

	test("a user's own game not played: the night waits for it, however long", () => {
		const l = league([{ tips: NIGHT, own: HAND }, { tips: NIGHT }]);
		const { turn, shown } = run(l, { from: at(12), to: at(23) });
		onTime(l);
		assert.lengthOf(l.played, 4);
		assert.lengthOf(l.ended, 0);
		assert.isTrue(turn!.waiting);
		// (Its clock stays where it stopped, the same all along.)
		const clocks = new Set(shown.map(({ clock }) => JSON.stringify(clock)));
		assert.strictEqual(clocks.size, 1);
		assert.strictEqual(formatClock(shown.at(-1)!.clock!, at(23)), "1:00 AM ET");
	});

	test("waited for, then watched live: the night ends at its final", () => {
		const l = league([
			{ tips: NIGHT, own: [{ tid: 7, at: at(12, 43), live: 6 * MIN }] },
			{ tips: NIGHT },
			{ tips: NIGHT },
		]);
		run(l, { from: at(12), to: at(13, 41) });
		// (12:49 leaves the next night 11 of its 20 minutes: it starts at once,
		// its games one after another over what's left.)
		onTime(l);
		assert.deepStrictEqual(l.ended, [
			{ key: "1:1", at: at(12, 49) },
			{ key: "1:2", at: at(13) },
			{ key: "1:3", at: at(13, 20) },
		]);
		const second = l.played.filter(({ key }) => key === "1:2");
		assert.lengthOf(new Set(second.map(({ at: when }) => when)), 4);
	});

	test("too little of the stretch left: the next night has the next one", () => {
		const l = league([
			{ tips: NIGHT, own: [{ tid: 7, at: at(12, 53) }] },
			{ tips: NIGHT },
		]);
		const { shown } = run(l, { from: at(12), to: at(13, 21) });
		onTime(l);
		assert.deepStrictEqual(l.ended, [
			{ key: "1:1", at: at(12, 53) },
			{ key: "1:2", at: at(13, 20) },
		]);
		assert.isTrue(
			l.played
				.filter(({ key }) => key === "1:2")
				.every(({ at: when }) => when >= at(13)),
		);
		const between = shown.find(({ now }) => now === at(12, 55))!;
		assert.strictEqual(between.clock!.opensAt, at(13));
	});

	test("two users: the night waits for both", () => {
		const l = league([
			{
				tips: NIGHT,
				own: [
					{ tid: 7, at: at(12, 25) },
					{ tid: 8, at: at(12, 47) },
				],
			},
		]);
		run(l, { from: at(12), to: at(13) });
		assert.deepStrictEqual(l.ended, [{ key: "1:1", at: at(12, 47) }]);
	});

	test("only users' own games tonight, and none played yet", () => {
		const l = league([
			{ tips: [], own: [{ tid: 7, at: at(18, 30) }] },
			{ tips: NIGHT },
		]);
		const { shown } = run(l, { from: at(12), to: at(18, 41) });
		assert.deepStrictEqual(l.ended, [
			{ key: "1:1", at: at(18, 30) },
			{ key: "1:2", at: at(18, 40) },
		]);
		assert.lengthOf(
			new Set(
				shown
					.filter(({ now }) => now < at(18, 30))
					.map(({ clock }) => JSON.stringify(clock)),
			),
			1,
		);
	});

	test("a game that runs past the night's end is waited for", () => {
		// (Two overtimes: 29 minutes more on the clock than the others.)
		const l = league([{ tips: NIGHT, own: [] }, { tips: NIGHT }]);
		const long = at(12, 20) + 40_000;
		const { turn } = run(l, { from: at(12), to: at(12, 19) });
		const l2 = league([{ tips: NIGHT }, { tips: NIGHT }], { liveTill: long });
		l2.tips(24 * 60, at(12, 19), {
			opensAt: at(12),
			closesAt: at(12, 20),
			fromEt: 18 * 60 + 30,
			toEt: 25 * 60,
		});
		run(l2, { from: at(12, 19), to: at(12, 41), turn });
		assert.deepStrictEqual(l2.ended, [
			{ key: "1:1", at: long },
			{ key: "1:2", at: at(12, 40) },
		]);
	});

	test("the season's last games still live: no playoff game tips before they're over", () => {
		for (const [till, end] of [
			[at(12, 3), at(12, 20)],
			[at(12, 14), at(12, 40)],
		] as const) {
			const l = league([{ tips: NIGHT }], { liveTill: till });
			const { shown } = run(l, { from: at(12), to: at(12, 41) });
			onTime(l);
			assert.isTrue(l.played.every(({ at: when }) => when >= till));
			assert.deepStrictEqual(l.ended, [{ key: "1:1", at: end }]);
			// (And it's known from the first when it starts.)
			assert.isAtLeast(shown[0]!.clock!.opensAt, till - 1);
		}
	});

	test("one of them watched by hand: it starts once that's over", () => {
		const l = league([{ tips: NIGHT, own: [] }]);
		const day = l.day(at(12))!;
		const live = {
			...day,
			waits: { tids: [], live: true },
		};
		const plan = planClock({
			now: at(12),
			day: live,
			turn: undefined,
			blockAt: blocks([rule()]),
		});
		assert.deepStrictEqual(plan, {
			turn: undefined,
			step: { type: "wait", until: undefined },
			clock: undefined,
		});
		run(l, { from: at(12, 4), to: at(12, 21), turn: plan.turn });
		onTime(l);
		assert.deepStrictEqual(l.ended, [{ key: "1:1", at: at(12, 20) }]);
	});

	test("One Day while the night waits moves the league on", () => {
		const l = league([{ tips: NIGHT, own: HAND }, { tips: NIGHT }]);
		const { turn } = run(l, { from: at(12), to: at(12, 45) });
		l.oneDay(at(12, 45));
		run(l, { from: at(12, 45), to: at(13, 1), turn });
		onTime(l);
		assert.deepStrictEqual(l.ended, [
			{ key: "1:1", at: at(12, 45) },
			{ key: "1:2", at: at(13) },
		]);
	});

	test("asleep through some of the night: what's left is still played one by one", () => {
		for (const [asleep, end] of [
			// Back before the night's time is up: the ones missed at once.
			[[at(12, 3), at(12, 9)], at(12, 20)],
			// Back in a later stretch.
			[[at(12, 3), at(12, 25)], at(12, 40)],
			[[at(12, 3), at(12, 35)], at(13)],
			[[at(12, 3), at(20, 1)], at(20, 20)],
		] as [[number, number], number][]) {
			const l = league([{ tips: NIGHT }]);
			run(l, { from: at(12), to: at(20, 21), asleep });
			assert.deepStrictEqual(l.ended, [{ key: "1:1", at: end }]);
			if (end > at(12, 20)) {
				onTime(l);
			}
		}
	});

	test("asleep before the night's first tip: it's the stretch's it wakes in", () => {
		const l = league([{ tips: NIGHT }]);
		run(l, { from: at(12), to: at(16, 41), asleep: [at(12, 1), at(16, 2)] });
		onTime(l);
		assert.deepStrictEqual(l.ended, [{ key: "1:1", at: at(16, 20) }]);
	});

	test("another device takes over: mid-night it goes on, a night waiting goes on waiting", () => {
		const l = league([
			{ tips: NIGHT, own: [{ tid: 7, at: at(12, 50) }] },
			{ tips: NIGHT },
		]);
		const first = run(l, { from: at(12), to: at(12, 5) }).shown.at(-1)!;
		// (Nothing of the first device's is known to it: the same clock.)
		const second = run(l, { from: at(12, 5), to: at(12, 45) });
		assert.deepStrictEqual(second.shown[0]!.clock, first.clock);
		const third = run(l, { from: at(12, 45), to: at(13, 1) });
		onTime(l);
		assert.isTrue(third.shown[0]!.clock!.closesAt <= at(12, 45));
		assert.deepStrictEqual(l.ended, [
			{ key: "1:1", at: at(12, 50) },
			{ key: "1:2", at: at(13) },
		]);
	});
});
