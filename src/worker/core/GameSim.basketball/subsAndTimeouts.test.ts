import { assert, beforeAll, describe, test } from "vitest";
import { COLLEGE_RULES } from "../collegeLevel/rules.ts";
import { COLLEGE_SIM_OPTIONS } from "../collegeLevel/simGame.ts";
import {
	callsTime,
	COLLEGE_BREAKS,
	NBA_BREAKS,
	tvBreaks,
	type BreakChance,
} from "./breaks.ts";
import { Coach } from "./coach.ts";
import { simRealGame } from "./realGameForTests.ts";

// WHO PLAYS WHEN, AND WHEN PLAY STOPS FOR A TIMEOUT, AS IN THE NBA (play-by-play
// of 2023-24; how it was measured: threads/sim-engine/README.md).

type Turn = { team: number; from: number; to: number };

// A game's play-by-play: each man's turns on the floor [minutes], and its stops
const read = async (
	seed: number,
	options: Parameters<typeof simRealGame>[1] = {},
	numPlayersOnCourt = 5,
) => {
	const { events, result } = await simRealGame(seed, {
		inOrder: true,
		...options,
	});
	const period = (result.team[0].minutesPerPeriod ??
		(options?.rules?.quarterLength as number | undefined) ??
		12) as number;
	const numPeriods = options?.rules?.numPeriods ?? 4;
	const starters = result.team.map((t: any) =>
		t.player.filter((p: any) => p.stat.gs > 0).map((p: any) => p.id),
	);
	const since = new Map<number, number>();
	const teamOf = new Map<number, number>(
		result.team.flatMap((t: any, i: number) =>
			t.player.map((p: any) => [p.id, i]),
		),
	);
	for (const pid of starters.flat()) {
		since.set(pid, 0);
	}
	const turns: Turn[] = [];
	let quarter = 1;
	let clock = period;
	const now = () =>
		quarter <= numPeriods
			? quarter * period - clock
			: numPeriods * period + (quarter - numPeriods) * 5 - clock;
	let putIn = 0;
	// How many of the men who opened the game open the second half
	let openSecondHalf: number | undefined;
	// The man at the line, with more to come
	const changedAtTheLine: number[] = [];
	const lines = (events as any[]).filter(
		(e) => e.type !== "stat" && e.type !== "init",
	);
	for (const [i, e] of lines.entries()) {
		if (e.type === "period" || e.type === "overtime") {
			quarter = e.type === "period" ? e.period : quarter + 1;
		}
		if (typeof e.clock === "number") {
			clock = e.clock / 60;
		}
		if (e.type === "sub") {
			for (const pid of e.pidsOff) {
				assert(since.has(pid), "off the floor who was on it");
				turns.push({
					team: teamOf.get(pid)!,
					from: since.get(pid)!,
					to: now(),
				});
				since.delete(pid);
			}
			for (const pid of e.pids) {
				assert(!since.has(pid), "on the floor who was off it");
				since.set(pid, now());
			}
			putIn += e.pids.length;
			const next = lines.slice(i + 1).find((x) => x.type !== "sub");
			if (next && /^(ft|missFt)$/.test(next.type)) {
				const before = lines
					.slice(0, i)
					.findLast((x) => x.type !== "sub" && x.type !== "timeouts");
				if (
					before.type !== "timeout" &&
					(before.pidShooting ?? before.pid) === next.pid
				) {
					changedAtTheLine.push(
						...e.pidsOff.filter((x: any) => x === next.pid),
					);
				}
			}
		}
		for (const t of [0, 1]) {
			assert.strictEqual(
				[...since.keys()].filter((pid) => teamOf.get(pid) === t).length,
				numPlayersOnCourt,
			);
		}
		if (
			openSecondHalf === undefined &&
			quarter === 3 &&
			(/^fga/.test(e.type) || e.type === "tov")
		) {
			openSecondHalf = starters
				.flat()
				.filter((pid: number) => since.has(pid)).length;
		}
	}
	return {
		turns,
		putIn,
		openSecondHalf: openSecondHalf ?? 0,
		changedAtTheLine,
		timeouts: lines.filter((e) => e.type === "timeout"),
		overtimes: lines.filter((e) => e.type === "overtime").length,
		result,
	};
};

const average = (xs: number[]) => xs.reduce((a, b) => a + b, 0) / xs.length;

describe("whole games", () => {
	const GAMES = 40;
	const games: Awaited<ReturnType<typeof read>>[] = [];

	beforeAll(async () => {
		for (let seed = 1; seed <= GAMES; seed++) {
			games.push(await read(seed));
		}
	}, 60_000);

	test("47 men put in a game, seven minutes a turn", () => {
		assert.closeTo(average(games.map((x) => x.putIn)), 48, 8);
		const lengths = games
			.flatMap((x) => x.turns.map((t) => t.to - t.from))
			.sort((a, b) => a - b);
		assert.closeTo(lengths[Math.floor(lengths.length / 2)]!, 7, 1.2);
	});

	test("the starters open the second half", () => {
		assert.isAbove(average(games.map((x) => x.openSecondHalf)), 9.5);
	});

	test("nobody goes off in the middle of his free throws", () => {
		assert.deepEqual(
			games.flatMap((x) => x.changedAtTheLine),
			[],
		);
	});

	test("10 timeouts a game, no team over its seven", () => {
		assert.closeTo(average(games.map((x) => x.timeouts.length)), 10.5, 1.5);
		for (const { timeouts, overtimes } of games) {
			for (const t of [0, 1]) {
				const his = timeouts.filter((e: any) => e.t === t);
				// (And two of its own for each overtime.)
				assert.isAtMost(his.length, NBA_BREAKS.timeouts + 2 * overtimes);
				assert(his.every((e: any) => e.official !== true && e.numLeft >= 0));
			}
		}
	});
});

test("college: television's timeouts are nobody's", async () => {
	const games: Awaited<ReturnType<typeof read>>[] = [];
	for (let seed = 9001; seed <= 9010; seed++) {
		games.push(
			await read(seed, { rules: COLLEGE_RULES, options: COLLEGE_SIM_OPTIONS }),
		);
	}
	const official = (x: (typeof games)[number]) =>
		x.timeouts.filter((e) => e.official).length;
	assert.closeTo(average(games.map(official)), 6, 1.2);
	for (const x of games) {
		for (const t of [0, 1]) {
			assert.isAtMost(
				x.timeouts.filter((e) => e.t === t && !e.official).length,
				// (And two of its own for each overtime.)
				COLLEGE_BREAKS.timeouts + 2 * x.overtimes,
			);
		}
	}
});

test("other rules: always a whole five out there", async () => {
	for (const rules of [
		{ numPlayersOnCourt: 3 },
		{ numPeriods: 2, quarterLength: 20 },
		{ numPeriods: 6, quarterLength: 2 },
		{ foulsNeededToFoulOut: 2 },
		{ elam: true },
	]) {
		for (let seed = 1; seed <= 3; seed++) {
			const { result } = await read(
				seed,
				{ rules },
				rules.numPlayersOnCourt ?? 5,
			);
			assert.isAbove(result.team[0].stat.pts, 0);
		}
	}
});

describe("breaks", () => {
	test("television's: under 7:00 and 3:00, in college every four minutes", () => {
		assert.deepEqual(tvBreaks(NBA_BREAKS, 12), [420, 180]);
		assert.deepEqual(tvBreaks(COLLEGE_BREAKS, 20), [960, 720, 480, 240]);
		assert.deepEqual(tvBreaks(NBA_BREAKS, 5), []);
	});

	test("a coach stops a run, not one just stopped", () => {
		const usual: BreakChance = {
			lost: 2,
			since: 150,
			left: 400,
			owed: false,
			soon: false,
			lastPeriod: false,
			whistle: false,
			has: 5,
			of: 7,
			played: 0.3,
			spare: false,
		};
		assert.isBelow(callsTime(usual), 0.15);
		assert.isAbove(callsTime({ ...usual, lost: 10 }), 3 * callsTime(usual));
		assert.isBelow(callsTime({ ...usual, lost: 10, since: 5 }), 0.03);
		assert.isBelow(callsTime({ ...usual, left: 5 }), 0.01);
	});
});

describe("the coach", () => {
	const makePlayers = () =>
		["PG", "G", "GF", "F", "C", "G", "F", "GF", "C", "PG"].map((pos, i) => ({
			id: i,
			pos,
			valueNoPot: 75 - 4 * i,
			compositeRating: { endurance: 0.5 },
		})) as any[];
	const usual = { tires: 1, playsTheBest: 1 };

	test("leaves fresh men out there, rests spent ones, brings them back", () => {
		const players = makePlayers();
		const coach = new Coach(players, usual);
		const worth = players.map(() => 1);
		const ask = (on: any[]) =>
			coach.changes({ on, worth, stop: "whistle", restNears: 0 });
		const starters = players.slice(0, 5);
		coach.settle(120, starters);
		assert.deepEqual(ask(starters), starters);
		coach.settle(11 * 60, starters);
		const second = ask(starters);
		const resting = starters.filter((p) => !second.includes(p));
		assert.isAbove(resting.length, 0);
		coach.settle(19 * 60, second);
		const third = ask(second);
		assert(resting.every((p) => third.includes(p)));
	});

	test("one who can't play goes off, the man at the line stays", () => {
		const players = makePlayers();
		const coach = new Coach(players, usual);
		const on = players.slice(0, 5);
		const hurt = players.map((_, i) => (i === 0 ? -Infinity : 1));
		const call = { on, worth: hurt, stop: "whistle", restNears: 0 } as const;
		assert(!coach.changes(call).includes(players[0]));
		assert(coach.changes({ ...call, stays: players[0] }).includes(players[0]));
	});
});
