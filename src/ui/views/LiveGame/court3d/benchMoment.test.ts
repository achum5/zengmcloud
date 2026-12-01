import { assert, describe, test } from "vitest";
import type { CourtTimeline, Fx } from "./director.ts";
import { benchDoing, type BenchSeat, benchWorn } from "./benchLife.ts";
import type { AnimName } from "./poses.ts";

// What a bench does about a play is about the moment it comes in (Alex
// 2026-12-01: "make it actually pertain to that player what they are doing
// and the stage of the game in the moment"): from his 1080p games, a bench
// sits through an ordinary basket early on, claps a three, is up for a dunk
// on somebody - and on its feet and going for everything in a close
// finish; for the deep bench's baskets at the end of a blowout, the
// starters go wild; well behind, nobody moves.

// A bench of twelve (team 0), the five who started on the floor, and one
// more off the bench who came on later.
const BENCH = [21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32];
const STARTER = 1;
const RESERVE = 9;
type Row = [number, number, number, number, number];
const tlOf = (fx: Fx[], board: Row[], off?: Map<number, number>) => {
	const tracks = new Map<number, { shown: [number, boolean][] }>();
	for (const pid of [1, 2, 3, 4, 5]) {
		tracks.set(pid, { shown: [[0, true]] });
	}
	tracks.set(RESERVE, {
		shown: [
			[-Infinity, false],
			[200_000, true],
		],
	});
	for (const pid of BENCH) {
		const t = off?.get(pid);
		tracks.set(pid, {
			shown:
				t === undefined
					? [[-Infinity, false]]
					: [
							[0, true],
							[t, false],
						],
		});
	}
	return {
		fx,
		board,
		tension: [],
		calm: [],
		tracks,
	} as unknown as CourtTimeline;
};
const sat: BenchSeat = (seat) => BENCH[seat];

const UP = new Set<AnimName>([
	"benchUpArms",
	"benchUpPoint",
	"benchUpFist",
	"benchUpClap",
	"benchUpHead",
	"benchUpTowel",
	"benchUpThree",
	"benchUpSwat",
	"benchUpProtest",
	"benchUpFive",
]);
const SAT = new Set<AnimName>([
	"benchClap",
	"benchFist",
	"benchJolt",
	"benchHead",
	"benchDrop",
	"benchThree",
	"benchPoint",
	"benchSwat",
	"benchProtest",
	"benchTravel",
]);
const FISTS = new Set<AnimName>(["benchFist", "benchUpFist"]);

// How the bench takes a play, over many of them: the share of its men
// doing something about it, up out of their chairs for it, and pumping a
// fist - and what they did.
const take = (
	play: (t: number) => Fx[],
	stand: (t: number) => Row,
	off?: (t: number) => Map<number, number>,
) => {
	let men = 0;
	let moved = 0;
	let up = 0;
	let fists = 0;
	const did = new Set<AnimName>();
	for (let k = 0; k < 40; k++) {
		const t = 400_000 + k * 47_000;
		const tl = tlOf(play(t), [stand(t)], off?.(t));
		BENCH.forEach((pid, seat) => {
			men++;
			const d = benchDoing(tl, pid, 0, seat, t + 1200, sat);
			if (!d || (!UP.has(d.anim) && !SAT.has(d.anim))) {
				return;
			}
			did.add(d.anim);
			moved++;
			up += UP.has(d.anim) ? 1 : 0;
			fists += FISTS.has(d.anim) ? 1 : 0;
		});
	}
	return { moved: moved / men, up: up / men, fists: fists / men, did };
};
// A basket of team 0's by `pid`: ordinary, or a three, a dunk, an and-one.
const basket =
	(pid: number, what?: "three" | "dunk" | "andOne") =>
	(t: number): Fx[] => [
		{ kind: "cheer", t, team: 0, pid },
		...(what ? [{ kind: "roar", t: t + 40, team: 0, pid, what } as Fx] : []),
	];
// The scoreboard as the play comes in: team 0's lead, the period, the
// seconds left in it.
const board = (lead: number, period: number, clock: number) => (t: number) =>
	[
		t - 5000,
		80 + Math.max(0, lead),
		80 + Math.max(0, -lead),
		period,
		clock,
	] as Row;

describe("the bench takes each play as the moment has it", () => {
	test("an ordinary basket early on: next to nobody moves, and no fist pumped", () => {
		const r = take(basket(STARTER), board(2, 1, 600));
		assert.isBelow(r.moved, 0.06);
		assert.strictEqual(r.fists, 0);
		assert.strictEqual(r.up, 0);
	});

	test("a three in the second quarter: some clap or hold up three, nobody up", () => {
		const r = take(basket(STARTER, "three"), board(4, 2, 300));
		assert.isAbove(r.moved, 0.25);
		assert.isBelow(r.moved, 0.85);
		assert.isBelow(r.up, 0.04);
		assert.isTrue(r.did.has("benchThree"));
	});

	test("the lead taken in the last minute: the whole bench goes", () => {
		const r = take(basket(STARTER, "three"), board(-1, 4, 50));
		assert.isAbove(r.moved, 0.9);
		assert.isAbove(r.up, 0.6);
		// Even an ordinary one then.
		const two = take(basket(STARTER), board(-1, 4, 50));
		assert.isAbove(two.moved, 0.6);
		assert.isAbove(two.up, 0.2);
	});

	test("a fist pumped only for a moment that calls for it", () => {
		// (An and-one, a run, the lead taken late - not a layup in the first.)
		const big = take(basket(STARTER, "andOne"), board(-1, 4, 200));
		assert.isAbove(big.fists, 0.1);
		for (const [lead, period, clock] of [
			[2, 1, 600],
			[10, 2, 400],
			[-6, 3, 500],
		] as const) {
			const r = take(basket(STARTER), board(lead, period, clock));
			assert.strictEqual(r.fists, 0, `${lead} ${period} ${clock}`);
		}
	});

	test("well ahead late, the starters go wild for the deep bench's baskets, not their own", () => {
		const theirs = take(basket(STARTER, "three"), board(24, 4, 240));
		const deep = take(basket(RESERVE, "three"), board(24, 4, 240));
		assert.isBelow(theirs.up, 0.05);
		assert.isAbove(deep.up, 0.4);
	});

	test("well behind, nobody moves for the other team's dunk; in a close finish, hands on heads", () => {
		const dunk = (t: number): Fx[] => [
			{ kind: "cheer", t, team: 1, pid: 50 },
			{ kind: "roar", t: t + 40, team: 1, pid: 50, what: "dunk" },
		];
		const behind = take(dunk, board(-22, 3, 300));
		assert.strictEqual(behind.moved, 0);
		const close = take(dunk, board(1, 4, 40));
		assert.isAbove(close.moved, 0.4);
		assert.isTrue(
			close.did.has("benchHead") || close.did.has("benchUpHead"),
			[...close.did].join(),
		);
	});

	test("a foul called on them: a man or two throw their arms out; late in a close one, more of them", () => {
		const foul = (t: number): Fx[] => [
			{ kind: "whistle", t, team: 1, call: "shootingFoul" },
		];
		const early = take(foul, board(3, 1, 500));
		assert.isBelow(early.moved, 0.35);
		assert.isTrue(early.did.has("benchProtest"));
		assert.strictEqual(early.up, 0);
		const late = take(foul, board(-2, 4, 60));
		assert.isAbove(late.moved, Math.max(0.4, early.moved * 2));
		assert.isBelow(late.up, 0.25);
	});

	test("a charge drawn, a travel called on them: pointing, clapping, the travel rolled", () => {
		const charge = take(
			(t) => [{ kind: "whistle", t, team: 0, call: "offensive" }],
			board(0, 3, 400),
		);
		assert.isAbove(charge.moved, 0.3);
		assert.isTrue(charge.did.has("benchPoint") || charge.did.has("benchClap"));
		const travel = take(
			(t) => [{ kind: "whistle", t, team: 0, call: "travel" }],
			board(0, 2, 400),
		);
		assert.isAbove(travel.moved, 0.03);
		assert.deepEqual([...travel.did], ["benchTravel"]);
	});

	test("up for a big one, men side by side slap hands - both at once, each to the other", () => {
		let fives = 0;
		let men = 0;
		for (let k = 0; k < 40; k++) {
			const t = 400_000 + k * 47_000;
			const tl = tlOf(basket(STARTER, "three")(t), [board(-1, 4, 50)(t)]);
			const at = t + 1200;
			const did = BENCH.map((pid, seat) =>
				benchDoing(tl, pid, 0, seat, at, sat),
			);
			did.forEach((d, seat) => {
				men++;
				if (d?.anim !== "benchUpFive") {
					return;
				}
				fives++;
				// (The man he slaps hands with: the next one along, one way or
				// the other, doing it with him - over the same moment, his hand
				// and his head the other way.)
				const w = [seat - 1, seat + 1].filter(
					(o) => did[o]?.anim === "benchUpFive" && did[o]!.t0 === d.t0,
				);
				assert.strictEqual(w.length, 1, `${t} ${seat}`);
				const o = w[0]!;
				const them = did[o]!;
				assert.strictEqual(them.t1, d.t1);
				assert.strictEqual(d.mirror === true, o > seat);
				assert.strictEqual(them.mirror === true, seat > o);
				assert.isBelow(d.look! * them.look!, 0);
			});
		}
		assert.isAbove(fives / men, 0.1);
		assert.isBelow(fives / men, 0.7);
		// Not for an ordinary one early, nor for the other team's.
		const early = take(basket(STARTER), board(2, 1, 600));
		assert.isFalse(early.did.has("benchUpFive"));
	});

	test("just off the floor, some men sit with a towel round the neck a few minutes; none who have not played", () => {
		let wore = 0;
		let stints = 0;
		for (let k = 0; k < 60; k++) {
			const off = 300_000 + k * 61_000;
			const tl = tlOf([], [], new Map(BENCH.map((pid) => [pid, off])));
			for (const pid of BENCH) {
				stints++;
				// (Not as he sits down, nor long after.)
				assert.isFalse(benchWorn(tl, pid, off + 2000));
				assert.isFalse(benchWorn(tl, pid, off + 400_000));
				const on = [20_000, 60_000, 85_000].filter((d) =>
					benchWorn(tl, pid, off + d),
				).length;
				// (Once it is on, it stays on a while.)
				assert.oneOf(on, [0, 3]);
				wore += on ? 1 : 0;
			}
		}
		assert.isAbove(wore / stints, 0.3);
		assert.isBelow(wore / stints, 0.6);
		const tl = tlOf([], []);
		for (const pid of BENCH) {
			assert.isFalse(benchWorn(tl, pid, 500_000));
		}
	});

	test("the shot clock run out on them: claps; late in a close one, up for it", () => {
		const stop = (t: number): Fx[] => [
			{ kind: "whistle", t, team: 0, call: "clock" },
		];
		const mid = take(stop, board(2, 2, 400));
		assert.isAbove(mid.moved, 0.2);
		assert.isTrue(mid.did.has("benchClap"));
		assert.isBelow(mid.up, 0.1);
		const late = take(stop, board(-1, 4, 45));
		assert.isAbove(late.up, 0.5);
		// (Not for the other bench.)
		const theirs = take(
			(t) => [{ kind: "whistle", t, team: 1, call: "clock" }],
			board(2, 2, 400),
		);
		assert.strictEqual(theirs.moved, 0);
	});

	test("a man just off the floor stays sat for what brings the rest up", () => {
		// (All of them just come off, a few seconds before.)
		const off = (t: number) => new Map(BENCH.map((pid) => [pid, t - 20_000]));
		const fresh = take(basket(STARTER, "dunk"), board(3, 3, 300));
		const blowing = take(basket(STARTER, "dunk"), board(3, 3, 300), off);
		assert.isBelow(blowing.up, fresh.up);
		assert.isBelow(blowing.moved, fresh.moved);
	});
});
