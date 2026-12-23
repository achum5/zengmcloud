import { assert, describe, test } from "vitest";
import type { Act, BallSeg, CourtTimeline, Move, Track } from "./director.ts";
import type { Pt } from "./geometry.ts";
import { handOut } from "./signalArms.ts";
import { talkThroughout } from "./signals.ts";

// WHAT THEY SAY WITH THEIR HANDS (see signals.ts), read off a play laid out by
// hand: team 0 with it at the left-hand rim, five on five.

const HOLD = 9000;
const go = (t0: number, t1: number, from: Pt, to: Pt): Move =>
	({ t0, t1, from, to, anim: "run" }) as Move;
const man = (
	pid: number,
	team: 0 | 1,
	start: Pt,
	moves: Move[] = [],
	acts: Act[] = [],
): Track => ({
	pid,
	team,
	start,
	moves,
	acts,
	arms: [],
	faces: [],
	looks: [],
	shown: [[0, true]],
});
// (Team 0 goes at the rim on the left.)
const OURS: Pt[] = [
	{ x: 30, y: 25 },
	{ x: 26, y: 8 },
	{ x: 26, y: 42 },
	{ x: 8, y: 5 },
	{ x: 8, y: 45 },
];
const near = (p: Pt, k: number): Pt => ({
	x: p.x + (5.25 - p.x) * k,
	y: p.y + (25 - p.y) * k,
});
type Play = {
	theirs?: (p: Pt, i: number) => Pt;
	moves?: Map<number, Move[]>;
	acts?: Map<number, Act[]>;
	ball?: BallSeg[];
	base: number;
};
const played = ({ theirs, moves, acts, ball, base }: Play) => {
	const men = [
		...OURS.map((p, i) => man(base + i, 0, p)),
		...OURS.map((p, i) =>
			man(base + 5 + i, 1, theirs?.(p, i) ?? near(p, 0.15)),
		),
	].map((tr, i) => {
		tr.moves = (moves?.get(i) ?? []).map((m) => ({ ...m }));
		tr.acts = (acts?.get(i) ?? []).map((a) => ({ ...a }));
		return tr;
	});
	const tl = {
		tracks: new Map(men.map((tr) => [tr.pid, tr])),
		ball: ball ?? [
			{ kind: "hold", t0: 0, pid: base, style: "dribble" },
			{ kind: "rest", t0: HOLD, at: { x: 47, y: 25, z: 0.4 } },
		],
		beats: [],
		end: HOLD + 1000,
	} as unknown as CourtTimeline;
	return { tl, men };
};
const many = (play: Omit<Play, "base">, from?: number) =>
	Array.from({ length: 120 }, (_, k) => {
		const p = played({ ...play, base: 10 + k * 20 });
		talkThroughout(p.tl, () => 0.6, from);
		return p.men;
	});
const count = (plays: Track[][], who: number[], say: string[]) =>
	plays.reduce(
		(n, men) =>
			n +
			who.reduce(
				(m, i) => m + men[i]!.arms.filter((g) => say.includes(g.say!)).length,
				0,
			),
		0,
	);

describe("players talk with their hands", () => {
	test("with room he calls for it; with a man up on him he doesn't", () => {
		const open = many({
			theirs: (p, i) => (i === 1 ? near(p, 0.75) : near(p, 0.15)),
		});
		assert.isAbove(count(open, [1], ["hand", "show"]), 25);
		assert.isBelow(count(open, [2], ["hand", "show"]), 5);
		// (To the man who has it.)
		for (const men of open) {
			for (const g of men[1]!.arms) {
				if (g.say === "hand" || g.say === "show") {
					assert.strictEqual(g.at, men[0]!.pid);
				}
			}
		}
	});

	test("a screen coming, the man guarding the screener points it out", () => {
		const S = { x: 28, y: 22 };
		const screen = {
			moves: new Map([
				[1, [go(2500, 4000, OURS[1]!, S)]],
				[6, [go(2600, 4100, near(OURS[1]!, 0.15), { x: 25, y: 21 })]],
			]),
			acts: new Map([[1, [{ t0: 4000, t1: 4900, anim: "screen" } as Act]]]),
		};
		const called = many(screen).filter((men) =>
			men[6]!.arms.some(
				(g) =>
					g.say === "point" &&
					g.t0 > 2500 &&
					g.t0 < 3400 &&
					typeof g.at === "object",
			),
		).length;
		assert.isAbove(called, 35);
		assert.isBelow(called, 110);
	});

	test("switched, each points at the man he has now", () => {
		const S = { x: 28, y: 22 };
		const D0 = near(OURS[0]!, 0.15);
		const D1 = near(OURS[1]!, 0.15);
		const plays = many({
			moves: new Map([
				[1, [go(2500, 4000, OURS[1]!, S), go(4900, 5900, S, { x: 10, y: 16 })]],
				[0, [go(4200, 5200, OURS[0]!, { x: 28, y: 8 })]],
				[
					6,
					[
						go(2600, 4100, D1, { x: 25, y: 20 }),
						go(4300, 5300, { x: 25, y: 20 }, { x: 24, y: 9 }),
					],
				],
				[5, [go(4900, 5900, D0, { x: 9, y: 17 })]],
			]),
			acts: new Map([[1, [{ t0: 4000, t1: 4800, anim: "screen" } as Act]]]),
		});
		const told = (d: number, m: number) =>
			plays.filter((men) =>
				men[d]!.arms.some(
					(g) => g.say === "point" && g.at === men[m]!.pid && g.t0 > 4000,
				),
			).length;
		assert.isAbove(told(6, 0) + told(5, 1), 60);
	});

	test("one thing at a time, never with an arm in use, the same every time", () => {
		const acts = new Map([[1, [{ t0: 3000, t1: 5000, anim: "bump" } as Act]]]);
		const theirs = (p: Pt) => near(p, 0.6);
		const a = many({ theirs, acts });
		assert.deepStrictEqual(
			a.map((men) => men.map((tr) => tr.arms)),
			many({ theirs, acts }).map((men) => men.map((tr) => tr.arms)),
		);
		for (const men of a) {
			const all = men.flatMap((tr) => tr.arms);
			for (const tr of men) {
				for (const [i, g] of tr.arms.entries()) {
					assert.isAtLeast(g.t1 - g.t0, 400);
					assert.isAtMost(g.t1, HOLD);
					if (i > 0) {
						assert.isAbove(g.t0, tr.arms[i - 1]!.t1);
					}
				}
			}
			for (const g of men[1]!.arms) {
				assert.isTrue(g.t1 <= 3000 || g.t0 >= 5000);
			}
			// (Never a floor full of arms at once.)
			for (const g of all) {
				assert.isAtMost(
					all.filter((o) => o.t0 <= g.t0 && o.t1 > g.t0).length,
					3,
				);
			}
		}
		// Some never stop, some hardly say a word.
		const by = a.map((men) => men[2]!.arms.length + men[1]!.arms.length);
		assert.isAbove(Math.max(...by), Math.min(...by) + 1);
	});

	test("from a save point on, only what comes after it", () => {
		const theirs = (p: Pt) => near(p, 0.6);
		for (const men of many({ theirs }, HOLD + 1)) {
			assert.isEmpty(men.flatMap((tr) => tr.arms));
		}
	});

	test("an arm pointed out to the side is bent, the elbow under the hand", () => {
		const side = handOut(80, 0, 0.75, 0);
		assert.isAbove(side.el, 60);
		assert.isBelow(side.sh, 60);
		const ahead = handOut(0, 0, 0.99, 0);
		assert.isBelow(ahead.el, 20);
		assert.closeTo(ahead.sh, 90, 12);
	});
});
