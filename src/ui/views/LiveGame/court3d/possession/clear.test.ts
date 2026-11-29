import { assert, describe, test } from "vitest";
import type { BallSeg, Move, Track } from "../director.ts";
import type { Side } from "../geometry.ts";
import { clearOfTheBall } from "./clear.ts";

const man = (pid: number, team: Side, moves: Move[]): Track => ({
	pid,
	team,
	start: { ...moves[0]!.from },
	moves,
	acts: [],
	arms: [],
	faces: [],
	looks: [],
	shown: [[0, true]],
});

// Where his runs have him at t, straight along them (near enough).
const at = (tr: Track, t: number) => {
	let p = tr.start;
	for (const m of tr.moves) {
		if (m.t0 > t) {
			break;
		}
		if (t < m.t1) {
			const u = (t - m.t0) / (m.t1 - m.t0);
			return {
				x: m.from.x + (m.to.x - m.from.x) * u,
				y: m.from.y + (m.to.y - m.from.y) * u,
			};
		}
		p = m.to;
	}
	return p;
};

const nearest = (a: Track, b: Track, t0: number, t1: number) => {
	let d = Infinity;
	for (let t = t0; t <= t1; t += 50) {
		const p = at(a, t);
		const q = at(b, t);
		d = Math.min(d, Math.hypot(p.x - q.x, p.y - q.y));
	}
	return d;
};

// The man with it brings it up the middle (team 0 goes at the rim at the
// left end); a teammate who threw it in from behind him runs up the floor
// faster, the same way.
const setUp = (thrownTo = false) => {
	const holder = man(1, 0, [
		{
			t0: 0,
			t1: 5000,
			from: { x: 84, y: 25 },
			to: { x: 44, y: 27 },
			anim: "dribble",
		},
	]);
	const trailer = man(2, 0, [
		{
			t0: 300,
			t1: 5000,
			from: { x: 92, y: 24 },
			to: { x: 20, y: 28 },
			anim: "run",
		},
	]);
	const tracks = new Map<number, Track>([
		[1, holder],
		[2, trailer],
	]);
	const ball: BallSeg[] = [
		{ kind: "hold", t0: 0, pid: 1, style: "dribble" },
		...(thrownTo
			? [
					{
						kind: "fly" as const,
						t0: 5200,
						t1: 5700,
						from: { pid: 1 },
						to: { pid: 2 },
					},
				]
			: [{ kind: "rest" as const, t0: 5200, at: { x: 44, y: 27, z: 0 } }]),
	];
	return { holder, trailer, tracks, ball };
};

describe("3D possession sim: up the floor clear of the ball", () => {
	test("a run up the floor past the man bringing it up goes wide of him", () => {
		const { holder, trailer, tracks, ball } = setUp();
		const before = nearest(holder, trailer, 300, 5000);
		const spacing = new Set<Move>([trailer.moves[0]!]);
		const bent = clearOfTheBall(tracks, ball, spacing);
		const after = nearest(holder, trailer, 300, 5000);
		assert.isBelow(before, 3, `went by at ${before.toFixed(1)} ft`);
		assert.isAtLeast(bent, 1);
		assert.isAbove(after, 7, `now by at ${after.toFixed(1)} ft`);
		// Same time, same place to get to - still the set's spacing run.
		const last = trailer.moves.at(-1)!;
		assert.strictEqual(last.t1, 5000);
		assert.deepEqual(last.to, { x: 20, y: 28 });
		assert.strictEqual(trailer.moves[0]!.t0, 300);
		for (const m of trailer.moves) {
			assert.isTrue(spacing.has(m));
		}
		for (let k = 1; k < trailer.moves.length; k++) {
			assert.strictEqual(trailer.moves[k]!.t0, trailer.moves[k - 1]!.t1);
		}
	});

	test("a man coming for the ball is left as he is", () => {
		const { trailer, tracks, ball } = setUp(true);
		assert.strictEqual(clearOfTheBall(tracks, ball), 0);
		assert.strictEqual(trailer.moves.length, 1);
	});

	test("in the half court, nothing changes", () => {
		const holder = man(1, 0, [
			{
				t0: 0,
				t1: 3000,
				from: { x: 28, y: 25 },
				to: { x: 14, y: 25 },
				anim: "dribble",
			},
		]);
		const cutter = man(2, 0, [
			{
				t0: 0,
				t1: 3000,
				from: { x: 34, y: 24 },
				to: { x: 6, y: 25 },
				anim: "run",
			},
		]);
		const tracks = new Map<number, Track>([
			[1, holder],
			[2, cutter],
		]);
		const ball: BallSeg[] = [
			{ kind: "hold", t0: 0, pid: 1, style: "dribble" },
			{ kind: "rest", t0: 3200, at: { x: 14, y: 25, z: 0 } },
		];
		assert.strictEqual(clearOfTheBall(tracks, ball), 0);
	});
});
