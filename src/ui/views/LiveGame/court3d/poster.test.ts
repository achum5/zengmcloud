import { assert, describe, test } from "vitest";
import type { Act, BallSeg, CourtTimeline, Fx, Track } from "./director.ts";
import { dunkThrough, dunkWayAt } from "./dunkThrough.ts";
import { runSpotOf } from "./evaluate.ts";
import type { Pt } from "./geometry.ts";
import { dunkedOn } from "./poster.ts";
import { compile } from "./testGame.ts";

// DUNKED ON (see poster.ts): a man in the way of a dunk goes up into it, and
// is knocked back off it.

const base = compile("a", 4).tl;
const RIM = { x: 88.75, y: 25 };
const man = (pid: number, team: 0 | 1, at: Pt): Track => ({
	pid,
	team,
	start: at,
	moves: [],
	acts: [],
	arms: [],
	faces: [],
	looks: [],
	shown: [[0, true]],
});
// Up at 2000 going straight at the rim at `pace` ft/s, it goes down at 2500,
// and he is down again at 2900.
const dunk = (
	pace: number,
	them: Track[],
	strong = 0.5,
	upTo?: number,
): { tl: CourtTimeline; made: ReturnType<typeof dunkedOn> } => {
	const by = man(1, 0, { x: 87.5 - 2.5 * pace, y: 25 });
	const to = { x: 87.5, y: 25 };
	by.moves = [
		{ t0: 0, t1: 2500, from: by.start, to, anim: "run", v0: pace, v1: pace },
		{ t0: 2500, t1: 2900, from: to, to: { x: 89, y: 25 }, anim: "run" },
	];
	const act: Act = {
		t0: 1600,
		t1: 3000,
		anim: "dunk",
		look: RIM,
		rim: { at: { ...RIM, z: 10 }, grip: [[0, 0]] },
		zKeys: [
			[0, 0],
			[400 / 1400, 0],
			[850 / 1400, 3.6],
			[1300 / 1400, 0],
			[1, 0],
		],
	};
	by.acts = [act];
	const ball: BallSeg[] = [
		{ kind: "hold", t0: 0, pid: 1, style: "hold" },
		{
			kind: "fly",
			t0: 2500,
			t1: 2560,
			from: { pid: 1 },
			to: { ...RIM, z: 10 },
		},
	];
	const fx: Fx[] = [{ kind: "dunk", t: 2560 }];
	const tl = {
		...base,
		tracks: new Map([by, ...them].map((tr) => [tr.pid, tr])),
		ball,
		fx,
		beats: [],
		shots: [],
		tension: [],
		fast: [],
		end: 20_000,
	} as unknown as CourtTimeline;
	const made = dunkedOn(
		tl,
		(pid, keys) => (pid !== 1 && keys[0] === "stre" ? strong : 0.5),
		undefined,
		upTo,
	);
	return { tl, made };
};
const gap = (a: Track, b: Track, t: number) => {
	const p = runSpotOf(a, t);
	const q = runSpotOf(b, t);
	return Math.hypot(p.x - q.x, p.y - q.y);
};

describe("dunked on", () => {
	test("who dunks it on him goes on through, slowed, never stopped dead", () => {
		const after = (poster: boolean) => {
			const { path } = dunkThrough(
				{
					loads: 320,
					up: 420,
					from: 2.6,
					hangs: true,
					holds: 95,
					wide: 0,
					keeps: "made",
					poster,
					top: 600,
					lets: 640,
				},
				{ anim: "dunk1", left: false, oneFoot: true, lob: false },
				0,
				{ x: RIM.x - 1.2, y: RIM.y - 1.1 },
				{ x: 0.28, y: 0.96 },
				11,
				RIM,
				{ x: RIM.x - 0.2, y: RIM.y - 0.72, z: 9.76 },
			);
			const at = (t: number) => dunkWayAt(path, t);
			return Math.hypot(at(900).x - at(800).x, at(900).y - at(800).y) * 10;
		};
		assert.isAbove(after(true), 11 * 0.6);
		assert.isBelow(after(true), 11 * 0.8);
		assert.isAbove(after(false), 11 * 0.85);
	});

	test("meaning to hang on it he holds himself back for it, as far as men do; faster than that he goes on through", () => {
		const dunked = (pace: number, holds: number) => {
			const { grip, path, weight } = dunkThrough(
				{
					loads: 320,
					up: 420,
					from: 3,
					hangs: true,
					holds,
					wide: 0,
					keeps: "made",
					poster: false,
					top: 700,
					lets: 740,
				},
				{ anim: "dunk", left: false, oneFoot: true, lob: false },
				0,
				{ x: RIM.x - 1, y: RIM.y - 1.25 },
				{ x: 0.62, y: 0.785 },
				pace,
				RIM,
				{ x: RIM.x - 0.48, y: RIM.y - 0.6, z: 9.76 },
			);
			const a = dunkWayAt(path, 940);
			const b = dunkWayAt(path, 1040);
			return {
				on: Math.max(0, ...grip.map((k) => k[1])),
				weight,
				goes: Math.hypot(a.x - b.x, a.y - b.y) * 10,
			};
		};
		for (const pace of [4, 6]) {
			const hung = dunked(pace, 400);
			assert.isAbove(hung.on, 0.99, `${pace}`);
			assert.isAbove(hung.weight, 0.35);
			assert.isBelow(hung.goes, pace * 1.05);
			assert.isAbove(hung.goes, pace * 0.4);
		}
		// (Meaning only to touch it on his way by, or too fast to hold on.)
		for (const [pace, holds] of [
			[6, 130],
			[14, 400],
		] as const) {
			const by = dunked(pace, holds);
			assert.strictEqual(by.on, 0);
			assert.isAbove(by.goes, pace * 0.7);
		}
	});

	test("in his way: up into him, they meet, and he is thrown back clear of him", () => {
		const d = man(9, 1, { x: 86.5, y: 25.6 });
		const { tl, made } = dunk(14, [d]);
		assert.strictEqual(made.length, 1);
		const { t, on, push } = made[0]!;
		const by = tl.tracks.get(1)!;
		assert.strictEqual(on, 9);
		assert.isAbove(t, 2000);
		assert.isBelow(t, 2500);
		assert.isAbove(push, 7);
		assert.closeTo(gap(by, d, t), 1.32, 0.12);
		// (Both of them up off the floor.)
		const up = d.acts.find((a) => a.knock)!;
		assert.strictEqual(up.t0, t);
		const [a, b, peak] = up.jump!;
		const u = -a / (b - a);
		assert.isAbove(4 * peak * u * (1 - u), 0.5);
		// (Never through him, and well clear of where he lands.)
		for (let s = t; s < 2900; s += 20) {
			assert.isAbove(gap(by, d, s), 0.9, `${s}`);
		}
		assert.isAbove(gap(by, d, 2900), 2.2);
		// The bench and the replay told of it.
		assert.strictEqual(tl.fx[0]!.on, 9);
		assert.isTrue(tl.fx[0]!.big);
	});

	test("weak, onto the floor; strong, on his feet - and back where he was going after", () => {
		for (const [strong, down] of [
			[0, true],
			[1.4, false],
		] as const) {
			const d = man(9, 1, { x: 86.5, y: 25.6 });
			const { made } = dunk(12, [d], strong);
			assert.strictEqual(made[0]!.how, down ? "down" : "step");
			assert.strictEqual(
				d.acts.some((a) => a.anim === "offFeet"),
				down,
			);
			const end = runSpotOf(d, 9000);
			assert.closeTo(end.x, 86.5, 0.05);
			assert.closeTo(end.y, 25.6, 0.05);
			// (Never quicker than a man goes, nor out of one place into another.)
			for (let s = 1000; s < 8000; s += 20) {
				const p = runSpotOf(d, s);
				const q = runSpotOf(d, s + 20);
				assert.isBelow(Math.hypot(p.x - q.x, p.y - q.y) / 0.02, 22, `${s}`);
			}
		}
	});

	test("nobody in his way, or laid over him slowly: as it was", () => {
		const off = man(9, 1, { x: 86, y: 31 });
		const behind = man(8, 1, { x: 76, y: 25 });
		const mate = man(3, 0, { x: 86.5, y: 25.5 });
		assert.strictEqual(dunk(14, [off, behind, mate]).made.length, 0);
		assert.strictEqual(
			dunk(4, [man(9, 1, { x: 86.8, y: 25.5 })]).made.length,
			0,
		);
		for (const tr of [off, behind, mate]) {
			assert.strictEqual(tr.acts.length + tr.moves.length, 0);
		}
	});

	test("not with the ball coming to him before he could be back for it", () => {
		const d = man(9, 1, { x: 86.5, y: 25.6 });
		assert.strictEqual(dunk(14, [d], 0.5, 3400).made.length, 0);
		assert.strictEqual(d.acts.length, 0);
	});
});
