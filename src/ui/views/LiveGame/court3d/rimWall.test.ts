import { assert, describe, test } from "vitest";
import { GRAVITY } from "./bounce.ts";
import type { Act, BallSeg, CourtTimeline, Track } from "./director.ts";
import { armsDrawn, bodyPoint, floorSpotOf } from "./evaluate.ts";
import type { Pt } from "./geometry.ts";
import { type Body, bodyOf, MESH_BUILD } from "./poses.ts";
import { upAtTheShot } from "./rimWall.ts";
import { momentAt } from "./scene.ts";
import { compile } from "./testGame.ts";

// UP WITH HIM AT THE RIM (see rimWall.ts): whoever is really right there as a
// man finishes in close goes up with him.

const CONTESTS = ["contest", "contestTwo", "contestFace"];
const contestOf = (tr: Track) => tr.acts.find((a) => CONTESTS.includes(a.anim));

const man = (pid: number, team: 0 | 1, at: Pt, acts: Act[] = []): Track => ({
	pid,
	team,
	start: at,
	moves: [],
	acts,
	arms: [],
	faces: [],
	looks: [],
	shown: [[0, true]],
});
const RIM = { x: 88.75, y: 25 };
// A layup let go of 5 ft from the rim at 2000, off the floor at 1650.
const LAYUP: Act = {
	t0: 1400,
	t1: 2400,
	anim: "layup",
	look: RIM,
	jump: [0.25, 0.9, 1.9],
};
const finish = (them: Track[], by: Act = LAYUP): Track[] => {
	const ball: BallSeg[] = [
		{ kind: "hold", t0: 0, pid: 1, style: "hold" },
		{
			kind: "fly",
			t0: 2000,
			t1: 2400,
			from: { pid: 1 },
			to: { ...RIM, z: 10 },
		},
	];
	const shooter = man(1, 0, { x: 84, y: 25 }, [by]);
	const tl = {
		tracks: new Map([shooter, ...them].map((tr) => [tr.pid, tr])),
		ball,
	} as unknown as CourtTimeline;
	upAtTheShot(tl, () => 0.5);
	return them;
};
// (Enough of them that the odds are the odds.)
const many = (at: Pt, acts: () => Act[] = () => []) =>
	finish(Array.from({ length: 200 }, (_, i) => man(i + 10, 1, at, acts())));

describe("up with him at the rim", () => {
	test("right there: nearly all with a hand up, most off the floor, about as he is", () => {
		const them = many({ x: 86.5, y: 26 });
		const up = them.map(contestOf).filter((a) => a !== undefined);
		assert.isAbove(up.length, 180);
		const off = up.filter((a) => a.jump![2] > 0.5);
		assert.isAbove(off.length, 120);
		assert.isBelow(off.length, 185);
		for (const a of off) {
			const D = a.t1 - a.t0;
			const at = a.t0 + a.jump![0] * D;
			const down = a.t0 + a.jump![1] * D;
			assert.isAtLeast(at, 1650 - 30);
			assert.isAtMost(at, 1650 + 200);
			// (Up as long as a jump that high is.)
			assert.closeTo(
				(down - at) / 1000,
				2 * Math.sqrt((2 * a.jump![2]) / GRAVITY),
				1e-6,
			);
			assert.isBelow(a.t0, at);
			assert.isAbove(a.t1, down);
		}
	});

	test("out of reach, or his own team: not at all", () => {
		assert.strictEqual(many({ x: 78, y: 25 }).filter(contestOf).length, 0);
		const mate = man(3, 0, { x: 86, y: 25 });
		finish([mate]);
		assert.isUndefined(contestOf(mate));
	});

	test("boxing out already: up first, then round to put a body on somebody", () => {
		const them = many({ x: 86.5, y: 26 }, () => [
			{ t0: 1900, t1: 3200, anim: "boxOut", look: RIM },
		]);
		const both = them.filter(contestOf);
		assert.isAbove(both.length, 180);
		for (const tr of both) {
			assert.deepEqual(
				tr.acts.map((a) => a.anim === "boxOut"),
				[false, true],
			);
			assert.strictEqual(tr.acts[1]!.t0, tr.acts[0]!.t1);
		}
	});

	test("a block, a foul, the ball: his to finish", () => {
		const foul: Act = { t0: 1700, t1: 2300, anim: "hack", look: RIM };
		for (const tr of many({ x: 86.5, y: 26 }, () => [{ ...foul }])) {
			assert.deepEqual(tr.acts, [foul]);
		}
		// (Down again before he goes for the board.)
		const board: Act = { t0: 2300, t1: 3100, anim: "board", look: RIM };
		for (const tr of many({ x: 86.5, y: 26 }, () => [{ ...board }])) {
			const a = contestOf(tr);
			assert.deepEqual(tr.acts.at(-1), board);
			if (a) {
				assert.isAtMost(a.t1, board.t0);
			}
		}
	});

	// (A three let go of at 2000, off the floor at 1700.)
	const THREE: Act = {
		t0: 1200,
		t1: 2600,
		anim: "shoot",
		look: RIM,
		jump: [0.357, 0.75, 1.2],
	};
	const outAt = (d: number) => {
		const them = Array.from({ length: 200 }, (_, i) =>
			man(i + 10, 1, { x: 60 + d, y: 25 }),
		);
		const tl = {
			tracks: new Map(
				[man(1, 0, { x: 60, y: 25 }, [THREE]), ...them].map((tr) => [
					tr.pid,
					tr,
				]),
			),
			ball: [
				{ kind: "hold", t0: 0, pid: 1, style: "hold" },
				{
					kind: "fly",
					t0: 2000,
					t1: 3200,
					from: { pid: 1 },
					to: { ...RIM, z: 10 },
				},
			],
		} as unknown as CourtTimeline;
		upAtTheShot(tl, () => 0.5);
		return them.map(contestOf).filter((a) => a !== undefined);
	};

	test("a jumper: a hand up from right there, most off the floor", () => {
		const up = outAt(3);
		assert.isAbove(up.length, 160);
		const off = up.filter((a) => a.jump);
		assert.isAbove(off.length, 90);
		assert.isBelow(off.length, up.length);
		for (const a of up) {
			assert.isBelow(a.t0, 2000);
			assert.isAbove(a.t1, 2100);
			// (At where the ball is let go of, his jump on its way up or near the
			// top of it by then, and no great leap.)
			assert.strictEqual(a.aim, 2000);
			if (a.jump) {
				const at = a.t0 + a.jump[0] * (a.t1 - a.t0);
				assert.isBelow(at, 2000);
				assert.isBelow(a.jump[2], 1.5);
			}
		}
	});

	test("a jumper: his hand goes at the ball", () => {
		const { tl } = compile("a", 100);
		const bodies = new Map<number, Body>();
		const bodyFor = (pid: number) => {
			const body =
				bodies.get(pid) ??
				bodyOf(tl.gaits?.get(pid)?.inches ?? 79, 215, MESH_BUILD);
			bodies.set(pid, body);
			return body;
		};
		const roster = [...tl.tracks.keys()].map((pid) => ({ pid }));
		const near: number[] = [];
		const without: number[] = [];
		for (const tr of tl.tracks.values()) {
			for (const { aim, anim, t0, t1 } of tr.acts) {
				if (aim === undefined) {
					continue;
				}
				assert.include(CONTESTS, anim);
				assert.isBelow(t0, aim);
				assert.isAbove(t1, aim);
				const m = momentAt(tl, aim - 1, roster as never, bodyFor);
				const st = m.players.find((p) => p.pid === tr.pid);
				if (!st?.tap || !m.ball) {
					continue;
				}
				const { ball } = m;
				const body = bodyFor(tr.pid);
				const gap = (as: typeof st) => {
					const { armL, armR } = armsDrawn(as, body);
					return Math.min(
						...[armL, armR].map(({ end }) => {
							const p = bodyPoint(as, end);
							return Math.hypot(p.x - ball.x, p.y - ball.y, p.z - ball.z);
						}),
					);
				};
				near.push(gap(st));
				without.push(gap({ ...st, tap: undefined }));
			}
		}
		const mean = (v: number[]) => v.reduce((a, b) => a + b, 0) / v.length;
		assert.isAbove(near.length, 10);
		assert.isBelow(mean(near), mean(without) - 0.1);
	});

	test("a jumper: nobody from across the floor", () => {
		assert.strictEqual(outAt(12).length, 0);
	});

	test("a game staged: hardly anybody right there just watches it go", () => {
		const { tl } = compile("a", 100);
		let near = 0;
		let up = 0;
		for (const s of tl.ball) {
			if (s.kind !== "fly" || s.dead || !("pid" in s.from) || "pid" in s.to) {
				continue;
			}
			const by = tl.tracks.get(s.from.pid)!;
			const close = by.acts.some(
				(a) =>
					["layup", "fingerRoll", "scoop", "powerLayup", "floater"].includes(
						a.anim,
					) &&
					a.t0 <= s.t0 &&
					a.t1 >= s.t0,
			);
			const S = floorSpotOf(by, s.t0);
			if (!close || !S) {
				continue;
			}
			for (const tr of tl.tracks.values()) {
				const P = floorSpotOf(tr, s.t0);
				if (
					tr.team === by.team ||
					tr.pid < 0 ||
					!P ||
					Math.hypot(P.x - S.x, P.y - S.y) > 4
				) {
					continue;
				}
				near += 1;
				if (tr.acts.some((a) => a.t0 < s.t0 + 100 && a.t1 > s.t0 - 100)) {
					up += 1;
				}
			}
		}
		assert.isAbove(near, 10);
		assert.isAbove(up / near, 0.8);
	}, 300_000);
});
