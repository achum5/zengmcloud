import { assert, describe, test } from "vitest";
import type { CourtTimeline, Move, Track } from "./director.ts";
import {
	evalBall,
	evalPlayer,
	floorSpotOf,
	poseOf,
	withBody,
} from "./evaluate.ts";
import { NEAR_ROW, nearRowSeats } from "./geometry.ts";
import { goesAfterIt, intoSeats, looseBalls } from "./hustle.ts";
import { chaseShown } from "./lens.ts";
import { courtShow } from "./playback.ts";
import { bodyOf, skeleton } from "./poses.ts";
import { compile } from "./testGame.ts";

// A pass gets away from its man and bounces out over the near sideline, a
// man of the team that threw it so far from where it goes; another of his
// out on the floor.
type Pt = { x: number; y: number };
const base = compile("a", 4).tl;
const PASSER = 1;
const CHASER = 2;
const MATE = 3;
const RIVAL = 4;
const FREE = 1500;
const OUT = 3100;
const STOPS = 3900;
const END = 20_000;
const stood = (p: Pt): Move[] => [
	{ t0: 0, t1: END, from: p, to: p, anim: "walk" },
];
const man = (pid: number, team: 0 | 1, at: Pt): Track => ({
	pid,
	team,
	start: at,
	moves: stood(at),
	acts: [],
	arms: [],
	faces: [[0, 1]],
	looks: [],
	shown: [[0, true]],
});
const goesOut = (chaser: Pt, free = FREE): CourtTimeline => ({
	...base,
	tracks: new Map([
		[PASSER, man(PASSER, 0, { x: 40, y: 20 })],
		[CHASER, man(CHASER, 0, chaser)],
		[MATE, man(MATE, 0, { x: 55, y: 30 })],
		[RIVAL, man(RIVAL, 1, { x: 30, y: 30 })],
	]),
	ball: [
		{ kind: "hold", t0: 0, pid: PASSER, style: "hold" },
		{
			kind: "bounce",
			t0: free,
			t1: STOPS,
			from: { x: 41, y: 21, z: 4 },
			to: { x: 66, y: 58 },
			hops: 3,
			h0: 1.2,
		},
		{ kind: "rest", t0: STOPS, at: { x: 66, y: 58, z: 0.4 } },
		{ kind: "hold", t0: 15_000, pid: RIVAL, style: "hold" },
	],
	fx: [{ kind: "whistle", t: OUT, call: "out", team: 1 }],
	beats: base.beats,
	cuts: [],
	clips: undefined,
	end: END,
});
const FAR_OFF = { x: 58, y: 35 };
const keen = () => 1;
const gone = (tl: CourtTimeline) => goesAfterIt(tl, keen, -Infinity, 99);
const body = bodyOf();

describe("3D: he goes after a loose ball", () => {
	test("flat out for one on its way out of bounds, his hands where it was, too late", () => {
		const tl = goesOut(FAR_OFF);
		const [loose] = looseBalls(tl, -Infinity);
		assert.isTrue(loose!.out);
		const all = gone(tl);
		assert.lengthOf(all, 1);
		const [h] = all;
		assert.strictEqual(h!.tr.pid, CHASER);
		const { touch } = h!.dive;
		const st = withBody(evalPlayer(tl, CHASER, touch), body);
		const sk = skeleton(body, poseOf(st));
		const at = evalBall(tl, touch, () => body);
		const c = Math.cos(st.yaw);
		const s = Math.sin(st.yaw);
		const near = Math.min(
			...[sk.armR.tip!, sk.armL.tip!].map((p) =>
				Math.hypot(
					st.x + p.f * c + p.s * s - at.x,
					st.y + p.f * s - p.s * c - at.y,
				),
			),
		);
		assert.isBelow(near, 2);
		assert.isAbove(near, 0.2);
	});

	test("somebody near enough to walk to it, or too far off, or on the other side: not him", () => {
		assert.lengthOf(gone(goesOut({ x: 61, y: 47 })), 0);
		assert.lengthOf(gone(goesOut({ x: 5, y: 5 })), 0);
		const tl = goesOut(FAR_OFF);
		tl.fx[0]!.team = 0;
		assert.isEmpty(gone(tl).filter((h) => h.tr.team === 0));
	});

	test("a man with the ball coming to him stays on his feet", () => {
		const tl = goesOut(FAR_OFF);
		tl.ball[3] = { kind: "hold", t0: OUT + 1500, pid: CHASER, style: "hold" };
		assert.lengthOf(gone(tl), 0);
	});

	test("nothing of the game's changes, and everybody runs like a man", () => {
		const tl = goesOut(FAR_OFF);
		const was = JSON.stringify([tl.ball, tl.fx, tl.beats]);
		gone(tl);
		assert.strictEqual(JSON.stringify([tl.ball, tl.fx, tl.beats]), was);
		for (const tr of tl.tracks.values()) {
			for (let t = 0; t < 15_000; t += 50) {
				const a = floorSpotOf(tr, t)!;
				const b = floorSpotOf(tr, t + 50)!;
				assert.isBelow(Math.hypot(b.x - a.x, b.y - a.y) * 20, 23);
			}
		}
	});

	test("over the line and sat there, a teammate gives him both hands and he is up", () => {
		const tl = goesOut(FAR_OFF);
		const [h] = gone(tl);
		assert.strictEqual(h!.up?.mate.pid, MATE);
		const { t0, t1 } = h!.up!.his.act;
		const hands = (pid: number, t: number) => {
			const st = withBody(evalPlayer(tl, pid, t), body);
			const sk = skeleton(body, poseOf(st));
			const c = Math.cos(st.yaw);
			const s = Math.sin(st.yaw);
			return [sk.armR.end, sk.armL.end].map((p) => ({
				x: st.x + p.f * c + p.s * s,
				y: st.y + p.f * s - p.s * c,
				z: st.z + p.u,
			}));
		};
		const t = t0 + (t1 - t0) * 0.4;
		const [his] = hands(CHASER, t);
		const mates = hands(MATE, t);
		assert.isBelow(
			Math.min(
				...mates.map((m) =>
					Math.hypot(m.x - his!.x, m.y - his!.y, m.z - his!.z),
				),
			),
			0.7,
		);
		// (Sat on the floor before it, on his feet after.)
		const hips = (at: number) => {
			const st = withBody(evalPlayer(tl, CHASER, at), body);
			return st.z + skeleton(body, poseOf(st)).pelvis.u;
		};
		assert.isBelow(hips(t0 - 100), 1);
		assert.isAbove(hips(t1 + 300), 2.6);
	});

	test("flat on the floor: nothing of him through it, nor held up off it", () => {
		const tl = goesOut(FAR_OFF);
		const [h] = gone(tl);
		const { t0 } = h!.lost.act;
		for (let t = t0 + 700; t < t0 + 1300; t += 50) {
			const st = withBody(evalPlayer(tl, CHASER, t), body);
			const sk = skeleton(body, poseOf(st));
			const low = Math.min(
				...[sk.pelvis, sk.chest, sk.head, sk.legL.mid, sk.legR.mid].map(
					(p) => st.z + p.u,
				),
			);
			assert.isAbove(low, 0.05);
			assert.isBelow(low, 0.6);
			assert.isBelow(st.z + sk.chest.u, 1.6);
		}
	});

	// (At a run from here at it, he can't stop at the line.)
	const AT_A_RUN = [50, 56, 62, 68].flatMap((x) =>
		[24, 28, 32, 36, 40].map((y) => ({ x, y })),
	);
	const inSeats = () =>
		AT_A_RUN.flatMap((at) =>
			// (Loose for so long.)
			[FREE, 1100, 700].flatMap((free) => {
				const tl = goesOut(at, free);
				const was = JSON.stringify([tl.ball, tl.fx, tl.beats]);
				const [h] = gone(tl);
				assert.strictEqual(JSON.stringify([tl.ball, tl.fx, tl.beats]), was);
				return h && tl.chases?.[0]?.seats ? [{ tl, h }] : [];
			}),
		);

	test("too fast to stop, he is in between two of the people along the line, and back out of them", () => {
		const all = inSeats();
		assert.isAbove(all.length, 3);
		// (On his feet, as well as in their laps.)
		assert.isTrue(
			AT_A_RUN.some((at) =>
				[1100, 700, 300, 0].some((free) => {
					const tl = goesOut(at, free);
					const [l] = looseBalls(tl, -Infinity);
					return intoSeats(tl, tl.tracks.get(CHASER)!, l!, keen, "row");
				}),
			),
		);
		for (const { tl, h } of all) {
			const { there } = tl.chases![0]!;
			const at = floorSpotOf(h.tr, there + 300)!;
			assert.isAbove(at.y, NEAR_ROW.y - 3.2);
			assert.isBelow(at.y, NEAR_ROW.y + 0.5);
			assert.isAbove(
				Math.min(...nearRowSeats().map((x) => Math.abs(x - at.x))),
				0.5,
			);
			assert.isBelow(floorSpotOf(h.tr, h.lost.back)!.y, 50);
		}
	});

	test("out of their laps by a teammate's hand", () => {
		const { tl, h } = inSeats().find((x) => x.h.dive.take === "laps")!;
		assert.strictEqual(h.up?.mate.pid, MATE);
		const { t0, t1 } = h.up!.his.act;
		let best = Infinity;
		for (let t = t0; t < t1; t += 50) {
			const [a, b] = [CHASER, MATE].map((pid) => {
				const st = withBody(evalPlayer(tl, pid, t), body);
				const sk = skeleton(body, poseOf(st));
				const c = Math.cos(st.yaw);
				const s = Math.sin(st.yaw);
				return [sk.armR.end, sk.armL.end].map((p) => ({
					x: st.x + p.f * c + p.s * s,
					y: st.y + p.f * s - p.s * c,
					z: st.z + p.u,
				}));
			});
			for (const p of a!) {
				for (const q of b!) {
					best = Math.min(best, Math.hypot(p.x - q.x, p.y - q.y, p.z - q.z));
				}
			}
		}
		assert.isBelow(best, 0.7);
	});

	test("watched at real speed, and shown again from the floor once he is up", () => {
		const { tl } = inSeats()[0]!;
		const c = tl.chases![0]!;
		assert.isTrue(chaseShown(c));
		for (const [a, b] of tl.fast) {
			assert.isTrue(b <= c.t0 || a >= c.t1);
		}
		const again = courtShow(tl).replays.find((r) => r.cue === c.t1);
		const r = again!.replay();
		assert.strictEqual(r.pid, CHASER);
		assert.isBelow(r.from, c.t0);
		assert.isAbove(r.to, c.there);
	});
});
