import { assert, describe, test } from "vitest";
import { runsHimDown } from "./chaseDown.ts";
import type { BallSeg, CourtTimeline, Fx, Track } from "./director.ts";
import {
	armsDrawn,
	bodyPoint,
	evalPlayer,
	runSpotOf,
	withBody,
} from "./evaluate.ts";
import type { Pt } from "./geometry.ts";
import { bodyOf } from "./poses.ts";
import { compile } from "./testGame.ts";

// RUN DOWN FROM BEHIND (see chaseDown.ts): a man after the ball on a break
// goes and gets the shot in the air, on the run - when he is there to, and
// not when he isn't. When it is blocked, and by whom, is as it was.

const base = compile("a", 4).tl;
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
const GO = 5000;
const AT = 5140;
// In at the rim at `pace`, laid up at GO and blocked at AT: by a man coming
// in after him, `behind` feet back a second before it.
const blocked = (
	pace: number,
	behind: number,
	o: { upTo?: number; needed?: number } = {},
) => {
	const S = { x: 85, y: 22.5 };
	const by = man(1, 0, { x: S.x - (pace * GO) / 1000, y: S.y });
	by.moves = [
		{ t0: 0, t1: GO, from: by.start, to: S, anim: "run", v0: pace, v1: pace },
		// (On in under it, down past it.)
		{
			t0: GO,
			t1: 6000,
			from: S,
			to: { x: S.x + pace * 0.5, y: 24 },
			anim: "run",
			v0: pace,
			v1: 0,
		},
	];
	by.acts = [
		{
			t0: 4400,
			t1: 5450,
			anim: "layup",
			look: { x: 88.75, y: 25 },
			jump: [0.24, 0.93, 2.2],
		},
	];
	const him = man(2, 1, { x: S.x - behind - (pace * GO) / 1000, y: 20 });
	him.moves = [
		{
			t0: 0,
			t1: AT,
			from: him.start,
			to: { x: 86 - behind * 0.4, y: 20.5 },
			anim: "run",
			v0: pace,
			v1: pace,
		},
	];
	him.acts = [{ t0: 4700, t1: 5500, anim: "block", jump: [0.2, 0.9, 2.5] }];
	const needed = o.needed ?? 12_000;
	const ball: BallSeg[] = [
		{ kind: "hold", t0: 0, pid: 1, style: "hold" },
		{ kind: "fly", t0: GO, t1: AT, from: { pid: 1 }, to: { pid: 2 } },
		{
			kind: "fly",
			t0: AT,
			t1: AT + 900,
			from: { pid: 2 },
			to: { x: 78, y: 30, z: 0.4 },
		},
		{ kind: "hold", t0: needed, pid: 2, style: "hold" },
	];
	const fx: Fx[] = [{ kind: "block", t: AT, team: 1, pid: 2 }];
	const tl = {
		...base,
		tracks: new Map([by, him].map((tr) => [tr.pid, tr])),
		ball,
		fx,
		beats: [],
		shots: [],
		tension: [],
		fast: [],
		end: 20_000,
	} as unknown as CourtTimeline;
	const was = structuredClone(him.moves);
	const made = runsHimDown(tl, () => 0.5, undefined, o.upTo);
	return { tl, made, by, him, was };
};
const goes = (tr: Track, t: number) => {
	const a = runSpotOf(tr, t - 40);
	const b = runSpotOf(tr, t + 40);
	return Math.hypot(b.x - a.x, b.y - a.y) / 0.08;
};

describe("run down from behind", () => {
	test("goes and gets it in the air at a run, clear of him, and on by", () => {
		const { tl, made, by, him } = blocked(16, 5);
		assert.strictEqual(made.length, 1);
		const act = him.acts.find((a) => a.anim === "chaseDown")!;
		assert.isDefined(act);
		assert.isUndefined(him.acts.find((a) => a.anim === "block"));
		const D = act.t1 - act.t0;
		const up = act.t0 + act.jump![0] * D;
		const down = act.t0 + act.jump![1] * D;
		assert.isTrue(up < AT - 300 && down > AT + 300);
		// Off the floor well short of the rim, going, and as fast all the way
		// through the air: nothing up there to push off.
		assert.isAbove(88.75 - runSpotOf(him, up).x, 7);
		for (let t = up + 60; t < down - 60; t += 40) {
			assert.approximately(goes(him, t), goes(him, AT), 0.3);
		}
		assert.isAbove(goes(him, AT), 10);
		// By him, not through him.
		for (let t = up; t < down; t += 40) {
			const p = runSpotOf(him, t);
			const q = runSpotOf(by, t);
			assert.isAbove(Math.hypot(p.x - q.x, p.y - q.y), 1.3);
		}
		// No faster than a man, nor pulled up faster than his shoes hold.
		for (let t = 2600; t < 8000; t += 80) {
			assert.isBelow(goes(him, t), 23);
			assert.isBelow(Math.abs(goes(him, t + 80) - goes(him, t)) / 0.08, 30);
		}
		// When, and off whose hand, as it was; which hand, the one he got to
		// it with.
		const [, shot, off] = tl.ball;
		assert.isTrue(shot!.kind === "fly" && shot!.t1 === AT);
		assert.isTrue(
			off!.kind === "fly" &&
				"pid" in off!.from &&
				off!.from.pid === 2 &&
				off!.from.hand === (act.mirror ? "far" : "near"),
		);
		assert.strictEqual(tl.fx.length, 1);
		assert.strictEqual(tl.fx[0]!.on, 1);
	});

	test("his palm on the near side of the ball, a short man or a tall one", () => {
		const { tl, him } = blocked(16, 5);
		const { mirror, tap } = him.acts.find((a) => a.anim === "chaseDown")!;
		const { at } = tap!;
		for (const inches of [75, 79, 84]) {
			const body = bodyOf(inches);
			const st = withBody(evalPlayer(tl, him.pid, AT), body);
			const sk = armsDrawn(st, body);
			const wrist = bodyPoint(st, (mirror ? sk.armL : sk.armR).end);
			const off = Math.hypot(wrist.x - at.x, wrist.y - at.y, wrist.z - at.z);
			// (Its surface is .39 from its middle: his wrist no nearer, the ball in his
			// hand.)
			assert.isAbove(off, 0.39, `${inches} in`);
			assert.isBelow(off, 0.58, `${inches} in`);
		}
	});

	test("not by a man who isn't after him, nor one the ball needs too soon", () => {
		for (const [k, { made, him, was }] of [
			// (Trotting in, both of them.)
			blocked(8, 5),
			// (Beside him all the way.)
			blocked(16, -5),
			// (His again before he could be back for it.)
			blocked(16, 5, { needed: 5700 }),
			// (Past what is being staged now.)
			blocked(16, 5, { upTo: 5600 }),
		].entries()) {
			assert.strictEqual(made.length, 0, `${k}`);
			assert.deepEqual(him.moves, was);
			assert.strictEqual(him.acts[0]!.anim, "block");
		}
	});
});
