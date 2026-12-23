import { assert, describe, test } from "vitest";
import type { Act, BallSeg, CourtTimeline, Track } from "./director.ts";
import { facingAt } from "./evaluate.ts";
import { THROWS } from "./flair.ts";
import type { Pt } from "./geometry.ts";
import { passHands } from "./passHands.ts";
import { bodyOf, holdBall, poseNow } from "./poses.ts";

const SHOWY = new Set(
	Object.values(THROWS).flatMap((t) => [
		t.anim,
		...(t.bounce ? [t.bounce] : []),
	]),
);
// (Run down the floor from `at` to `to`, 0 to 2000 ms.)
const man = (pid: number, team: 0 | 1, at: Pt, to = at, acts: Act[] = []) =>
	({
		pid,
		team,
		start: at,
		moves:
			to === at
				? []
				: [{ t0: 0, t1: 2000, from: at, to, anim: "run", v0: 14, v1: 14 }],
		acts,
		arms: [],
		faces: [[0, 1]],
		looks: [],
		shown: [[0, true]],
	}) as unknown as Track;

// A man dribbling across the floor in his right hand, a mate out to his left
// (and one to look at in front of him), let go at `t0` - with this passing.
const LEFT: Pt = { x: 40, y: 10 };
const thrown = (
	t0: number,
	level: number | undefined,
	{
		hand = "R",
		to = LEFT,
		inWay,
	}: { hand?: "L" | "R"; to?: Pt; inWay?: Pt } = {},
) => {
	const act: Act = { t0: t0 - 120, t1: t0 + 180, anim: "pass", look: to };
	const passer = man(1, 0, { x: 26, y: 25 }, { x: 54, y: 25 }, [act]);
	const catcher = man(2, 0, to, to, [
		{ t0: t0 + 410, t1: t0 + 600, anim: "catch", look: { x: 40, y: 25 } },
	]);
	const ball = [
		{ kind: "hold", t0: 0, pid: 1, style: "dribble", hand },
		{ kind: "hold", t0: t0 - 150, pid: 1, style: "hold" },
		{ kind: "fly", t0, t1: t0 + 500, from: { pid: 1 }, to: { pid: 2 } },
		{ kind: "hold", t0: t0 + 500, pid: 2, style: "hold" },
	] as BallSeg[];
	const men = [
		passer,
		catcher,
		man(3, 0, { x: 75, y: 24 }),
		man(11, 1, { x: 30, y: 29 }, { x: 58, y: 29 }),
		...(inWay ? [man(12, 1, inWay)] : []),
	];
	const tl = {
		tracks: new Map(men.map((tr) => [tr.pid, tr])),
		ball,
		fx: [],
		beats: [],
		poss: [[0, 0]],
		cuts: [],
		shots: [],
		tension: [],
		fast: [],
		end: 20_000,
	} as unknown as CourtTimeline;
	passHands(tl, undefined, level === undefined ? undefined : () => level);
	return { act, ball, tl };
};
const times = Array.from({ length: 40 }, (_, i) => 900 + i * 7);
const showy = (level: number | undefined, o?: Parameters<typeof thrown>[2]) =>
	times.map((t) => thrown(t, level, o)).filter((r) => SHOWY.has(r.act.anim));

describe("passes with some flair", () => {
	test("by the passer's own passing: the finest now and then, a poor one next to never", () => {
		const fine = showy(1).length;
		assert.isAbove(fine, times.length / 3);
		assert.isBelow(showy(0.1).length, fine / 5);
		assert.strictEqual(showy(undefined).length, 0);
	});
	test("behind his back to the side the ball is not on", () => {
		for (const { act, tl, ball } of showy(1).filter(
			(r) => r.act.anim === "passBehind",
		)) {
			assert.isUndefined(act.mirror);
			// (His chest still the way he goes, his eyes that way too.)
			const fly = ball[2]!;
			assert.isBelow(Math.abs(facingAt(tl, 1, fly.t0)), 0.5);
			assert.isAbove(act.eyes!.x, 50);
			// (The ball in his hands as long as it takes him.)
			assert.isAtLeast(fly.t0 - ball[1]!.t0, THROWS.behind.least - 1);
			assert.approximately(
				act.t0 + act.clock![1]![0] * (act.t1 - act.t0),
				fly.t0,
				1,
			);
		}
		assert.isNotEmpty(showy(1).filter((r) => r.act.anim === "passBehind"));
		// (In his left, the man on his left: not round his back.)
		assert.isEmpty(
			showy(1, { hand: "L" }).filter((r) => r.act.anim === "passBehind"),
		);
	});
	test("never into a man in its way", () => {
		assert.isEmpty(showy(1, { inWay: { x: 40, y: 15 } }));
	});
	test("thrown plain, everything as it would have been", () => {
		for (const t of times.slice(0, 12)) {
			const a = thrown(t, 1);
			if (SHOWY.has(a.act.anim)) {
				continue;
			}
			const b = thrown(t, undefined);
			assert.deepEqual(a.act, b.act);
			assert.deepEqual(a.ball, b.ball);
		}
	});
	test("the ball where his hands really have it as he lets it go", () => {
		const body = bodyOf();
		for (const { anim, bounce, f, s } of Object.values(THROWS)) {
			for (const a of bounce ? [anim, bounce] : [anim]) {
				const { ball } = holdBall(body, poseNow(a, 0.4), a);
				assert.approximately(ball.s, -s, 0.35, `${a} s`);
				assert.approximately(ball.f, f, 0.45, `${a} f`);
			}
		}
	});
});
