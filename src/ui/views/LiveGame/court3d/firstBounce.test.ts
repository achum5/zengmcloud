import { assert, describe, test } from "vitest";
import { DOWN } from "./bounce.ts";
import type { BallSeg, CourtTimeline, Track } from "./director.ts";
import { firstBounce } from "./firstBounce.ts";

// HIS FIRST BOUNCE, WHEN HE CAN HAVE IT DOWN (see firstBounce.ts).
const played = (ball: BallSeg[]): BallSeg[] => {
	const tl = {
		tracks: new Map([[1, { pid: 1, acts: [] } as unknown as Track]]),
		ball,
	} as unknown as CourtTimeline;
	firstBounce(tl);
	return tl.ball;
};
const pass: BallSeg = {
	kind: "fly",
	t0: 500,
	t1: 1000,
	from: { pid: 2 },
	to: { pid: 1 },
};
const on: BallSeg = {
	kind: "fly",
	t0: 4000,
	t1: 4400,
	from: { pid: 1 },
	to: { pid: 2 },
};
const hold = (t0: number, more: object = {}): BallSeg =>
	({ kind: "hold", t0, pid: 1, style: "hold", ...more }) as BallSeg;
const bounces = (t0: number, rate: number, more: object = {}) =>
	hold(t0, { style: "dribble", rate, ...more });
// (When his first is on the floor.)
const down = (ball: BallSeg[]): number | undefined => {
	const s = ball.find((x) => x.kind === "hold" && x.style === "dribble");
	return s?.kind === "hold" ? s.t0 + (DOWN * 1000) / s.rate! : undefined;
};

describe("his first bounce after a catch", () => {
	test("on the floor again when it was, his first as soon as it can be", () => {
		const ball = played([
			pass,
			hold(1000),
			bounces(1050, 2.4),
			bounces(1641, 2, { floor: true }),
			hold(3000),
			on,
		]);
		assert.approximately(down(ball)!, 1330, 1);
		const k = ball.findIndex((s) => s.t0 === 1641);
		const s = ball[k - 1]!;
		assert(s.kind === "hold" && s.rate !== undefined);
		assert.approximately(((1641 - s.t0) / 1000) * s.rate, 1 + DOWN, 1e-6);
	});
	test("with no time for both, one fewer", () => {
		const ball = played([
			pass,
			hold(1000),
			bounces(1050, 5.4),
			bounces(1313, 2.4, { floor: true }),
			hold(2400),
			on,
		]);
		assert.lengthOf(
			ball.filter((s) => s.kind === "hold" && s.style === "dribble"),
			1,
		);
		assert.approximately(down(ball)!, 1313, 1);
	});
	test("one bounce and up with it: taken up as much later", () => {
		const ball = played([pass, hold(1000), bounces(1050, 3.6), hold(1324), on]);
		assert.isAtLeast(down(ball)!, 1329);
		const s = ball.at(-2)!;
		assert(s.kind === "hold" && s.style === "hold");
		assert.isAtLeast(s.t0 - down(ball)!, 160);
	});
	test("gone at once: never out of his hands", () => {
		const ball = played([
			pass,
			hold(1000),
			bounces(1050, 3.6),
			hold(1324),
			{ ...on, t0: 1500, t1: 1900 } as BallSeg,
		]);
		assert.isUndefined(down(ball));
		assert.deepStrictEqual(
			ball.map((s) => s.t0),
			[500, 1000, 1500],
		);
	});
	test("time enough already: left be", () => {
		const ball = [pass, hold(1000), bounces(1300, 2), hold(2300), on];
		assert.strictEqual(played(ball), ball);
	});
});
