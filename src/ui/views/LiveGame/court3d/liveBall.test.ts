import { assert, test } from "vitest";
import type { BallSeg, CourtTimeline } from "./director.ts";
import { isPassed, liveBall } from "./liveBall.ts";

const beat = (type: string, actionStart: number) =>
	({ type, actionStart, preStart: actionStart, end: actionStart, i: 0 }) as any;
const live = (ball: BallSeg[], beats: any[]) =>
	liveBall({ ball, beats } as Pick<CourtTimeline, "ball" | "beats">);
const at = { x: 40, y: -2, z: 4 };

test("after a basket it is dead till it is thrown in", () => {
	const ball: BallSeg[] = [
		{ kind: "rest", t0: 0, at },
		{ kind: "hold", t0: 1500, pid: 1, style: "hold" },
		{ kind: "fly", t0: 3000, t1: 3500, from: { pid: 1 }, to: { pid: 2 } },
		{ kind: "hold", t0: 3500, pid: 2, style: "hold" },
	];
	const L = live(ball, [beat("fgAtRim", 1000)]);
	assert.isFalse(L.deadAt(900));
	assert.isTrue(L.deadAt(2999));
	assert.isFalse(L.deadAt(3000));
	assert.isFalse(L.whistledIn(0, 4000));
});

test("given to an official, it is as dead as it was", () => {
	const ball: BallSeg[] = [
		{ kind: "hold", t0: 0, pid: 1, style: "hold" },
		{ kind: "fly", t0: 1200, t1: 1600, from: { pid: 1 }, to: at },
		{ kind: "rest", t0: 1600, at },
		{ kind: "hold", t0: 5000, pid: 2, style: "hold" },
		{ kind: "fly", t0: 7000, t1: 7400, from: { pid: 2 }, to: { pid: 3 } },
		{ kind: "hold", t0: 7400, pid: 3, style: "dribble" },
	];
	const L = live(ball, [
		beat("pfNonShooting", 1000),
		beat("pfNonShooting", 9000),
	]);
	assert.isTrue(L.deadAt(1700));
	assert.isTrue(L.deadAt(6000));
	assert.isFalse(L.deadAt(7000));
	assert.strictEqual(L.deadFrom(7000), 9000);
	assert.isTrue(L.whistledIn(500, 1500));
});

test("thrown in off the floor is thrown in", () => {
	const floor = { x: 30, y: 10, z: 0.39 };
	const ball: BallSeg[] = [
		{ kind: "hold", t0: 0, pid: 1, style: "hold" },
		{ kind: "fly", t0: 2000, t1: 2300, from: { pid: 1 }, to: floor },
		{ kind: "fly", t0: 2300, t1: 2600, from: floor, to: { pid: 2 } },
		{ kind: "hold", t0: 2600, pid: 2, style: "hold" },
	];
	assert.isTrue(isPassed(ball, 1));
	assert.isFalse(isPassed(ball, 2));
	const L = live(ball, [beat("tp", -100)]);
	assert.isTrue(L.deadAt(1999));
	assert.isFalse(L.deadAt(2000));
});

test("whistled, it is dead from the whistle, whenever the line for it is told", () => {
	const ball: BallSeg[] = [
		{ kind: "rest", t0: 0, at },
		{ kind: "hold", t0: 2000, pid: 1, style: "hold" },
		{ kind: "fly", t0: 6000, t1: 6400, from: { pid: 1 }, to: { pid: 2 } },
	];
	const L = liveBall({
		ball,
		beats: [beat("missTp", -500), beat("outOfBounds", 5000)],
		fx: [{ t: 1000, kind: "whistle", call: "out" }],
	} as unknown as CourtTimeline);
	assert.isFalse(L.deadAt(900));
	assert.isTrue(L.deadAt(2500));
	assert.isTrue(L.deadAt(5999));
	assert.isFalse(L.deadAt(6000));
});

test("bounced by the man who had it as the whistle went, it is dead still", () => {
	const ball: BallSeg[] = [
		{ kind: "hold", t0: 0, pid: 1, style: "hold" },
		{ kind: "hold", t0: 2000, pid: 1, style: "dribble" },
		{ kind: "hold", t0: 3000, pid: 1, style: "hold" },
		{ kind: "fly", t0: 6000, t1: 6400, from: { pid: 1 }, to: { pid: 2 } },
	];
	const L = live(ball, [beat("pfNonShooting", 1000)]);
	assert.isTrue(L.deadAt(2500));
	assert.isTrue(L.deadAt(5999));
	assert.isFalse(L.deadAt(6000));
});

test("come down with off the rim, it is his to go with", () => {
	const ball: BallSeg[] = [
		{ kind: "fly", t0: 0, t1: 900, from: { pid: 1 }, to: at },
		{ kind: "hold", t0: 1500, pid: 2, style: "hold" },
		{ kind: "hold", t0: 2000, pid: 2, style: "dribble" },
	];
	const L = live(ball, [beat("missFt", 900)]);
	assert.isTrue(L.deadAt(1999));
	assert.isFalse(L.deadAt(2000));
});

test("bounced on his way to toss it to the official, it is dead still", () => {
	const ball: BallSeg[] = [
		{ kind: "rest", t0: 0, at },
		{ kind: "hold", t0: 2000, pid: 1, style: "dribble" },
		{ kind: "hold", t0: 4000, pid: 1, style: "hold" },
		{
			kind: "fly",
			t0: 5000,
			t1: 5600,
			from: { pid: 1 },
			to: { ...at, z: 3.6 },
		},
		{ kind: "hold", t0: 6500, pid: 2, style: "hold" },
		{ kind: "fly", t0: 7500, t1: 7900, from: { pid: 2 }, to: { pid: 1 } },
	];
	const L = live(ball, [beat("tov", 1000)]);
	assert.isTrue(L.deadAt(3000));
	assert.isTrue(L.deadAt(7000));
	assert.isFalse(L.deadAt(7500));
});
