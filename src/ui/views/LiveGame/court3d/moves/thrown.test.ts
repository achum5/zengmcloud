import { assert, test } from "vitest";
import type { BallSeg, Nudge, Track } from "../director.ts";
import { takenAcross, thrownAt, throwsHisWeight } from "./thrown.ts";

// A man of the home side stood in front of his man, and the ball on his
// dribble: in his right hand, then his left.
const man = (pid: number, team: 0 | 1, x: number, y: number): Track => ({
	pid,
	team,
	start: { x, y },
	moves: [],
	acts: [],
	arms: [],
	faces: [],
	looks: [],
	shown: [[0, true]],
});
const dribble = (t0: number, hand: "R" | "L"): BallSeg => ({
	kind: "hold",
	t0,
	pid: 1,
	style: "dribble",
	hand,
	rate: 2,
});
const game = (ball: BallSeg[]) => ({
	tracks: new Map([
		[1, man(1, 0, 60, 25)],
		[2, man(2, 1, 64, 25)],
	]),
	ball,
	end: 8000,
});
const thrown = (tl: ReturnType<typeof game>): Nudge[] =>
	(tl.tracks.get(1)!.nudges ?? []).filter((n) => n.thrown !== undefined);

test("a dribble kept in one hand moves nobody", () => {
	const tl = game([dribble(0, "R")]);
	assert.strictEqual(takenAcross(tl).length, 0);
	throwsHisWeight(tl, () => 0.8);
	assert.strictEqual(thrown(tl).length, 0);
});

test("taken across, his weight goes over to the ball's side just before it is down", () => {
	const one = game([dribble(0, "R"), dribble(4000, "L")]);
	const other = game([dribble(0, "L"), dribble(4000, "R")]);
	const [a] = takenAcross(one);
	assert.strictEqual(a!.from, "R");
	throwsHisWeight(one, () => 0.8);
	throwsHisWeight(other, () => 0.8);
	const [n] = thrown(one);
	const [m] = thrown(other);
	const at = (n!.t0 + n!.t1) / 2;
	assert.isTrue(at < a!.at && at > a!.at - 200);
	// (Out of the other hand, the other way: as far as he goes, a stride.)
	assert.isTrue(n!.dy * m!.dy < 0);
	assert.isTrue(Math.abs(n!.dy) > 0.3 && Math.abs(n!.dy) < 1.5);
	assert.isTrue(Math.abs(n!.dx) < 0.05);
});

test("he sits into it and comes up again", () => {
	const list: Nudge[] = [
		{ t0: 1000, t1: 1800, dx: 0, dy: 1, ramp: 400, thrown: 0.8 },
	];
	assert.strictEqual(thrownAt(list, 500), 0);
	assert.approximately(thrownAt(list, 1420), 0.8, 1e-9);
	assert.strictEqual(thrownAt(list, 2500), 0);
	assert.strictEqual(thrownAt([{ t0: 1000, t1: 1800, dx: 0, dy: 1 }], 1420), 0);
});

test("none of it past where the next part of the game takes over", () => {
	const tl = {
		...game([dribble(0, "R"), dribble(4000, "L")]),
		joins: { to: { t: 4200 } },
	};
	throwsHisWeight(tl, () => 0.8);
	assert.strictEqual(thrown(tl).length, 0);
});

test("behind his back he is over to the ball's side, but sells it less", () => {
	const most = (move: "front" | "back") => {
		const tl = game([
			dribble(0, "R"),
			{
				kind: "hold",
				t0: 4000,
				pid: 1,
				style: "cross",
				hand: "R",
				move,
				rate: 1000 / 600,
			} as BallSeg,
			dribble(4600, "L"),
		]);
		assert.strictEqual(
			takenAcross(tl).filter((a) => a.back === true).length,
			move === "back" ? 1 : 0,
		);
		throwsHisWeight(tl, () => 0.8);
		return Math.max(0, ...thrown(tl).map((n) => Math.hypot(n.dx, n.dy)));
	};
	assert.isAbove(most("back"), 0.1);
	assert.isBelow(most("back"), most("front") * 0.7);
});
