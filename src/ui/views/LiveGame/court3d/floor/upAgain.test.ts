import { expect, test } from "vitest";
import type { Act } from "../director.ts";
import { upAgain } from "./inGame.ts";

const layup: Act = { t0: 0, t1: 1000, anim: "layup", jump: [0.24, 0.93, 2] };
const board = (t0: number): Act => ({
	t0,
	t1: t0 + 1100,
	anim: "rebound",
	jump: [0.15, 0.7, 1],
});

test("a shooter up for his own miss at once keeps his shot, and comes down from it first", () => {
	const [shot, next] = upAgain([layup], board(985)) as [Act, Act];
	expect(shot).toEqual(layup);
	expect(next.t0).toBe(1000);
	// (Off the floor and down again when he was to be.)
	const at = (u: number) => next.t0 + u * (next.t1 - next.t0);
	expect(at(next.jump![0])).toBeCloseTo(985 + 0.15 * 1100);
	expect(at(next.jump![1])).toBeCloseTo(985 + 0.7 * 1100);
	expect(next.t1).toBe(2085);
});

test("with hardly any time for it, his shot is over before he goes again", () => {
	const [shot, next] = upAgain([layup], board(830)) as [Act, Act];
	expect(shot.t1).toBeCloseTo((930 + 995) / 2);
	expect(shot.jump![1] * shot.t1).toBeCloseTo(930);
	expect(next.t0).toBe(shot.t1);
});

test("he does not go up again before he is down, and is out of a box-out for it", () => {
	expect(upAgain([layup], board(500))).toEqual([layup]);
	const box: Act = { t0: 0, t1: 900, anim: "boxOut" };
	const act = board(400);
	expect(upAgain([box], act)).toEqual([act]);
});
