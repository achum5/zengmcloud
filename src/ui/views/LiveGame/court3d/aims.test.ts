import { assert, test } from "vitest";
import {
	type Aim,
	aimAt,
	aimsOf,
	aimsOnFloor,
	lostOnFloor,
	screensOnFloor,
	withAims,
} from "./aims.ts";

test("a defender's record: one he has through a gap of a moment, let go of after a long one", () => {
	assert.deepEqual(
		aimsOf([
			{ t0: 0, t1: 1000, man: 7 },
			{ t0: 1200, t1: 2000, man: 7 },
			{ t0: 5000, t1: 6000, man: 8 },
			{ t0: 6000, t1: 6100, man: 9 },
		]),
		[
			[0, "guard", 7],
			[2000, "none", -1],
			[5000, "guard", 8],
			[6000, "none", -1],
		],
	);
	assert.deepEqual(aimsOf(undefined), []);
});

test("the floor's: a switch is one, a man had for a tenth is not", () => {
	assert.deepEqual(aimsOnFloor([4, 4, 4, 5, 4, 4, 6, 6, 6, 6], 1000, 100), [
		[1000, "guard", 4],
		[1600, "guard", 6],
	]);
});

test("off to a screen from a little before he is there, done as he leaves it", () => {
	assert.deepEqual(
		screensOnFloor(
			[
				{ a: 40, b: 45, whom: 3 },
				{ a: 20, b: 29, whom: 2 },
			],
			0,
			100,
		),
		[
			[0, "none", -1],
			[700, "screen", 2],
			[3000, "screen", 3],
			[4600, "none", -1],
		],
	);
});

test("laid in over what he had, he goes on after it with what he would have been at", () => {
	const was: Aim[] = [
		[0, "guard", 1],
		[1000, "guard", 2],
		[3000, "none", -1],
	];
	const now = withAims(was, [[500, "guard", 5]], 500, 2000);
	assert.deepEqual(now, [
		[0, "guard", 1],
		[500, "guard", 5],
		[2000, "guard", 2],
		[3000, "none", -1],
	]);
	assert.strictEqual(aimAt(now, 499), 0);
	assert.strictEqual(aimAt(now, 500), 1);
	assert.strictEqual(aimAt(now, -1), -1);
	assert.deepEqual(withAims(undefined, [], 0, 100), [[100, "none", -1]]);
});

test("his man lost to him for a while: his still, and his to guard again after", () => {
	const his: Aim[] = [
		[1000, "guard", 4],
		[4000, "guard", 6],
	];
	assert.deepEqual(lostOnFloor(his, [{ at: 10, long: 9.6 }], 1000, 100), [
		[1000, "guard", 4],
		[2000, "lost", 4],
		[3000, "guard", 4],
		[4000, "guard", 6],
	]);
	// (A glance away is nothing, nor one of a man he does not have.)
	assert.deepEqual(lostOnFloor(his, [{ at: 10, long: 2 }], 1000, 100), his);
	assert.deepEqual(
		lostOnFloor([[1000, "none", -1]], [{ at: 10, long: 9 }], 1000, 100),
		[[1000, "none", -1]],
	);
});
