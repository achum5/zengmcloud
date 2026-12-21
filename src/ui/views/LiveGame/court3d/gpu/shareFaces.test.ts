import { assert, describe, test } from "vitest";
import { type ManReady, shareFaces } from "./men.ts";

// (Only what it reads of a man: how tall he is on the picture, and how
// coarse he would be drawn by that alone.)
const man = (tall: number, own: number) =>
	({
		b: { k: tall / 6.5 },
		body: { H: 6.5 },
		own,
		lod: own,
	}) as unknown as ManReady;
const FACES = [16_000, 6000, 3000, 1500, 750];
const total = (men: ManReady[]) => men.reduce((a, m) => a + FACES[m.lod]!, 0);

describe("a phone's faces shared out", () => {
	test("the game from up high as it was", () => {
		const men = Array.from({ length: 14 }, () => man(150, 2));
		shareFaces(men, 44_000);
		assert.isTrue(men.every((m) => m.lod === 2));
	});
	test("up close, within what there is: the nearest the finest", () => {
		const men = [
			man(600, 0),
			man(560, 0),
			...Array.from({ length: 10 }, () => man(320, 0)),
		];
		shareFaces(men, 44_000);
		assert.isAtMost(total(men), 44_000);
		assert.isAtMost(men[0]!.lod, men.at(-1)!.lod);
		assert.isTrue(men.every((m) => m.lod <= 3));
		// The same again the frame after, whoever is made ready again or not.
		const was = men.map((m) => m.lod);
		shareFaces(men, 44_000);
		assert.deepEqual(
			men.map((m) => m.lod),
			was,
		);
	});
});
