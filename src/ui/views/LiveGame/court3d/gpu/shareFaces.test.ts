import { assert, describe, test } from "vitest";
import { type ManReady, rowOrder, runsOf, shareFaces } from "./men.ts";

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

describe("the men's rows, as many drawn at once as can be", () => {
	const [long, short] = [new Float32Array(1), new Float32Array(1)];
	const of = (
		pid: number,
		wear: number,
		castA: number,
		castLod: number,
		local = long,
		lod = 3,
	) => ({ pid, wear, castA, castLod, local, lod }) as unknown as ManReady;
	const pids = (men: ManReady[]) =>
		men.map((m) => (m as unknown as { pid: number }).pid);
	const men = [
		of(1, 1, 0.3, 6, short),
		of(2, 0, 0, 6),
		of(3, 1, 0.3, 6, long, 2),
		of(4, 1, 0, 6),
		of(5, 0, 0.3, 5),
		of(6, 1, 0.3, 6, short, 2),
		of(7, 1, 0.3, 5),
		of(8, 1, 0.3, 6, short),
	];
	test("those casting shadows in the same thing, as coarse, one after another", () => {
		const order = rowOrder(men);
		assert.sameMembers(pids(order), pids(men));
		const casts = runsOf(
			order,
			(a, b) => b.castA > 0 && a.wear === b.wear && a.castLod === b.castLod,
		).filter(([from]) => order[from]!.castA > 0);
		// (However long their shorts are, and however coarse they are drawn.)
		assert.deepEqual(
			casts.map(([from, to]) => pids(order.slice(from, to)).sort()),
			[[5], [7], [1, 3, 6, 8]],
		);
	});
	test("the nearest first among those the same", () => {
		const order = pids(rowOrder(men));
		assert.isBelow(order.indexOf(1), order.indexOf(8));
	});
	test("runs: every one in one of them, in order", () => {
		assert.deepEqual(
			runsOf([], () => true),
			[],
		);
		assert.deepEqual(
			runsOf(men, () => false).map(([a, b]) => b - a),
			men.map(() => 1),
		);
		assert.deepEqual(
			runsOf(men, () => true),
			[[0, men.length]],
		);
	});
});
