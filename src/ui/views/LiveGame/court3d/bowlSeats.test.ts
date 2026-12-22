import { assert, describe, test } from "vitest";
import { type Bowl, parseBowl } from "./bowlData.ts";
import { seatDrawn, seatParts } from "./bowlSeats.ts";
import { MAIN_RIG, makeCamera } from "./camera.ts";

// The bowl as bowl.py exports it.
const load = async (): Promise<Bowl> => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const buf: Uint8Array = fs.readFileSync("public/img/arena/bowl.bin");
	return parseBowl(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
};

const triangles = (index: Uint16Array) =>
	Array.from({ length: index.length / 3 }, (_, t) =>
		[...index.subarray(t * 3, t * 3 + 3)].join(),
	).sort();

describe("as much of each seat as can be seen", async () => {
	const bowl = await load();
	const model = bowl.seatModel!;
	const parts = seatParts(model);

	test("the seat's own triangles, all of them, the thickest seen first", () => {
		assert.deepEqual(triangles(parts.index), triangles(model.index));
		assert.isBelow(parts.thin.length, model.index.length / 3);
		assert.deepEqual(
			parts.thin,
			[...parts.thin].sort((a, b) => b - a),
		);
	});

	test("from behind, all but what faces the floor", () => {
		const { index, thin } = parts.behind;
		assert.strictEqual(index.length, thin.length * 3);
		assert.isBelow(index.length, model.index.length);
		const all = new Set(triangles(model.index));
		assert.isTrue(triangles(index).every((t) => all.has(t)));
	});

	test("across the floor its front, fewer further off; all of it from behind", () => {
		const cam = makeCamera({ x: 47, y: 25, width: 50 }, 390, 293, MAIN_RIG);
		const far = bowl.chunks
			.filter((ch) => !ch.near && ch.seat[1] > 0 && ch.box[4]! < 0)
			.sort((a, b) => a.box[2]! - b.box[2]!);
		const front = seatDrawn(parts, far[0]!, cam, 780);
		const back = seatDrawn(parts, far.at(-1)!, cam, 780);
		assert.isAtMost(back, front);
		assert.isAtMost(front, parts.thin.length * 3);
		assert.isAbove(back, 0);
		const behind = bowl.chunks.find((ch) => ch.near && ch.seat[1] > 0)!;
		assert.strictEqual(
			seatDrawn(parts, behind, { ...cam, pos: { x: 47, y: 400, z: 20 } }, 780),
			parts.index.length,
		);
	});
});
