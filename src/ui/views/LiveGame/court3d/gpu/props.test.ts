import { assert, describe, test } from "vitest";
import { COURT_W } from "../../courtSpots.ts";
import { parseProps, PROP_MATERIALS, type Props } from "./props.ts";

// The baskets as props.py exports them.
const load = async (): Promise<Props> => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const buf: Uint8Array = fs.readFileSync("public/img/arena/props.bin");
	return parseProps(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
};

describe("the baskets built in Blender", () => {
	test("read as the card draws them", async () => {
		const p = await load();
		assert.isAbove(p.points, 0);
		assert.isAbove(p.solid, 0);
		assert.isAbove(p.clear, 0);
		assert.strictEqual(p.solid % 3, 0);
		assert.strictEqual(p.clear % 3, 0);
		assert.isAbove(p.brightest, 0);
		for (const i of p.index) {
			assert.isBelow(i, p.points);
		}
		const glass = PROP_MATERIALS.indexOf("glass");
		for (let k = 0; k < p.solid + p.clear; k++) {
			const m = p.mat[p.index[k]! * 4]!;
			assert.isBelow(m, PROP_MATERIALS.length);
			// (The glass last, by itself, drawn over what is behind it.)
			assert.strictEqual(m === glass, k >= p.solid, `point ${k}`);
		}
	});

	test("one at each end, the glass's face 4 ft in from the baseline", async () => {
		const p = await load();
		const count = [0, 0];
		for (let i = 0; i < p.points; i++) {
			const x = p.pos[i * 4]! * p.unit;
			const side = p.mat[i * 4 + 1]! - 1;
			assert.include([0, 1], side);
			assert.strictEqual(side, x < COURT_W / 2 ? 0 : 1);
			count[side]! += 1;
		}
		// (Mirrors of each other, but for where their light is cut apart.)
		assert.closeTo(count[0]!, count[1]!, count[1]! * 0.02);
		const glass = PROP_MATERIALS.indexOf("glass");
		let faces = 0;
		for (let i = 0; i < p.points; i++) {
			if (p.mat[i * 4] === glass) {
				const x = p.pos[i * 4]! * p.unit;
				const d = x < COURT_W / 2 ? x : COURT_W - x;
				assert.isAtLeast(d, 3.9);
				assert.isAtMost(d, 4.05);
				faces += 1;
			}
		}
		assert.isAbove(faces, 0);
	});
});
