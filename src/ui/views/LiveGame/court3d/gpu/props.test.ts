import { assert, describe, test } from "vitest";
import { COURT_W } from "../../courtSpots.ts";
import { TABLE_Y } from "../arena.ts";
import { parseProps, PROP_MATERIALS, type Props } from "./props.ts";

// A set as props.py exports it.
const load = async (name = "props"): Promise<Props> => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const buf: Uint8Array = fs.readFileSync(`public/img/arena/${name}.bin`);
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

describe("the scorer's table and the benches built in Blender", () => {
	test("along the far sideline where the game has them, still, nothing see-through", async () => {
		const p = await load("sideline");
		assert.isAbove(p.solid, 0);
		assert.strictEqual(p.clear, 0);
		const screen = PROP_MATERIALS.indexOf("screen");
		const trim = PROP_MATERIALS.indexOf("trim");
		let face = 0;
		for (let i = 0; i < p.points; i++) {
			const x = p.pos[i * 4]! * p.unit;
			const y = p.pos[i * 4 + 1]! * p.unit;
			const z = p.pos[i * 4 + 2]! * p.unit;
			// (Nothing of it rings with a basket: the chairs say only whose
			// bench they are, for its color.)
			const g = p.mat[i * 4 + 1]!;
			assert.include([0, x < COURT_W / 2 ? 1 : 2], g);
			assert.strictEqual(p.mat[i * 4 + 2], 0);
			assert.strictEqual(p.mat[i * 4 + 3], 0);
			if (p.mat[i * 4] === trim) {
				assert.isAbove(g, 0);
			}
			assert.isAtLeast(x, -6);
			assert.isAtMost(x, COURT_W + 6);
			assert.isAtMost(y, TABLE_Y + 0.1);
			// (The ends of the chairs' slanted legs just into the floor.)
			assert.isAtLeast(z, -0.03);
			if (p.mat[i * 4] === screen) {
				// (Its lit face just proud of the table's front.)
				assert.closeTo(y, TABLE_Y, 0.05);
				face += 1;
			}
		}
		assert.strictEqual(face, 4);
	});
});
