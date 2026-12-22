import { describe, expect, test } from "vitest";
import { MAN_MM, manOn, type ManOn, parseMan } from "./manHead.ts";

const readMan = async () => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const f: Uint8Array = fs.readFileSync("public/img/heads/man.bin");
	return parseMan(
		f.buffer.slice(f.byteOffset, f.byteOffset + f.byteLength) as ArrayBuffer,
	);
};

// A face as faces.js might draw it, and others of it.
const face = (own: Partial<ManOn> = {}): ManOn => ({
	crown: 105,
	chin: 505,
	nose: 385,
	mouth: { x: 0, y: 440, half: 45, tilt: 0, bow: 0 },
	eyes: [-1, 1].map((s) => ({
		inner: [s * 32, 300] as const,
		outer: [s * 82, 298] as const,
		up: 11,
		low: 8,
	})),
	half: () => 150,
	...own,
});

describe("a real man's face under each player's own", () => {
	test("the sculpt reads back whole", async () => {
		const man = await readMan();
		expect(man.z.length).toBe(man.rows * man.n);
		for (const f of [man.z, man.shade, man.lip, man.edge, man.side]) {
			expect(f.every((v) => Number.isFinite(v))).toBe(true);
		}
		expect(Math.max(...man.shade)).toBeLessThanOrEqual(1);
	});

	test("his eyes in under his brow, his lips and his chin out - wherever they are drawn", async () => {
		const man = await readMan();
		for (const own of [
			{},
			{ mouth: { x: 0, y: 420, half: 60, tilt: 0, bow: 0 }, nose: 370 },
			{ chin: 480, mouth: { x: 0, y: 430, half: 35, tilt: 0, bow: 0 } },
		]) {
			const on = face(own);
			const at = manOn(man, on).at;
			// (His brow over the inside of his eye; the corner of it itself.)
			expect(at(40, 262).z - at(34, 300).z).toBeGreaterThan(4 * MAN_MM);
			// (Lips where his mouth is, none on his cheek or his chin.)
			const { y } = on.mouth;
			expect(Math.max(at(0, y - 8).lip, at(0, y + 10).lip)).toBeGreaterThan(
				0.8,
			);
			expect(at(on.mouth.half + 25, y).lip).toBeLessThan(0.05);
			expect(at(0, on.chin - 12).lip).toBeLessThan(0.05);
			// (In the shade of his nose just under it, more than his chin is.)
			expect(at(6, on.nose + 6).shade).toBeGreaterThan(
				at(6, on.chin - 25).shade + 0.1,
			);
			// (The fold under his lips in from them, his chin out again.)
			const under = y + (on.chin - y) * 0.42;
			expect(at(0, y + 10).z).toBeGreaterThan(at(0, under).z);
		}
	});

	test("the same either side of him, no steps in it", async () => {
		const at = manOn(await readMan(), face()).at;
		for (let y = 130; y < 500; y += 7) {
			for (let x = 2; x < 120; x += 6) {
				expect(at(x, y).z).toBeCloseTo(at(-x, y).z, 3);
				expect(Math.abs(at(x + 1, y).z - at(x, y).z)).toBeLessThan(6);
				expect(Math.abs(at(x, y + 1).z - at(x, y).z)).toBeLessThan(6);
			}
		}
	});
});
