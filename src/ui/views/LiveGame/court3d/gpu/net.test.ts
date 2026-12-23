import { assert, describe, test } from "vitest";
import { CORD_THICK, flatNet, MAX_KNOTS, type Net, parseNet } from "./net.ts";

// The net as net.py exports it.
const load = async (): Promise<Net> => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const buf: Uint8Array = fs.readFileSync("public/img/arena/net.bin");
	return parseNet(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
};

describe("the net built in Blender", () => {
	test("reads as the card draws it", async () => {
		const n = await load();
		const knots = n.knots.length / 3;
		assert.strictEqual(knots, n.cols * (n.rows + 1));
		assert.isAtMost(knots, MAX_KNOTS);
		assert.strictEqual(n.index.length % 3, 0);
		for (const i of n.index) {
			assert.isBelow(i, n.points);
		}
		const v = new DataView(n.data.buffer, n.data.byteOffset);
		for (let p = 0; p < n.points; p++) {
			assert.isBelow(v.getUint16(p * 16, true), knots);
			assert.isBelow(v.getUint16(p * 16 + 2, true), knots);
		}
	});

	test("has the same cords far off, each flat", async () => {
		const n = await load();
		const cords = ({ data, index }: Pick<Net, "data" | "index">) => {
			const v = new DataView(data.buffer, data.byteOffset);
			const on = new Set<string>();
			for (const i of index) {
				const [a, b] = [
					v.getUint16(i * 16, true),
					v.getUint16(i * 16 + 2, true),
				];
				if (a !== b) {
					on.add(`${a} ${b}`);
				}
			}
			return on;
		};
		const flat = flatNet(n);
		assert.deepEqual(cords(flat), cords(n));
		assert.strictEqual(flat.index.length, cords(n).size * 6);
		assert.isBelow(flat.index.length, n.index.length / 10);
		// (As thick as they are: feet, across.)
		const v = new DataView(flat.data.buffer);
		for (let p = 0; p < flat.points; p++) {
			const thick = 2 * Math.abs(v.getInt16(p * 16 + 6, true)) * n.unit;
			assert.approximately(thick, CORD_THICK, 0.008);
		}
	});

	test("hangs from the rim, narrowing to its foot", async () => {
		const n = await load();
		const at = (r: number, c: number) => {
			const k = (r * n.cols + c) * 3;
			return {
				across: Math.hypot(n.knots[k]!, n.knots[k + 1]!),
				z: n.knots[k + 2]!,
			};
		};
		for (let c = 0; c < n.cols; c++) {
			// (Its top loops on the iron, 9 inches out from the middle.)
			const top = at(0, c);
			assert.approximately(top.across, 0.75, 0.02);
			assert.approximately(top.z, 0, 0.1);
			for (let r = 1; r <= n.rows; r++) {
				assert.isBelow(at(r, c).z, at(r - 1, c).z);
				assert.isBelow(at(r, c).across, at(r - 1, c).across);
			}
			// (About a foot and a half long, its foot about half as wide.)
			const foot = at(n.rows, c);
			assert.approximately(foot.z, -1.55, 0.15);
			assert.approximately(foot.across, 0.45, 0.1);
		}
	});
});
