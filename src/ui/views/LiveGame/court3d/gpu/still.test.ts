import { assert, describe, test } from "vitest";
import { type Bowl, bowlMatrix, ceilingOver, parseBowl } from "../bowlData.ts";
import { COURT_H, COURT_W, type Pt3 } from "../geometry.ts";
import {
	STILL_TURNS,
	STILL_W,
	stillAt,
	stillCamera,
	stillShape,
} from "./still.ts";

const load = async (file: string) => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const buf: Uint8Array = fs.readFileSync(`public/img/arena/${file}.bin`);
	return parseBowl(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
};
const buildings = async (): Promise<string[]> => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	return (fs.readdirSync("public/img/arena") as string[])
		.filter((f) => /^bowl.*\.bin$/.test(f))
		.map((f) => f.slice(0, -4));
};
const shapeOf = (bowl: Bowl) => stillShape(bowl, ceilingOver(bowl));

describe("the building stood still", () => {
	test("each point of it shows what its picture was taken of there", async () => {
		const { views } = shapeOf(await load("bowl"));
		for (let turn = 0; turn < STILL_TURNS; turn++) {
			const eye: Pt3 = views[turn]!.at;
			for (const parts of [1, 2]) {
				for (let part = 0; part < parts; part++) {
					const m = bowlMatrix(stillCamera(views, turn, STILL_W, part, parts));
					for (const [out, side, z] of [
						[40, 12, 0],
						[90, -70, 30],
						[120, 0, 80],
					] as const) {
						const a = (turn * Math.PI) / 2;
						const p = {
							x: eye.x + Math.cos(a) * out - Math.sin(a) * side,
							y: eye.y + Math.sin(a) * out + Math.cos(a) * side,
							z,
						};
						const at = (r: number) =>
							m[r]! * p.x + m[4 + r]! * p.y + m[8 + r]! * p.z + m[12 + r]!;
						// (Across and up the piece, 0 to 1.)
						const x = (at(0) / at(3) + 1) / 2;
						const y = (at(1) / at(3) + 1) / 2;
						const [s, t, q] = stillAt(views, turn, p);
						assert.closeTo(
							s / q,
							(turn + (part + x) / parts) / STILL_TURNS,
							1e-5,
						);
						assert.closeTo(t / q, y, 1e-5);
					}
				}
			}
		}
	});

	test("in every building: each of its pictures on its own quarter, none of it over the court, few enough of them", async () => {
		for (const file of await buildings()) {
			const bowl = await load(file);
			const { points, index, far, stands, views, y1, walls } = shapeOf(bowl);
			for (const { at, from, to, up } of views) {
				// (Inside the building, over its floor.)
				assert.isTrue(at.z > 10 && at.y >= 0 && at.y <= y1, file);
				assert.isTrue(from > -2 && to < 2 && up > 0.6, `${file} ${from} ${to}`);
			}
			// (The table, the benches, the front rows: all of each in the picture.)
			for (const { at, n } of walls) {
				for (const i of index.subarray(at, at + n)) {
					const up = points[i * 7 + 4]! / points[i * 7 + 5]!;
					assert.isTrue(up >= 0 && up <= 1, `${file} ${up}`);
				}
			}
			assert.isAtMost(index.length / 3, 4000, file);
			assert.strictEqual(index.length % 3, 0);
			assert.isTrue(far > 0 && far < stands && stands < index.length, file);
			// (Each triangle on one quarter of the picture; what stands up off the
			// floor, past the court's lines; and all of the near side among what is
			// left out from over there: nothing between the TV camera and the floor.)
			const wrong = { behind: 0, across: 0, over: 0, between: 0 };
			for (let k = 0; k < index.length; k += 3) {
				let from = Infinity;
				let to = -Infinity;
				for (let j = k; j < k + 3; j++) {
					const i = index[j]! * 7;
					const [x, y, z, s, q] = [0, 1, 2, 3, 5].map(
						(d) => points[i + d]!,
					) as [number, number, number, number, number];
					wrong.behind += q > 0 ? 0 : 1;
					const at = (s / q) * STILL_TURNS;
					from = Math.min(from, at);
					to = Math.max(to, at);
					if (z > 0.5 && x > 0 && x < COURT_W && y > 0) {
						wrong.over += y < COURT_H ? 1 : 0;
						wrong.between += k < far && y > COURT_H + 4 ? 1 : 0;
					}
				}
				const turn = Math.floor((from + to) / 2);
				wrong.across +=
					from > turn - 1e-3 && to < turn + 1 + 1e-3 && turn < STILL_TURNS
						? 0
						: 1;
			}
			assert.deepEqual(
				wrong,
				{ behind: 0, across: 0, over: 0, between: 0 },
				file,
			);
		}
	});

	test("its seats about as far off as they are", async () => {
		for (const file of ["bowl", "bowl-oklahomacity", "bowl-college2"]) {
			const bowl = await load(file);
			const { points, stands, index } = shapeOf(bowl);
			// (Each point up its seats: the nearest seat to it.)
			const used = new Set(index.subarray(0, stands));
			let off = 0;
			let n = 0;
			for (const i of used) {
				const [x, y, z] = points.subarray(i * 7, i * 7 + 3);
				if (z! < 3 || (i % 17) % 3 !== 0) {
					continue;
				}
				let near = Infinity;
				for (let k = 0; k < bowl.seats; k += 3) {
					near = Math.min(
						near,
						Math.hypot(
							bowl.seat[k * 4]! * bowl.unit - x!,
							bowl.seat[k * 4 + 1]! * bowl.unit - y!,
							bowl.seat[k * 4 + 2]! * bowl.unit + 2 - z!,
						),
					);
				}
				n += 1;
				if (near > 12) {
					off += 1;
				}
			}
			assert.isAbove(n, 100, file);
			assert.isBelow(off / n, 0.2, `${file}: ${off} of ${n}`);
		}
	});
});
