import { assert, describe, test } from "vitest";
import { stoutOf } from "./mass.ts";
import {
	loadMesh,
	MESH_KINDS,
	meshData,
	poseBones,
	skinned,
} from "./meshBody.ts";
import { bodyOf, MESH_BUILD, pose, skeleton } from "./poses.ts";

// How much room he takes up, stood straight, his finished mesh filled: cubic
// feet (his own skin and his shoes, without his head - its own mesh - and what
// of his neck it covers).
const CELL = 0.5 / 12;
const roomOf = (hgt: number, weight: number, ph?: object): number => {
	const m = meshData()!;
	const n = m.nBare;
	const body = bodyOf(hgt, weight, MESH_BUILD, ph);
	const sk = skeleton(body, pose({ abN: 4, abF: 4 }));
	const posed = poseBones(sk, body, bodyOf(undefined, undefined, MESH_BUILD));
	const P = new Float32Array(n * 3);
	skinned(
		posed,
		body.H,
		P,
		undefined,
		undefined,
		undefined,
		false,
		"mid",
		undefined,
		false,
		n,
	);
	// Level lines from side to side, where each goes into him and out.
	const lines = new Map<number, [number, number][]>();
	for (let t = 0; t < m.tris.length; t += 3) {
		const [a, b, c] = [m.tris[t]! * 3, m.tris[t + 1]! * 3, m.tris[t + 2]! * 3];
		const bf = P[b]! - P[a]!;
		const bu = P[b + 2]! - P[a + 2]!;
		const cf = P[c]! - P[a]!;
		const cu = P[c + 2]! - P[a + 2]!;
		const d = bf * cu - cf * bu;
		if (Math.abs(d) < 1e-12) {
			continue;
		}
		const f = [P[a]!, P[b]!, P[c]!];
		const u = [P[a + 2]!, P[b + 2]!, P[c + 2]!];
		for (
			let i = Math.ceil(Math.min(...f) / CELL);
			i <= Math.max(...f) / CELL;
			i++
		) {
			for (
				let j = Math.ceil(Math.min(...u) / CELL);
				j <= Math.max(...u) / CELL;
				j++
			) {
				const x = i * CELL - P[a]!;
				const y = j * CELL - P[a + 2]!;
				const v = (x * cu - cf * y) / d;
				const w = (bf * y - x * bu) / d;
				if (v >= 0 && w >= 0 && v + w <= 1) {
					const key = i * 1000 + j;
					const line = lines.get(key) ?? [];
					line.push([
						P[a + 1]! +
							v * (P[b + 1]! - P[a + 1]!) +
							w * (P[c + 1]! - P[a + 1]!),
						Math.sign(d),
					]);
					lines.set(key, line);
				}
			}
		}
	}
	let room = 0;
	for (const line of lines.values()) {
		line.sort((a, b) => a[0] - b[0]);
		let into = 0;
		let from = 0;
		for (const [s, way] of line) {
			const was = into;
			into += way === line[0]![1] ? 1 : -1;
			if (was === 0) {
				from = s;
			} else if (into === 0) {
				room += (s - from) * CELL * CELL;
			}
		}
	}
	return room;
};

describe("what he weighs", () => {
	test("is on him, whatever his height and his build", async () => {
		await loadMesh();
		assert.isAbove(MESH_KINDS.length, 0);
		// (His shoes, and his head, which hardly grows with his height.)
		const besides = (hgt: number) => 0.07 * (hgt / 78) ** 3;
		const head = 0.165 * 0.98;
		const made = roomOf(78, 215) - besides(78) + head;
		for (const [hgt, weight, ph] of [
			[69, 160],
			[73, 175],
			[76, 240],
			[78, 190],
			[78, 284],
			[82, 205],
			[84, 280],
			[85, 208],
			[85, 325],
			[78, 215, { strength: 1 }],
			[78, 215, { strength: 0 }],
			[84, 280, { strength: 1, athletic: 0.2 }],
		] as const) {
			const his = roomOf(hgt, weight, ph) - besides(hgt) + head;
			const drawn = (215 * his) / made;
			assert.closeTo(drawn / weight, 1, 0.03, `${hgt} in, ${weight} lb`);
		}
	});
	test("and more of it makes him thicker, height makes him leaner", () => {
		assert.closeTo(stoutOf(78, 215), 1, 1e-3);
		assert.isAbove(stoutOf(78, 250), stoutOf(78, 215));
		assert.isBelow(stoutOf(84, 215), stoutOf(78, 215));
	});
});
