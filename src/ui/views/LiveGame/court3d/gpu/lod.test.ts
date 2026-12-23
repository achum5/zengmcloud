import { describe, expect, test } from "vitest";
import { coarserBodies, coarserSteps } from "./lod.ts";

// A ball of rings and slices, its top half one kind and its bottom another,
// open at both poles (a ring of faces left out round each).
const ball = (rings: number, slices: number) => {
	const pos: number[] = [];
	for (let r = 1; r < rings; r++) {
		const a = (Math.PI * r) / rings;
		for (let s = 0; s < slices; s++) {
			const b = (Math.PI * 2 * s) / slices;
			pos.push(
				Math.sin(a) * Math.cos(b),
				Math.sin(a) * Math.sin(b),
				Math.cos(a),
			);
		}
	}
	const tris: number[] = [];
	const kind: number[] = [];
	for (let r = 0; r < rings - 2; r++) {
		for (let s = 0; s < slices; s++) {
			const a = r * slices + s;
			const b = r * slices + ((s + 1) % slices);
			const c = a + slices;
			const d = b + slices;
			const k = r < (rings - 2) / 2 ? 0 : 1;
			tris.push(a, c, b, b, c, d);
			kind.push(k, k);
		}
	}
	return { pos: new Float32Array(pos), tris, kind };
};
const area = (pos: Float32Array, tris: ArrayLike<number>) => {
	let sum = 0;
	for (let t = 0; t < tris.length / 3; t++) {
		const [a, b, c] = [tris[t * 3]!, tris[t * 3 + 1]!, tris[t * 3 + 2]!];
		const u = [0, 1, 2].map((k) => pos[b * 3 + k]! - pos[a * 3 + k]!);
		const v = [0, 1, 2].map((k) => pos[c * 3 + k]! - pos[a * 3 + k]!);
		sum +=
			Math.hypot(
				u[1]! * v[2]! - u[2]! * v[1]!,
				u[2]! * v[0]! - u[0]! * v[2]!,
				u[0]! * v[1]! - u[1]! * v[0]!,
			) / 2;
	}
	return sum;
};

describe("coarserBodies", () => {
	const { pos, tris, kind } = ball(24, 32);
	const T = tris.length / 3;
	const made = coarserBodies(pos, tris, kind, () => 0, [T / 2, T / 4, T / 8]);

	test("made a little at a time, the same bodies as all at once", () => {
		const { pos, tris, kind } = ball(40, 64);
		const steps = coarserSteps(pos, tris, kind, () => 0, [2000, 600]);
		let stops = 0;
		let r = steps.next();
		while (!r.done) {
			stops += 1;
			r = steps.next();
		}
		expect(stops).toBeGreaterThan(5);
		expect(r.value).toEqual(
			coarserBodies(pos, tris, kind, () => 0, [2000, 600]),
		);
	});
	test("each coarser body as few faces as asked, or near it", () => {
		expect(made.map((m) => m.kind.length)).toEqual([T / 2, T / 4, T / 8]);
	});

	test("a face of each kind only on points that were in faces of it", () => {
		const of = [new Set<number>(), new Set<number>()];
		for (let t = 0; t < T; t++) {
			for (let c = 0; c < 3; c++) {
				of[kind[t]!]!.add(tris[t * 3 + c]!);
			}
		}
		for (const m of made) {
			for (let t = 0; t < m.kind.length; t++) {
				for (let c = 0; c < 3; c++) {
					expect(of[m.kind[t]!]!.has(m.tris[t * 3 + c]!)).toBe(true);
				}
			}
		}
	});

	test("the same surface, near enough, and no face folded flat", () => {
		const whole = area(pos, tris);
		for (const m of made) {
			expect(area(pos, m.tris) / whole).toBeGreaterThan(0.93);
			for (let t = 0; t < m.kind.length; t++) {
				const [a, b, c] = [m.tris[t * 3], m.tris[t * 3 + 1], m.tris[t * 3 + 2]];
				expect(a !== b && b !== c && a !== c).toBe(true);
			}
		}
	});

	test("the edge between the kinds, and the open edges, as long as they were", () => {
		// (Each edge's length: one face on it, or two of unlike kinds.)
		const edges = (ts: ArrayLike<number>, ks: ArrayLike<number>) => {
			const on = new Map<string, number[]>();
			for (let t = 0; t < ks.length; t++) {
				for (let c = 0; c < 3; c++) {
					const a = ts[t * 3 + c]!;
					const b = ts[t * 3 + ((c + 1) % 3)]!;
					const k = a < b ? `${a} ${b}` : `${b} ${a}`;
					on.set(k, [...(on.get(k) ?? []), ks[t]!]);
				}
			}
			let open = 0;
			let between = 0;
			for (const [k, fs] of on) {
				const [a, b] = k.split(" ").map(Number);
				const l = Math.hypot(
					...[0, 1, 2].map((j) => pos[a! * 3 + j]! - pos[b! * 3 + j]!),
				);
				if (fs.length === 1) {
					open += l;
				} else if (fs[0] !== fs[1]) {
					between += l;
				}
			}
			return { open, between };
		};
		const was = edges(tris, kind);
		const now = edges(made.at(-1)!.tris, made.at(-1)!.kind);
		expect(now.between / was.between).toBeGreaterThan(0.95);
		// (The holes at its poles are small - an eighth of it across - so what
		// is let go of them is: as much as of any other part of it their size.)
		expect(now.open / was.open).toBeGreaterThan(0.75);
	});
});
