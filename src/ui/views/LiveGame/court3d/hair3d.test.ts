import { describe, expect, test } from "vitest";
import { HEAD_POINT } from "./headGeo.ts";
import {
	BAND,
	BAND_ROUND,
	bandMesh,
	bandOf,
	fitHair,
	HAIR_FILES,
	HAIR_MID,
	type HairData,
	hairIdOf,
	hairPartsOf,
	hairUnderBand,
	hairWide,
	parseHair,
	SKULL_N,
	skullAt,
	skullRadii,
} from "./hair3d.ts";

const MID = HAIR_MID;

// A ball round the middle of his skull, as a head's mesh has it (HEAD_POINT
// floats a point, position first).
const ball = (r: number, rings = 40, segs = 80) => {
	const pts: number[] = [];
	for (let i = 0; i <= rings; i++) {
		const th = (Math.PI * i) / rings;
		for (let j = 0; j < segs; j++) {
			const ph = (2 * Math.PI * j) / segs;
			const p = new Array(HEAD_POINT).fill(0);
			p[0] = MID[0]! + r * Math.sin(th) * Math.cos(ph);
			p[1] = MID[1]! + r * Math.cos(th);
			p[2] = MID[2]! + r * Math.sin(th) * Math.sin(ph);
			pts.push(...p);
		}
	}
	const idx: number[] = [];
	for (let i = 0; i < rings; i++) {
		for (let j = 0; j < segs; j++) {
			const a = i * segs + j;
			const b = i * segs + ((j + 1) % segs);
			idx.push(a, a + segs, b, b, a + segs, b + segs);
		}
	}
	return { points: new Float32Array(pts), idx: new Uint16Array(idx) };
};

// A hair file as pack.py writes it: one mesh of the given points.
const file = (skull: Float32Array, pts: number[][], cx = 0) => {
	const n = pts.length;
	const parts: ArrayBuffer[] = [];
	const head = new DataView(new ArrayBuffer(28));
	[..."HAIR"].forEach((c, i) => head.setUint8(i, c.charCodeAt(0)));
	head.setUint16(4, 1, true);
	head.setUint16(6, 1, true);
	head.setFloat32(8, cx, true);
	head.setFloat32(12, 0.5, true);
	head.setFloat32(16, 1, true);
	head.setUint16(24, SKULL_N, true);
	parts.push(head.buffer);
	const sk = new Uint16Array(skull.length + (skull.length % 2));
	skull.forEach((r, i) => {
		sk[i] = Math.round(r * 16);
	});
	parts.push(sk.buffer);
	const counts = new Uint32Array([n, 3]);
	parts.push(counts.buffer);
	const pos = new Int16Array(n * 3 + ((n * 3) % 2));
	pts.forEach((p, k) => {
		pos[k * 3] = Math.round(p[0]! * 32);
		pos[k * 3 + 1] = Math.round(p[1]! * 32);
		pos[k * 3 + 2] = Math.round(p[2]! * 32);
	});
	parts.push(
		pos.buffer,
		new Int8Array(n * 4).fill(127).buffer,
		new Uint16Array(n * 2).buffer,
		new Int8Array(n * 4).buffer,
		new Uint16Array([0, 1, 2, 0]).buffer,
	);
	const total = parts.reduce((s, p) => s + p.byteLength, 0);
	const out = new Uint8Array(total);
	let o = 0;
	for (const p of parts) {
		out.set(new Uint8Array(p), o);
		o += p.byteLength;
	}
	return out.buffer;
};

describe("hair3d", () => {
	test("a ball's radius every way round", () => {
		const { points, idx } = ball(150);
		const R = skullRadii(points, idx);
		expect(R.length).toBe(6 * SKULL_N * SKULL_N);
		for (const d of [
			[1, 0, 0],
			[0, -1, 0],
			[0.3, -0.8, -0.5],
			[-0.6, 0.2, 0.7],
		]) {
			expect(skullAt(R, d[0]!, d[1]!, d[2]!)).toBeGreaterThan(146);
			expect(skullAt(R, d[0]!, d[1]!, d[2]!)).toBeLessThanOrEqual(150.5);
		}
	});

	test("reads a file as pack.py writes it", () => {
		const R = skullRadii(ball(150).points, ball(150).idx);
		const pts = [
			[0, -190, 35],
			[100, -130, 95],
			[-80, -60, -115],
		];
		const data = parseHair(file(R, pts, -2));
		expect(data.cx).toBeCloseTo(-2, 5);
		expect(data.aniso).toBeCloseTo(0.5, 5);
		expect(data.lods.length).toBe(1);
		expect(data.lods[0]!.n).toBe(3);
		expect([...data.lods[0]!.idx]).toEqual([0, 1, 2]);
		expect(skullAt(data.skull, 0, -1, 0)).toBeCloseTo(skullAt(R, 0, -1, 0), 1);
	});

	test("fits his hair to his skull: as made on the head it was made on, further out on a bigger one", () => {
		const made = skullRadii(ball(150).points, ball(150).idx);
		const pts = [
			[0, -190, 35],
			[100, -130, 95],
			[-60, -100, -95],
		];
		const data: HairData = parseHair(file(made, pts));
		const lod = data.lods[0]!;
		const same = fitHair(data, lod, made, 1, false);
		pts.forEach((p, k) => {
			for (let a = 0; a < 3; a++) {
				expect(same[k * 3 + a]).toBeCloseTo(p[a]!, 1);
			}
		});
		const big = skullRadii(ball(170).points, ball(170).idx);
		const out = fitHair(data, lod, big, 1, false);
		pts.forEach((p, k) => {
			const r0 = Math.hypot(p[0]! - MID[0]!, p[1]! - MID[1]!, p[2]! - MID[2]!);
			const r1 = Math.hypot(
				out[k * 3]! - MID[0]!,
				out[k * 3 + 1]! - MID[1]!,
				out[k * 3 + 2]! - MID[2]!,
			);
			expect(r1 - r0).toBeGreaterThan(17);
			expect(r1 - r0).toBeLessThan(23);
		});
	});

	test("turned and widened as faces.js draws it", () => {
		const R = skullRadii(ball(150).points, ball(150).idx);
		const data = parseHair(file(R, [[100, -130, 95]], 0));
		const lod = data.lods[0]!;
		const a = fitHair(data, lod, R, 1, false);
		const b = fitHair(data, lod, R, 1, true);
		expect(b[0]).toBeCloseTo(-a[0]!, 1);
		expect(hairWide(0)).toBeCloseTo(0.8, 5);
		expect(hairWide(1)).toBeCloseTo(1, 5);
		expect(hairWide(undefined)).toBeCloseTo(0.9, 5);
	});

	test("only haircuts made here", () => {
		expect(hairIdOf(undefined)).toBeUndefined();
		expect(hairIdOf({ hair: { id: "no-such-cut" } } as never)).toBeUndefined();
	});

	test("a headband: on him as faces.js draws it, his hair pressed under it", () => {
		expect(bandOf({ accessories: { id: "headband" } } as never)).toBe("low");
		expect(bandOf({ accessories: { id: "headband-high" } } as never)).toBe(
			"high",
		);
		expect(bandOf({ accessories: { id: "eye-black" } } as never)).toBe(
			undefined,
		);
		// (Bald under it: drawn here, nothing else of his hair.)
		expect(
			hairPartsOf({
				hair: { id: "bald" },
				hairBg: { id: "none" },
				accessories: { id: "headband" },
			} as never),
		).toEqual([]);
		expect(
			hairPartsOf({
				hair: { id: "bald" },
				accessories: { id: "none" },
			} as never),
		).toBeUndefined();

		const R = skullRadii(ball(150).points, ball(150).idx);
		const none = new Float32Array(BAND_ROUND);
		const m = bandMesh(R, "low", none);
		const rows = m.pos.length / 3 / (BAND_ROUND + 1);
		// Round his head at faces.js's height in front, and at his sides.
		const ys = (k: number) =>
			Array.from({ length: rows }, (_, j) => m.pos[(k * rows + j) * 3 + 1]!);
		const front = ys(0);
		expect(Math.min(...front)).toBeCloseTo(
			BAND.low.front - BAND.wide[0] / 2,
			0,
		);
		expect(Math.max(...front)).toBeCloseTo(
			BAND.low.front + BAND.wide[0] / 2,
			0,
		);
		const side = ys(BAND_ROUND / 4);
		const mid = (Math.min(...side) + Math.max(...side)) / 2;
		expect(Math.abs(mid - BAND.low.side)).toBeLessThan(3);
		// Lying on his skin, a little out, all of it facing out.
		for (let i = 0; i < m.pos.length / 3; i++) {
			const d = [
				m.pos[i * 3]! - MID[0]!,
				m.pos[i * 3 + 1]! - MID[1]!,
				m.pos[i * 3 + 2]! - MID[2]!,
			];
			const r = Math.hypot(d[0]!, d[1]!, d[2]!);
			expect(r).toBeGreaterThan(150);
			expect(r).toBeLessThan(150 + 0.6 + BAND.thick + 0.6);
			const out =
				(d[0]! * m.nor[i * 3]! +
					d[1]! * m.nor[i * 3 + 1]! +
					d[2]! * m.nor[i * 3 + 2]!) /
				r;
			expect(out).toBeGreaterThan(0);
		}

		// Hair 30 out over his brow under it, pressed down; above it, not.
		const under = [0, BAND.low.front, 150 + 30 + MID[2]!];
		const over = [0, -230, 115];
		const data = parseHair(file(R, [under, over, [0, -200, -95]]));
		const lod = data.lods[0]!;
		const free = fitHair(data, lod, R, 1, false);
		const out = fitHair(data, lod, R, 1, false, "low");
		const rOf = (a: Float32Array, k: number) =>
			Math.hypot(
				a[k * 3]! - MID[0]!,
				a[k * 3 + 1]! - MID[1]!,
				a[k * 3 + 2]! - MID[2]!,
			);
		expect(rOf(out, 0)).toBeCloseTo(150 + BAND.pressed, 0);
		expect(rOf(out, 1)).toBeCloseTo(rOf(free, 1), 3);
		const had = new Float32Array(BAND_ROUND);
		hairUnderBand(out, lod, R, "low", had);
		expect(had[0]).toBe(1);
		expect(had[BAND_ROUND / 2]).toBe(0);
	});

	test("every haircut made here has its file and picture, and they read", async () => {
		const fs = await import(/* @vite-ignore */ "node:fs" as string);
		for (const id of Object.keys(HAIR_FILES)) {
			expect(fs.existsSync(`public/img/hair/${id}.webp`), id).toBe(true);
			const buf: Uint8Array = fs.readFileSync(`public/img/hair/${id}.bin`);
			const data = parseHair(
				buf.buffer.slice(
					buf.byteOffset,
					buf.byteOffset + buf.byteLength,
				) as ArrayBuffer,
			);
			expect(data.lods.length, id).toBe(3);
			expect(data.lods[0]!.idx.length / 3, id).toBeLessThanOrEqual(6000);
			for (const lod of data.lods) {
				expect(Math.max(...lod.idx), id).toBeLessThan(lod.n);
			}
		}
	});
});
