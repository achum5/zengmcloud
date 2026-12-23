import { readFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";
import { expect, test } from "vitest";
import { addLook, settle, styleOf } from "./faceLooks.ts";
import {
	FACE_UNITS,
	FOLD_MAP,
	JAW,
	LIPS_AT,
	newFace,
	parseFace,
	UNIT_AT,
	UNIT_MAP,
	UNIT_ROWS,
} from "./faceUnits.ts";

const file = readFileSync("public/img/heads/face.bin");
const buf = gunzipSync(file);
const face = parseFace(
	buf.buffer.slice(
		buf.byteOffset,
		buf.byteOffset + buf.byteLength,
	) as ArrayBuffer,
);
// (How far a unit moves him there, across and up: mm - the nearest of its
// map, over his mouth's line or under it.)
const at = (unit: keyof typeof UNIT_AT, x: number, y: number, low = false) => {
	const i = UNIT_AT[unit] / 2;
	let row = low ? UNIT_ROWS[0] : 0;
	for (const [a, b, n] of low ? UNIT_MAP.lower : UNIT_MAP.upper) {
		if (y <= a && y > b) {
			row += Math.floor(((a - y) / (a - b)) * n);
			break;
		}
		row += n;
	}
	const k =
		(i * (UNIT_ROWS[0] + UNIT_ROWS[1]) + row) * UNIT_MAP.cols +
		Math.round(x / UNIT_MAP.across);
	return [0, 1, 2].map((c) => (face.maps[k * 4 + c]! / 127) * face.most[i]!);
};

test("a small file, every unit in it, none past what a face can do", () => {
	expect(file.length).toBeLessThan(130_000);
	expect(face.most.length).toBe(FACE_UNITS.length);
	expect(face.folds.length).toBe(FOLD_MAP.w * FOLD_MAP.h * 2);
	for (const m of face.most) {
		expect(m).toBeGreaterThan(1);
		expect(m).toBeLessThan(30);
	}
});
test("each moves him the way it does a man", () => {
	// (His mouth's corner out and up; his brows' inner ends up, and down and
	// together; his chin's skin up; his lips forward.)
	const smile = at("smile", 25, 663);
	expect(smile[0]).toBeGreaterThan(2);
	expect(smile[1]).toBeGreaterThan(2);
	expect(at("browIn", 12, 754)[1]).toBeGreaterThan(2);
	const down = at("browDown", 12, 754);
	expect(down[1]).toBeLessThan(-2);
	expect(down[0]).toBeLessThan(0);
	expect(at("frown", 25, 663)[1]).toBeLessThan(-1);
	expect(at("shrugLow", 0, 655, true)[1]).toBeGreaterThan(1);
	expect(at("pucker", 0, 664)[2]).toBeGreaterThan(1);
	// (His forehead no part of a smile.)
	expect(Math.abs(at("smile", 12, 790)[1]!)).toBeLessThan(0.5);
});
test("a smile as real men's go: the corners of his mouth out as far as up, and no further", () => {
	// (NBA players' on film, mm from each man's own rest: out 4.6 - 6.8, up
	// 4.3 - 6.7 - his jaw, open some, takes his corners down with it.)
	for (const look of ["grin", "beam"] as const) {
		for (let pid = 0; pid < 12; pid++) {
			const f = settle(addLook(newFace(), look, 1, styleOf(pid)));
			const corner = [0, -12.8 * f[JAW]!];
			for (const u of FACE_UNITS) {
				const d = at(u, 25, 663);
				const k = (f[UNIT_AT[u]]! + f[UNIT_AT[u] + 1]!) / 2;
				corner[0]! += d[0]! * k;
				corner[1]! += d[1]! * k;
			}
			expect(corner[0]).toBeGreaterThan(4);
			expect(corner[0]).toBeLessThan(9);
			expect(corner[1]).toBeGreaterThan(2.5);
			expect(corner[1]).toBeLessThan(8);
			expect(corner[1]).toBeLessThan(1.25 * corner[0]!);
		}
	}
});
test("what shuts his lips, and what parts them", () => {
	const shuts = (u: keyof typeof UNIT_AT) =>
		face.shuts[(UNIT_AT[u] / 2) * LIPS_AT.length]!;
	for (const u of ["press", "rollLow", "shrugLow"] as const) {
		expect(shuts(u)).toBeGreaterThan(1);
	}
	for (const u of ["upper", "lower", "funnel"] as const) {
		expect(shuts(u)).toBeLessThan(-1);
	}
	expect(shuts("browIn")).toBe(0);
});
test("another file is not taken for it", () => {
	expect(() => parseFace(new ArrayBuffer(16))).toThrow();
});
