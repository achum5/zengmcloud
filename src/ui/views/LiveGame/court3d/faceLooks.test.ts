import { describe, expect, test } from "vitest";
import {
	addLook,
	faceTowards,
	feelInto,
	LOOKS,
	type LookName,
	MOST,
	settle,
	type Stirred,
	styleOf,
	talkInto,
} from "./faceLooks.ts";
import {
	type Face,
	FACE_UNITS,
	type FaceUnit,
	JAW,
	LID,
	newFace,
	UNIT_AT,
} from "./faceUnits.ts";

const of = (f: Face, u: FaceUnit) => (f[UNIT_AT[u]]! + f[UNIT_AT[u] + 1]!) / 2;
const NONE: Stirred = { low: 0, hot: 0, glad: 0, up: 0, wound: 0, soft: 0 };
const feels = (more: Partial<Stirred>, pid: number, t: number) =>
	settle(feelInto({ ...NONE, ...more }, 1, pid, t, newFace()));
// (So much of one of his muscles, over men and over a minute of each.)
const over = (more: Partial<Stirred>, u: FaceUnit) => {
	let sum = 0;
	let n = 0;
	for (let pid = 0; pid < 20; pid++) {
		for (let t = 0; t < 60_000; t += 500) {
			sum += of(feels(more, pid, t), u);
			n++;
		}
	}
	return sum / n;
};
const apart = (a: Face, b: Face) =>
	a.reduce((m, v, i) => Math.max(m, Math.abs(v - b[i]!)), 0);

describe("what he feels, on his face", () => {
	test("glad, beaten and sour each its own", () => {
		expect(over({ glad: 0.8 }, "smile")).toBeGreaterThan(0.25);
		expect(over({ low: 0.8 }, "smile")).toBeLessThan(0.05);
		expect(over({ low: 0.8 }, "browIn")).toBeGreaterThan(
			over({ hot: 0.8 }, "browIn"),
		);
		expect(over({ hot: 0.8 }, "browDown")).toBeGreaterThan(
			1.5 * over({ low: 0.8 }, "browDown"),
		);
	});
	test("nothing felt, nothing on it", () => {
		expect(Math.max(...feelInto(NONE, 1, 3, 1000, newFace()))).toBe(0);
	});
	test("the same man at the same moment the same, on any device; no look held, no two men alike", () => {
		const f = { low: 0.7 };
		expect([...feels(f, 5, 9000)]).toEqual([...feels(f, 5, 9000)]);
		let least = Infinity;
		for (let pid = 0; pid < 12; pid++) {
			let most = 0;
			const from = Float32Array.from(feels(f, pid, 0));
			for (let t = 0; t < 30_000; t += 250) {
				most = Math.max(most, apart(from, feels(f, pid, t)));
			}
			least = Math.min(least, most);
		}
		expect(least).toBeGreaterThan(0.15);
		expect(
			apart(Float32Array.from(feels(f, 5, 9000)), feels(f, 6, 9000)),
		).toBeGreaterThan(0.1);
	});
	test("one look runs into the next: no jump from a frame to the next", () => {
		for (const f of [{ low: 0.9 }, { hot: 0.9 }, { up: 0.9 }, { glad: 0.9 }]) {
			for (let pid = 0; pid < 8; pid++) {
				let was: Face | undefined;
				for (let t = 0; t < 30_000; t += 16) {
					const now = Float32Array.from(
						feelInto({ ...NONE, ...f }, 1, pid, t, newFace()),
					);
					if (was) {
						expect(apart(was, now)).toBeLessThan(0.09);
					}
					was = now;
				}
			}
		}
	});
});

describe("a face as a whole", () => {
	test("every look, all of it: nothing past what a face can do, a mouth open not pressed shut", () => {
		for (const name of Object.keys(LOOKS) as LookName[]) {
			for (const pid of [1, 2, 3]) {
				const f = settle(addLook(newFace(), name, 1, styleOf(pid)));
				for (const u of FACE_UNITS) {
					for (const i of [UNIT_AT[u], UNIT_AT[u] + 1]) {
						expect(Math.abs(f[i]!), `${name} ${u}`).toBeLessThanOrEqual(
							MOST[u] + 1e-4,
						);
					}
				}
				if (f[JAW]! > 0.25) {
					expect(of(f, "press")).toBeLessThan(0.05);
					expect(of(f, "puff")).toBeLessThan(0.05);
				}
				expect(f[LID]!).toBeLessThan(1.3);
			}
		}
	});
	test("each man's own way with a look, the same all his life: one side of it more", () => {
		const f = (pid: number) => addLook(newFace(), "grin", 1, styleOf(pid));
		expect([...f(4)]).toEqual([...f(4)]);
		const sides = new Set<boolean>();
		for (let pid = 0; pid < 20; pid++) {
			const g = f(pid);
			sides.add(g[UNIT_AT.smile]! > g[UNIT_AT.smile + 1]!);
			expect(Math.abs(g[UNIT_AT.smile]! - g[UNIT_AT.smile + 1]!)).toBeLessThan(
				0.35,
			);
		}
		expect(sides.size).toBe(2);
	});
	test("talking: his lips shut on some of it, his mouth open on more", () => {
		let shut = 0;
		let open = 0;
		for (let t = 0; t < 20_000; t += 40) {
			const f = talkInto(3, t, 0.4, newFace());
			shut += f[JAW]! < 0.06 ? 1 : 0;
			open += f[JAW]! > 0.12 ? 1 : 0;
		}
		expect(shut).toBeGreaterThan(20);
		expect(open).toBeGreaterThan(shut);
	});
	test("it comes on over a few frames, and goes slower than it came; just come into sight, all there", () => {
		const to = newFace();
		to[UNIT_AT.smile] = 1;
		const now = newFace();
		faceTowards(now, to, 16, false);
		expect(now[UNIT_AT.smile]!).toBeGreaterThan(0.05);
		expect(now[UNIT_AT.smile]!).toBeLessThan(0.3);
		faceTowards(now, to, -1, false);
		expect(now[UNIT_AT.smile]).toBe(1);
		faceTowards(now, newFace(), 16, false);
		expect(now[UNIT_AT.smile]!).toBeGreaterThan(0.9);
	});
});
