import { expect, test } from "vitest";
import type { Pt3 } from "./geometry.ts";
import {
	type LegHere,
	legMoved,
	legsApart,
	legsOwn,
	legWith,
} from "./legsApart.ts";

// TWO MEN'S LEGS, OFF EACH OTHER (see legsApart.ts).
const p = (x: number, y: number, z: number): Pt3 => ({ x, y, z });
// (A leg hanging down at a place, its knee a little out ahead of it along y.)
const leg = (x: number, y: number, free: number, up = 0): LegHere => {
	const at = [
		p(x, y, 3.3 + up),
		p(x, y + 0.5, 1.8 + up),
		p(x, y, 0.35 + up),
		p(x, y + 0.7, 0.1 + up),
	] as const;
	return { was: at, at, size: 1, free, low: 0, by: [0, 0, 0, 0] };
};
const none = (l: LegHere) => l.by.every((v) => v === 0);
const gap = (a: LegHere, b: LegHere, i: number) => {
	const c = a.at[i]!;
	const d = b.at[i]!;
	return Math.hypot(c.x - d.x, c.y - d.y, c.z - d.z);
};

test("legs with room between them stay as they are", () => {
	const a = [leg(1, 0, 1), leg(1.8, 0, 0)] as const;
	const b = [leg(0, 0, 1), leg(-0.8, 0, 0)] as const;
	expect(legsApart(a, b, 1, 0)).toBeLessThan(2);
	expect([...a, ...b].every(none)).toBe(true);
});

test("a leg swinging through another's goes round it, and the foot that is down stays down", () => {
	const swung = leg(0.12, 0, 1, 0.3);
	const stood = leg(0, 0, 0);
	const a = [swung, leg(5, 0, 0)] as const;
	const b = [stood, leg(-5, 0, 0)] as const;
	const knees = gap(swung, stood, 1);
	expect(legsApart(a, b, 1, 0)).toBe(2);
	for (const l of [swung, stood]) {
		legMoved(l);
	}
	expect(stood.by.slice(2)).toEqual([0, 0]);
	for (const i of [0, 2]) {
		expect(gap({ ...stood, at: stood.was }, stood, i)).toBeLessThan(1e-9);
	}
	expect(gap(swung, stood, 1)).toBeGreaterThan(knees + 0.15);
	expect(swung.at[2].x).toBeGreaterThan(0.25);
});

test("a leg moved is as long as it was, thigh and shin, its foot as it was", () => {
	const v = (f: number, s: number, u: number) => ({ f, s, u });
	const was = {
		root: v(0, 0.3, 3.3),
		mid: v(0.5, 0.35, 1.8),
		end: v(-0.1, 0.3, 0.35),
		tip: v(0.6, 0.3, 0.1),
		toes: 0.2,
		sole: 1,
	};
	const long = (a: typeof was.root, b: typeof was.root) =>
		Math.hypot(a.f - b.f, a.s - b.s, a.u - b.u);
	for (const by of [
		[0.1, 0.3, 0, 0],
		[0.2, -0.4, 0.3, -0.4],
		[0, 0, -0.5, 0.2],
	] as const) {
		const l = legWith(was, ...by);
		expect(l.root).toEqual(was.root);
		// (His foot as flat on the floor as it was.)
		expect([l.toes, l.sole]).toEqual([0.2, 1]);
		expect(long(l.root, l.mid)).toBeCloseTo(long(was.root, was.mid), 6);
		expect(long(l.mid, l.end)).toBeCloseTo(long(was.mid, was.end), 6);
	}
});

test("a leg going right through another: never thrown over to its other side", () => {
	let was: number[] | undefined;
	let most = 0;
	// (Which way the two were off each other, the frame before: ten ms.)
	let off = new Float64Array(12);
	for (let x = 1; x > -1; x -= 0.01) {
		const a = [leg(x, 0, 1, 0.3), leg(5, 0, 0)] as const;
		const b = [leg(0, 0, 0), leg(-5, 0, 0)] as const;
		const next = new Float64Array(12);
		legsApart(a, b, 1, 0, off, next, 10);
		off = next;
		const now = [...a[0].by, ...b[0].by];
		if (was) {
			for (const [i, v] of now.entries()) {
				most = Math.max(most, Math.abs(v - was[i]!));
			}
		}
		was = now;
	}
	// (Feet, for a hundredth of a foot gone: thrown over, it would be half a
	// foot at once.)
	expect(most).toBeLessThan(0.15);
});

test("a man's own leg swinging across his other goes round it, and one with room stays", () => {
	const stood = leg(0, 0, 0);
	const swung = leg(0.12, 0.08, 1, 0.05);
	const knees = gap(swung, stood, 1);
	// (Twice, as it is drawn: a knee over a foot that is down goes only so far.)
	for (let go = 0; go < 2; go++) {
		expect(legsOwn([swung, stood])).toBe(true);
		for (const l of [swung, stood]) {
			legMoved(l);
		}
	}
	expect(gap(swung, stood, 1)).toBeGreaterThan(knees + 0.1);
	// (The foot that is down stays down.)
	expect(stood.by.slice(2)).toEqual([0, 0]);
	const [a, b] = [leg(0.6, 0, 1), leg(0, 0, 0)];
	expect(legsOwn([a, b])).toBe(false);
	expect(none(a) && none(b)).toBe(true);
});
