import { expect, test } from "vitest";
import {
	carriedOff,
	FOOTING_REACH,
	FOOTING_STEP,
	newSoles,
	pushedFrom,
	soleDown,
	toFooting,
	TOPPLE,
	weightShared,
} from "./footing.ts";

// How far off his path he is carried at each moment, for what the floor does
// not have for him at each (moments either side of the ends: none).
const carried = (off: number[], back = -1e6, on = 1e6): number[] =>
	off.map((_, m) =>
		off.reduce(
			(sum, x, j) =>
				sum +
				(Math.abs(m - j) > 200
					? 0
					: x *
						carriedOff(
							Math.abs(m - j),
							Math.min(m, j) - back,
							on - Math.max(m, j),
						)),
			0,
		),
	);

test("pushed by the floor where his feet are, he goes as a weight on two legs does", () => {
	// (Stood off to the side of his feet, then a step out under him.)
	const off = Array.from({ length: 400 }, (_, i) =>
		i > 100 && i < 220 ? -1.5 : i > 260 && i < 270 ? 0.8 : 0,
	);
	const d = carried(off);
	for (let i = 1; i < off.length - 1; i++) {
		// (Where the floor pushes at him as he goes so: where it was asked to.)
		expect(pushedFrom(d[i - 1]!, d[i]!, d[i + 1]!)).toBeCloseTo(off[i]!, 6);
	}
	// (All the way back over his feet stood there - and on his way before he
	// is.)
	expect(d[160]).toBeCloseTo(-1.5, 2);
	expect(d[100 - 6]).toBeLessThan(-0.2);
	// (As far off a moment as it is looked for, next to nothing.)
	expect(
		carriedOff(FOOTING_REACH, 1e3, 1e3) / carriedOff(0, 1e3, 1e3),
	).toBeLessThan(0.03);
	expect((TOPPLE * FOOTING_STEP) / 1000).toBeLessThan(1);
});

test("leaving the floor and coming down onto it, he is where his jump has him", () => {
	const d = carried(new Array(31).fill(-1), 0, 30);
	expect(d[0]).toBeCloseTo(0, 12);
	expect(d[30]).toBeCloseTo(0, 12);
	expect(d[15]).toBeLessThan(-0.7);
	for (let i = 1; i < 30; i++) {
		expect(pushedFrom(d[i - 1]!, d[i]!, d[i + 1]!)).toBeCloseTo(-1, 6);
	}
});

test("held up anywhere between his feet, and by the nearest of them past that", () => {
	const off = { x: 0, y: 0 };
	const on = newSoles();
	toFooting(on, 3, 3, 1, off);
	// (Neither foot down: nothing for him to be over.)
	expect(off).toEqual({ x: 0, y: 0 });
	// (Two feet a foot either side of him, pointing along y.)
	soleDown(on, 1, 0.5, Math.PI / 2, 1);
	soleDown(on, -1, 0.5, Math.PI / 2, 1);
	toFooting(on, 0.4, 0.1, 1, off);
	expect(off).toEqual({ x: 0, y: 0 });
	toFooting(on, 2.5, 0.1, 1, off);
	expect(off.x).toBeLessThan(-1.3);
	expect(off.x).toBeGreaterThan(-1.5);
	expect(off.y).toBeCloseTo(0, 9);
	// (Stood on them, some of his weight on each.)
	weightShared(on, 1);
	toFooting(on, 2.5, 0.1, 1, off);
	expect(2.5 + off.x).toBeLessThan(0.5);
	expect(2.5 + off.x).toBeGreaterThan(0.3);
	// (One foot: over that.)
	const one = newSoles();
	soleDown(one, 1, 0.5, Math.PI / 2, 1);
	weightShared(one, 1);
	toFooting(one, 0, 0.1, 1, off);
	expect(off.x).toBeGreaterThan(0.8);
	expect(off.x).toBeLessThan(1);
});
