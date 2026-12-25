// The man coming for a handoff (handUse.ts).
import { expect, test } from "vitest";
import {
	handCall,
	handDue,
	handGo,
	handManBy,
	handOnGo,
	handOnPlace,
	handPlace,
	handTo,
} from "./handUse.ts";

test("far off it with time left he waits, and bursts at the last", () => {
	// (10 ft off, 0.4 s ground: 2 s before, and 0.6 s before.)
	expect(handGo(20, 10, 0)).toBeLessThan(2);
	expect(handGo(6, 10, 0)).toBeGreaterThan(5);
	// (Straight at it near the end; any way before.)
	expect(handTo(3, 5, 5, 0)).toBeGreaterThan(0.95);
	expect(handTo(24, 5, 1, -1)).toBeLessThan(0);
});

test("his place among them and the ground it is are the same thing", () => {
	for (const till of [2, 5, 9, 15, 24]) {
		for (const dist of [2, 5, 11, 18]) {
			let was = -1;
			for (const z of [-1.4, -0.7, 0, 0.7, 1.4]) {
				const go = handGo(till, dist, z);
				expect(go).toBeGreaterThanOrEqual(was);
				expect(handPlace(till, dist, go)).toBeCloseTo(z, 1);
				was = go;
			}
		}
	}
});

test("a big man hands it to a guard near him, not a guard to a big man far off", () => {
	const p = (x: number) => 1 / (1 + Math.exp(-x));
	expect(p(handCall(4, 7, 9, 0, 3))).toBeGreaterThan(0.7);
	expect(p(handCall(6, 22, 0, 4, 1))).toBeLessThan(0.02);
	expect(handCall(20, 15, 0, 0, 3)).toBeGreaterThan(
		handCall(20, 15, 0, 4, 3) + 1,
	);
	// (Coming together, not running away from each other.)
	expect(handCall(5, 9, 8, 0, 3)).toBeGreaterThan(handCall(5, 9, -8, 0, 3) + 2);
});

test("the giver waits as long as he needs to get there", () => {
	expect(handDue(0.3)).toBe(0);
	expect(handDue(5)).toBe(4);
	expect(handDue(40)).toBeGreaterThan(handDue(8));
});

test("his man closes on him from far off, and gives him room from near", () => {
	expect(handManBy(9, 12, 0.5)).toBeLessThan(-1);
	expect(handManBy(9, 1.9, 0.5)).toBeGreaterThan(0.3);
});

test("off it he goes on at the pace he came with", () => {
	for (const since of [0, 3, 8]) {
		for (const z of [-1, 0, 1]) {
			expect(handOnPlace(since, handOnGo(since, z))).toBeCloseTo(z, 1);
		}
	}
	// (NBA men 11 ft/s as they take it and 9.5 0.8 s on, the middle one.)
	expect(handOnGo(0, 0) / 0.4).toBeGreaterThan(10.5);
	expect(handOnGo(8, 0) / 0.4).toBeGreaterThan(8.5);
});
