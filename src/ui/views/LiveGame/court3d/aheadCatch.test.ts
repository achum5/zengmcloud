import { expect, test } from "vitest";
import { type AheadCatch, type AheadKind, aheadCatch } from "./aheadCatch.ts";

const DRAWS = Array.from({ length: 400 }, (_, i) => (i + 0.5) / 400);
const KINDS: AheadKind[] = ["rim", "mid", "three"];
const median = (list: number[]) =>
	list.toSorted((a, b) => a - b)[Math.floor(list.length / 2)]!;
// (He is to be up with it `time` ms after it is `ball` ft from the rim, pushed up
// from there at 17 ft/s, thrown, and taken in at 19 from where he catches it - he
// 60 ft from the rim as it is off, there no sooner than he can run it.)
const lates = (ball: number, time: number) => (c: AheadCatch) =>
	(Math.max(
		Math.max(0, ball - c.from) / 17 + 0.2 + Math.abs(c.from - c.out) / 45,
		0.5 + (60 - c.out) / 21,
	) +
		Math.max(0, c.out - 4) / 19) *
		1000 -
	time;
const by = (kind: AheadKind, ball: number, time: number) =>
	DRAWS.map((u) => aheadCatch(kind, u, lates(ball, time), time, ball));
const far = (list: AheadCatch[], from: number) =>
	list.filter((c) => c.from > from).length / list.length;

test("with 6 s for it, he pushes it in first: one in four of those for a layup from over 35 ft, hardly any of those for a three", () => {
	expect(far(by("rim", 75, 6000), 35)).toBeGreaterThan(0.12);
	expect(far(by("rim", 75, 6000), 35)).toBeLessThan(0.38);
	expect(far(by("three", 75, 6000), 35)).toBeLessThan(0.15);
});

test("up it quicker, more of them are thrown ahead from way back", () => {
	expect(far(by("rim", 75, 4500), 35)).toBeGreaterThan(
		far(by("rim", 75, 6000), 35) + 0.15,
	);
});

test("none that has him up with it later than there is time for", () => {
	for (const kind of KINDS) {
		const late = lates(75, 4500);
		for (const c of by(kind, 75, 4500)) {
			expect(late(c)).toBeLessThanOrEqual(900);
		}
	}
});

test("asked for sooner than it can be brought out from under the other rim, it is still pushed up first as often as on NBA breaks that take as long", () => {
	// (Of the NBA's up with it inside 3.5 s, 3 in 4 from over 35 ft; at 5 s,
	// under half.)
	for (const time of [0, 3500]) {
		expect(far(by("rim", 78, time), 35)).toBeGreaterThan(0.6);
		expect(far(by("rim", 78, time), 35)).toBeLessThan(0.88);
	}
	expect(far(by("rim", 78, 4500), 35)).toBeLessThan(0.6);
});

test("never thrown ahead from behind where the ball is", () => {
	for (const c of KINDS.flatMap((kind) => by(kind, 50, 4000))) {
		expect(c.from).toBeLessThanOrEqual(50);
	}
});

test("the farther back it is thrown from, the farther out he catches it", () => {
	const all = [2500, 4000, 6000].flatMap((time) => by("rim", 70, time));
	const out = (list: AheadCatch[]) => median(list.map((c) => c.out));
	expect(out(all.filter((c) => c.from > 40))).toBeGreaterThan(
		out(all.filter((c) => c.from < 25)) + 4,
	);
});

test("never farther off the middle than he is out", () => {
	for (const c of KINDS.flatMap((kind) => by(kind, 75, 6000))) {
		expect(c.wide).toBeLessThanOrEqual(c.out);
	}
});

test("a big man is thrown it nearer the rim than a guard, and either now and then the other's way", () => {
	const far = (hgt: number) =>
		DRAWS.map((u) => aheadCatch("rim", u, () => 0, 5500, 90, hgt).out);
	const mean = (x: number[]) => x.reduce((a, b) => a + b, 0) / x.length;
	expect(mean(far(72))).toBeLessThan(mean(far(30)) - 4);
	expect(Math.max(...far(72))).toBeGreaterThan(18);
	expect(Math.min(...far(30))).toBeLessThan(8);
});
