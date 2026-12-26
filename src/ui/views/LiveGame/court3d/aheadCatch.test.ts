import { expect, test } from "vitest";
import { type AheadCatch, type AheadKind, aheadCatch } from "./aheadCatch.ts";

const DRAWS = Array.from({ length: 400 }, (_, i) => (i + 0.5) / 400);
const KINDS: AheadKind[] = ["rim", "mid", "three"];
const median = (list: number[]) =>
	list.toSorted((a, b) => a - b)[Math.floor(list.length / 2)]!;
// (He is to be up with it `time` ms after it is `ball` ft from the rim, pushed up
// from there at 17 ft/s: as long after that as each of them takes.)
const lates = (ball: number, time: number) => (c: AheadCatch) =>
	(Math.max(0, ball - c.from) / 17 + 0.6 + c.had) * 1000 - time;
const by = (kind: AheadKind, ball: number, time: number) =>
	DRAWS.map((u) => aheadCatch(kind, u, lates(ball, time)));

test("with time for it, he pushes it in first: half from under 26 ft, one in four from over 40", () => {
	const all = KINDS.flatMap((kind) => by(kind, 0, 9000));
	expect(median(all.map((c) => c.from))).toBeLessThan(26);
	const far =
		by("rim", 0, 9000).filter((c) => c.from > 40).length / DRAWS.length;
	expect(far).toBeGreaterThan(0.18);
	expect(far).toBeLessThan(0.32);
});

test("none that has him up with it later than there is time for", () => {
	for (const kind of KINDS) {
		const late = lates(75, 4500);
		for (const c of by(kind, 75, 4500)) {
			expect(late(c)).toBeLessThanOrEqual(500);
		}
	}
});

test("brought out from under the other rim, it is still mostly pushed up first", () => {
	// (Two in five of theirs thrown from over 35 ft on a break this quick.)
	const far = (time: number) =>
		by("rim", 78, time).filter((c) => c.from > 35).length / DRAWS.length;
	for (const time of [0, 4500, 5500]) {
		expect(far(time)).toBeLessThan(0.6);
		expect(far(time)).toBeGreaterThan(0.2);
	}
});

test("the farther back it is thrown from, the farther out he catches it", () => {
	const far = median(
		by("rim", 0, 9000)
			.filter((c) => c.from > 40)
			.map((c) => c.out),
	);
	const all = median(by("rim", 0, 9000).map((c) => c.out));
	expect(far).toBeGreaterThan(all + 6);
});

test("never farther off the middle than he is out", () => {
	for (const c of KINDS.flatMap((kind) => by(kind, 0, 9000))) {
		expect(c.wide).toBeLessThanOrEqual(c.out);
	}
});
