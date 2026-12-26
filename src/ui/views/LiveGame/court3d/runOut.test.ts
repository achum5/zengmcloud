import { expect, test } from "vitest";
import { getBackPace, offUpFloor, runTo, wonBy } from "./runOut.ts";

const us = [0.05, 0.2, 0.35, 0.5, 0.65, 0.8, 0.95];

test("off a board, the men out top are off before it is had and the men under the rim after", () => {
	for (const who of ["run", "back"] as const) {
		expect(offUpFloor("board", who, 55, 0.5)).toBeLessThan(0);
		expect(offUpFloor("board", who, 85, 0.5)).toBeGreaterThan(300);
		const each = us.map((u) => offUpFloor("board", who, 72, u));
		expect(each).toEqual([...each].sort((a, b) => a - b));
	}
});

test("men get back harder the farther they have to go and the quicker the trip", () => {
	expect(getBackPace(80, 0.5, 0.5)).toBeGreaterThan(
		getBackPace(45, 0.5, 0.5) + 4,
	);
	expect(getBackPace(70, 0.9, 0.5)).toBeGreaterThan(getBackPace(70, 0.1, 0.5));
});

test("the first man up runs to the corner more than the last, a center to the rim or the lane", () => {
	const n = 400;
	const share = (ahead: number, center: boolean, spots: string[]) =>
		Array.from({ length: n }, (_, i) =>
			runTo(ahead, center, (i + 0.5) / n, () => true),
		).filter((s) => spots.includes(s)).length / n;
	expect(share(0, false, ["corner"])).toBeGreaterThan(0.25);
	expect(share(3, false, ["corner"])).toBeLessThan(0.1);
	expect(share(0, true, ["rim", "lane"])).toBeGreaterThan(0.7);
});

test("nobody runs out to a spot that is taken", () => {
	for (const u of us) {
		expect(runTo(0, false, u, (s) => s !== "corner")).not.toBe("corner");
		expect(runTo(0, false, u, (s) => s === "top")).toBe("top");
	}
});

test("the man who takes the ball off the other team won it, not a mate he gets it out to or one who gets his own miss back", () => {
	const teamOf = (pid: number) => (pid < 10 ? 0 : 1);
	const hold = (pid: number, t0: number) => ({ kind: "hold", pid, t0 });
	const fly = (t0: number) => ({ kind: "fly", t0 });
	const won = wonBy(
		[hold(1, 0), hold(1, 400), fly(500), hold(2, 900), fly(1200)]
			// (His miss: theirs, got out, brought up, missed, had again.)
			.concat([hold(11, 2000), fly(2300), hold(12, 2700), fly(6000)])
			.concat([hold(12, 7000), fly(7200), hold(1, 8000)]),
		teamOf,
	);
	expect([...won]).toEqual([
		[11, [2000]],
		[1, [8000]],
	]);
});
