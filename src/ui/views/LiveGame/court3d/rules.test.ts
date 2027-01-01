import { assert, test } from "vitest";
import { COURT_W } from "./geometry.ts";
import {
	breaks,
	COUNT,
	goneIn,
	HANDLER_ROOM,
	keepOver,
	mayBeIn,
	STAYS_MOST,
	staysFor,
	throwsFromOut,
	MOST_IN,
	offLimits,
	outOfLane,
	OVER_HALF,
	overIn,
	pullUpShort,
	toLeaveLane,
} from "./rules.ts";

const withBall = (x: number, y: number, dx = 0, dy = 0, back = Infinity) =>
	offLimits(x, y, dx, dy, HANDLER_ROOM, HANDLER_ROOM, back);

test("with the ball he keeps his feet off every line, and pulls up short of it", () => {
	assert.strictEqual(withBall(20, 25), 0);
	assert.isAbove(withBall(1, 25), 0);
	assert.isAbove(withBall(20, 1), 0);
	assert.isAbove(withBall(20, 49.5), 0);
	// (3 ft off the sideline and going at it at 14 ft/s: over it before he stops.)
	assert.strictEqual(withBall(20, 3, 0, 0), 0);
	assert.isAbove(withBall(20, 3, 0, -1.4), 0);
	assert.strictEqual(withBall(20, 3, 0, 1.4), 0);
});

test("over half court, he may not take it back", () => {
	assert.strictEqual(withBall(OVER_HALF - 0.1, 25, 0, 0, OVER_HALF), 0);
	assert.isAbove(withBall(OVER_HALF + 0.5, 25, 0, 0, OVER_HALF), 0);
	assert.isAbove(withBall(OVER_HALF - 1, 25, 1, 0, OVER_HALF), 0);
	// His hips there, his back foot and the ball are over the line.
	assert.isAtLeast(47 - OVER_HALF, 2);
	assert.strictEqual(overIn(OVER_HALF - 1, 0), 0);
	assert.isAbove(overIn(60, -10), overIn(50, -10));
});

test("breaking a rule counts for more than anything else he is told", () => {
	assert.strictEqual(breaks(0), 0);
	assert.strictEqual(breaks(-3), 0);
	assert.isAbove(breaks(0.01), 1e5);
	assert.isAbove(breaks(2), breaks(1));
});

test("in the lane he is always near enough out of it to be gone in time", () => {
	assert.strictEqual(toLeaveLane(25, 25), 0);
	assert.strictEqual(toLeaveLane(5, 40), 0);
	assert.isAbove(toLeaveLane(5, 25), 8);
	for (let left = COUNT; left >= 0; left--) {
		const most = Math.min(mayBeIn(left), MOST_IN);
		assert.isAtMost(goneIn(most), Math.max(left, goneIn(0)) + 1e-9);
	}
	assert.strictEqual(mayBeIn(0), 0);
	// (Each time in there his own count: as many still there at 3, 4 and 5 s as
	// of the NBA's; there a while already, no less than that.)
	const n = 1000;
	const still = (tenths: number, soFar?: number) =>
		Array.from({ length: n }, (_, i) => staysFor((i + 0.5) / n, soFar)).filter(
			(stays) => stays >= tenths,
		).length / n;
	assert.strictEqual(still(COUNT), 1);
	assert.closeTo(still(30), 0.76, 0.06);
	assert.closeTo(still(40), 0.38, 0.06);
	assert.closeTo(still(50), 0.2, 0.04);
	assert.strictEqual(still(STAYS_MOST + 1), 0);
	assert.strictEqual(still(36, 36), 1);
	// (And off no harder than a man walks out: from in front of the rim, stood
	// there, he has over a second for it, and less if he is on his way.)
	assert.isAbove(goneIn(9), 14);
	assert.isBelow(goneIn(1), 6);
	assert.isAbove(mayBeIn(8, 6), mayBeIn(8) + 2);
	assert.strictEqual(mayBeIn(8, -6), mayBeIn(8));
	for (const [x, y] of [
		[5, 25],
		[12, 18],
		[17, 31],
	] as const) {
		const [a, b] = outOfLane(x, y, 25, 40);
		assert.strictEqual(toLeaveLane(a, b), 0);
	}
});

test("with it over half court, he is stopped short of the line however he comes", () => {
	const dt = 0.05;
	for (const base of [0, COURT_W]) {
		const s = base === 0 ? 1 : -1;
		for (const v of [6, 12, 20]) {
			// (On at it from 25 ft off the baseline, as hard as he goes.)
			let x = base + s * 25;
			let vx = s * v;
			let most = 0;
			for (let n = 0; n < 200; n++) {
				const p = { x: x + s * v * dt, vx: s * v };
				pullUpShort(p, x, vx, base, dt);
				most = Math.max(most, Math.abs(p.vx - vx) / dt);
				x = p.x;
				vx = p.vx;
			}
			assert.isAtMost(Math.abs(x - base), OVER_HALF + 0.1);
			assert.isAtMost(most, 45);
		}
	}
	// Away from it, or never over: as he was going.
	const away = { x: 40, vx: -10 };
	assert.isFalse(pullUpShort(away, 40.5, -10, 0, dt));
	const back = { x: 60.5, vx: 10 };
	assert.isFalse(pullUpShort(back, 60, 10, 0, dt));
});

test("a way laid back over half court with the ball keeps on this side of it", () => {
	// (Him with it all along: over, out to the line and past it, back.)
	const way = Array.from(
		{ length: 60 },
		(_, k) => new Float32Array([44 + 4 * Math.sin((k - 30) / 8), 25]),
	);
	const was = way.map((xy) => xy[0]!);
	const over = was.findIndex((x) => x <= 46);
	keepOver(way, [true], () => 0);
	for (const [k, xy] of way.entries()) {
		if (k <= over) {
			assert.strictEqual(xy[0], was[k]);
		} else if (k > over + 10) {
			assert.isAtMost(xy[0]!, OVER_HALF + 1e-3);
		}
	}
});

test("he is over half court with it in eight seconds, or it is not played so", () => {
	const walk = (fps: number) =>
		Array.from(
			{ length: 120 },
			(_, k) => new Float32Array([90 - (k * fps) / 10, 25]),
		);
	assert.isTrue(keepOver(walk(8), [true], () => 0));
	assert.isFalse(keepOver(walk(5), [true], () => 0));
	// (From when it is thrown in to him.)
	assert.isTrue(keepOver(walk(5), [true], () => 0, 20));
});

test("thrown on by a man just over half court, it is not thrown back behind it", () => {
	const two = (back: number) =>
		Array.from(
			{ length: 40 },
			(_, k) => new Float32Array([48 - k / 4, 30, back, 40]),
		);
	const has = (k: number) => (k < 9 ? 0 : k < 16 ? -1 : 1);
	assert.isFalse(keepOver(two(70), [true, true], has));
	assert.isTrue(keepOver(two(40), [true, true], has));
	// (Thrown on before he is over it, it may be.)
	const soon = (k: number) => (k < 6 ? 0 : k < 16 ? -1 : 1);
	assert.isTrue(keepOver(two(70), [true, true], soon));
});

test("he throws it in from behind the line, wherever he was laid by it", () => {
	const way = Array.from(
		{ length: 40 },
		(_, k) => new Float32Array([92 - Math.abs(k - 15) / 5, 30]),
	);
	assert.isTrue(throwsFromOut(way, 0, 15, true));
	assert.isAtLeast(way[15]![0]!, COURT_W + 1.9);
	assert.isAtLeast(way[13]![0]!, COURT_W + 1.5);
	assert.isBelow(way[0]![0]!, 90);
	assert.isBelow(way[39]![0]!, 90);
	// (On a dead ball from where it was given to him, wherever he was laid.)
	const strays = Array.from(
		{ length: 40 },
		(_, k) => new Float32Array([40 + Math.min(k, 15) / 2, 53]),
	);
	assert.isTrue(throwsFromOut(strays, 0, 15, false));
	assert.isBelow(strays[15]![0]!, 42);
	assert.isAbove(strays[39]![0]!, 47);
	// (Nowhere near it, or no time to get there: not so.)
	const mid = Array.from({ length: 40 }, () => new Float32Array([70, 25]));
	assert.isFalse(throwsFromOut(mid, 0, 15, false));
	assert.strictEqual(mid[15]![0], 70);
});
