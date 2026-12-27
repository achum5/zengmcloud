import { assert, test } from "vitest";
import { flightOf, jumpFlightOf, wayInto } from "./inGame.ts";

// Up at the rim off his run, a finisher flies on in a straight line at the
// pace his last strides leave him (floor/inGame.ts intoHisFlight): NBA
// dunkers are in the air at 0.6 to 0.9 of the pace they came in at.
const spot = { x: 5, y: 25 };

test("a man coming hard goes up further out and keeps most of his pace", () => {
	const run = { x: 14, y: 25 };
	const fly = flightOf(run, 16, spot, 0.3);
	const keep = Math.hypot(fly.v.x, fly.v.y);
	assert.isAtLeast(keep, 0.6 * 16 - 1e-9);
	assert.isAtMost(keep, 0.9 * 16 + 1.5 + 1e-9);
	// (Toward the spot, and on it when it leaves his hands.)
	assert.isBelow(fly.v.x, 0);
	assert.closeTo(fly.at.x + fly.v.x * 0.3, spot.x, 1e-9);
	assert.closeTo(fly.at.y + fly.v.y * 0.3, spot.y, 1e-9);
	assert.isAbove(fly.at.x - spot.x, 2.5);
});

test("a man at a sprint leaves some of it on the floor, up for a floater more of it", () => {
	// (Far enough off that his pace alone would have him keep all of it.)
	const run = { x: 80, y: 25 };
	const spot = { x: 89, y: 25 };
	const on = (pullsUp: boolean) =>
		flightOf(run, 21, spot, 0.25, undefined, false, pullsUp).v.x;
	assert.isBelow(on(false), 17);
	assert.isAbove(on(false), 14);
	assert.isBelow(on(true), 15);
	assert.isAbove(on(true), 12);
});

test("a man walking in goes up in close, hardly moving", () => {
	const run = { x: 6, y: 25 };
	const fly = flightOf(run, 3, spot, 0.3);
	const keep = Math.hypot(fly.v.x, fly.v.y);
	assert.isAtMost(keep, 0.9 * 3 + 1.5 + 1e-9);
	assert.isBelow(fly.at.x - spot.x, 1.3);
});

test("a man already on the spot does not drift off it", () => {
	const fly = flightOf(spot, 0, spot, 0.3);
	assert.deepEqual(fly.v, { x: 0, y: 0 });
	assert.deepEqual(fly.at, spot);
});

// Up into a jumper off his run (floor/inGame.ts intoHisJump): NBA shooters
// brake over their last 0.6 s on the floor and go up with a little of it -
// in at 11 ft/s, the middle half of them 1.7 to 4.1 ft/s in the air.
test("a shooter in at a run brakes over his 1-2 and dip and goes up drifting", () => {
	// (The ground a man going on at 11 ft/s would cover: more than he can
	// brake into.)
	const fly = jumpFlightOf(11, 11 * 0.77, 0.6, 0.17);
	assert.isAtMost(fly.keep, 4.1 + 1e-9);
	assert.isAtLeast(fly.keep, 1.7 - 1e-9);
	// (Braking no harder than NBA men do.)
	assert.isAtMost((fly.from - fly.keep) / 0.6, 21 + 1e-9);
	// (Just what he came in at, and down to what he keeps.)
	const near = jumpFlightOf(11, ((11 + 3) / 2) * 0.6 + 3 * 0.17, 0.6, 0.17);
	assert.closeTo(near.keep, 3, 1e-9);
	assert.closeTo(near.from, 11, 1e-9);
});

test("a shooter stood on his spot drifts up a little, as NBA shooters do", () => {
	const fly = jumpFlightOf(0, 0.2, 0.6, 0.17);
	assert.isAtLeast(fly.keep, 0.9 - 1e-9);
	assert.isAtMost(fly.keep, 2.1 + 1e-9);
	assert.isAtLeast(fly.from, 0);
});

// A jumper from farther out: his last steps and his flight one NBA man's
// (floor/inGame.ts wayInto).
test("a shooter comes on from where he is, up through his spot, one way in the air", () => {
	const R = 10_000;
	const S = { x: 30, y: 12 };
	const p0 = { x: 34, y: 15 };
	const v0 = { x: -5, y: -2 };
	for (const hisRun of [undefined, 3, 250, 600]) {
		const way = wayInto(
			{ team: 0, shooter: 7, ...(hisRun === undefined ? {} : { hisRun }) },
			S,
			R,
			R - 150,
			R + 350,
			R - 1200,
			p0,
			v0,
			0.8,
			8,
		)!.way;
		// (From where he is, on to his spot as he lets it go.)
		const a = way(R - 1199);
		assert.isBelow(Math.hypot(a.x - p0.x, a.y - p0.y), 0.1);
		const s = way(R);
		assert.isBelow(Math.hypot(s.x - S.x, s.y - S.y), 1e-6);
		// (No jump on the way, and one pace, one way, off the floor.)
		let was = a;
		for (let t = R - 1150; t <= R + 350; t += 50) {
			const q = way(t);
			assert.isBelow(Math.hypot(q.x - was.x, q.y - was.y), 25 * 0.05);
			was = q;
		}
		const up = way(R - 150);
		const mid = way(R + 100);
		const down = way(R + 350);
		assert.closeTo(mid.x, (up.x + down.x) / 2, 1e-6);
		assert.closeTo(mid.y, (up.y + down.y) / 2, 1e-6);
	}
});

// The engine had put him on the run he has late, from far off where it goes
// by 1.2 s before the shot: over to it from there he went at 32-45 ft/s.
test("on his way to his shot he goes no quicker than a man runs", () => {
	const R = 10_000;
	let ways = 0;
	for (let hisRun = 0; hisRun < 600; hisRun += 7) {
		for (const [x, y] of [
			[34, 15],
			[42, 24],
			[12, 40],
		] as const) {
			const far = Math.hypot(x - 30, y - 12);
			const way = wayInto(
				{ team: 0, shooter: 7, hisRun },
				{ x: 30, y: 12 },
				R,
				R - 150,
				R + 350,
				R - 1200,
				{ x, y },
				{ x: ((30 - x) * 10) / far, y: ((12 - y) * 10) / far },
				0.8,
				18,
			)?.way;
			if (!way) {
				continue;
			}
			ways += 1;
			for (let t = R - 1200; t < R - 150; t += 50) {
				const a = way(t);
				const b = way(t + 50);
				assert.isAtMost(Math.hypot(b.x - a.x, b.y - a.y), 20 * 0.05 + 1e-9);
			}
		}
	}
	assert.isAbove(ways, 50);
});
