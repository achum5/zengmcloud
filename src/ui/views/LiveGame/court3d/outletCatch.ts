// THE OUTLET, AS NBA TEAMS THROW IT. Off a defensive board, the man it goes to
// doesn't come back to the rebounder and stand there for it: he gets out up
// the floor, and out toward his side, and it is thrown ahead to him - caught
// in stride, on his way up.
//
// SportVU 2015-16, 21 games: 487 outlets off a defensive board, thrown 4 ft or
// more in the backcourt. Each measured off the man who came down with it (as
// he has it - the ball in his hands under 9 ft) and the man it goes to then:
// - Where it is caught: up the floor of the rebounder 9.45 ft + 0.678 of how
//   far up of him the man was as he got it (median 12.2 ft up), and out to
//   the man's side of him 2.98 + 0.848 of how far out he was (median 11.6) -
//   each with the scatter about that line, from the 10th to the 90th
//   percentile (OUTLET_UP_RES, OUTLET_SIDE_RES).
// - When it is let go, after he has it (81 games, 1,993 boards that were no
//   baskets): 0.15 s at the 10th percentile, 0.68 at the median, 1.85 at the
//   90th (OUTLET_REL).
// - How it is caught: on the move, 9.6 ft/s up the floor at the median
//   (OUTLET_CATCH_PACE).
// Ours, before: the catcher ran to 9 ft up and 8 out of the rebounder and
// pulled up there, the ball thrown to arrive as he did - caught at 2.7 ft/s,
// let go 1.5 s after the board (NBA 1.1), and over half court 4.3 s after it
// (NBA 3.0).

import type { Pt } from "./geometry.ts";

// Up of the rebounder (feet, toward the rim they go at) = a + b * the
// catcher's own up of him as he has it.
const OUTLET_UP = [9.45, 0.678] as const;
// Out to the catcher's side of him = a + b * the catcher's own out of him.
const OUTLET_SIDE = [2.98, 0.848] as const;
// The scatter about each, 10th to 90th percentile in tenths (feet).
const OUTLET_UP_RES = [-8.5, -6.0, -4.3, -2.6, -1.1, 0.7, 2.8, 7.0, 10.9];
const OUTLET_SIDE_RES = [-11.3, -4.8, -2.0, -0.2, 1.5, 2.6, 4.2, 5.7, 7.9];
// Let go this long after he has it (s), 10th to 90th percentile in tenths.
const OUTLET_REL = [0.15, 0.35, 0.45, 0.55, 0.68, 0.85, 1.05, 1.35, 1.85];
// The catcher's pace up the floor as it comes into his hands (ft/s).
export const OUTLET_CATCH_PACE = 9.6;
// (Never a hand-off: at least this far (feet) from the man with it - the
// fits are of outlets of 4 ft and more.)
const OUTLET_LEAST = 6;
// (His way there looked along in so many steps.)
const ON_WAY_STEPS = 12;

// The value at `u` (0 to 1) of a table of the 10th to 90th percentiles.
const tenths = (table: readonly number[], u: number): number => {
	const k = Math.min(1, Math.max(0, u)) * (table.length - 1);
	const i = Math.min(table.length - 2, Math.floor(k));
	const f = k - i;
	return table[i]! * (1 - f) + table[i + 1]! * f;
};

// Where the man it goes to catches it, from where the rebounder (`h`) and he
// (`R`) are as the rebounder has it: `dir` the way they go, `u1` and `u2` his
// own draws (0 to 1) of the scatter up and out.
export const outletMeet = (
	h: Pt,
	R: Pt,
	dir: 1 | -1,
	u1: number,
	u2: number,
): { up: number; out: number; side: 1 | -1 } => {
	const side: 1 | -1 = R.y >= h.y ? 1 : -1;
	const up0 = (R.x - h.x) * dir;
	const out0 = Math.abs(R.y - h.y);
	let up = OUTLET_UP[0] + OUTLET_UP[1] * up0 + tenths(OUTLET_UP_RES, u1);
	const out =
		OUTLET_SIDE[0] + OUTLET_SIDE[1] * out0 + tenths(OUTLET_SIDE_RES, u2);
	// (Not handed it: farther up, if it would be.)
	const d = Math.hypot(up, out);
	if (d < OUTLET_LEAST) {
		up = Math.sqrt(Math.max(0, OUTLET_LEAST ** 2 - out ** 2));
	}
	return { up, out, side };
};

// The farthest on his way from `R` to `meet` he can be thrown it - he is there
// as it is, as `inTime` has it - clear of the man with it (at `h`); nowhere that
// is both, the first spot on it that is clear.
export const outletOnWay = (
	h: Pt,
	R: Pt,
	meet: Pt,
	inTime: (q: Pt) => boolean,
): Pt => {
	let clear: Pt | undefined;
	for (let i = ON_WAY_STEPS; i >= 0; i--) {
		const u = i / ON_WAY_STEPS;
		const q = { x: R.x + (meet.x - R.x) * u, y: R.y + (meet.y - R.y) * u };
		if (Math.hypot(q.x - h.x, q.y - h.y) < OUTLET_LEAST) {
			continue;
		}
		clear = q;
		if (inTime(q)) {
			return q;
		}
	}
	return clear ?? meet;
};

// How long after he has it the rebounder lets it go (ms), at his draw `u`.
export const outletRelease = (u: number): number =>
	tenths(OUTLET_REL, u) * 1000;

// Whether he puts it on the floor first and brings it up himself till he
// throws it, `wait` ms after he has it, at his draw `u`: of NBA men who threw
// it then, so many had (81 games, 1,993 boards thrown out of in the backcourt).
const OUTLET_DRIBBLES = [0.07, 0.1, 0.36, 0.65] as const;
const OUTLET_WAITS = [400, 750, 1250, 1900] as const;
export const outletDribbled = (wait: number, u: number): boolean => {
	let i = 0;
	while (i < OUTLET_WAITS.length - 2 && wait > OUTLET_WAITS[i + 1]!) {
		i += 1;
	}
	const f = Math.min(
		1,
		Math.max(
			0,
			(wait - OUTLET_WAITS[i]!) / (OUTLET_WAITS[i + 1]! - OUTLET_WAITS[i]!),
		),
	);
	return u < OUTLET_DRIBBLES[i]! * (1 - f) + OUTLET_DRIBBLES[i + 1]! * f;
};
