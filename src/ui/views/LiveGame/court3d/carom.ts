// HOW A MISS COMES OFF: how far from the rim it drops, and how long after it
// gets there - as NBA misses do, not as suits the man who gets it.
//
// The ball at the rim is played for real (physics.ts), and left alone its
// misses drop as far out as NBA ones. But a shot is thrown a few dozen ways
// and one kept, and the one kept was always the one easiest for the man the
// game gives the rebound to: down soon, out where he stood. NBA tracking
// (SportVU 2015-16, 21 games, misses from 10 ft and out) against 4 whole
// games of ours, where it drops through 8.5 ft: 4.7 ft from the rim at the
// median to our 5.7, inside 3 ft 25% to our 10%; 0.8 s after it got to the
// rim to our 0.6, 0.9 s or more a quarter of the time to our tenth. So a
// miss has a place and a time drawn for it - by how far out the man who gets
// it is as it gets to the rim, as NBA ones went - and the way that drops
// nearest that is the one kept (see director.ts caromFor, board.ts
// pickBoard).

import type { ShotPlay } from "./physics.ts";
import { hash01 } from "./stepper.ts";

const GRAVITY = 32.2;
// Down through here (ft), about where the first hand gets to one.
export const DROP_Z = 8.5;

// Each row's shares: the 2nd, 10th, 20th .. 90th, 98th of a hundred.
const SHARES = [0.02, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 0.98];
// How far from the rim's middle (ft), the man who gets it this far from it
// (ft) as the ball gets there: jumpers (861).
const HIS = [3, 5, 7, 9, 12, 16];
// prettier-ignore
const FAR = [
	[0.5, 1.1, 1.6, 2.2, 2.8, 3.3, 3.8, 4.3, 5.3, 6.2, 9.2],
	[0.7, 1.3, 2.1, 2.8, 3.2, 3.8, 4.3, 5, 5.9, 6.8, 9.9],
	[0.9, 1.6, 2.7, 3.4, 4, 4.6, 5.3, 6.1, 7, 8.3, 10.9],
	[1.1, 2, 3.3, 4.1, 4.7, 5.5, 6.3, 7.2, 8, 9.3, 11.3],
	[1.1, 2.8, 3.8, 4.9, 5.7, 6.6, 7.4, 8.1, 9.4, 11, 14.3],
	[1.1, 3, 4.4, 5.4, 6.6, 7.7, 8.4, 9.5, 10.6, 12.4, 14.5],
];
// From in close (291), wherever he is.
const CLOSE = 10;
const FAR_CLOSE = [0.2, 0.4, 0.9, 1.6, 2.1, 2.5, 2.9, 3.3, 3.9, 4.9, 7];
// For a man of theirs who goes straight back up with it (see BackUp): it
// drops close, or he does not - tipped (60 of the 21 games'), or caught and
// put back (79); the ones he plays on with, twice as far out.
const FAR_UP = {
	tip: [0.9, 1, 1.05, 1.1, 1.2, 1.4, 1.5, 1.7, 1.9, 2.6, 3.3],
	gather: [0.9, 1.2, 1.5, 2, 2.5, 3, 3.5, 4.3, 5.1, 7, 10],
};
// How long after it first touches the rim or the glass (s): the same
// however far it goes.
const DOWN = [0.36, 0.56, 0.65, 0.71, 0.76, 0.81, 0.86, 0.92, 0.98, 1.09, 1.35];

const at = (row: readonly number[], u: number): number => {
	let k = 1;
	while (k < SHARES.length - 1 && u > SHARES[k]!) {
		k++;
	}
	const a = SHARES[k - 1]!;
	const f = Math.max(0, Math.min(1, (u - a) / (SHARES[k]! - a)));
	return row[k - 1]! + (row[k]! - row[k - 1]!) * f;
};

// What the man who gets it does with it, his own side's miss: tips it back
// up, or gathers it and goes back up.
export type BackUp = keyof typeof FAR_UP;

export type Carom = {
	// From the rim's middle (ft).
	far: number;
	// After it first touches the rim or the glass (s).
	down: number;
};

// The one drawn: for a shot from `shot` ft, the man who gets it `his` ft
// from the rim as it gets there (`u`, `v`: 0..1).
export const caromDrawn = (
	shot: number,
	his: number,
	u: number,
	v: number,
	up?: BackUp,
): Carom => {
	const down = at(DOWN, v);
	if (up) {
		return { far: at(FAR_UP[up], u), down };
	}
	if (shot < CLOSE) {
		return { far: at(FAR_CLOSE, u), down };
	}
	const h = Math.max(HIS[0]!, Math.min(HIS.at(-1)!, his));
	let k = 1;
	while (k < HIS.length - 1 && h > HIS[k]!) {
		k++;
	}
	const f = (h - HIS[k - 1]!) / (HIS[k]! - HIS[k - 1]!);
	return { far: at(FAR[k - 1]!, u) * (1 - f) + at(FAR[k]!, u) * f, down };
};

// (By who shot it and when: the same for the director, throwing it, and
// for the floor's men, throwing it again.)
export const caromFrom = (
	shooter: number,
	release: number,
	shot: number,
	his: number,
	up?: BackUp,
): Carom =>
	caromDrawn(
		shot,
		his,
		hash01(shooter * 17 + 5, Math.round(release)),
		hash01(shooter * 23 + 11, Math.round(release)),
		up,
	);

// Where one played out at the rim (its middle `rim`) really drops.
export const caromOf = (
	play: ShotPlay,
	rim: { x: number; y: number },
): Carom => {
	const { p, v, t } = play.end;
	const fall =
		(v.z +
			Math.sqrt(
				Math.max(0, v.z * v.z + 2 * GRAVITY * Math.max(0, p.z - DROP_Z)),
			)) /
		GRAVITY;
	const x = p.x + v.x * fall - rim.x;
	const y = p.y + v.y * fall - rim.y;
	return {
		far: Math.sqrt(x * x + y * y),
		down: (t - (play.touches[0]?.t ?? t)) / 1000 + fall,
	};
};
// (This far off the place drawn (ft), and the time (s), as costly as a man
// of theirs on the spot.)
const FAR_OFF = 2;
const DOWN_OFF = 0.25;
export const farCost = (is: Carom, drawn: Carom): number =>
	Math.abs(is.far - drawn.far) / FAR_OFF;
export const downCost = (is: Carom, drawn: Carom): number =>
	Math.abs(is.down - drawn.down) / DOWN_OFF;
