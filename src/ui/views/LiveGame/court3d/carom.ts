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
import { between } from "./learned/offRoom.ts";
import { hash01 } from "./hash01.ts";

const GRAVITY = 32.2;
// Down through here (ft), about where the first hand gets to one.
export const DROP_Z = 8.5;

// Each row's shares: the 2nd, 10th, 20th .. 90th, 98th of a hundred.
const SHARES = [0.02, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 0.98];
// How far from the rim's middle (ft), the man who gets it this far from it
// (ft) as the ball gets there: jumpers, off the rim and to him through the air
// with no other hand on it (81 games, 2,065 the other side got, free throws
// left out), a shot from 20 ft. Its own flight off the rim, on down to here if
// a hand got to it sooner.
const HIS = [3, 5, 7, 9, 12, 16, 22];
// prettier-ignore
const FAR = [
	[1.2, 1.6, 2.2, 2.6, 3.1, 3.3, 3.9, 4.4, 4.9, 6, 8],
	[1.3, 1.9, 2.5, 3, 3.3, 3.8, 4.3, 4.9, 5.7, 6.8, 8.8],
	[1.6, 2.3, 2.9, 3.4, 4, 4.6, 5.3, 6.1, 6.9, 8, 10],
	[1.6, 2.9, 3.7, 4.3, 5.2, 5.9, 6.6, 7.5, 8.2, 9.6, 11.3],
	[2.6, 3.8, 5, 6.1, 7.1, 7.9, 8.6, 9.5, 10.7, 11.8, 13.8],
	[4.8, 6.4, 7.5, 8.8, 9.4, 9.9, 10.4, 11.1, 11.9, 13, 13.9],
	[4.8, 7.6, 8.4, 9.1, 9.5, 10.1, 10.7, 11.1, 11.9, 13.1, 14.8],
];
// One of the shooter's own side who does not go straight back
// up with it (323; those are FAR_UP's): a little farther out than one of
// theirs as far from the rim as he is. Theirs are in there first, and he gets
// the ones that come out to him, or over them.
// prettier-ignore
const FAR_OWN = [
	[1, 1.6, 2.3, 2.6, 3.1, 3.5, 4.1, 4.7, 5.7, 6.5, 8.5],
	[1.2, 2.3, 2.6, 3.4, 3.8, 4.6, 5.4, 5.7, 7.1, 8.2, 10.9],
	[1.5, 2.4, 2.8, 3.5, 5.1, 5.7, 6.7, 7.3, 8.7, 10, 11.3],
	[2.3, 3, 4.5, 5.4, 5.9, 6.6, 7.1, 8.2, 9.2, 10.4, 12.8],
	[2.6, 3.4, 4.6, 5.7, 7.2, 7.9, 8.4, 9.4, 10.4, 11, 12.9],
	[4.1, 5.5, 7.3, 8.6, 9.1, 9.7, 10.4, 11.1, 11.8, 12.8, 14.1],
	[4.2, 7.4, 8.3, 9.1, 9.4, 9.9, 10.6, 11.1, 11.8, 13.2, 14.9],
];
// Knocked loose by a hand before he has it (1,244, see fight.ts): where the
// hands are, wherever he is. It is the hand that gets it out to a man 20 ft
// from the rim, not the iron: 65% of his own side's are knocked out to him and
// another 25% come up off the floor. (Taken for how far the rim threw them,
// as they were, a man out there had a miss drawn 11 ft out, or 20, that no
// rim throws, and ran in for the longest there was.)
const LOOSE = [1.2, 2.1, 2.8, 3.4, 4, 4.5, 5.1, 6.1, 7.4, 9.2, 11.9];
// (Those hands a little farther out themselves the farther out he is: so many
// times as far, by that.)
const LOOSE_HIS = [0.88, 0.9, 0.95, 1, 1.07, 1.2, 1.4];
// The longer the shot, the harder it comes in and the farther it comes off:
// from this far out (ft), so many times as far as one from 20 ft.
const FROM = [12, 16, 20, 24, 28];
const FROM_FAR = [0.87, 0.9, 1, 1.06, 1.08];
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
// And no farther than he had it so soon before he went up with it: nine in ten
// of them, the ball in his hands so long (s), within so far of the rim (ft) -
// 47 of the 21 games' up inside .65 s. Caught 12 ft out, he had it back up
// there a second and a half later, whatever the clock said.
const UP_SOON = [0.2, 0.5, 0.8, 1.25, 2];
const UP_SOON_FAR = [3.6, 6.3, 7.5, 10, 15];
export const upSoonFar = (soon: number): number => {
	const [k, f] = between(UP_SOON, soon);
	const a = UP_SOON_FAR[k]!;
	return a + (UP_SOON_FAR[Math.min(k + 1, UP_SOON.length - 1)]! - a) * f;
};

export type Carom = {
	// From the rim's middle (ft).
	far: number;
	// After it first touches the rim or the glass (s).
	down: number;
};

// The one drawn: for a shot from `shot` ft, the man who gets it `his` ft
// from the rim as it gets there (`u`, `v`: 0..1), his own side's miss or not,
// another hand on it first (`loose`) or not.
export const caromDrawn = (
	shot: number,
	his: number,
	u: number,
	v: number,
	up?: BackUp,
	own = false,
	loose = false,
): Carom => {
	const down = at(DOWN, v);
	if (up) {
		return { far: at(FAR_UP[up], u), down };
	}
	if (shot < CLOSE) {
		return { far: at(FAR_CLOSE, u), down };
	}
	const [n, w] = between(FROM, shot);
	const long =
		FROM_FAR[n]! +
		(FROM_FAR[Math.min(n + 1, FROM.length - 1)]! - FROM_FAR[n]!) * w;
	const [k, f] = between(HIS, his);
	if (loose) {
		const out = LOOSE_HIS[k]!;
		const more = (LOOSE_HIS[Math.min(k + 1, HIS.length - 1)]! - out) * f;
		return { far: at(LOOSE, u) * (out + more) * long, down };
	}
	const TAB = own ? FAR_OWN : FAR;
	const near = at(TAB[k]!, u);
	const next = at(TAB[Math.min(k + 1, HIS.length - 1)]!, u);
	return { far: (near + (next - near) * f) * long, down };
};

// (By who shot it and when: the same for the director, throwing it, and
// for the floor's men, throwing it again.)
export const caromFrom = (
	shooter: number,
	release: number,
	shot: number,
	his: number,
	up?: BackUp,
	own = false,
	loose = false,
): Carom =>
	caromDrawn(
		shot,
		his,
		hash01(shooter * 17 + 5, Math.round(release)),
		hash01(shooter * 23 + 11, Math.round(release)),
		up,
		own,
		loose,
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

// How one only put at the rim (a dunk missed, say: no bounces of it worked out)
// comes off it from `p`: up off the iron and `far` feet out along `way`, down to
// a man's hands up for it, `hands` high, `s` seconds on. A ball in the air from
// there, whoever gets to it and whenever: never held up there for him.
export const offIron = (
	p: { x: number; y: number; z: number },
	way: { x: number; y: number },
	far: number,
	s: number,
	hands: number,
): { x: number; y: number; z: number } => ({
	x: (way.x * far) / s,
	y: (way.y * far) / s,
	z: (hands - p.z) / s + (GRAVITY * s) / 2,
});

// (This far off the place drawn (ft), and the time (s), as costly as a man
// of theirs on the spot.)
const FAR_OFF = 1.3;
const DOWN_OFF = 0.25;
export const farCost = (is: Carom, drawn: Carom): number =>
	Math.abs(is.far - drawn.far) / FAR_OFF;
export const downCost = (is: Carom, drawn: Carom): number =>
	Math.abs(is.down - drawn.down) / DOWN_OFF;
