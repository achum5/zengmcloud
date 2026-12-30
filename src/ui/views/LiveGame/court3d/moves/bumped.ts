// HIT WHILE HE SHOOTS. A man bumped on his way up gives with it and still gets his shot
// off: his chest goes over off the man who hit him, one leg swings out toward him and the
// other folds up under him - which is what stops his chest going on over, nothing else up
// there to stop it with -, his other arm comes off early and out for his balance, and he
// comes down with his feet wide apart. All that while the arm he shoots with stays as it
// was, over a body that has moved.
//
// Nobody wrote these down. Six real men were read off film, hit as they shot, and their
// chest, their legs and their free arm were what a man with real weight, real joints and
// a man's strength was shown; then he was hit himself - on the hips, the belly or the
// chest, any way, at any moment of any of his jump shots, as hard as NBA men are -
// till he got it off with the arm he shoots with where it belongs and came down on his
// feet. This is what the hit changes in him, himself unhit taken off: as few numbers as
// say it, by how long ago he was hit, which way and how hard.
//
// Plain arithmetic (and a square root) only, the same to the bit on every device.
import {
	between,
	by5,
	type Drift,
	eased,
	other,
	through,
	type Way,
	wayOf,
} from "./goingWay.ts";

// (Each moment since: how far over his chest is - ahead, to his left -, his right thigh
// ahead of straight down, that knee's bend, degrees, and that foot out to its side,
// feet; and his free arm: up in front of him, out to its side, its elbow's bend, degrees.
// By which way the hit sends him - see goingWay.ts wayOf; his left leg is his right
// one's, sent the other way.)
type Moment = readonly [
	ahead: readonly number[],
	left: readonly number[],
	hip: readonly number[],
	knee: readonly number[],
	out: readonly number[],
	up: readonly number[],
	wide: readonly number[],
	bend: readonly number[],
];
// TABLE
const SINCE = [0, 70, 140, 220, 320, 440, 600];
const MOMENTS: readonly Moment[] = [
	[
		[0, 0, 0, 0, 0],
		[0, 0, 0, 0, 0],
		[0, 0, 0, 0, 0],
		[0, 0, 0, 0, 0],
		[0, 0, 0, 0, 0],
		[0, 0, 0, 0, 0],
		[0, 0, 0, 0, 0],
		[0, 0, 0, 0, 0],
	],
	[
		[0.4, 0.7, -0.5, 0, 0.1],
		[-0.3, -0.1, 1.4, 0.3, 0],
		[10.9, -10.6, -8, -0.1, 0.4],
		[35.1, -0.5, -15.6, 1.3, 1],
		[0.09, -0.02, 0.54, -0.05, -0.02],
		[-4.7, 5, 2.1, -0.3, -0.6],
		[17, 2.4, -3.7, 0.4, 0.1],
		[-33.5, 0.5, 1.9, -0.9, -0.8],
	],
	[
		[0, 1, -0.4, 0.2, 0.4],
		[-1.8, -0.5, 2.1, 0.7, 0],
		[18.1, -17.7, -16.1, -0.2, 0],
		[67.9, -0.4, -26.9, -0.4, 0.7],
		[0.32, -0.03, 0.88, -0.14, -0.02],
		[-10.6, 6.6, 5.4, -0.9, -0.4],
		[36.6, 4.3, -0.8, -0.8, 1.2],
		[-67.4, -0.7, 0.8, 0.3, -1.2],
	],
	[
		[-1.9, 2.6, -0.4, 0.3, 0.9],
		[-3.3, -1.3, 4.4, 0.5, 0.3],
		[18.4, -22, -25.1, 0.7, 0],
		[77.3, -1.3, -30.6, -1.4, 1.1],
		[0.62, -0.07, 0.9, -0.22, -0.04],
		[-16.3, 5.9, 5.8, 0.2, 0.6],
		[51.1, 3.5, 3.8, -2.7, 1],
		[-80, 0.4, 0.6, 0.9, -1],
	],
	[
		[-3.6, 5.8, -0.5, 0.3, 0.8],
		[-3.9, -2.3, 9, 0.1, 0.4],
		[16.5, -22.3, -32, 1.1, -0.3],
		[74.6, -0.6, -27.6, -0.5, 0.8],
		[0.77, -0.02, 0.78, -0.2, 0],
		[-15.1, 3.4, -11.5, 2.4, -1.9],
		[54.3, 2.7, 4.5, -0.7, -0.8],
		[-77.6, 0, 0, 0.4, -0.4],
	],
	[
		[-3.6, 9.1, -0.6, 0.5, 0.2],
		[-3.8, -3.2, 15, 0, 1.1],
		[17.1, -24.3, -34.6, 0.6, -0.1],
		[76.4, -1.2, -27, -0.7, -0.7],
		[0.81, 0.02, 0.98, -0.18, 0.01],
		[-15.7, 1.1, -30.8, -0.1, -5],
		[51.1, 3.3, 0.7, 2, 1.5],
		[-78.4, 0.2, -1.8, 0.8, -1.1],
	],
	[
		[-2.4, 11.7, -1.7, 0.6, -0.4],
		[-2.7, -3.1, 20.9, 0.3, 2.2],
		[18.8, -29.8, -26.3, -1.9, -0.7],
		[76.5, -1.9, -22.8, -0.6, -1],
		[0.95, 0.08, 1.43, -0.15, -0.02],
		[-21.9, -3.9, -38.5, -6.7, -7.2],
		[45, 0.7, -4.2, 2.8, -0.5],
		[-81.7, 0.2, -1.4, 1.7, -0.6],
	],
];
// (Where his right foot comes down, off where it would have: on ahead and to his left,
// feet.)
const LANDS = [
	[-0.45, -1.21, -0.62, 0.02, 0.14],
	[-0.82, 0.03, -1.03, 0.08, 0.06],
] as const;
// END TABLE

// (Up on his feet over this long after he is down, ms.)
const GATHERS = 420;
// (His legs his own to swing from as his feet leave the floor - and down again for it.)
const LEGS_IN = 200;
const LEGS_OUT = 200;

export type Bumped = {
	lean: number;
	tilt: number;
	// (Right, left: thigh, knee, and out to its side, degrees.)
	legs: readonly [
		readonly [number, number, number],
		readonly [number, number, number],
	];
	// (The arm he does not shoot with: up, out, its elbow.)
	arm: readonly [number, number, number];
};
// (Nobody is hit dead on: a little to one side of him at the least, which is the leg that
// goes out to it and which folds - never the two of them alike.)
const ASIDE = 0.45;
const aside = (going: Drift): Drift => {
	const [on, left] = going;
	const least = ASIDE * Math.sqrt(on * on + left * left);
	return Math.abs(left) >= least ? going : [on, left < 0 ? -least : least];
};
const clamp = (x: number) => (x < 0 ? 0 : x > 1 ? 1 : x);

// What it changes in him `s` ms after he is hit, `up` ms after he left the floor (before
// it under 0), off it for `air` ms. (Sent `going`: feet a second on ahead of him and to
// his left.)
export const bumpedAt = (
	going: Drift,
	s: number,
	up: number,
	air: number,
): Bumped | undefined => {
	const way =
		s > 0 && up < air + GATHERS && MOMENTS.length > 0
			? wayOf(going)
			: undefined;
	if (!way) {
		return undefined;
	}
	const [i, f] = between(SINCE, s);
	const m0 = MOMENTS[Math.max(0, i - 1)]!;
	const m1 = MOMENTS[i]!;
	const m2 = MOMENTS[i + 1]!;
	const m3 = MOMENTS[Math.min(MOMENTS.length - 1, i + 2)]!;
	const on = (k: number, w: Way): number =>
		through(by5(m0[k]!, w), by5(m1[k]!, w), by5(m2[k]!, w), by5(m3[k]!, w), f);
	const gathers = 1 - eased(clamp((up - air) / GATHERS));
	const legs =
		eased(clamp(up / LEGS_IN)) *
		(1 - eased(clamp((up - air + LEGS_OUT) / LEGS_OUT)));
	const right = wayOf(aside(going)) ?? way;
	const back = other(right);
	return {
		lean: on(0, way) * gathers,
		tilt: on(1, way) * gathers,
		legs: [
			[on(2, right) * legs, on(3, right) * legs, on(4, right) * legs],
			[on(2, back) * legs, on(3, back) * legs, on(4, back) * legs],
		],
		arm: [on(5, way) * gathers, on(6, way) * gathers, on(7, way) * gathers],
	};
};
// And where each foot comes down, off where it would have: right, left, each on ahead of
// him and to his left, feet.
export const bumpLands = (
	going: Drift,
): readonly [readonly [number, number], readonly [number, number]] => {
	const way = wayOf(aside(going));
	if (!way) {
		return [
			[0, 0],
			[0, 0],
		];
	}
	const back = other(way);
	return [
		[by5(LANDS[0], way), by5(LANDS[1], way)],
		[by5(LANDS[0], back), -by5(LANDS[1], back)],
	];
};
