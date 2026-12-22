// ONE WAY AT A TIME. A man off the ball who runs one way and then straight
// back the way he came (two runs over 6 ft/s, 6 ft and 5 ft long, 0.8 s or
// less between them, 150 degrees or more apart) did so 14.4 times in 10
// minutes of set offense, NBA men 5.8; the man with it 12.6 to 5.8, and the
// defense, following them, 21.8 to 10.1 (21 SportVU games of 2015-16). The
// mover alone turned men back about as often as NBA men turn (5.9): the rest
// was what he is told told him two ways at once. In an action (a screen, a
// cut, a drive) a man has a place to be 1.5 s after it starts, and by the
// next catch a key: each was drawn without the other, so that his way on
// from his place to his key went back 140 degrees or more from his way there
// a third of the time (NBA 1-7 in 100). Now he is told one way at a time:
//
// - His key is laid from his place (engine keysFrom): the formation net asked
//   for him alone, the ten as they would be by the time he is there. Where he
//   is still on his way then, it is on his way. A man to catch it, his place
//   goes with where he catches it.
// - His place is drawn from where he is, and how he is going, as the action
//   starts (engine placesNow), not from where he was when it was planned.
// - A screener off the ball sets it only where he can be by the start going as
//   he is (BEND), and how long he stays goes with how far he is to go after it
//   (holdFor): NBA screeners with 12 ft or more to go were off in 0.3 s, ones
//   who stayed around stood 1.4.
// - The man using a screen begins at the pace he is going at: its place among
//   NBA men's then, not a draw of its own (engine useU).
// - He is due at his place by the smoothest way there from how he is going now
//   (leftOf), not by a straight line at one pace from the start, which had him
//   turn on the spot.
//
// The same stretches of 4 games staged again, three times, 318 min: off
// the ball 14.4 -> 10.4 in 10 min, the man with it 12.6 -> 10.4, the defense
// 21.8 -> 20.5; screens planned off the ball that happen 60 -> 59 in 100.
// (Two thirds of what was left off the ball were men in no action: ON HIS
// WAY, below.)

// (This many tenths or more from his place to the next catch, and he goes on
// from there by then; sooner, he is on his way still.)
export const KEY_AFTER = 3;
// (A man to catch it: his place goes with the catch if from it he could be
// there going this fast, ft/s, within this much, ft; if not it is the catch.)
export const CATCH_PACE = 11;
export const CATCH_MISS = 3;
// (Of this many places drawn for him, one that goes with it: this near, ft,
// and this much more for each second after.)
export const PLACE_DRAWS = 16;
export const PLACE_NEAR = 1.5;
export const PLACE_ON = 6;

// How far a screener off the ball is from where he was going, so many tenths
// on: his way as it is, slowing over GO_ON tenths, and BEND ft times the
// tenths squared off it (90 in 100 of 7,958 NBA screeners, 60 games: 1.3 ft
// in 0.4 s, 5.9 in 1 s).
export const BEND = 0.06;
const GO_ON = 5;
export const goingOn = (left: number): number => {
	const f = Math.min(Math.max(0, left), GO_ON);
	return f * (1 - f / (4 * GO_ON));
};

// Tenths he stays within 2 ft of where he set it, by how far from it he is
// 1.5 s on, ft (the edges between), the 5th to the 95th in 100: the same
// 7,958. (21 games held out: within 0.2 s.)
const HOLD_FAR = [3, 5, 8, 12];
const HOLD = [
	[5, 7, 11, 13, 14, 16, 17, 20, 24, 25],
	[4, 5, 6, 7, 8, 9, 10, 10, 12, 13],
	[3, 4, 5, 5, 6, 6, 7, 8, 9, 10],
	[2, 3, 3, 4, 4, 5, 5, 6, 6, 8],
	[2, 2, 2, 3, 3, 3, 4, 4, 5, 5],
];
export const holdFor = (far: number, u: number): number => {
	const b = HOLD_FAR.filter((edge) => far >= edge).length;
	return HOLD[b]![Math.min(9, Math.floor(u * 10))]!;
};

// How much of what is left to make up - how far off a place T s from now he
// would be going on as he is - he has made up h s from now, on the smoothest
// way there.
export const smoothOn = (T: number, h: number): number =>
	(1.5 * h * h) / (T * T) - (0.5 * h * h * h) / (T * T * T);

// How far from his place he is h s from now, ft, on the smoothest way there
// (dx, dy off, T s to go) from how he is going (vx, vy, ft/s): the one with
// the least of turning and speeding up in it.
export const leftOf = (
	dx: number,
	dy: number,
	vx: number,
	vy: number,
	T: number,
	h: number,
): number => {
	const g = smoothOn(T, h);
	return Math.hypot(
		dx - vx * h - (dx - vx * T) * g,
		dy - vy * h - (dy - vy * T) * g,
	);
};

// ON HIS WAY. A mate in no screen, cut or drive had his key as a hint among
// all the mover sees, and nothing held him to it: as the ball was caught he
// was a median 3.0 ft off it, 1 in 10 of them 8.5 or more, and 3.6% of his
// time he was at a run with it 4 ft or more behind him (NBA mates 1.8, with
// where they were at the next catch). Now he goes there by the smoothest way
// from how he is going (engine kpN), as hard as KEY_W, to within KEY_NEAR ft
// of his key at the end of it: held to the very spot, 43 in 100 were still at
// a run as the ball was caught, lunging at it (NBA 29). Two things he is told
// go with that:
//
// - His key is on from the way he is going (FORM_WAY): the formation net laid
//   a man jogging 3 ft/s or more 2-4 ft too far back along it.
// - Setting off in behind the help (behindHelp.ts) he gets a key from there
//   (engine keyIn): laid at the catch, it was mostly back where he came from.
//
// The same stretches of 4 games staged again, three times, 340 min: at a run
// with his key behind him 3.6 -> 2.7% of the time, 1 in 10 of them 8.5 -> 6.4
// ft or more off it. Before goOn.ts (no man turns harder than NBA men) it also
// took mates in no action straight back 18.3 -> 13.7 times in 100 minutes of a
// man; with it they are at the NBA rate either way.
export const KEY_W = 8;
export const KEY_NEAR = 3;
// (Going this fast or more, ft/s, he is on his way somewhere.)
export const RUN_FROM = 3;

// FORM_WAY[t][v][d]: what laying him d ft on from where he is, along the way
// he is going (every 4 ft, from 16 behind him to 32 ahead), is worth, logits:
// t by how long till then, s (the edges between), v by his pace, ft/s (from
// RUN_FROM). Fitted a round at a time, with FORM_ROOM (mateRoom.ts), to the
// catches and shots of 81 SportVU games.
const WAY_TIME = [1, 2, 3.5];
const WAY_PACE = [6, 9];
const WAY_D = 4;
const WAY_BACK = 4;
// prettier-ignore
export const FORM_WAY: number[][][] = [
	[
		[0.2, 0.2, -0.24, -1, 0, 0.07, -0.9, -0.51, 0.08, 0.2, 0.2, 0.2, 0.2],
		[0.03, 0.03, -0.15, -0.5, 0, 0.17, -1.09, -1.49, -0.39, 0.03, 0.03, 0.03, 0.03],
		[0.34, 0.34, 0.31, 0.11, 0, 0.78, -0.04, -1.55, -1.21, -0.01, 0.34, 0.34, 0.34],
	],
	[
		[-0.04, -0.41, -0.11, -0.07, 0, 0.48, 0.75, 0.71, 0.43, -0.2, -0.18, 0.22, 0.34],
		[0.34, 0.09, -0.18, 0.29, 0, 0.18, 0.68, 0.84, 0.76, 0.34, 0.16, 0.18, 0.33],
		[0.63, 0.58, 0.58, 0.41, 0, 0.45, 0.95, 0.97, 0.56, 0.2, -0.13, -0.46, -0.05],
	],
	[
		[-0.56, -0.24, -0.19, -0.24, 0, 0.37, 0.7, 0.84, 0.62, 0.61, 0.65, 0.34, 0.21],
		[-0.23, -0.15, -0.25, -0.12, 0, 0.45, 0.47, 0.59, 0.57, 0.63, 0.73, 0.82, 0.62],
		[-0.33, -0.06, 0.01, -0.05, 0, 0.18, 0.61, 0.89, 0.79, 0.31, -0.02, -0.34, -1.59],
	],
	[
		[-0.48, -0.58, -0.36, -0.18, 0, 0.28, 0.26, 0.37, 0.43, 0.54, 0.6, 0.4, 0.47],
		[-0.8, -0.36, -0.07, -0.01, 0, 0.29, 0.47, 0.7, 1.05, 0.96, 0.84, 0.94, 1.32],
		[-0.21, -0.03, 0.32, 0.28, 0, 0.12, 0.4, 0.48, 0.37, 0.32, 0.04, -0.18, -0.71],
	],
];
// (For a man going that fast, by that long from now.)
export const formWay = (
	table: number[][][],
	left: number,
	pace: number,
): ((ahead: number) => number) => {
	const row =
		table[WAY_TIME.filter((edge) => left >= edge).length]![
			WAY_PACE.filter((edge) => pace >= edge).length
		]!;
	return (ahead) => {
		const x = Math.min(row.length - 1, Math.max(0, ahead / WAY_D + WAY_BACK));
		const b = Math.min(row.length - 2, Math.floor(x));
		return row[b]! + (row[b + 1]! - row[b]!) * (x - b);
	};
};
