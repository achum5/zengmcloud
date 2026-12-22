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
// (Of what is left off the ball, two thirds are men in no action, some of it
// from being kept off the man with it - mateRoom.ts.)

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
	const g = (1.5 * h * h) / (T * T) - (0.5 * h * h * h) / (T * T * T);
	return Math.hypot(
		dx - vx * h - (dx - vx * T) * g,
		dy - vy * h - (dy - vy * T) * g,
	);
};
