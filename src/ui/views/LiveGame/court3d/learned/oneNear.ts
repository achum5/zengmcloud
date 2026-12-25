import { between } from "./offRoom.ts";

// ONE AT A TIME ROUND THE MAN WITH IT. NBA mates come to the man with the ball
// one by one: two of them were within 12 ft of him 3.5% of the time (81 SportVU
// games of 2015-16, the ball in the half court), ours 12. Each of ours was given
// NBA room from him on his own (mateRoom.ts), as if he were the only one near -
// and in behind the help (behindHelp.ts), or on his way off a play, hardly any -
// so nobody knew of the one already there. NBA mates did: 9 to 12 ft off him
// with another within 5 ft of him they were .98 ft farther off 0.4 s on, ours
// .11; and theirs stayed as rare however long he held it, ours went from 7 to 17%.
//
// So a mate with another mate by the man with it, whatever else he is at, ends
// the next 0.4 s no nearer him than his own draw among NBA mates who stood so:
// by how that man is going, how far off him the other one is and how far he is
// himself. Not one with a screen to set or just set, nor the next to have it
// once it is about to come. Every sixth game held out: the tenths of the draw
// held 10.0, 20.3, 30.5 ... 90.8 in 100.
//
// Two within 12 ft in whole games, with this, set-ups and ways up the floor
// taken from NBA fives (setUps.ts, runFives.ts, throwIns.ts), handlers who wait
// on their screens (awaitScreen.ts) and mates more careful in behind the help:
// 11.8 -> 4.9%.
//
// (How hard a mate is kept to it: as mateRoom.ts MATE_W.)
export const ONE_W = 16;
// (So much harder when the other one is on his way in at the rim, or off his
// screen, and he is not: that man goes as he goes, cutRuns.ts, so this one is
// the one to make room.)
export const ONE_GIVES = 2;
// (With the man with it from so far out to so far, ft; this near him or
// nearer; and another mate this near him.)
export const ONE_RIM = [8, 40];
export const ONE_FAR = 24;
export const ONE_BY = 20;
// (His draw this many spreads of a bell curve up from where it falls. It is a
// floor under one man, asked while he, the other one and the man with it are
// each on their own way: at his plain draw two were still within 12 ft 5.7% of
// the time, 4.7 at 1.5. More since mates go on in to the places they are laid for
// a shot: with the ball 8 ft from the rim and farther two were near him 5.6% of
// the time at 1.5, 4.8 at this, as many of them by the rim as it went up.)
export const ONE_UP = 3;
// (And one laid by the rim for a shot is let in to there past another only once
// the ball is this near it, ft: NBA men had two mates by them 14% of the time
// within 8 ft of it, 4 farther out.)
export const ONE_LET = 12;
// (And bites all the way from this much nearer than that.)
export const ONE_EASE = 4;

// (The mate laid nearest the rim for a shot, no farther from it than this, ft,
// is the one of them to go in: let in to there past another wherever the ball
// is, at the pace NBA ones went, ft/s, and the others make room for him as for a
// man on his way in - ONE_GIVES.)
export const FIRST_IN = 8;
export const FIRST_REACH = 3.5;

// ONE_MOVE[pace][a][d][q]: how much farther from him 0.4 s on, ft - pace the
// man with it is still, moving or coming in (helpPace), a how far off him the
// nearest other mate is (ONE_NEAR, ft), d how far he is now (ONE_AT, ft), q
// every 10th percentile of NBA mates (2nd and 98th at the ends).
const ONE_NEAR = [3, 6.5, 10, 14];
const ONE_AT = [3, 6, 9, 12, 15, 18, 21];
// prettier-ignore
const ONE_MOVE: number[][][][] = [
	[
		[[-3.5, -1.7, -0.7, -0.1, 0.4, 0.9, 1.4, 2.1, 2.9, 3.9, 5.3], [-3.4, -1.6, -0.7, -0.2, 0.4, 0.8, 1.4, 2, 2.8, 3.8, 5.1], [-3.4, -1.8, -1, -0.5, 0, 0.4, 0.8, 1.4, 2.1, 3.2, 4.7], [-3.3, -2, -1.1, -0.6, -0.2, 0.3, 0.7, 1.2, 1.8, 2.7, 4.3], [-3.4, -1.7, -0.9, -0.4, -0.1, 0.3, 0.8, 1.2, 1.7, 2.7, 4.1], [-3.2, -1.6, -0.9, -0.5, -0.1, 0.3, 0.7, 1.1, 1.6, 2.5, 4.2], [-3.5, -1.9, -1.1, -0.6, -0.1, 0.2, 0.5, 0.9, 1.4, 2.3, 4]],
		[[-3.3, -1.2, -0.3, 0.3, 0.8, 1.3, 2, 2.7, 3.4, 4.3, 5.7], [-3.5, -1.6, -0.6, 0, 0.7, 1.2, 1.8, 2.3, 3.1, 4.1, 5.5], [-3.5, -1.7, -0.8, -0.4, 0, 0.6, 1.1, 1.7, 2.4, 3.5, 4.9], [-3.3, -1.9, -1.2, -0.6, -0.2, 0.2, 0.7, 1.2, 1.8, 2.8, 4.6], [-3.3, -1.7, -1, -0.5, -0.2, 0.3, 0.7, 1.1, 1.7, 2.6, 4.2], [-3.4, -1.8, -1, -0.5, -0.1, 0.3, 0.6, 1.1, 1.6, 2.5, 4.1], [-3.4, -1.9, -1.1, -0.6, -0.2, 0.2, 0.6, 1, 1.6, 2.4, 4]],
		[[-3.1, -1.3, -0.3, 0.3, 0.8, 1.5, 2.2, 2.9, 3.6, 4.4, 5.7], [-3.9, -2.1, -0.8, -0.2, 0.4, 1, 1.6, 2.4, 3.2, 4.2, 5.7], [-3.8, -2.1, -1.1, -0.5, -0.1, 0.4, 0.8, 1.4, 2.2, 3.2, 4.9], [-3.4, -1.8, -1.1, -0.6, -0.2, 0.2, 0.7, 1.2, 1.8, 2.8, 4.4], [-3.4, -1.9, -1, -0.5, -0.2, 0.2, 0.6, 1, 1.6, 2.5, 4.2], [-3.4, -1.8, -1, -0.5, -0.1, 0.2, 0.6, 1, 1.6, 2.5, 3.9], [-3.5, -1.8, -1.1, -0.6, -0.2, 0.2, 0.6, 1, 1.6, 2.4, 3.9]],
		[[-2.5, -1.1, -0.2, 0.7, 1.3, 1.9, 2.6, 3.3, 3.8, 4.6, 5.8], [-4.2, -2.2, -1.1, -0.4, 0.2, 0.8, 1.4, 2.2, 2.9, 3.9, 5.5], [-4.2, -2, -1.1, -0.5, 0, 0.5, 1, 1.6, 2.2, 3.2, 4.8], [-3.6, -1.9, -1.1, -0.5, -0.1, 0.3, 0.7, 1.3, 1.9, 2.9, 4.4], [-3.5, -1.9, -1.1, -0.6, -0.2, 0.2, 0.6, 1.1, 1.7, 2.6, 4.2], [-3.5, -1.8, -1, -0.6, -0.2, 0.2, 0.5, 1, 1.5, 2.4, 3.9], [-3.7, -1.9, -1.1, -0.6, -0.2, 0.1, 0.5, 0.9, 1.5, 2.3, 3.8]],
	],
	[
		[[-3.9, -2.2, -1, -0.2, 0.4, 1.1, 1.8, 2.6, 3.6, 5.2, 7.6], [-4.2, -2.4, -1.2, -0.4, 0.3, 1, 1.6, 2.4, 3.3, 4.8, 7.2], [-4.9, -2.8, -1.5, -0.7, 0.1, 0.8, 1.4, 2, 3, 4.3, 6.7], [-5.4, -2.8, -1.4, -0.7, 0.1, 0.8, 1.5, 2.1, 3, 4.3, 6.7], [-4.7, -2.8, -1.6, -0.7, 0, 0.8, 1.4, 2.2, 3, 4.2, 6], [-4.6, -2.8, -1.7, -0.9, -0.1, 0.5, 1.2, 1.9, 2.7, 3.8, 5.7], [-4.8, -3.3, -2.3, -1.5, -0.7, 0.1, 0.9, 1.6, 2.4, 3.4, 5.3]],
		[[-3.6, -1.6, -0.5, 0.1, 0.9, 1.6, 2.4, 3.2, 4.4, 5.9, 8.3], [-3.9, -2.2, -1, -0.2, 0.5, 1.3, 2, 2.8, 3.8, 5.5, 7.9], [-4.6, -2.8, -1.3, -0.6, 0.1, 0.8, 1.4, 2.2, 3.1, 4.5, 7], [-4.4, -2.5, -1.4, -0.8, -0.1, 0.6, 1.2, 2, 2.9, 4.2, 6.3], [-4.6, -2.6, -1.5, -0.8, -0.2, 0.4, 1.1, 1.8, 2.6, 3.7, 5.8], [-4.6, -2.6, -1.6, -0.9, -0.2, 0.3, 1, 1.7, 2.6, 3.6, 5.3], [-4.6, -2.9, -1.9, -1.1, -0.4, 0.3, 1, 1.7, 2.5, 3.5, 5.1]],
		[[-2.9, -1.3, -0.2, 0.6, 1.3, 2.1, 2.9, 3.6, 4.7, 6.3, 8.5], [-3.5, -1.8, -0.8, 0, 0.8, 1.6, 2.4, 3.2, 4.4, 5.7, 8.2], [-4.3, -2.3, -1.2, -0.5, 0.1, 0.8, 1.3, 2, 2.9, 4.4, 6.8], [-4.4, -2.4, -1.4, -0.8, -0.2, 0.4, 0.9, 1.6, 2.5, 3.6, 5.7], [-4.3, -2.4, -1.5, -0.9, -0.3, 0.3, 0.9, 1.6, 2.4, 3.5, 5.4], [-4.3, -2.5, -1.5, -0.9, -0.2, 0.3, 0.9, 1.6, 2.4, 3.4, 5.3], [-4.4, -2.6, -1.6, -0.9, -0.2, 0.4, 1, 1.7, 2.4, 3.4, 5]],
		[[-2.8, -1.2, -0.1, 0.6, 1.3, 1.9, 2.6, 3.3, 4.3, 5.5, 7.5], [-3.1, -1.7, -0.6, 0.1, 0.8, 1.4, 2.1, 2.9, 3.6, 4.9, 7], [-4.2, -2.1, -1, -0.4, 0.3, 0.9, 1.5, 2.2, 3, 4.2, 6.7], [-4.3, -2.2, -1.3, -0.6, 0, 0.5, 1.1, 1.8, 2.5, 3.7, 5.6], [-4.1, -2.2, -1.3, -0.7, -0.1, 0.4, 0.9, 1.6, 2.4, 3.5, 5.3], [-4.2, -2.4, -1.5, -0.8, -0.2, 0.4, 1, 1.6, 2.4, 3.4, 5], [-4.4, -2.5, -1.5, -0.8, -0.2, 0.4, 1, 1.6, 2.3, 3.3, 4.9]],
	],
	[
		[[-4.6, -2.8, -1.7, -0.9, -0.2, 0.4, 1, 1.8, 2.6, 3.8, 6], [-4.6, -2.8, -1.7, -0.9, -0.2, 0.3, 1, 1.7, 2.6, 3.6, 5.9], [-4.4, -2.9, -1.6, -0.8, -0.1, 0.5, 1.1, 1.8, 2.6, 3.6, 5.4], [-4.8, -3.1, -1.9, -1, -0.4, 0.1, 0.8, 1.5, 2.3, 3.3, 5.2], [-5.1, -3.4, -2.3, -1.5, -0.9, -0.3, 0.4, 1.1, 1.9, 3, 5], [-5.2, -3.6, -2.8, -2.1, -1.4, -0.8, -0.1, 0.6, 1.4, 2.6, 4.2], [-5.5, -4.2, -3.3, -2.7, -2, -1.3, -0.6, 0.3, 1.3, 2.4, 4]],
		[[-4.4, -2.6, -1.5, -0.7, 0, 0.6, 1.3, 2, 2.8, 4.1, 6.2], [-4.5, -2.7, -1.6, -0.8, -0.1, 0.4, 1.1, 1.8, 2.7, 4, 6.3], [-4.8, -3.1, -1.9, -1, -0.3, 0.4, 1, 1.6, 2.3, 3.5, 5.7], [-5.1, -3.4, -2.2, -1.4, -0.7, -0.1, 0.6, 1.3, 2.1, 3.4, 5.5], [-5.4, -3.5, -2.4, -1.6, -1, -0.4, 0.2, 0.9, 1.8, 2.9, 4.9], [-5.7, -3.8, -2.9, -2.2, -1.5, -0.9, -0.1, 0.6, 1.5, 2.6, 4.4], [-5.8, -4.3, -3.4, -2.7, -1.9, -1.2, -0.4, 0.4, 1.3, 2.4, 4]],
		[[-4, -2.2, -1.2, -0.4, 0.2, 0.8, 1.5, 2.3, 3.1, 4.3, 6.4], [-4.3, -2.4, -1.3, -0.4, 0.1, 0.7, 1.3, 2.1, 3, 4.5, 6.6], [-5, -3.3, -2.2, -1.4, -0.7, 0, 0.6, 1.3, 2.2, 3.4, 6], [-5.3, -3.6, -2.6, -1.8, -1.1, -0.4, 0.2, 0.9, 1.8, 3, 5.3], [-5.6, -3.8, -2.6, -1.8, -1.1, -0.4, 0.2, 0.9, 1.7, 2.8, 4.8], [-6, -4.1, -3, -2.3, -1.6, -0.9, -0.1, 0.6, 1.6, 2.7, 4.4], [-6.2, -4.4, -3.3, -2.5, -1.7, -1, -0.3, 0.5, 1.3, 2.4, 4]],
		[[-3.1, -1.7, -0.8, -0.1, 0.4, 1, 1.6, 2.3, 3.1, 4.3, 6.4], [-3.4, -2.1, -1.3, -0.5, 0.1, 0.5, 1.2, 1.9, 2.6, 3.8, 6.1], [-4.6, -3, -2, -1.3, -0.6, 0, 0.5, 1.3, 2.1, 3.3, 5.7], [-5.3, -3.5, -2.5, -1.7, -1, -0.3, 0.3, 1, 1.8, 3, 5.2], [-5.7, -3.9, -2.8, -1.9, -1.2, -0.5, 0.1, 0.9, 1.7, 2.9, 4.8], [-6.1, -4.2, -3, -2.2, -1.4, -0.7, 0, 0.7, 1.6, 2.7, 4.4], [-6.3, -4.3, -3.1, -2.2, -1.5, -0.8, -0.1, 0.6, 1.4, 2.4, 4]],
	],
];

// The nearest a mate d ft from him may be 0.4 s on, another one `by` ft off
// him, at draw u (0..1), ft.
export const oneFloor = (
	pace: number,
	by: number,
	d: number,
	u: number,
): number => {
	const tab = ONE_MOVE[pace]!;
	const [i, a] = between(ONE_NEAR, by);
	const [j, b] = between(ONE_AT, d);
	const top = tab[0]![0]!.length - 1;
	const q = Math.min(top, Math.max(0, u * top));
	const k = Math.min(top - 1, Math.floor(q));
	const at = (r: number[]) => r[k]! + (r[k + 1]! - r[k]!) * (q - k);
	const row = (r: number[][]) => at(r[j]!) * (1 - b) + at(r[j + 1]!) * b;
	return Math.max(0, d + row(tab[i]!) * (1 - a) + row(tab[i + 1]!) * a);
};
