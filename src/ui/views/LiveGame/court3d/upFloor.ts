// HOW FAST THE BALL COMES UP THE FLOOR: as fast as the trip has time for. A
// team that is up with it and shooting in 6 s runs it up, one with the shot
// clock to use - or the last shot of a quarter to hold for - walks it.
//
// 81 SportVU games of 2015-16, 6,800 trips started 55 ft and more from the rim
// (off a basket, a dead ball, a board or a steal alike: within half a foot a
// second of each other): how fast, all told, from the man who gets it there
// to the ball over half court, by how long after he got it the shot went up. 17
// games held out come out within 0.3 of the 64 the numbers are from, and how
// many of the defense are back adds nothing once that is known (0.93 to 1.05
// times the pace with all five back). A trip that ends in a turnover or a
// whistle goes as one that ends in a shot then (2,200 of them), and so do the
// last three minutes of a game and the ends of the other quarters: what is on
// shows in how long they take over it, and that in this. Ours, before, went by
// the number back: off a board over half court 3.4 to 3.9 s on for a shot
// anywhere from 2 to 24 (NBA 2.6 to 5.1), and at the end of a quarter 3.3
// whether they had 6 or 24 to use (3.4 and 5.4).
// Tools: /mnt/project-files/threads/smart-late-game/court3d/ (up.py, upto.py).
//
// OFF A BALL WON LIVE - a board, a steal - they go quicker than that, and the
// more so the more time they have: whoever takes it over half court is going 14
// ft/s as he does whether the shot is 5 s off or 20, and slows once he is over.
// How it got to him matters too: kept by the man who won it, from a stop; got
// out to a man already on his way up, quicker. 3,600 such trips of the same 81
// games, each from when the man who takes it over half court has it, by how long
// he then has to the shot. (On one table with the rest, and from then, ours had
// it over half court 5.0 s after a board with 12 to 19 s to use, NBA 4.2.)
// Tools: /mnt/project-files/threads/faster-breaks/ (fitup.py, after.py).

// How he came to have it: taken out and brought up, won live by him, or won
// live and got out to him.
export type HadIt = "set" | "kept" | "out";

// The 10th, 25th, 50th, 75th and 90th percentiles [ft/s] by how long he has
// from getting it to the shot [s].
const SHARE = [0.1, 0.25, 0.5, 0.75, 0.9];
const LEFT = [4, 6, 8, 10, 12, 14, 16, 18, 21];
const SET = [
	[10.3, 12.1, 13.7, 15.7, 17.5],
	[9.4, 10.5, 12.2, 13.7, 15.3],
	[7.5, 8.9, 10.6, 12.1, 13.8],
	[6.5, 7.8, 9.7, 11.5, 13.2],
	[5.8, 7.0, 8.9, 10.6, 12.8],
	[5.6, 6.8, 8.3, 10.0, 12.1],
	[5.3, 6.4, 7.8, 9.7, 11.9],
	[5.2, 6.3, 7.7, 9.6, 11.6],
	[5.0, 6.0, 7.4, 9.1, 11.2],
];
const LIVE_LEFT = [3.5, 5, 6.5, 8.5, 11, 14, 17.5, 21];
const KEPT = [
	[12.5, 14.0, 16.0, 18.5, 21.0],
	[10.8, 12.3, 13.7, 15.3, 17.1],
	[9.6, 11.1, 12.5, 14.3, 16.1],
	[8.7, 10.4, 12.2, 14.2, 16.0],
	[8.2, 10.1, 11.7, 13.4, 15.3],
	[7.6, 9.5, 11.5, 13.3, 15.2],
	[7.0, 8.8, 10.6, 13.0, 15.1],
	[6.4, 7.4, 9.4, 12.6, 15.0],
];
const OUT = [
	[13.7, 15.3, 17.2, 19.1, 21.4],
	[12.1, 13.5, 15.1, 16.8, 18.7],
	[10.7, 12.6, 14.0, 15.7, 17.7],
	[9.2, 10.8, 13.2, 15.3, 17.6],
	[7.7, 10.2, 12.2, 14.6, 16.9],
	[7.2, 9.0, 11.8, 14.2, 16.8],
	[6.6, 8.1, 11.2, 14.0, 16.5],
	[6.4, 7.4, 9.6, 13.2, 15.7],
];

// Where `v` is among `at`, the ends beyond which are the ends: which one it is
// past, and how far on to the next.
const among = (at: readonly number[], v: number): [number, number] => {
	let i = 0;
	while (i < at.length - 2 && v > at[i + 1]!) {
		i++;
	}
	const s = (v - at[i]!) / (at[i + 1]! - at[i]!);
	return [i, Math.max(0, Math.min(1, s))];
};

// The pace [ft/s], all told, a man brings it up at with `left` s to the end of
// the trip, `u` of the way from the slowest to the quickest of such trips.
export const upFloorPace = (left: number, u: number, had: HadIt): number => {
	const table = had === "set" ? SET : had === "kept" ? KEPT : OUT;
	const [i, s] = among(had === "set" ? LEFT : LIVE_LEFT, left);
	const [j, r] = among(SHARE, u);
	const at = (row: readonly number[]) => row[j]! + (row[j + 1]! - row[j]!) * r;
	return at(table[i]!) * (1 - s) + at(table[i + 1]!) * s;
};

// AND HE SLOWS OVER HALF COURT, into five men waiting on him: NBA men who came
// up at 8 ft/s all told were as good as walking it in from 38 ft; only the ones
// running it at them kept going. The more so the nearer the middle he has it:
// at that same 8 ft/s, 5.7 there as they get to 38 ft, 9.2 out by a sideline -
// it is the man up the middle who holds up out top and looks them over, and
// goes off to a side from there. (Ours came in at one pace wherever they had
// it, and those in the middle were 4 ft too deep in it as the play began.)
// 10,980 men who had it from 58 ft and more to 38, 81 games. How fast, there, by
// the pace he came up at [ft/s] - the shares above - so far off the middle [ft].
const CAME_AT = [5, 6.8, 8.2, 9.7, 11.3, 13, 15.8, 20];
const OVER_WIDE = [3, 12, 20];
const OVER = [
	[
		[2.2, 3.4, 4.1, 5.2, 6.7],
		[2.6, 3.7, 5.0, 6.7, 8.8],
		[3.0, 4.3, 5.7, 7.8, 10.4],
		[3.6, 5.0, 6.9, 9.6, 12.1],
		[4.8, 6.8, 9.6, 12.9, 16.6],
		[7.1, 9.9, 13.4, 16.9, 20.2],
		[11.9, 14.3, 17.4, 20.0, 22.0],
		[16.4, 18.2, 19.7, 22.0, 23.0],
	],
	[
		[2.2, 3.6, 5.2, 7.7, 9.9],
		[3.1, 4.7, 6.9, 9.4, 11.8],
		[3.9, 5.7, 8.1, 10.4, 12.5],
		[5.2, 7.4, 9.5, 11.6, 13.8],
		[6.9, 9.0, 11.2, 13.4, 16.0],
		[9.1, 10.9, 13.0, 15.5, 17.9],
		[11.8, 13.9, 15.9, 18.1, 20.2],
		[15.6, 17.2, 19.1, 21.0, 22.4],
	],
	[
		[3.5, 4.3, 6.8, 9.2, 11.2],
		[4.4, 6.1, 8.3, 10.2, 12.0],
		[5.2, 7.2, 9.2, 10.7, 12.8],
		[6.8, 8.6, 10.3, 12.1, 14.2],
		[8.3, 10.1, 11.7, 13.4, 15.5],
		[10.0, 11.5, 13.1, 14.8, 16.7],
		[12.2, 13.7, 15.4, 17.0, 18.8],
		[15.1, 16.7, 18.5, 20.2, 21.7],
	],
];
export const overPace = (pace: number, u: number, wide: number): number => {
	const [i, s] = among(CAME_AT, pace);
	const [j, r] = among(SHARE, u);
	const [k, f] = among(OVER_WIDE, wide);
	const at = (row: readonly number[]) => row[j]! + (row[j + 1]! - row[j]!) * r;
	const of = (table: readonly (readonly number[])[]) =>
		at(table[i]!) * (1 - s) + at(table[i + 1]!) * s;
	return of(OVER[k]!) * (1 - f) + of(OVER[k + 1]!) * f;
};

// And he has 8 seconds, from when his team has it in play, to get it over half
// court - it and both his feet (Rule 10 VIII): the least pace [ft/s] that does,
// `yet` ft short of it and theirs for `had` s already.
const EIGHT = 7.2;
const ALL_OVER = 3;
export const overBy = (yet: number, had: number): number =>
	yet <= 0 ? 0 : (yet + ALL_OVER) / Math.max(1, EIGHT - had);

// THE MAN WHO THREW IT IN is the last one up the floor, and he knows it: he
// runs. 1,490 throw-ins after baskets, 21 games: 6 ft up the floor
// 1.1 s after he let it go, and from there on at 14 ft/s if the ball was 38 ft
// from the rim 4 s after it left his hands, 11.5 if that took it 7 - so he was
// over half court by then two times in three. Ours went at the pace of the four who
// are off up it while the ball is still coming through the net, 11: 13 ft
// short of half court then, and the half court - its screens with it - waited
// on him.
//
// Up the floor [ft/s], once he is going, by how long the ball takes to get
// there [s]: the shares above.
const THREW_BY = [3, 3.75, 4.5, 5.25, 6, 7, 8.5];
const THREW = [
	[12.8, 13.8, 14.8, 15.6, 16.4],
	[12.3, 13.2, 14.1, 14.9, 15.8],
	[12.0, 12.8, 13.7, 14.6, 15.5],
	[11.3, 12.3, 13.3, 14.4, 15.3],
	[10.6, 11.6, 12.5, 13.5, 14.3],
	[9.7, 10.5, 11.5, 12.5, 13.4],
	[8.2, 9.1, 10.2, 11.1, 12.2],
];
export const threwPace = (by: number, u: number): number => {
	const [i, s] = among(THREW_BY, by);
	const [j, r] = among(SHARE, u);
	const at = (row: readonly number[]) => row[j]! + (row[j + 1]! - row[j]!) * r;
	return at(THREW[i]!) * (1 - s) + at(THREW[i + 1]!) * s;
};
// (And in off the line at this, on into his run.)
export const THREW_IN = 10;
