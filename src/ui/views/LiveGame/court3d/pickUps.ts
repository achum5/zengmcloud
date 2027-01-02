// (A game played by the realistic sim says who has whom itself: see
// common/whoGuards.ts. This is for the rest.)
//
// WHO PICKS UP WHOM, THE BALL THEIRS NOW, as NBA teams sort it out: man for
// man, the same man trip after trip. Coming back down the floor a defender
// knows who he has - the man he had the last time down, or the man who has
// been on him at the other end - and finds him; only when another of them is
// nearer, or the size of it is wrong, do they trade, and mostly off a live
// ball, where whoever is there takes whoever comes.
//
// SportVU 2015-16, 81 games, 7,318 trips brought up from the backcourt: who
// each of the five has over the 2 s after all ten are up the floor (the five
// pairs nearest each other over it). After a basket 66% have the man they had
// the last time down and 58% the man who had them at the other end, off a
// live ball 55% and 53%. (Ours, each trip matched up afresh by who ran to
// whose side of the floor: 33 and 35%, 26 and 27% - next to chance, 20%, so
// a man had somebody else to find every time down, and went looking for him
// across his teammates.)
//
// Fitted as one choice among the 120 ways five can take five (a conditional
// logit: the odds of each in proportion to exp of the sum over its pairs),
// 0.8 s after the ball changed hands. How big a man is by the position he is
// listed at (0 a guard, 1 a forward, 2 a center). Drawn from those odds, not
// the likeliest of them every time, so that they trade as often as NBA men.
// (Twice the weights the fit gives: it reads who has whom off where they stand
// over those 2 s, and is wrong about some of them, which waters every weight
// down. Ours, knowing who has whom, read back the same way: 40% the same man
// at the fit's own weights, 55% at twice them, 65% at two and a half times -
// NBA 59.) Measured with mm2.py, /mnt/project-files/threads/getting-back/.

import { sameExp } from "./sameMath.ts";

// [the man he had the last time down, the man who had him at the other end,
// both of those, a position's difference in size, a foot across the floor, a
// foot up it, the man nearer the rim than he is]
const LIVE = [1.54, 1.0, -0.88, -1.44, -0.126, -0.096, -0.7] as const;
const MADE = [2.08, 1.26, -0.86, -2.14, -0.088, -0.048, -0.52] as const;
// (Nearer the rim by more than this, feet: gone by him.)
const BY_HIM = 2;
// The man of theirs who gets the board off the trip's shot, on the man who
// takes it: NBA defensive rebounders off a jumper were on the shooter 8% of
// the time (1,058 of them, 21 games), not one time in five.
const BOARD = -1.8;
// (On him already this trip.)
const HELD = 20;

export type PickUpMan = {
	pid: number;
	size: number;
	// Where he is 0.8 s after the ball changed hands: across the floor, and
	// how far up it from the rim they go at (ft).
	across: number;
	out: number;
};

// When (ms after the ball changes hands) where they are is read.
export const PICK_UP_AT = 800;

// For each of the men with the ball, which of the defenders takes him -
// both by their places in the lists - `u` (0-1) of the way through the odds.
export const pickUps = (
	perms: readonly (readonly number[])[],
	off: readonly PickUpMan[],
	def: readonly PickUpMan[],
	x: {
		// After a basket, or off a live ball.
		made: boolean;
		// Whom each man had the last time his side was on defense.
		had: ReadonlyMap<number, number>;
		// Whom each has already.
		has?: ReadonlyMap<number, number>;
		board?: { shooter: number; by: number };
	},
	u: number,
): readonly number[] => {
	const W = x.made ? MADE : LIVE;
	const n = off.length;
	const pair = off.map((O) =>
		def.map((D) => {
			const same = x.had.get(D.pid) === O.pid;
			const back = x.had.get(O.pid) === D.pid;
			return (
				(same ? W[0] : 0) +
				(back ? W[1] : 0) +
				(same && back ? W[2] : 0) +
				W[3] * Math.abs(D.size - O.size) +
				W[4] * Math.abs(D.across - O.across) +
				W[5] * Math.abs(D.out - O.out) +
				(D.out > O.out + BY_HIM ? W[6] : 0) +
				(x.board?.by === D.pid && x.board.shooter === O.pid ? BOARD : 0) +
				(x.has?.get(D.pid) === O.pid ? HELD : 0)
			);
		}),
	);
	const sums = perms.map((perm) => {
		let s = 0;
		for (let j = 0; j < n; j++) {
			s += pair[j]![perm[j]!]!;
		}
		return s;
	});
	const most = Math.max(...sums);
	const odds = sums.map((s) => sameExp(s - most));
	let left = u * odds.reduce((a, b) => a + b, 0);
	for (const [k, o] of odds.entries()) {
		left -= o;
		if (left <= 0) {
			return perms[k]!;
		}
	}
	return perms[sums.indexOf(most)]!;
};

// Who has whom once the two on `pair` have traded - or, asked of those, before.
export const asTraded = (
	men: ReadonlyMap<number, number>,
	pair: readonly [number, number] | undefined,
): Map<number, number> =>
	new Map(
		[...men].map(([d, m]) => [
			d,
			m === pair?.[0] ? pair[1] : m === pair?.[1] ? pair[0] : m,
		]),
	);
