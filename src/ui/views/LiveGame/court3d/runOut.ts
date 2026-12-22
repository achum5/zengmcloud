// RUNNING OUT OFF A LIVE BALL, AS NBA TEAMS DO. A defensive board or a steal:
// every man on the team that has it now is off up the floor as it is won -
// not once the man who won it has come down with it and looked up - each at
// his own pace, none of them holding back to get there with the others. So
// the man who was farthest up it is there first, ahead of the ball, and the
// last of them trails in behind it.
//
// SportVU 2015-16: 864 such trips in 15 games, checked on 338 in the 6 held
// out. Ours, before: all four off the ball set off together 0.8 s after the
// board, paced to arrive as the slowest did - the man who started 60 ft from
// the rim 46 ft from it 3 s on (NBA 23), his quickest second 11.9 ft/s (NBA
// 15.2) - and the ball over half court 4.3 s after it was won (NBA 3.0).
//
// - OFF WITH IT (OFF_WITH): the man who won it and brings it up himself is
//   under way (4 ft/s up the floor) 0.3 s after a board, at the median, and
//   0.2 s or less after a steal, six in ten of them; one in ten a second on.
//   (Ours, before: 1.0 s, stood chinning it whatever was on.) The 10th to
//   90th percentiles, less the 0.2 s it takes to be going that quick.
// - THE MAN WITH IT (BRING): his quickest second up the floor before half
//   court, by how many of them are back in front of him (all five, four,
//   three or fewer) and how soon the trip's shot comes (within 8 s of the
//   ball changing hands, 12, or later - or none): the 10th, 25th, 50th, 75th
//   and 90th percentiles. (After a basket, all five back, he brings it up at
//   10.0 at the median: see UP_PACE in director.ts.)
// - THE REST (RUNNER): each man's quickest second up the floor is 15.3 ft/s
//   at the median, a little more in a trip that ends early and less in one
//   that ends late, 2.6 more from the slowest trips up the floor to the
//   quickest (the man with it's own place among NBA men) - and about that
//   his own, wherever on the floor he starts (RUNNER_OWN, the 10th to 90th
//   percentiles). Next to nothing of it is where he starts from.

// [back: 5, 4, 3 or fewer][shot: early, 8-12 s, later or none][percentile]
const BRING = [
	[
		[13.7, 15.2, 16.9, 18.3, 19.9],
		[10.9, 13.0, 14.5, 16.5, 18.2],
		[9.7, 11.2, 13.8, 16.1, 17.8],
	],
	[
		[14.1, 16.4, 18.7, 19.6, 21.0],
		[12.6, 14.2, 16.1, 17.4, 18.5],
		[11.3, 13.6, 15.7, 17.9, 19.7],
	],
	[
		[13.3, 15.8, 18.5, 20.1, 21.0],
		[12.8, 14.1, 16.2, 18.6, 19.8],
		[11.7, 14.7, 16.8, 18.3, 19.5],
	],
] as const;
const BRING_AT = [0.1, 0.25, 0.5, 0.75, 0.9] as const;

const RUNNER = 15.3;
const RUNNER_SHOT = [0.4, 0, -0.5] as const;
const RUNNER_TRIP = 2.6;
const RUNNER_OWN = [-3.6, -2.3, -1.3, -0.6, 0.1, 0.8, 1.6, 2.5, 3.8] as const;

// (The sim's clock is to the shot let go; the tracking's to the ball at the
// rim, about a second on.)
const SHOT_EARLY = 7;
const SHOT_MIDDLE = 11;
const shotClass = (gap: number | undefined): 0 | 1 | 2 =>
	gap === undefined ? 2 : gap <= SHOT_EARLY ? 0 : gap <= SHOT_MIDDLE ? 1 : 2;

// The value `u` (0-1) of the way through a table read at `at` - the ends of
// it past them.
const readAt = (
	table: readonly number[],
	at: (i: number) => number,
	u: number,
): number => {
	const n = table.length;
	if (u <= at(0)) {
		return table[0]!;
	}
	for (let i = 1; i < n; i++) {
		if (u <= at(i)) {
			const f = (u - at(i - 1)) / (at(i) - at(i - 1));
			return table[i - 1]! * (1 - f) + table[i]! * f;
		}
	}
	return table[n - 1]!;
};

const OFF_WITH = {
	board: [0, 0, 0, 0, 0.1, 0.2, 0.4, 0.5, 0.8],
	steal: [0, 0, 0, 0, 0, 0, 0.1, 0.4, 0.8],
} as const;

// How long (ms) after he has it the man who won it is off, `u` of the way
// from the quickest to the slowest - if he is down with it by then.
export const offWithIt = (how: keyof typeof OFF_WITH, u: number): number =>
	1000 * readAt(OFF_WITH[how], (i) => (i + 1) / 10, u);

// How fast up the floor (ft/s) the man with it is going, once under way, on
// up to half court with `back` of them in front of him, the trip's shot `gap` s after it changed hands (none:
// undefined), in a trip `u` of the way from the slowest to the quickest.
export const bringPace = (
	back: number,
	gap: number | undefined,
	u: number,
): number =>
	readAt(
		BRING[back >= 5 ? 0 : back === 4 ? 1 : 2][shotClass(gap)],
		(i) => BRING_AT[i]!,
		u,
	);

// How fast up the floor (ft/s) a man without it runs out, `own` of the way
// from the slowest to the quickest of the men in such a trip.
export const runnerPace = (
	gap: number | undefined,
	u: number,
	own: number,
): number =>
	RUNNER +
	RUNNER_SHOT[shotClass(gap)] +
	RUNNER_TRIP * (u - 0.5) +
	readAt(RUNNER_OWN, (i) => (i + 1) / 10, own);

// Both are up the floor: over it as well, on the way to a spot off to the
// side, he covers more ground than that - this much more at the most.
const ACROSS_MOST = 1.3;
// Nobody quicker than this (ft/s), whoever he is.
export const RUN_OUT_TOP = 21;
export const upPace = (
	from: { x: number; y: number },
	to: { x: number; y: number },
	pace: number,
): number => {
	const up = Math.abs(to.x - from.x);
	const all = Math.hypot(up, to.y - from.y);
	return pace * (up * ACROSS_MOST > all ? all / up : ACROSS_MOST);
};
