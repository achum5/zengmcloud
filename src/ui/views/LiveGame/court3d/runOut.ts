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
// - THE MEN GETTING BACK (BACK): each man's quickest second back up the floor
//   is as quick as the farther he has to go - 9.2 ft/s at the median 45 ft
//   from the rim he gets back to, 13.3 at 60, 15.9 at 85 - and as the trip
//   is: they run as the ball does, 4.7 more from the slowest trips to the
//   quickest (BACK_TRIP), and about that his own (BACK_OWN). How soon the
//   shot comes adds next to nothing to that. (4,925 of them; 1,915 held out
//   0.2 off at the median. Ours, before: at the pace of a trip walked up
//   but for the few that were pushed - 8 ft behind NBA men 3 s on.)
// - OFF UP THE FLOOR (OFF_AT): when each man without it is off for the other
//   end (6 ft/s up the floor, kept 0.4 s), from as it is won, by how far from
//   the rim he is off to he is then - the man out top reads it off the rim
//   and is gone before it is had, the man under it a second after: the 10th
//   to 90th percentiles, less the 0.2 s it takes to be going that quick. The
//   same whether a shot comes early or late. (15 games, 4,450 men on the team
//   that has it and 5,460 getting back; the 6 held out within 0.2 s of it at
//   the median, band by band. Ours, before: 0.8 s after, wherever he was, and
//   the men getting back off a steal 1.4.)
// - WHERE THEY RUN TO (RUN_TO): where each of the four without it is 5.5 s
//   on, by who is farthest up the floor as it is won, and whether he is a
//   center: the first man up runs his own sideline all the way to the corner
//   a third of the time, the last trails into the top - and a center runs to
//   the rim and the lane. On his own side of the floor nine times in ten.
//   (3,752 men; the 6 held out within a few in a hundred. Ours, before: the
//   four into the half court's spots, whoever got there first - 3 in 100 of
//   the first men up in the corner, and the man guarding him 10 ft less to
//   run back.)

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
// (Off a basket or a dead ball, taken out and brought up: 81 games.)
const RUNNER_SET = 14;
const RUNNER_SHOT = [0.4, 0, -0.5] as const;
const RUNNER_TRIP = 2.6;
const RUNNER_OWN = [-3.6, -2.3, -1.3, -0.6, 0.1, 0.8, 1.6, 2.5, 3.8] as const;

const BACK_OUT = [45, 60, 75, 85] as const;
const BACK = [9.2, 13.3, 15.4, 15.9] as const;
const BACK_TRIP = 4.7;
const BACK_OWN = [-3.3, -2.0, -1.1, -0.5, 0.1, 0.7, 1.3, 2.1, 3.4] as const;

// (The sim's clock is to the shot let go; the tracking's to the ball at the
// rim, about a second on.)
const SHOT_EARLY = 7;
const SHOT_MIDDLE = 11;
const shotClass = (gap: number | undefined): 0 | 1 | 2 =>
	gap === undefined ? 2 : gap <= SHOT_EARLY ? 0 : gap <= SHOT_MIDDLE ? 1 : 2;

// The value `u` (0-1) of the way through a table read at `at` - the ends of
// it past them.
export const readAt = (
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

// [how it was won][whose men][how far from the rim they are off to: OFF_FT]
// [percentile] (s)
const OFF_FT = [47, 58.5, 65.5, 72.5, 79, 87] as const;
const OFF_AT = {
	board: {
		run: [
			[-1.6, -1.6, -1.6, -1.6, -1.2, -1.0, -0.6, 0.0, 1.0],
			[-1.6, -1.1, -0.9, -0.7, -0.5, -0.3, 0.0, 0.4, 1.3],
			[-1.1, -0.7, -0.5, -0.3, -0.1, 0.1, 0.3, 0.8, 1.7],
			[-0.8, -0.5, -0.3, -0.1, 0.1, 0.3, 0.6, 1.0, 1.7],
			[-0.3, -0.1, 0.1, 0.2, 0.4, 0.6, 0.8, 1.1, 1.7],
			[0.0, 0.2, 0.4, 0.5, 0.7, 0.8, 1.1, 1.5, 2.4],
		],
		back: [
			[-1.6, -1.6, -1.4, -1.0, -0.7, -0.4, -0.1, 0.3, 1.0],
			[-1.6, -1.5, -1.0, -0.7, -0.5, -0.3, 0.0, 0.2, 0.7],
			[-1.6, -1.4, -1.2, -1.0, -0.8, -0.5, -0.3, 0.0, 0.4],
			[-1.2, -1.0, -0.8, -0.7, -0.5, -0.3, -0.2, 0.0, 0.5],
			[-0.6, -0.4, -0.3, -0.1, 0.1, 0.2, 0.4, 0.6, 1.1],
			[-0.2, 0.0, 0.2, 0.3, 0.4, 0.6, 0.7, 1.0, 1.5],
		],
	},
	steal: {
		run: [
			[-1.0, -0.7, -0.7, -0.5, -0.2, -0.1, 0.1, 0.5, 1.0],
			[-1.0, -0.7, -0.7, -0.5, -0.2, -0.1, 0.1, 0.5, 1.0],
			[-1.0, -0.6, -0.5, -0.3, -0.1, 0.0, 0.4, 0.6, 1.6],
			[-0.7, -0.4, -0.3, -0.1, 0.1, 0.3, 0.6, 0.9, 2.2],
			[-0.2, -0.1, 0.1, 0.3, 0.6, 0.9, 1.6, 2.6, 3.8],
			[-0.1, 0.1, 0.3, 0.3, 0.6, 1.0, 2.3, 3.8, 3.8],
		],
		back: [
			[-1.6, -0.9, -0.6, -0.3, -0.2, 0.1, 0.2, 0.8, 1.3],
			[-0.7, -0.5, -0.3, -0.2, -0.1, 0.0, 0.2, 0.3, 0.7],
			[-1.3, -1.0, -0.6, -0.4, 0.1, 0.3, 0.4, 0.8, 1.4],
			[-0.9, -0.7, -0.5, -0.2, 0.1, 0.3, 0.7, 1.0, 1.6],
			[-0.4, -0.3, -0.1, 0.1, 0.3, 0.5, 0.7, 0.9, 1.4],
			[-0.1, 0.1, 0.3, 0.5, 0.6, 0.8, 1.0, 1.3, 2.0],
		],
	},
} as const;

// How long (ms) after it is won (before it: less than 0) a man `out` feet
// from the rim he is off to sets off for it, `u` of the way from the first
// of them to the last.
export const offUpFloor = (
	how: keyof typeof OFF_AT,
	who: "run" | "back",
	out: number,
	u: number,
): number =>
	1000 *
	readAt(
		OFF_AT[how][who].map((row) => readAt(row, (i) => (i + 1) / 10, u)),
		(i) => OFF_FT[i]!,
		out,
	);

// [how many of them are farther up the floor][center][RUN_SPOTS]
export type RunSpot = "corner" | "wing" | "top" | "rim" | "lane";
const RUN_SPOTS = ["corner", "wing", "top", "rim", "lane"] as const;
const RUN_TO = [
	[
		[0.32, 0.35, 0.07, 0.09, 0.17],
		[0.0, 0.06, 0.11, 0.23, 0.6],
	],
	[
		[0.19, 0.44, 0.12, 0.07, 0.18],
		[0.01, 0.13, 0.25, 0.19, 0.42],
	],
	[
		[0.08, 0.51, 0.2, 0.07, 0.14],
		[0.0, 0.15, 0.35, 0.15, 0.35],
	],
	[
		[0.04, 0.47, 0.33, 0.04, 0.12],
		[0.0, 0.15, 0.54, 0.08, 0.23],
	],
] as const;
// Where each is: from the baseline, and out from the middle of the floor (ft).
export const RUN_SPOT_AT: Record<RunSpot, readonly [number, number]> = {
	corner: [8.3, 22.4],
	wing: [24.5, 18],
	top: [30, 6.5],
	rim: [7.4, 4],
	lane: [14.9, 9.5],
};

// Where a man runs out to, `ahead` of the four without it farther up the
// floor than him, `u` of the way through his odds - of the spots still free.
export const runTo = (
	ahead: number,
	center: boolean,
	u: number,
	free: (s: RunSpot) => boolean,
): RunSpot => {
	const odds = RUN_TO[Math.min(3, ahead)]![center ? 1 : 0].map((p, i) =>
		free(RUN_SPOTS[i]!) ? p + 0.001 : 0,
	);
	let left = u * odds.reduce((a, b) => a + b, 0);
	for (const [i, p] of odds.entries()) {
		left -= p;
		if (p > 0 && left <= 0) {
			return RUN_SPOTS[i]!;
		}
	}
	return "wing";
};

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

// The same with the ball taken out and brought up, `left` s to the shot.
export const setRunnerPace = (left: number | undefined, own: number): number =>
	runnerPace(left, 0.5, own) + RUNNER_SET - RUNNER;

// How fast up the floor (ft/s) a man gets back, off a ball won live by the
// others, `out` feet from the rim he gets back to, in a trip `u` of the way
// from the slowest to the quickest - himself `own` of the way among NBA men.
export const getBackPace = (out: number, u: number, own: number): number =>
	readAt(BACK, (i) => BACK_OUT[i]!, out) +
	BACK_TRIP * (u - 0.5) +
	readAt(BACK_OWN, (i) => (i + 1) / 10, own);

// All of these are up the floor: over it as well, on the way to a spot off
// to the side, he covers more ground than that - this much more at the most.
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

// When each man won the ball off the other team (ms), the last to have it one of
// theirs: when he is off with it is OFF_WITH's to say.
export const wonBy = (
	ball: readonly { kind: string; t0: number; pid?: number }[],
	teamOf: (pid: number) => number | undefined,
): Map<number, number[]> => {
	const won = new Map<number, number[]>();
	let had: number | undefined;
	for (const s of ball) {
		if (s.kind !== "hold" || s.pid === undefined) {
			continue;
		}
		const team = teamOf(s.pid);
		if (had !== undefined && team !== had) {
			won.set(s.pid, [...(won.get(s.pid) ?? []), s.t0]);
		}
		had = team;
	}
	return won;
};
