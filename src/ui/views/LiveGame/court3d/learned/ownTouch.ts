// HIS OWN TOUCH BEFORE HIS SHOT: how long the man who shoots has the ball
// from his last catch to the release, as NBA shooters had it, by what the
// box score says of the shot - a basket no pass is credited with, or a miss
// (SportVU 2015-16, 21 games, the play-by-play's word on each: 447 baskets
// with no assist, 1,624 misses). A basket off no pass is one a man made
// himself: theirs held it 3.0 s (half of them 3 s and more, 16% under 1 s),
// half of them had it from the start of the trip up the floor and kept it.
// A miss is all sorts: a three caught and let go, a post-up worked on.
// The engine never knew which: it played every shot with no assist as the
// two mixed, and its baskets with no assist came 1.0 s off a catch (14% 3 s
// and more, 44% under 1 s) - a man catching it and letting it go at once
// with no assist to show for it.
//
// Two parts, both by how long the trip has had (from the half court had to
// the shot, s) - the longer, the more of it he takes:
// - KEEP: a man who has it as the trip starts keeps it all the way to his
//   shot, the odds a logistic in log(its time) and in who he is (patience.ts
//   keepMore), and that far more than the first fit had it (81 games, the man
//   who has it as the half court starts: a basket off no pass 3.11 - 1.73 log s +
//   2.5 for each of his patience, a miss 1.71 - 1.4 log s + 3.3; that one, by the
//   time alone, had 97 in 100 baskets of a 4.5 s trip kept, 81 of a miss). A
//   three he missed less often than the rest of them, and one from the corner
//   hardly ever, 2 to 4 in 100 of them all. So a man who only shoots it has it
//   thrown to him: of the threes such men missed 3 in 100 were theirs from the
//   start, ours 21, so 4; of a man's who runs the team 20, 22 and 15.
// - HOLD: otherwise his last catch is this long before he lets it go: each
//   row the quantiles (0, 10%, .. 100%) of NBA shooters' with that long, by
//   the trip's time; a miss's by the shot (rim, post, mid, three: a miss
//   from three is mostly caught and let go, 0.8 s, one in the post worked
//   on, 1.5 to 2.5 s), a basket's for every shot alike (their own work
//   looks the same wherever it ends, 2.5 to 3.6 s). Counted by the
//   tracking's holder flag, as late to say he has let it go as that he has
//   caught it (engine OWN_SLACK). A miss from three is by where it
//   is from, too: from the corner (the straight of the line, 14 ft or less
//   up from the rim, more than 17 ft out to the side) it was nearly always
//   caught and let go - 0.7 s, nine in ten under 1.5 s, the same whatever
//   the trip's time - and above the break, where a man works his own shot,
//   longer (30% over 1.5 s). The two as one row, a corner three was played
//   as one above the break: caught well out and dribbled down into the
//   corner to shoot, a third of the time held over 1.5 s (NBA 10%), the
//   shooter 12 ft and more off his spot two seconds out one time in six
//   (NBA 1 in 100).
//   (The rows for threes are of 81 games, 1,276 misses not his from the start,
//   each a tenth less than the samples he has it in.)
// Fitted on whole trips: the trip, the shooter and the credit as the
// game's own tapes measure them (learned/README.md).

import { stillHas } from "./patience.ts";

// (The rows: trips of 0-5, 5-8, 8-12 and 12+ s to the shot, each counted
// at where its own trips have their middle, s.)
const MIDS = [3.6, 6.5, 9.6, 14.3];

// [basket, miss]: the odds he keeps it, logit = a + b log(s).
const KEEP: [number, number][] = [
	[3.2, -1.73],
	[2.34, -1.4],
];

// (And on a three he missed, from above the break or from the corner.)
const KEEP_THREE = -0.5;
const KEEP_CORNER = -2.3;

// HIS PASS FOR THE SHOT: a man who has it as the trip starts, the one the
// box score credits with the pass for the basket, gives it straight to the
// shooter - no other pass first - the odds a logistic in log(its time), as
// KEEP (the same 21 games: 189 baskets off his pass from trips he started):
// 99.8% with 3 s, 98% with 4.5, 91% with 6.5, 53% with 10, 17% with 14.
// (NBA: every one of 115 under 6 s.) The planner alone had him look
// elsewhere first, and have it back to give it, a fifth of the time with
// 3-6 s and four times in five with 6-10 s.
const ASSIST: [number, number] = [11.715, -5.041];

const logitOf = ([a, b]: readonly [number, number], trip: number, more = 0) =>
	1 / (1 + Math.exp(-(a + b * Math.log(Math.max(0.5, trip)) + more)));

// prettier-ignore
const MADE: number[][] = [
	[0.2, 0.49, 0.78, 1.27, 1.3, 1.65, 1.94, 2.03, 2.4, 3.3, 3.8],
	[0.3, 0.6, 1.1, 1.51, 1.96, 2.25, 2.6, 2.99, 3.3, 4.03, 5.9],
	[0.2, 0.7, 1.24, 2.21, 2.5, 2.9, 3.52, 3.89, 4.7, 5.33, 8.6],
	[0.2, 0.64, 1.1, 2.14, 3, 3.6, 4.2, 5.1, 6.5, 7, 10],
];
// [rim, post, mid, three above the break, three from the corner]
// prettier-ignore
const MISS: number[][][] = [
	[
		[0.3, 0.5, 0.5, 0.6, 0.7, 0.75, 1, 1.34, 1.5, 1.96, 2.4],
		[0.2, 0.5, 0.5, 0.77, 1, 1.3, 2.04, 2.33, 3.22, 4, 5.9],
		[0.2, 0.4, 0.6, 0.74, 1.2, 1.5, 1.88, 2.7, 3.2, 3.72, 7.4],
		[0.2, 0.41, 0.7, 0.8, 1, 1.2, 1.7, 2.34, 3.9, 5.97, 9.2],
	],
	[
		[0.2, 0.37, 0.5, 0.6, 0.7, 0.7, 0.9, 1.2, 1.66, 2, 3],
		[0.3, 0.64, 0.9, 1.2, 1.58, 1.95, 2.1, 2.4, 3.06, 4.4, 5.4],
		[0.3, 0.5, 0.8, 1.3, 1.7, 2.2, 2.68, 3, 3.78, 4.52, 7.6],
		[0.2, 0.7, 1.1, 1.4, 1.7, 1.9, 2.42, 2.88, 3.46, 4.86, 13.6],
	],
	[
		[0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1, 1.2, 1.56, 2.1, 4.1],
		[0.3, 0.7, 0.7, 0.9, 1, 1.3, 1.7, 2, 2.4, 3.3, 4.4],
		[0.5, 0.7, 0.8, 0.9, 1.2, 1.6, 2.1, 2.66, 3.62, 4.8, 8.1],
		[0.2, 0.7, 0.7, 0.82, 1.3, 1.8, 2.3, 3.08, 3.8, 5.16, 7.8],
	],
	[
		[0.2, 0.6, 0.7, 0.7, 0.8, 0.8, 0.9, 1, 1.3, 1.7, 4.6],
		[0.2, 0.6, 0.7, 0.7, 0.8, 0.9, 1, 1.2, 2, 3.1, 7],
		[0.4, 0.6, 0.7, 0.8, 0.8, 1, 1.2, 2.1, 3, 4.7, 10.1],
		[0.5, 0.6, 0.7, 0.9, 1, 1.5, 2.1, 3.1, 4.9, 7.3, 12.5],
	],
	[
		[0.3, 0.6, 0.6, 0.7, 0.7, 0.8, 0.8, 0.9, 1.1, 1.5, 3.2],
		[0.3, 0.6, 0.6, 0.7, 0.7, 0.7, 0.8, 0.9, 1, 1.6, 7.3],
		[0.3, 0.5, 0.6, 0.6, 0.6, 0.7, 0.7, 0.8, 0.9, 1.7, 5.8],
		[0.4, 0.6, 0.6, 0.7, 0.8, 0.8, 0.9, 1, 1.4, 3, 8.8],
	],
];

// A STEP-BACK, in or not, is his own work, and longer: he has to have had it, and
// sized his man up. (189 of them off no credited pass, 81 games, the ones he
// brought up himself left to KEEP: under 1.5 s before it hardly ever.)
// prettier-ignore
const STEP_BACK: number[][] = [
	[1.5, 1.9, 2.1, 2.2, 2.3, 2.6, 2.9, 3.2, 3.6, 3.8, 4.1],
	[1.5, 2.1, 2.3, 2.5, 2.8, 3.3, 3.4, 3.8, 4.9, 5.2, 5.3],
	[1.5, 1.9, 2.5, 3, 3.3, 3.8, 4.5, 5.2, 5.5, 6.2, 7.7],
	[1.5, 3, 3.3, 3.9, 4.7, 5.4, 5.7, 6.2, 8.4, 10.7, 15],
];
// Off a credited pass, this long before it (23 of them): a dribble at the man
// running out at him, and back.
const STEP_BACK_FED = [
	1, 1.1, 1.2, 1.3, 1.5, 1.6, 1.9, 2.1, 2.3, 2.6, 3,
] as const;
export const steppedFed = (u: number): number => {
	const x = Math.min(1, Math.max(0, u)) * (STEP_BACK_FED.length - 1);
	const i = Math.min(STEP_BACK_FED.length - 2, Math.floor(x));
	return (
		STEP_BACK_FED[i]! + (STEP_BACK_FED[i + 1]! - STEP_BACK_FED[i]!) * (x - i)
	);
};

// Whether a three from (x, y) - ft, in the half court's own frame: x out
// from the baseline, the rim at (rimX, rimY) - is from the corner, as the
// rows above have it: no more than 14 ft up the floor from the rim, more
// than 17 ft out to the side of it.
export const cornerThree = (
	x: number,
	y: number,
	rimX: number,
	rimY: number,
): boolean => Math.abs(x - rimX) < 14 && Math.abs(y - rimY) > 17;

// The odds he keeps it from the start of the trip all the way to his shot,
// `trip` s from it - `more` in log odds, for who he is (patience.ts).
export const ownKeep = (
	made: boolean,
	trip: number,
	more = 0,
	three = false,
	corner = false,
): number =>
	logitOf(
		KEEP[made ? 0 : 1]!,
		trip,
		more + (corner ? KEEP_CORNER : three && !made ? KEEP_THREE : 0),
	);

// The odds the man credited with the pass for the basket, who has it as the
// trip starts, gives it straight to the shooter, `trip` s from its start to
// the shot.
export const assistFirst = (trip: number): number => logitOf(ASSIST, trip);

const cdfOf = (q: number[], x: number): number => {
	if (x <= q[0]!) {
		return 0;
	}
	const n = q.length - 1;
	if (x >= q[n]!) {
		return 1;
	}
	let k = 0;
	while (k < n - 1 && q[k + 1]! <= x) {
		k++;
	}
	return (k + (x - q[k]!) / Math.max(1e-6, q[k + 1]! - q[k]!)) / n;
};

// The log of how likely his last catch is `h0 + k` tenths before his
// release (out[k]), the trip `trip` s from its start to the shot - any
// sooner than h0 counted at h0, any later than the last at the last (no
// catch can be sooner or later than those). Tenths as the tracking's
// holder flag counts them.
// (A miss from three from the corner - see cornerThree - by its own row. And
// at `rate` times the rate they let it go, for who he is: patience.ts. And
// `back`, a step-back: by its own.)
export const ownHoldLogs = (
	made: boolean,
	kind: number,
	trip: number,
	h0: number,
	out: Float64Array,
	corner = false,
	rate = 1,
	back = false,
) => {
	const k = Math.min(3, Math.max(0, kind));
	const T = back ? STEP_BACK : made ? MADE : MISS[k === 3 && corner ? 4 : k]!;
	let b = 0;
	while (b < MIDS.length - 1 && MIDS[b + 1]! <= trip) {
		b++;
	}
	const b1 = Math.min(MIDS.length - 1, b + 1);
	const w1 =
		b1 === b
			? 0
			: Math.min(1, Math.max(0, (trip - MIDS[b]!) / (MIDS[b1]! - MIDS[b]!)));
	const all = (s: number) => (1 - w1) * cdfOf(T[b]!, s) + w1 * cdfOf(T[b1]!, s);
	const cdf = (s: number) =>
		rate === 1 ? all(s) : 1 - stillHas(1 - all(s), rate);
	const last = out.length - 1;
	for (let k = 0; k <= last; k++) {
		const lo = k === 0 ? 0 : cdf((h0 + k - 0.5) / 10);
		const hi = k === last ? 1 : cdf((h0 + k + 0.5) / 10);
		out[k] = Math.log(Math.max(hi - lo, 0) + 1e-4);
	}
};

// PLAYED ON: the man who shoots it, caught it off a mate's pass this long
// before the shot (s, each second's middle from 0.5): the share of NBA ones
// who moved it on and had it back, not kept it to the shot (81 SportVU
// games, set half court, 9,150 catches). The same for a man who shoots it
// at the rim and a jump shooter within a few in a hundred.
// prettier-ignore
const PLAYED_ON = [
	0, 0.02, 0.08, 0.18, 0.32, 0.45, 0.62, 0.72, 0.81, 0.88, 0.91, 0.92, 0.94,
	0.95, 0.96,
];
export const playedOn = (left: number): number => {
	const u = Math.max(0, Math.min(PLAYED_ON.length - 1, left - 0.5));
	const b = Math.min(PLAYED_ON.length - 2, Math.floor(u));
	return PLAYED_ON[b]! + (PLAYED_ON[b + 1]! - PLAYED_ON[b]!) * (u - b);
};

// ON HIS WAY TO HIS SHOT: a shot off no credited pass, his own touch to begin
// `left` s after a mate's catch `apart` ft from him - how likely, of all such
// catches, by how much of that time is over once the ball could have crossed
// to him at WAY_V ft/s. The ball goes to a man near him, or sooner: NBA mates
// 28 ft and more from him had it with under 1.3 s to his own touch 1.0 times
// in 100 trips (2,102 SportVU ones), ours 4.1 - any mate would do, up to the
// least a throw across takes, and across it went.
const WAY_V = 40;
const WAY_S = [-0.1, 0, 0.3, 0.6, 1.2];
const WAY_P = [0.01, 0.05, 0.25, 0.45, 1];
export const ownWay = (left: number, apart: number): number => {
	const s = left - apart / WAY_V;
	if (s <= WAY_S[0]!) {
		return WAY_P[0]!;
	}
	for (let b = 1; b < WAY_S.length; b++) {
		if (s < WAY_S[b]!) {
			const u = (s - WAY_S[b - 1]!) / (WAY_S[b]! - WAY_S[b - 1]!);
			return WAY_P[b - 1]! + u * (WAY_P[b]! - WAY_P[b - 1]!);
		}
	}
	return 1;
};

// FAR FROM HIM. A mate far across from the man who is to shoot it had it as
// often as any other, all through the trip: 36 ft and more from him 2 to 3 times
// as often as NBA mates once the ball had moved, and then it went to him all that
// way. So the man thrown it goes by how far from the shooter he is too: theirs
// over ours (2,102 NBA trips replayed).
const FAR_FT = [28, 34, 40, 48];
const FAR_P = [1, 0.8, 0.4, 0.25];
export const farFromShot = (apart: number): number => {
	if (apart <= FAR_FT[0]!) {
		return 1;
	}
	for (let b = 1; b < FAR_FT.length; b++) {
		if (apart < FAR_FT[b]!) {
			const u = (apart - FAR_FT[b - 1]!) / (FAR_FT[b]! - FAR_FT[b - 1]!);
			return FAR_P[b - 1]! + u * (FAR_P[b]! - FAR_P[b - 1]!);
		}
	}
	return FAR_P.at(-1)!;
};
// (And his own touch begins no sooner than the man who has it as the trip starts
// can have come near enough to throw it to him, tenths: from `apart` ft, each on
// his way to the other. Of the trips it was drawn sooner in, 1 in 4 began with a
// throw of 30 ft and more, NBA ones none.)
const NEAR_PASS = 22;
const NEAR_PACE = 15;
export const comeNear = (apart: number): number =>
	Math.ceil((Math.max(0, apart - NEAR_PASS) / NEAR_PACE) * 10);
