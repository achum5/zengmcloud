import type { CourtRatings } from "../ratings.ts";

// WHERE THE FIVE STAND. The formation net lays the five at every catch
// (engine lay), one after another round where they are now. Each of its picks
// was as good as the last, and each came out a shade too far in: played on
// from where NBA fives were, ours stood right for two seconds, then a step
// nearer in with every pass - by 9 s in, 42 in 100 of the men off the ball
// were out at the arc (NBA 53), 20 in the lane (NBA 14), over 438 square feet
// of floor (NBA 517).
//
// FORM_PLACE[kind][place]: what laying a man in each place is worth on top
// (logits), as a pass is to be caught (0) or the shot is to go up (1) - the
// places low on the floor by how far off its middle (the last the corners), the
// rest by how far in or out of the arc (ft). Fitted a round at a time, 700
// stretches of 21 SportVU games of 2015-16 played on from their starts in each,
// and where ours stood at each catch and shot against where theirs did.
export const PLACE_LOW = [8, 14, 18, 20.5];
export const PLACE_ARC = [-14, -8, -4, -1, 1, 4, 7, 11];
// How far out from the baseline the corners run (ft).
export const CORNER_TOP = 14;
// prettier-ignore
export const FORM_PLACE: number[][] = [
	[1.21, 0.49, -0.44, -1.03, 0.82, -0.49, -2.17, -0.57, -0.87, -0.72, 1.38, 0.19, -2.08, -2.79],
	[1.06, -1.69, -2.43, -3.19, 2.09, -0.2, -2.17, -2.93, -3.16, -2.06, 2.76, 0.94, -2.48, -4.0],
];
// COMING IN FROM HALF COURT. A man still 35 ft and more from the rim was laid
// there again 2 s on and more 3 times in 10, NBA men 1 in 25: they are in at the
// arc by then. The net keeps a man standing still about where he is, and had
// nothing to tell him from half court a step in was better. Those left back were
// then thrown it there, and threw it from there, 30 ft and more. So each foot
// back past BACK_FROM is worth this much less, logits: none with a second to
// go, all of it with two.
const BACK_FROM = 32;
const BACK_LESS = 0.35;
export const backLess = (r: number, dt: number): number =>
	r <= BACK_FROM
		? 0
		: BACK_LESS * (r - BACK_FROM) * Math.min(1, Math.max(0, dt - 0.8));
// (Which of them are out at the arc: not on back past where men stand to
// shoot one, or the more threes a man takes the more he hung back by half
// court.)
export const PLACE_OUT = Array.from(
	{ length: PLACE_LOW.length + PLACE_ARC.length + 2 },
	(_, p) =>
		p === PLACE_LOW.length ||
		(p > PLACE_LOW.length + 1 + 3 && p < PLACE_LOW.length + PLACE_ARC.length),
);

const upTo = (edges: readonly number[], v: number): number => {
	let k = 0;
	while (k < edges.length && v >= edges[k]!) {
		k += 1;
	}
	return k;
};
// Which place a spot is in, dx out from the baseline and dy off the middle of
// the floor (ft), r from the rim.
export const placeAt = (dx: number, dy: number, r: number): number =>
	dx < CORNER_TOP
		? upTo(PLACE_LOW, dy)
		: PLACE_LOW.length + 1 + upTo(PLACE_ARC, r - 23.75);

// THE OTHER SIDE OF THE FLOOR. NBA mates were laid on the side the ball was
// not on more than the net has it: him SIDE_OFF ft or more off the middle, a
// cell over there is worth this much more (logits), one on his side as much
// less.
export const SIDE_OFF = 5;
export const FORM_SIDE = 1;

// The formation grid's cells' places, worked out once.
let cells: { key: number; at: Uint8Array } | undefined;
export const cellPlaces = (n: number, ny: number, gw: number): Uint8Array => {
	const key = n * 1000 + ny * 10 + gw;
	if (cells?.key !== key) {
		const at = new Uint8Array(n);
		for (let c = 0; c < n; c++) {
			const x = (Math.floor(c / ny) + 0.5) * gw;
			const y = Math.abs(((c % ny) + 0.5) * gw - 25);
			at[c] = placeAt(x, y, Math.hypot(x - 5.25, y));
		}
		cells = { key, at };
	}
	return cells.at;
};

// The middle of each of n spots, ny of them across the floor, gw ft square.
let middles: { key: number; x: Float64Array; y: Float64Array } | undefined;
export const cellMiddles = (n: number, ny: number, gw: number) => {
	const key = n * 1000 + ny * 10 + gw;
	if (middles?.key !== key) {
		const x = new Float64Array(n);
		const y = new Float64Array(n);
		for (let c = 0; c < n; c++) {
			x[c] = (Math.floor(c / ny) + 0.5) * gw;
			y[c] = ((c % ny) + 0.5) * gw;
		}
		middles = { key, x, y };
	}
	return middles;
};

// TODAY'S FLOOR. Every net here learned from 2015-16, when a man took 28 of
// 100 shots from three; the league's take 42 now. What moves with that is
// where men stand: the ones who shoot more threes than their ratings said
// they would stood out at the arc more too, big men most (292 men of 2015-16,
// 55 games, fitted on both at once: `slope`), and the deeper a man's threes
// the deeper he stood (0.59 ft a foot).
//
// So each man stands out as much more than a 2015-16 man of his ratings as
// this league's sim has him shoot more threes than that man did.

// How many of a man's shots the sim makes threes (GameSim.basketball's
// pickShotType), in a league with this three-point tendency.
const threeRate = (tp: number, oiq: number, era: number): number => {
	let c = (tp + 0.1 * oiq) / 110;
	if (c > 0.55) {
		c = 0.55 + (c - 0.55) * (0.3 / 0.45);
	}
	if (c < 0.35) {
		c = c * (0.1 / 0.35);
	} else if (c < 0.45) {
		c = 0.1 + (c - 0.35) * (0.35 / 0.1);
	}
	return Math.min(0.9, 0.67 * c * era);
};
// (As log odds, a man who never shoots one no further out than one in 50.)
const threeOdds = (p: number) => Math.log((p + 0.02) / (1.02 - p));
// How much more a man stands out for shooting them, by his height; what the
// 2015-16 man of his height and touch shot; how the sim's threes and theirs
// line up.
const slope = (hgt: number) => Math.max(0, 0.38 + 0.0106 * (hgt - 50));
const threesThen = (hgt: number, tp: number) =>
	-1.106 - 0.023 * (hgt - 50) + 0.0735 * (tp - 50);
const LEVEL = 0.09;
const OUT_MOST = 1.5;
// (Laid out there so much harder than he is to stand there. Of men inside sent
// out there 58 in 100 are there by the catch, of men out there sent in 84 - and
// most have too little time for either. Fitted on six of our own games played
// on: 54 in 100 of our men out there now, 55 by who they are; 50 and 53 in a
// league as of 2015-16.)
const OUT_PULL = 6;
const OUT_LEVEL = 1.6;
export const outPull = (more: number): number => OUT_LEVEL + OUT_PULL * more;

const rated = (r: CourtRatings | undefined) =>
	r && typeof r.hgt === "number" && typeof r.tp === "number"
		? { hgt: r.hgt, tp: r.tp, oiq: r.oiq ?? 50, reb: r.reb ?? 50 }
		: undefined;

// How much he stands out at the arc off the ball, all told (log odds).
export const standsOut = (
	r: CourtRatings | undefined,
	era = 1,
): number | undefined => {
	const m = rated(r);
	return m
		? 0.51 -
				0.0277 * (m.hgt - 50) -
				0.0221 * (m.reb - 50) +
				slope(m.hgt) * (threeOdds(threeRate(m.tp, m.oiq, era)) + LEVEL)
		: undefined;
};

// (Played on, men who should be out there more than the rest are, but by only
// so much of it: what is missing, and the log odds it is missing round.)
const TOLD_APART = 0.65;
const STANDS_MID = 0.2;

// How much more he stands out at the arc than the nets have him (log odds).
export const outMore = (r: CourtRatings | undefined, era = 1): number => {
	const m = rated(r);
	if (!m) {
		return 0;
	}
	const more =
		slope(m.hgt) *
			(threeOdds(threeRate(m.tp, m.oiq, era)) -
				threesThen(m.hgt, m.tp) +
				LEVEL) +
		(1 - TOLD_APART) * (standsOut(r, era)! - STANDS_MID);
	return Math.min(OUT_MOST, Math.max(-OUT_MOST, more));
};

// How much farther back from the arc than in 2015-16 the men out there stand
// (ft): threes given the same ratings went from 1.5 ft behind it to 2.4 since,
// nearly all of it after 2015-16 (see OUT_PER in common/shooterSpots.ts).
const ERA_THEN = 0.744;
const gone = (era: number) =>
	1 - Math.exp(-(1 - Math.min(1, Math.max(0.476, era))) / 0.13);
export const deeper = (era = 1): number =>
	0.55 * (1 - gone(era) / gone(ERA_THEN));

// Whether a spot is out at the arc, and - not in a corner, where there is no
// room behind it - so many feet farther back from the rim.
export const isOut = (dx: number, dy: number, r: number): boolean =>
	dx < CORNER_TOP ? dy - 22 > -1 : r - 23.75 > -1;
export const stepBack = (
	x: number,
	y: number,
	ft: number,
): [number, number] => {
	const r = Math.hypot(x - 5.25, y - 25);
	if (ft === 0 || x < CORNER_TOP || !isOut(x, Math.abs(y - 25), r)) {
		return [x, y];
	}
	const k = (r + ft) / r;
	return [
		Math.min(46.5, 5.25 + (x - 5.25) * k),
		Math.min(48.5, Math.max(1.5, 25 + (y - 25) * k)),
	];
};
