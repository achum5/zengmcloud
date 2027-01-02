// THE DEFENSE DECIDING (see README.md, step 5).
//
// Each of the five on defense, a step at a time, guarding his man: he sees
// the floor a beat late (his own reaction time), picks the spot a defender
// would want, and goes there with his own body (movement.ts). On the ball,
// between his man and the rim at a cushion; off it, sunk toward the rim and
// over toward the ball, the more the farther his man is from it. Where he
// stands is fit to real NBA tracking (tools/court3d-tape/nba, targets.json:
// def_on_ball, def_off_ball_*), and leans on ratings the way real defenses
// do: up on a shooter, off a man who can't shoot, a step looser on a man who
// can get by him.
//
// Nothing here knows about the plan or the timeline: the stepper (stepper.ts)
// says who he guards and when, hands over to his acts, and keeps the time.

import { COURT_H, COURT_W, type Pt } from "../geometry.ts";
import type { AnimName } from "../poses.ts";
import { type CourtRatings, levelOf } from "../ratings.ts";
import { type Body, quicknessOf } from "./body.ts";
import { effortFor, type Goal, type Mover, STEP_S, step } from "./movement.ts";
import { getBackPace, upPace } from "../runOut.ts";
import { sameExp } from "../sameMath.ts";
import { runBackPace, transitionAim, transitionQ } from "../transitionD.ts";

// Who a defender is guarding, from when to when (ms), as the planner has it.
// (On a trip off a ball won live, how quick a trip up the floor it is, 0 to
// 1: see getBackPace.)
export type Guard = { t0: number; t1: number; man: number; quick?: number };

// What a defender is like at it, from his ratings.
export type Defender = {
	body: Body;
	// How long (ms) before he answers what he sees.
	react: number;
	// How much of where his man is going he reads ahead (0 to 1).
	lead: number;
	// How quick he is on his feet (0 to 1).
	quick: number;
	// His quickest slide (feet a second): past it, he turns and runs.
	slide: number;
	// His own draw (0 to 1) among NBA defenders waiting on a man still up
	// the floor: low, back deep; high, up on him (see transitionAim).
	back?: number;
};

// What a man with the ball, or without it, makes his defender do.
export type Threat = {
	// From three, and from inside the arc.
	three: number;
	shot: number;
	// Getting by his man off the dribble.
	drive: number;
};

// (Nothing to go by: the man in the middle.)
const MID = 0.5;
// (But as shooters the middle one on the floor is this: of BBGM's players on
// it in eight games, from three and from two alike. Told .5 and .6, nearly all
// of them were poor shooters to their men, who stood a third farther off them
// than NBA defenders do: the five 2 ft too far in across the floor.)
const SHOOTS = 0.29;

// His reaction (ms): this for the sharpest, that for the slowest - with a
// hair of his own either way.
const REACT_SHARP = 150;
const REACT_SLOW = 300;
const REACT_OWN = 25;
// How far ahead he reads (share of his reaction time): this much for the
// least of them, this much more for the best.
const LEAD_LEAST = 0.3;
const LEAD_MORE = 0.5;
// His quickest slide (feet a second): the slowest man's, and how much
// quicker the quickest's.
const SLIDE_LEAST = 9.5;
const SLIDE_MORE = 2.5;

// A pid's own draw for `salt`, 0 to 1 (the same everywhere).
const own01 = (pid: number, salt: number): number => {
	let h = (pid * 2654435761 + salt * 40503) >>> 0;
	h = Math.imul(h ^ (h >>> 16), 2246822507) >>> 0;
	h = Math.imul(h ^ (h >>> 13), 3266489909) >>> 0;
	return ((h ^ (h >>> 16)) >>> 0) / 4294967296;
};

// His own draw among NBA defenders waiting on a man still up the floor (see
// Defender.back).
export const backOf = (pid: number): number => own01(pid, 29);

export const defenderOf = (
	pid: number,
	r: CourtRatings | undefined,
	body: Body,
): Defender => {
	const iq = levelOf(r, ["diq"]) ?? MID;
	const quick = quicknessOf(r);
	return {
		body,
		react:
			REACT_SLOW -
			(REACT_SLOW - REACT_SHARP) * iq +
			REACT_OWN * (2 * own01(pid, 7) - 1),
		lead: LEAD_LEAST + LEAD_MORE * iq,
		quick,
		slide: SLIDE_LEAST + SLIDE_MORE * quick,
		back: backOf(pid),
	};
};

export const threatOf = (r: CourtRatings | undefined): Threat => ({
	three: levelOf(r, ["tp"]) ?? SHOOTS,
	shot: levelOf(r, ["fg"]) ?? SHOOTS,
	drive: levelOf(r, ["spd", "drb"]) ?? MID,
});

// A value along a few points (x, y), straight between them and level past
// either end.
const along = (pts: readonly (readonly [number, number])[], x: number) => {
	if (x <= pts[0]![0]) {
		return pts[0]![1];
	}
	for (let k = 1; k < pts.length; k++) {
		const [x1, y1] = pts[k]!;
		if (x <= x1) {
			const [x0, y0] = pts[k - 1]!;
			return y0 + ((y1 - y0) * (x - x0)) / (x1 - x0);
		}
	}
	return pts.at(-1)![1];
};

// ON THE BALL: how far off his man he sits (feet, middle to middle), by how
// far his man is from the rim - up close in the paint, a step and a half off
// at the arc, picking him up farther out the farther out he is. (Real
// median 5.6 ft in the half court.)
const CUSHION: readonly (readonly [number, number])[] = [
	[6, 2.7],
	[15, 3.8],
	[23, 5.2],
	[30, 6.4],
	[40, 8.5],
	[55, 11],
];
// BRINGING IT UP. The man with it is picked up about half court, not
// chased back to the far baseline - and the rest wait back there too, not
// stood on their men all the way up the floor: by how far from their rim
// the ball is (feet, along the floor), how far from it any of them goes at
// the most. (Real NBA tracking, medians: the ball's nearest defender 28 ft up
// with it 35-40 ft up, 37 with it 60-65, 40 past that; off the ball, with
// it 60-80 ft up, a man near it is given 29-37 ft, his defender back at
// 37-39. Ours were 6-9 ft off every man all the way back.)
const PICK_UP: readonly (readonly [number, number])[] = [
	[37.5, 28.2],
	[42.5, 29.7],
	[47.5, 31.6],
	[52.5, 33.5],
	[57.5, 35.3],
	[62.5, 37],
	[67.5, 40.2],
];
// Tighter on a shooter at the range he is at, looser on a man who can get by
// him, tighter the quicker the defender: each this much either way of the
// middle man's, at the most.
const CUSHION_SHOOTER = 0.3;
const CUSHION_DRIVER = 0.15;
const CUSHION_QUICK = 0.1;
// (His shot that counts: from three out past this far from the rim, feet -
// his jumper inside it, down to this far.)
const RANGE_3 = 21;
const RANGE_2 = 10;

const rangeThreat = (threat: Threat, out: number): number =>
	out >= RANGE_3
		? threat.three
		: out <= RANGE_2
			? MID
			: threat.shot +
				((threat.three - threat.shot) * (out - RANGE_2)) / (RANGE_3 - RANGE_2);

export const cushionOf = (out: number, threat: Threat, d: Defender): number =>
	along(CUSHION, out) *
	(1 - 2 * CUSHION_SHOOTER * (rangeThreat(threat, out) - SHOOTS)) *
	(1 + 2 * CUSHION_DRIVER * (threat.drive - MID)) *
	(1 - 2 * CUSHION_QUICK * (d.quick - MID));

// OFF THE BALL: how far from his man toward the rim (a share of the way)
// and over toward the ball's side (feet), by how far his man is from the
// ball (feet) - the medians of real NBA tracking (81 games, 270,000 of them, the
// ball from 60 ft out till 2 s past 38).
const SAG: readonly (readonly [number, number])[] = [
	[11, 0.22],
	[20, 0.28],
	[33, 0.38],
	[40, 0.44],
	[52, 0.53],
];
// The ball still on its way up, though, nothing is coming at the rim to be
// helped on, and they stand up nearer their men: so much less of the way a
// foot the ball is farther out from the rim than this (feet), down to this
// much of it. (81 SportVU games, trips up the floor: his man 35-45 ft from the
// ball, 0.45 of the way with it 25-30 ft from the rim, then 0.40, 0.35, 0.29
// and 0.23 with it 55 out. Ours, sunk as with the ball there, stood 3 ft
// farther off every man who had run on ahead of it.)
const SAG_BALL = 27;
const SAG_FOOT = 0.008;
const SAG_LEAST = 0.21;
// (And the ball in nearer than that, they are down to help on it: this much
// more of the way a foot, for this many feet of it. The same trips: 0.44 to
// 0.5 of it off a man 25-45 ft from a ball inside 22 ft, 0.39 to 0.45 with it
// at the arc.)
const SAG_IN = 0.01;
const SAG_IN_MOST = 11;
const SHADE: readonly (readonly [number, number])[] = [
	[11, 0.42],
	[20, 1.12],
	[30, 1.59],
	[40, 1.94],
];
// Off a man who can't shoot, more of the way, and off a great shooter less: so
// much a half of the whole way from the one to the other.
const SAG_SHOOTER = 0.3;
// Never nearer the rim than this (feet), sunk in off his man.
const SAG_RIM = 4;

// The ball pushed up the floor at the rim he gets back to: coming at it this
// fast (ft/s) over the last this long (ms) - or over half court already,
// his man still up the floor. (The NBA's push: over half court within 4 s
// of the change, from 80-odd feet out - 9 ft/s and up.)
export const BACK_PUSH = 9;
export const BACK_PUSH_MS = 500;

// His man further out from the rim than this (feet) - still coming up the
// floor - he waits on him where NBA defenders in transition did (see
// transitionD.ts): all of the way there from this far out, eased in
// between. (The spot below had him 5-8 ft nearer his man than they were:
// on the man with it 40-55 ft out, 9 ft off him where they sat 16 ft back,
// and run by.)
const TRANS_FROM = 28;
const TRANS_FULL = 36;
// (How much of that, his man this far out.)
const transShare = (out: number): number =>
	Math.min(1, Math.max(0, (out - TRANS_FROM) / (TRANS_FULL - TRANS_FROM)));

// Where the man guarding `man` wants to be: `rim` the rim they attack, `ball`
// where the ball is, `on` whether his man has it; `q` his place among NBA
// men waiting on a man up the floor (see transitionQ - his own draw, if not
// given), `since` seconds after the ball changed hands (not given: long
// after - see transitionAim).
export const guardSpot = (
	man: Pt,
	rim: Pt,
	ball: Pt | undefined,
	on: boolean,
	threat: Threat,
	d: Defender,
	q?: number,
	since = Infinity,
): Pt => {
	const P = guardNear(man, rim, ball, on, threat, d);
	const out = Math.hypot(man.x - rim.x, man.y - rim.y);
	if (out <= TRANS_FROM) {
		return P;
	}
	const A = transitionAim(
		man,
		ball ?? man,
		rim,
		on || !ball,
		q ?? transitionQ(man, ball ?? man, rim, on || !ball, d.back ?? MID, since),
		since,
	);
	const w = transShare(out);
	return inside({ x: P.x + (A.x - P.x) * w, y: P.y + (A.y - P.y) * w });
};

const guardNear = (
	man: Pt,
	rim: Pt,
	ball: Pt | undefined,
	on: boolean,
	threat: Threat,
	d: Defender,
): Pt => {
	const rx = rim.x - man.x;
	const ry = rim.y - man.y;
	const out = Math.hypot(rx, ry);
	if (out < 1e-6) {
		return { ...man };
	}
	const ux = rx / out;
	const uy = ry / out;
	// (Up the floor, back off him to where they pick it up.)
	const B = ball ?? man;
	const line = along(PICK_UP, Math.abs(B.x - rim.x));
	if (on || !ball) {
		const c = Math.min(out - 1, cushionOf(out, threat, d));
		return backOff(man.x + ux * c, man.y + uy * c, rim, B.x, line, ux, uy);
	}
	const far = Math.hypot(ball.x - man.x, ball.y - man.y);
	const share = along(SAG, far);
	const up = Math.hypot(ball.x - rim.x, ball.y - rim.y) - SAG_BALL;
	const sag = Math.min(
		Math.max(0, out - SAG_RIM),
		(up > 0
			? Math.max(Math.min(share, SAG_LEAST), share - SAG_FOOT * up)
			: share + SAG_IN * Math.min(SAG_IN_MOST, -up)) *
			(1 - 2 * SAG_SHOOTER * (rangeThreat(threat, out) - SHOOTS)) *
			out,
	);
	// (Over to the ball's side of the line from his man to the rim.)
	const px = -uy;
	const py = ux;
	const side = (ball.x - man.x) * px + (ball.y - man.y) * py >= 0 ? 1 : -1;
	const shade = along(SHADE, far) * side;
	return backOff(
		man.x + ux * sag + px * shade,
		man.y + uy * sag + py * shade,
		rim,
		B.x,
		line,
		ux,
		uy,
	);
};
// (Guarding up the floor, (x, y) backed off him toward the rim (ux, uy)
// to `line` out, where they pick him up - the ball at bx; and inside.)
const backOff = (
	x: number,
	y: number,
	rim: Pt,
	bx: number,
	line: number,
	ux: number,
	uy: number,
): Pt => {
	const over = Math.abs(x - rim.x) - line;
	if (Math.abs(bx - rim.x) <= PICK_UP[0]![0] || over <= 0) {
		return insideOf(x, y);
	}
	const k = Math.min(
		over / Math.max(0.3, Math.abs(ux)),
		Math.max(0, Math.hypot(rim.x - x, rim.y - y) - 1),
	);
	return insideOf(x + ux * k, y + uy * k);
};

// (Defending, a step inside the lines.)
const IN = 1;
const inside = (p: Pt): Pt => insideOf(p.x, p.y);
const insideOf = (x: number, y: number): Pt => ({
	x: Math.min(COURT_W - IN, Math.max(IN, x)),
	y: Math.min(COURT_H - IN, Math.max(IN, y)),
});

// What he sees of a man: where he was his reaction time ago, carried on by
// how he was going - as far as he reads ahead.
export type Seen = { x: number; y: number; vx: number; vy: number };
// (`lead`: how far ahead he reads - getting back, all of it. How a man or the
// ball comes up the floor he sees all along: late on what they do next, not on
// where they are.)
export const seenOf = (s: Seen, d: Defender, lead = d.lead): Seen => {
	const k = (d.react / 1000) * lead;
	return { x: s.x + s.vx * k, y: s.y + s.vy * k, vx: s.vx, vy: s.vy };
};

// THE BALL ON ITS WAY, as he sees it getting back: where it was his reaction
// time ago (`at`; `was`, BALL_OVER ms before that), carried on as it was going.
// Where NBA defenders were (transitionD.ts) is told by where the ball and his
// man were then. Told by where he had last seen the two of them, each came up
// to his place a stride behind it and braked for it: as the ball got to 28 ft
// from the rim the three nearest it went in at 5.0 ft/s to NBA defenders' 6.1,
// and a second later one of them was within 8 ft of it 41% of the time to
// their 50.
export const BALL_OVER = 100;
// (No faster than this, ft/s: a pass up the floor is not run after as thrown.)
const BALL_FAST = 25;
export const ballOn = (
	at: Pt | undefined,
	was: Pt | undefined,
	d: Defender,
): { ball?: Pt; ballV?: Pt } => {
	if (!at || !was) {
		return { ball: at };
	}
	const vx = ((at.x - was.x) * 1000) / BALL_OVER;
	const vy = ((at.y - was.y) * 1000) / BALL_OVER;
	const f = Math.min(1, BALL_FAST / Math.max(1e-6, Math.hypot(vx, vy)));
	const t = (d.react / 1000) * f;
	return {
		ball: { x: at.x + vx * t, y: at.y + vy * t },
		ballV: { x: vx * f, y: vy * f },
	};
};

// DRIVEN AT: his man with it going at the rim at a drive's pace, he does not
// stay square in front of him - he rides him on the hip, beside him, the
// side he is on. (Real, 17 games: a man with it going at the rim over 6
// ft/s, his nearest man within 4 ft - square in front of him, within 30 deg
// of his way, 7% of the time; beside 48%, behind 27%. Ours: 21% in front,
// 36% beside, 15% behind - walked into.) Beside him this far, middle to
// middle, and this far ahead (feet); from this pace on, all of it from
// that (feet a second); going at the rim within this (cos), all of it
// within that.
const HIP = 2.5;
const HIP_LEAD = 1;
const HIP_PACE: [number, number] = [6, 10];
const HIP_AT: [number, number] = [0.5, 0.8];
// BEATEN: his man with the ball level with him or by him on the way to the
// rim, and going: he turns and runs to get back in front, not slides along
// behind. (Level within this much, feet; going at least this fast, feet a
// second.)
const LEVEL = 0.5;
const GOING = 6;
// Off the ball, how hard he goes about it (0 to 1) - shifting with the ball,
// not bursting from spot to spot; on it, all he has.
const OFF_EFFORT = 0.6;
// Within this (feet) of the man he goes out to, he breaks down: going at it
// faster than this (feet a second) from farther, a closeout.
const CLOSE_FAR = 4.5;
const CLOSE_PACE = 4;
// Moving away from the ball, this far round from it (cosine), he drops -
// a slide; across it, a shuffle.
const DROP = -0.55;
// Down in his stance only when it is on him: up on the man with the ball,
// stepping up into a drive (or one coming within this many feet of him),
// into something of his the play pins him to. Off the ball otherwise, as
// real defenders are, he is up on his feet: walking his spot, eyes on the
// ball, running when it takes running.
const ENGAGE_DRIVE = 12;
// Never nearer anybody than this (feet, middle to middle): a step aside.
const APART = 2;
// (Stepping aside, no quicker than this, feet a second.)
const ASIDE = 8;
// A man in his way, nearer than this (feet): braked for in time - to no
// slower than this (feet a second) coming up on him, a pace he is
// stepped round him at, not jolted.
const HEED = 12;
const HEED_LEAST = 4;
// BACK UP TO HIS OWN PLACE. Farther back among NBA defenders waiting on a man
// up the floor than his own draw has him (see transitionQ), he does not stay
// that far back among them: he gives ground slower than they do till he is
// among them where he belongs, this much of the way there a second. (NBA men in
// the deepest fifth 2 s and more on were at the 12th percentile, and 2 s later at
// the 21st. Kept at the deepest he had been, the middle one of ours went from
// the 53rd to the 42nd over three seconds, and the last two back were 3 ft too
// deep, in on top of the first three.)
const BACK_UP = 0.4;
// (How far on, s, the way his spot is going is read from.)
const SPOT_DT = 0.1;
// Off his spot, he means to make it up over about this long (s).
const CLOSE_S = 0.9;

// HELP. The ball on its way to the rim and nobody in front of it: the man
// best placed to steps up into its way, a stride in front of the man with
// it - and the others near it show, a step toward its way in. (Real help
// comes from wherever it can get there: the big at the rim, the man sunk
// in off a poor shooter - least from the man one pass away, whose man is
// the easy pass.)
// (On his way in from within this far of the rim, feet, at this pace or
// more; or this near it, however fast.)
const DRIVE_FAR = 24;
const DRIVE_PACE = 5;
const DRIVE_NEAR = 12;
// In front of him: ahead of him on his way in by this much or more (feet)
// and within this of his line (feet), a little wider the farther ahead.
const AHEAD_LEAST = 0.5;
const LANE = 3;
const LANE_WIDEN = 0.08;
// Where the help steps up to: this far in front of him (feet), and never
// nearer the rim than this.
const HELP_AHEAD = 4.5;
const HELP_RIM = 3;
// Leaving a man within this of the ball (feet) costs as much as this much
// farther to go (feet): the pass to him is there.
const ONE_PASS = 15;
const ONE_PASS_COST = 8;
// Farther than this (feet, cost) from the spot, he can't help.
export const HELP_REACH = 20;
// Showing: a man of theirs within this of the ball (feet) goes this much
// of the way toward its way in (share), no more than this far (feet).
const SHOW_NEAR = 14;
const SHOW_SHARE = 0.35;
const SHOW_MOST = 3;

const unit = (from: Pt, to: Pt): Pt => {
	const dx = to.x - from.x;
	const dy = to.y - from.y;
	const d = Math.hypot(dx, dy) || 1;
	return { x: dx / d, y: dy / d };
};

// The man with the ball on his way to the rim.
export const driving = (h: Seen, rim: Pt): boolean => {
	const d = Math.hypot(rim.x - h.x, rim.y - h.y);
	if (d <= DRIVE_NEAR) {
		return true;
	}
	if (d > DRIVE_FAR) {
		return false;
	}
	const u = unit(h, rim);
	return h.vx * u.x + h.vy * u.y >= DRIVE_PACE;
};

// Whether a man at `p` is in his way to the rim.
export const inFront = (h: Pt, p: Pt, rim: Pt): boolean => {
	const u = unit(h, rim);
	const along = (p.x - h.x) * u.x + (p.y - h.y) * u.y;
	const off = Math.abs((p.x - h.x) * u.y - (p.y - h.y) * u.x);
	const to = Math.hypot(rim.x - h.x, rim.y - h.y);
	return (
		along > AHEAD_LEAST && along < to + 2 && off < LANE + LANE_WIDEN * along
	);
};

export const helpSpotOf = (h: Pt, rim: Pt): Pt => {
	const u = unit(h, rim);
	const to = Math.hypot(rim.x - h.x, rim.y - h.y);
	const a = Math.max(0, Math.min(HELP_AHEAD, to - HELP_RIM));
	return { x: h.x + u.x * a, y: h.y + u.y * a };
};

// What it costs him to help at `spot` (feet, more or less): from where he
// is, his own man `his` where the ball `h` is.
export const helpCost = (
	me: Pt,
	spot: Pt,
	his: Pt | undefined,
	h: Pt,
): number =>
	Math.hypot(spot.x - me.x, spot.y - me.y) +
	(his && Math.hypot(his.x - h.x, his.y - h.y) < ONE_PASS ? ONE_PASS_COST : 0);

export type Guarding = {
	// Where his man is, as he sees him.
	man: Seen;
	// Whether his man has the ball (as he sees it).
	on: boolean;
	// Where the ball is, as he sees it.
	ball: Pt | undefined;
	// How it is going (ft/s), as he sees it.
	ballV?: Pt;
	rim: Pt;
	threat: Threat;
	// Handing over to the plan by `until` (ms from now): where it has him
	// then (see stepper.ts), all of the way by then - setting off for it
	// `lead` (ms) before.
	handTo?: { at: Pt; v: Pt; until: number; lead: number; commit?: boolean };
	// In the middle of an act of his that leaves him where he is (a hand up
	// at a shot, say): his feet set for it.
	planted?: boolean;
	// The man with the ball on his way to the rim, as he sees him - and,
	// if he is the one stepping up into his way, where to.
	drive?: Seen;
	help?: Pt;
	// How much nearer the rim he is than the nearest of theirs (feet; behind
	// one of them, less than 0), and whether the ball is being pushed up the
	// floor at it, as he sees them (see BACK_PUSH): how hard he gets back.
	ahead?: number;
	pushed?: boolean;
	// How far from the rim he was as the ball changed hands, and how much
	// nearer it than the nearest of theirs: what his run back is told from, all
	// the way (see runBackPace). (Told from where he had got to on it, he eased
	// off as he went, from 85 ft at 16 ft/s and from 50 at 10: NBA men who set
	// off from 85 are at 16 all the way.) Not given: from where he is.
	// (And how fast he was going back to it already, ft/s: KEEPS IT UP, below.)
	set?: { out: number; ahead: number; going?: number };
	// (Off a ball won live, how quick a trip up the floor it is - see Guard.)
	quick?: number;
	// How long since the ball changed hands (s) - by the clock, not as late as
	// he sees the rest: how late NBA men read it is in where they were. (Read
	// late too, each was 2 to 3 ft behind them all the way back.) Up the floor,
	// he waits on his man where they were that long after (see transitionAim).
	// Not given: long since.
	since?: number;
	// Where his man and the ball will have got to `ms` from now, as he reads
	// them coming up the floor: what he gets back to (see THE GLIDE IN).
	soon?: { man: Pt; ball: Pt | undefined; on: boolean; ms: number };
	// Where the other four on defense are.
	mates?: readonly Seen[];
	// On his way back, his place in the half court not taken up yet: clear of
	// those four all the way to it.
	gettingBack?: boolean;
	// Which side of his place he comes back on this trip, and how far among NBA
	// men (see ownSide). Not given: right down the middle of them.
	side?: number;
};

// ROOM BETWEEN THEM, GETTING BACK. Each of the five heads for his own man, and
// knows where the other four are: NBA defenders on their way back were within
// 2 ft of a teammate a sixth as often, 2 to 4 ft half as often, 4 to 6 ft
// three quarters as often as they would have been each on his own way with no
// thought of the rest (81 SportVU games, 2015-16: the same five places, each
// from another trip) - and ours, with none, just as often: the five in a
// bunch up the middle of the floor. ROOM[k]: how much more he would rather be
// a foot farther from one of them, k ft off him (the slope of the log of that
// share); out of ROOM_PLACE, how far (ft, squared) his own place is his to
// move about in - so far over he aims, for each of them, and no farther than
// ROOM_MOST for them all. Off where he and each of them come nearest to one
// another going on as they are, no more than ROOM_AHEAD on (s).
const ROOM = [
	0.5, 0.5, 0.48, 0.34, 0.25, 0.18, 0.13, 0.09, 0.07, 0.05, 0.03, 0,
];
const ROOM_PLACE = 12;
const ROOM_MOST = 9;
const ROOM_AHEAD = 1;
// (After a basket, nobody running at them, they mind it half as much: 2 to 4
// ft off one another 0.7 times as often as with no thought of the rest, 4 to
// 6 ft 0.9 - off a ball won live 0.48 and 0.73.)
const ROOM_WALK = 0.45;
export const roomFrom = (m: Mover, mates: readonly Seen[], share = 1): Pt => {
	let x = 0;
	let y = 0;
	for (const o of mates) {
		const rx = m.x - o.x;
		const ry = m.y - o.y;
		const rvx = m.vx - o.vx;
		const rvy = m.vy - o.vy;
		const A = Math.min(
			ROOM_AHEAD,
			Math.max(0, -(rx * rvx + ry * rvy) / (rvx * rvx + rvy * rvy + 1)),
		);
		const dx = rx + rvx * A;
		const dy = ry + rvy * A;
		const d = Math.hypot(dx, dy);
		if (d >= ROOM.length - 1 || d < 1e-6) {
			continue;
		}
		const k = Math.floor(d);
		const f = ROOM[k]! + (ROOM[k + 1]! - ROOM[k]!) * (d - k);
		x += (f * dx) / d;
		y += (f * dy) / d;
	}
	const place = ROOM_PLACE * share;
	const l = Math.hypot(x, y) * place;
	const k = l > ROOM_MOST ? (place * ROOM_MOST) / l : place;
	return { x: x * k, y: y * k };
};

// HIS OWN LANE BACK. He does not run straight at where he will wait on his
// man: he comes back down the side of the floor he is on, and over to it as he
// goes. How far across the floor NBA defenders were went with where they had
// been as the ball changed hands (1, 2, 3, 4, 5 s on) by 0.82, 0.61, 0.41,
// 0.26 and 0.15 of it, their men's places taken out; ours, each on the
// straight line to his spot, by 0.78, 0.49, 0.24, 0.11 and 0.06 - all five in
// one lane up the middle from the second second on.
// LANE_KEPT: the log of how much of how far off that line he is he still is a
// second on. As far off his spot as he will be when he gets to it he aims, and
// never less than LANE_LEAST (s) on. (`pace`: how fast he goes, ft/s. With it
// 0.82, 0.57, 0.35, 0.20 and 0.13.)
const LANE_KEPT = -0.163;
const LANE_LEAST = 1;
// (The man with the ball his: this near him, ft, he is on him and nothing
// else; this far off, on his way back like the rest.)
const ON_NEAR = [12, 28] as const;
// (How far across the floor he is off the straight line in to that spot.)
const offLane = (m: Pt, spot: Pt, rim: Pt): number => {
	const s = Math.hypot(spot.x - rim.x, spot.y - rim.y);
	const out = Math.hypot(m.x - rim.x, m.y - rim.y);
	return s < 1e-6 ? 0 : m.y - rim.y - (out * (spot.y - rim.y)) / s;
};
export const laneFrom = (m: Pt, spot: Pt, rim: Pt, pace: number): number => {
	const off = offLane(m, spot, rim);
	const T = Math.max(LANE_LEAST, Math.hypot(spot.x - m.x, spot.y - m.y) / pace);
	return off * sameExp(LANE_KEPT * T);
};

// AND HIS OWN SIDE OF IT. Where he and his man and the ball are has him at one
// spot across the floor - the middle of where NBA defenders were, not where
// each of them was: this trip a man comes back on the ball's side of his man,
// the next he cheats over the other way or stays out wide with him. Sent to
// the middle of them every time, our five were 18 to 20 ft from the first to
// the last of them across the floor 3 s after the ball changed hands, where the
// NBA's were 21.5 to 22.5: averages stand closer together than men do. So he
// has his own draw of it for the trip, as he has for how deep (see backOf).
// SIDE_BY: how far off that spot they still were either way (standard
// deviation, ft), so long (s) after the ball changed hands - what is left once
// where he had been then is taken out (81 SportVU games, 8,762 trips).
// (0.7 of what is left: the rest of it comes by itself, from how late he
// reads his man and the men he goes round. All of it, he was 4.5 ft off as the
// ball got within 38 ft of the rim, where NBA men were 3.5; so, 3.7.)
const SIDE_BY: readonly (readonly [number, number])[] = [
	[0, 0],
	[1, 1.4],
	[2, 2.2],
	[3, 2.7],
	[5, 2.1],
	[7, 1.5],
];
// (And of that, how much so far out from the rim, ft: men back in the lane
// stand closer to it, 2.9 ft at 4, 3.4 at 11, than men out past the arc, 4.5
// at 34.)
const SIDE_OUT: readonly (readonly [number, number])[] = [
	[4, 0.7],
	[11, 0.85],
	[24, 1],
	[34, 1.15],
];
// The draw: a bell round 0, a standard deviation of 1 and never past 3 of them.
// (By when the ball changed hands, ms: another one each trip.)
export const ownSide = (pid: number, changed: number): number => {
	const t = Math.round(changed);
	return 2 * (own01(pid, t) + own01(pid, t + 1) + own01(pid, t + 2)) - 3;
};
const sideBy = (g: Guarding, since: number, spot: Pt): number =>
	g.side
		? g.side *
			along(SIDE_BY, since) *
			along(SIDE_OUT, Math.hypot(spot.x - g.rim.x, spot.y - g.rim.y))
		: 0;

// THE GLIDE IN. Getting back, he does not chase the spot he would guard from
// this moment: he makes for the one he will want SOON_MS from now, his man and
// the ball come on that much farther, at the pace that has him there by then.
// So as the play up the floor settles he is already easing up, and he comes
// into his place on one run that fades out. (81 SportVU games: a defender on
// his way back at 15 ft/s was at 13, 11, 9, 7, 5, 4 and 3 over the last second
// or so, and stopped 2.4 times a minute on the way. Ours, on the spot as it
// was, had its pace to the end: his man pulled up, the spot stopped, and he
// ran 2 to 3 ft on past it, stood, and came back out to it - 4.5 stops a
// minute, and the five of them at the same moment.)
export const SOON_MS = 1000;
// (Of how far he is off his line in, how much of it he makes for, so long, s,
// after the ball changed hands. As much as NBA men still were of it a second
// on - twice this - is what the running over there leaves him as well: he was
// still out in the lane he had come from as the ball got there, his man on the
// other side.)
// (UP THE FLOOR FIRST, though, the first second of it: .4 and .34 of it then,
// ours 22-45 ft out as a rebound was had went across toward the middle at 3.2
// ft/s where NBA men went at 1.8, for the same places 4 s on, and .8 ft/s less
// up the floor.)
const SOON_LANE: readonly (readonly [number, number])[] = [
	[0, 0.65],
	[1, 0.62],
	[2, 0.45],
	[3, 0.3],
	[4, 0.23],
	[6, 0.15],
];
// (And how much of the room he wants from the other four he has to aim for:
// with a second to make it in, not a third of one, more of it off a ball won
// live, the five coming back closer together. Each on his own side of his spot,
// two of the five are within 5 ft of each other 19% of the time from 1 to 6 s
// after one, in whole games, NBA 20; after a basket 28%, NBA 28.)
const SOON_ROOM = { live: 1.6, walk: 1 };

// Before he hands over to the plan (ms), he makes for where it has him:
// this long at the least, and as long again as getting there at half his
// top speed takes - no longer than this.
export const HAND_MS = 700;
const HAND_MOST = 2500;
export const handLead = (gap: number, d: Pick<Defender, "body">): number =>
	Math.min(HAND_MOST, HAND_MS + (1000 * gap) / (0.5 * d.body.run));
// How long getting to `to` takes him from the way he is going now (ms):
// what he has going the other way (or across) taken out first, then up to
// a good running pace (this much of his top) at this much of his push - not
// flat out, not his very best start.
const REACH_PACE = 0.8;
const REACH_GO = 0.6;
export const reachMs = (
	m: Mover,
	to: Pt,
	d: Pick<Defender, "body">,
): number => {
	const dx = to.x - m.x;
	const dy = to.y - m.y;
	const gap = Math.hypot(dx, dy);
	if (gap < 1e-6) {
		return 0;
	}
	const b = d.body;
	const along = (m.vx * dx + m.vy * dy) / gap;
	const across = Math.abs(m.vx * dy - m.vy * dx) / gap;
	const A = REACH_GO * b.go;
	const V = REACH_PACE * b.run;
	let t = across / b.side;
	let D = gap;
	let v0 = along;
	if (along < 0) {
		t += -along / b.brake;
		D += (along * along) / (2 * b.brake);
		v0 = 0;
	}
	if (v0 >= V) {
		t += D / v0;
	} else {
		const d1 = (V * V - v0 * v0) / (2 * A);
		t +=
			d1 >= D
				? (Math.sqrt(v0 * v0 + 2 * A * D) - v0) / A
				: (V - v0) / A + (D - d1) / V;
	}
	return 1000 * t;
};
// (Further off it than this, feet, he runs to it; nearer, he slides in.)
const COMMIT_SLIDE = 4;
// Into something of his that pins him, he sets off as long before it as
// getting there takes him (see reachMs), and this long more (ms) - no
// sooner than this.
const COMMIT_SPARE = 700;
export const COMMIT_MOST = 3000;
export const commitLead = (
	m: Mover,
	to: Pt,
	d: Pick<Defender, "body">,
	most = COMMIT_MOST,
): number => Math.min(most, COMMIT_SPARE + reachMs(m, to, d));
// His feet set for an act, no faster than this (feet a second).
const PLANTED = 3;

const smooth01 = (u: number) => {
	const x = u < 0 ? 0 : u > 1 ? 1 : u;
	return x * x * (3 - 2 * x);
};

// Where he guards from this moment, and how fast that spot is going. (`near`:
// see decide.)
const placeNow = (
	m: Mover,
	g: Guarding,
	d: Defender,
	q: number,
	since: number,
	near: number,
): { spot: Pt; toV: Pt } => {
	let spot = guardSpot(g.man, g.rim, g.ball, g.on, g.threat, d, q, since);
	// (How fast that spot is going: not his man's pace - sunk toward the
	// rim off a man cutting in to it, it slows as he gets there. Giving
	// ground in transition, at the same place among them.)
	const ahead = guardSpot(
		{ x: g.man.x + g.man.vx * SPOT_DT, y: g.man.y + g.man.vy * SPOT_DT },
		g.rim,
		g.ball && g.ballV
			? {
					x: g.ball.x + g.ballV.x * SPOT_DT,
					y: g.ball.y + g.ballV.y * SPOT_DT,
				}
			: g.ball,
		g.on,
		g.threat,
		d,
		q + Math.max(0, (d.back ?? MID) - q) * BACK_UP * SPOT_DT,
		since + SPOT_DT,
	);
	let toV: Pt = {
		x: (ahead.x - spot.x) / SPOT_DT,
		y: (ahead.y - spot.y) / SPOT_DT,
	};
	// (His man still up the floor, he does not go out to meet him.)
	const rx = spot.x - g.rim.x;
	const ry = spot.y - g.rim.y;
	const out2 = rx * rx + ry * ry;
	const outward = toV.x * rx + toV.y * ry;
	if (
		outward > 0 &&
		Math.hypot(g.man.x - g.rim.x, g.man.y - g.rim.y) > TRANS_FROM
	) {
		const k = outward / Math.max(1e-6, out2);
		toV = { x: toV.x - k * rx, y: toV.y - k * ry };
	}
	if (g.help) {
		// Stepping up into the way of the ball, going with it.
		spot = g.help;
		toV = g.drive
			? { x: g.drive.vx * 0.5, y: g.drive.vy * 0.5 }
			: { x: 0, y: 0 };
	} else if (g.drive && !g.on) {
		// Near it, showing: a step toward its way in.
		const h = g.drive;
		const near = Math.hypot(h.x - spot.x, h.y - spot.y);
		if (near < SHOW_NEAR) {
			const u = unit(h, g.rim);
			const along = Math.max(0, (spot.x - h.x) * u.x + (spot.y - h.y) * u.y);
			const L = { x: h.x + u.x * along, y: h.y + u.y * along };
			const k = Math.min(
				SHOW_MOST / Math.max(1e-6, Math.hypot(L.x - spot.x, L.y - spot.y)),
				SHOW_SHARE * (1 - near / SHOW_NEAR),
			);
			spot = {
				x: spot.x + (L.x - spot.x) * Math.min(1, k),
				y: spot.y + (L.y - spot.y) * Math.min(1, k),
			};
		}
	}
	if (g.on && !g.help) {
		// Driven at: on his hip, not square in front of him.
		const pace = Math.hypot(g.man.vx, g.man.vy);
		const rl = Math.hypot(g.rim.x - g.man.x, g.rim.y - g.man.y);
		if (pace > HIP_PACE[0] && rl > 1e-6) {
			const hx = g.man.vx / pace;
			const hy = g.man.vy / pace;
			const at = ((g.rim.x - g.man.x) * hx + (g.rim.y - g.man.y) * hy) / rl;
			// (Not bringing it up the floor, still a long way out: he waits on
			// him back where real men did - see transitionAim.)
			const k =
				smooth01((pace - HIP_PACE[0]) / (HIP_PACE[1] - HIP_PACE[0])) *
				smooth01((at - HIP_AT[0]) / (HIP_AT[1] - HIP_AT[0])) *
				(1 - transShare(rl));
			if (k > 0) {
				const side = (m.x - g.man.x) * -hy + (m.y - g.man.y) * hx >= 0 ? 1 : -1;
				const hip = {
					x: g.man.x + hx * HIP_LEAD - hy * side * HIP,
					y: g.man.y + hy * HIP_LEAD + hx * side * HIP,
				};
				spot = {
					x: spot.x + (hip.x - spot.x) * k,
					y: spot.y + (hip.y - spot.y) * k,
				};
				toV = {
					x: toV.x + (g.man.vx - toV.x) * k,
					y: toV.y + (g.man.vy - toV.y) * k,
				};
			}
		}
	}
	// (His man still up the floor: down his own lane, and clear of the other
	// four. On the man with the ball too, till he is near him. Getting back,
	// clear of them all the way to his place: let go of as his man came in,
	// two of the five were on one spot as the ball got there twice as often as
	// on their way.)
	const back = transShare(Math.hypot(g.man.x - g.rim.x, g.man.y - g.rim.y));
	const own = back * near;
	const clear = g.gettingBack ? near : own;
	if (g.mates && clear > 0 && !g.help) {
		const L = laneFrom(m, spot, g.rim, Math.max(8, Math.hypot(m.vx, m.vy)));
		spot = { x: spot.x, y: spot.y + (L + sideBy(g, since, spot)) * own };
		const R = roomFrom(m, g.mates, g.quick === undefined ? ROOM_WALK : 1);
		spot = inside({ x: spot.x + R.x * clear, y: spot.y + R.y * clear });
	}
	return { spot, toV };
};

// Where he will want to be `soon.ms` from now, down his lane and clear of the
// other four as in placeNow: see THE GLIDE IN.
// HE RUNS ON: on his way back as the ball changed hands, he goes on at that
// pace, however well he stands among the rest already - to so far out from the
// rim (ft), so much of it from there. (81 SportVU games of 2015-16, men 28-46
// ft up the floor going back at 10-13 ft/s as a rebound was had: 11.7 ft/s .2 s
// on, 11.9, 11.8, 11.2, 10.4 and 9.3 each .4 s after. Ours, by where the rest
// of them waited, eased off at once: 11.1, 10.5, 10.2, 9.7, 8.8, 8.2.)
const KEEPS_UP: readonly (readonly [number, number])[] = [
	[25, 0],
	[34, 0.6],
	[40, 0.75],
	[46, 0.88],
	[54, 1],
	[64, 1.05],
];
// (And so long after, s: a run is over by then.)
const KEEPS_FOR: readonly (readonly [number, number])[] = [
	[2, 1],
	[3, 0],
];
const placeSoon = (
	m: Mover,
	g: Guarding,
	soon: NonNullable<Guarding["soon"]>,
	d: Defender,
	q: number,
	since: number,
): Pt => {
	const s = soon.ms / 1000;
	let S = guardSpot(
		soon.man,
		g.rim,
		soon.ball,
		soon.on,
		g.threat,
		d,
		q + Math.max(0, (d.back ?? MID) - q) * BACK_UP * s,
		since + s,
	);
	// (Nor out to meet a man still up the floor: as deep as he is now, as far
	// over to the side as it is.)
	const sx = S.x - g.rim.x;
	const sy = S.y - g.rim.y;
	const so = Math.hypot(sx, sy);
	const mo = Math.hypot(m.x - g.rim.x, m.y - g.rim.y);
	const up = transShare(Math.hypot(soon.man.x - g.rim.x, soon.man.y - g.rim.y));
	// (Running back as the ball changed hands, he is as much nearer it by then
	// as his run takes him: see KEEPS_UP.)
	const most =
		mo -
		(g.set?.going ?? 0) * along(KEEPS_UP, mo) * along(KEEPS_FOR, since) * s;
	if (so > most && up > 0) {
		const y = Math.max(-0.9 * most, Math.min(0.9 * most, sy));
		const x = Math.sign(sx) * Math.sqrt(most * most - y * y);
		S = {
			x: g.rim.x + sx + (x - sx) * up,
			y: g.rim.y + sy + (y - sy) * up,
		};
	}
	if (g.mates) {
		const L =
			offLane(m, S, g.rim) * along(SOON_LANE, since) * up +
			sideBy(g, since + s, S);
		const R =
			g.quick === undefined
				? roomFrom(m, g.mates, ROOM_WALK * SOON_ROOM.walk)
				: roomFrom(m, g.mates, SOON_ROOM.live);
		S = inside({ x: S.x + R.x, y: S.y + L + R.y });
	}
	return S;
};

// His goal this step, and how he goes about it.
export const decide = (
	m: Mover,
	g: Guarding,
	d: Defender,
): { goal: Goal; anim: AnimName } => {
	// (His place among NBA men waiting on a man up the floor: back further
	// than his own draw already, where he is - see transitionQ.)
	const since = g.since ?? Infinity;
	const q = transitionQ(
		g.man,
		g.ball ?? g.man,
		g.rim,
		g.on || !g.ball,
		d.back ?? MID,
		since,
		m,
	);
	// (Up near the man with it, 0: he goes as that man goes.)
	const near = g.on
		? smooth01(
				(Math.hypot(g.man.x - m.x, g.man.y - m.y) - ON_NEAR[0]) /
					(ON_NEAR[1] - ON_NEAR[0]),
			)
		: 1;
	let spot: Pt;
	let toV: Pt;
	// (On his glide in, how far off it he is is how fast he goes.)
	let glide: number | undefined;
	if (g.soon && near === 1 && !g.help && !g.drive && !g.handTo && !g.planted) {
		spot = placeSoon(m, g, g.soon, d, q, since);
		toV = { x: 0, y: 0 };
		glide = Math.hypot(spot.x - m.x, spot.y - m.y) / (g.soon.ms / 1000);
	} else {
		({ spot, toV } = placeNow(m, g, d, q, since, near));
	}
	let to = spot;
	// Beaten on the ball: get back in front of him, between him and the rim.
	let beaten = false;
	if (g.on) {
		const rx = g.rim.x - m.x;
		const ry = g.rim.y - m.y;
		const rl = Math.hypot(rx, ry);
		const past =
			rl > 1e-6
				? ((g.man.x - m.x) * rx + (g.man.y - m.y) * ry) / rl
				: -Infinity;
		const pace = Math.hypot(g.man.vx, g.man.vy);
		beaten = past > -LEVEL && pace > GOING;
	}
	if (g.handTo?.commit) {
		// Something of his coming that pins him: straight there.
		to = g.handTo.at;
		toV = g.handTo.v;
	} else if (g.handTo) {
		const u = smooth01(1 - g.handTo.until / g.handTo.lead);
		to = {
			x: to.x + (g.handTo.at.x - to.x) * u,
			y: to.y + (g.handTo.at.y - to.y) * u,
		};
		toV = {
			x: toV.x + (g.handTo.v.x - toV.x) * u,
			y: toV.y + (g.handTo.v.y - toV.y) * u,
		};
	}
	const ball = g.ball ?? g.man;
	const face = Math.atan2(ball.y - m.y, ball.x - m.x);
	// How fast getting there asks him to go (closing the gap over about
	// CLOSE_S): past his slide, he runs.
	const gap = Math.hypot(to.x - m.x, to.y - m.y);
	const need = glide ?? Math.hypot(toV.x, toV.y) + gap / CLOSE_S;
	const run =
		beaten ||
		need > d.slide + 1 ||
		(g.handTo?.commit === true && gap > COMMIT_SLIDE);
	const effort = run || g.on || g.help || g.handTo?.commit ? 1 : OFF_EFFORT;
	// Getting back, his man still up the floor: no faster than NBA men got
	// back at (see runBackPace) - as far as he has to go, as far ahead of all
	// of theirs as he is, harder with the ball pushed at him - however far
	// off his spot is. (Closing the gap to it over CLOSE_S had him flat out
	// the whole way back: NBA defenders 50-65, 65-80 and 80 ft and more out
	// as it changed hands, not pushed at, got back at a median 9.3, 12.8 and
	// 14.1 ft/s; ours at 11.7, 15.0 and 16.6 - off a missed free throw the
	// men up top at 12, to the NBA's 6.)
	const out = Math.hypot(m.x - g.rim.x, m.y - g.rim.y);
	const back = transShare(Math.hypot(g.man.x - g.rim.x, g.man.y - g.rim.y));
	const w = g.ahead === undefined || beaten || g.handTo?.commit ? 0 : back;
	// HE KEEPS IT UP: gone from the glass before it was had, he goes on as fast
	// as he was going by then. NBA men on their way at 9 ft/s and more, 40-60 ft
	// out, were as fast the next two seconds; ours, each on his own draw of the
	// pace alone, eased off by 2 to 3.
	// (That up the floor: over to his man as he goes, he covers more ground.)
	const pace =
		w > 0 && out > Math.hypot(to.x - g.rim.x, to.y - g.rim.y)
			? upPace(
					m,
					to,
					Math.max(
						g.set?.going ?? 0,
						g.quick === undefined
							? runBackPace(
									1 - (d.back ?? MID),
									g.pushed === true,
									g.set?.out ?? out,
									g.set?.ahead ?? g.ahead!,
								)
							: getBackPace(g.set?.out ?? out, g.quick, 1 - (d.back ?? MID)),
					),
				)
			: undefined;
	const goal: Goal = g.planted
		? { to, toV, effort: 1, face, most: PLANTED }
		: run
			? pace === undefined
				? { to, toV, effort }
				: asked(to, toV, pace + (d.body.run - pace) * (1 - w), d.body)
			: { to, toV, effort, face, most: d.slide };
	if (glide !== undefined && !beaten) {
		goal.most = Math.min(goal.most ?? Infinity, glide);
	}
	// What it looks like.
	const v = Math.hypot(m.vx, m.vy);
	const engaged =
		g.on ||
		g.help !== undefined ||
		g.planted === true ||
		g.handTo?.commit === true ||
		(g.drive !== undefined &&
			Math.hypot(g.drive.x - m.x, g.drive.y - m.y) < ENGAGE_DRIVE);
	let anim: AnimName;
	if (run && v > d.slide - 0.5) {
		anim = "run";
	} else if (!engaged) {
		anim = "walk";
	} else if (g.on && gap > CLOSE_FAR && v > CLOSE_PACE && !beaten) {
		const tx = g.man.x - m.x;
		const ty = g.man.y - m.y;
		const tl = Math.hypot(tx, ty);
		anim =
			tl > 1e-6 && (m.vx * tx + m.vy * ty) / (tl * v) > 0.5
				? "closeout"
				: "shuffle";
	} else {
		const bx = ball.x - m.x;
		const by = ball.y - m.y;
		const bl = Math.hypot(bx, by);
		anim =
			v > 1 && bl > 1e-6 && (m.vx * bx + m.vy * by) / (v * bl) < DROP
				? "slide"
				: v > 1
					? "shuffle"
					: "slide";
	}
	return { goal, anim };
};

// (Up to the pace he gets back at as hard as that pace asks, not as hard as he
// can go: NBA men take 1.3 s from all but stood to 11 ft/s, one in four under
// .9.)
const asked = (to: Pt, toV: Pt, most: number, body: Body): Goal => ({
	to,
	toV,
	effort: effortFor(most, body),
	most,
});

// (Going round a man in his way: wide of him by this much, feet, middle to
// middle - looking this far ahead, feet; a man on the move, where he will
// be by the time he gets there, looking no further on than this, s.)
const ROUND = 2.6;
const ROUND_LOOK = 8;
const ROUND_AHEAD = 0.6;
// (Anybody else on the floor, as he sees him: where, and how fast going.)
export type Other = Pt & { vx?: number; vy?: number };

// Where he heads for on his way to `to`: round the nearest man in the way
// - where that man will be, if he is on the move - on the side he is on
// already, not into him.
export const roundOf = (
	m: Pick<Mover, "x" | "y" | "vx" | "vy">,
	to: Pt,
	others: readonly Other[],
): Pt => {
	const dx = to.x - m.x;
	const dy = to.y - m.y;
	const d = Math.hypot(dx, dy);
	if (d < 1e-6) {
		return to;
	}
	const ux = dx / d;
	const uy = dy / d;
	const pace = Math.max(STROLL_ON, m.vx * ux + m.vy * uy);
	// (The nearest in the way: how far along, to which side, where he will
	// be - as numbers, nothing made for each man looked at.)
	let found = false;
	let bestAlong = 0;
	let bestSide = 0;
	let bestX = 0;
	let bestY = 0;
	for (const p of others) {
		const now = (p.x - m.x) * ux + (p.y - m.y) * uy;
		const ahead = Math.min(ROUND_AHEAD, Math.max(0, now) / pace);
		const ox = p.x + (p.vx ?? 0) * ahead;
		const oy = p.y + (p.vy ?? 0) * ahead;
		const along = (ox - m.x) * ux + (oy - m.y) * uy;
		if (along <= 0 || along >= Math.min(d, ROUND_LOOK)) {
			continue;
		}
		const side = (ox - m.x) * -uy + (oy - m.y) * ux;
		if (Math.abs(side) < ROUND - 0.2 && (!found || along < bestAlong)) {
			found = true;
			bestAlong = along;
			bestSide = side;
			bestX = ox;
			bestY = oy;
		}
	}
	if (!found) {
		return to;
	}
	// (Past him on the side of him he is already: the man to his left goes
	// by on his right - right behind him, the way he is drifting.)
	const drift = m.vx * -uy + m.vy * ux;
	const s =
		Math.abs(bestSide) < 0.6 && Math.abs(drift) > 0.3
			? drift >= 0
				? 1
				: -1
			: bestSide >= 0
				? -1
				: 1;
	return {
		x: bestX + -uy * s * ROUND,
		y: bestY + ux * s * ROUND,
	};
};
// (The least pace, feet a second, he is reckoned to come up on a man at.)
const STROLL_ON = 4;
// (A man coming at him faster than this, feet a second, he gets out of the
// way of - aside, not backed up the way that man is going.)
const GIVE_PACE = 6;

// A man on the move coming through where he is within this long (s):
// he steps out of his way - across it, as far as going round him takes.
const GIVE_AHEAD = 0.5;
const giveWay = (m: Mover, goal: Goal, others: readonly Other[]): Goal => {
	let worst:
		| { tc: number; cx: number; cy: number; dc: number; wx: number; wy: number }
		| undefined;
	for (const o of others) {
		const ovx = o.vx ?? 0;
		const ovy = o.vy ?? 0;
		if (Math.hypot(ovx, ovy) <= GIVE_PACE) {
			continue;
		}
		const rx = m.x - o.x;
		const ry = m.y - o.y;
		const wx = m.vx - ovx;
		const wy = m.vy - ovy;
		const w2 = wx * wx + wy * wy;
		if (w2 < 1e-6) {
			continue;
		}
		const tc = -(rx * wx + ry * wy) / w2;
		if (tc <= 0 || tc > GIVE_AHEAD) {
			continue;
		}
		const cx = rx + wx * tc;
		const cy = ry + wy * tc;
		const dc = Math.hypot(cx, cy);
		if (dc < ROUND && (!worst || tc < worst.tc)) {
			worst = { tc, cx, cy, dc, wx, wy };
		}
	}
	if (!worst) {
		return goal;
	}
	const wl = Math.hypot(worst.wx, worst.wy);
	const px = -worst.wy / wl;
	const py = worst.wx / wl;
	const on = worst.cx * px + worst.cy * py;
	const s = Math.abs(on) > 0.1 ? Math.sign(on) : 1;
	const by = ROUND - worst.dc;
	return {
		...goal,
		to: { x: goal.to.x + px * s * by, y: goal.to.y + py * s * by },
		effort: 1,
	};
};

// One step for him, kept off everybody else on the floor.
export const moveOn = (
	m: Mover,
	want: Goal,
	d: Pick<Defender, "body">,
	others: readonly Other[],
	// (Coming in on a spot the play pins him to: on it, as the play has
	// everybody else round it.)
	keep = false,
): Mover => {
	if (keep) {
		return step(m, want, d.body, STEP_S);
	}
	const goal = giveWay(m, want, others);
	const way = roundOf(m, goal.to, others);
	const g: Goal =
		way === goal.to
			? goal
			: {
					...goal,
					to: way,
					toV: undefined,
					// (Going by at the pace he means to go, not stopping there.)
					arrive: Math.min(goal.most ?? Infinity, d.body.run),
				};
	let n = step(m, g, d.body, STEP_S);
	// (Coming up on a man faster than he could still pull up from before he
	// is on him - his own man ahead of him, say: slowed for him as he
	// comes, no harder than he brakes, not stopped dead on him.)
	for (const o of others) {
		const dx = o.x - n.x;
		const dy = o.y - n.y;
		const r = Math.hypot(dx, dy);
		if (r >= HEED || r < 1e-6) {
			continue;
		}
		const ux = dx / r;
		const uy = dy / r;
		// (His own going at him, less the man's going on away from him: a man
		// coming at him is not his to brake for - that one gets out of his
		// way, see giveWay - and he is never backed off.)
		const away = Math.max(0, (o.vx ?? 0) * ux + (o.vy ?? 0) * uy);
		const at = n.vx * ux + n.vy * uy - away;
		const may = Math.max(
			HEED_LEAST,
			Math.sqrt(2 * d.body.brake * Math.max(0, r - APART)),
		);
		if (at <= may) {
			continue;
		}
		const was = m.vx * ux + m.vy * uy - away;
		const cut = at - Math.max(may, was - d.body.brake * STEP_S);
		if (cut > 0) {
			// (Where the step has him, and how hard he pushes, as well.)
			const cx = cut * ux;
			const cy = cut * uy;
			n = {
				...n,
				x: n.x - (cx / 2) * STEP_S,
				y: n.y - (cy / 2) * STEP_S,
				vx: n.vx - cx,
				vy: n.vy - cy,
				ax: n.ax - cx / STEP_S,
				ay: n.ay - cy / STEP_S,
			};
		}
	}
	for (const o of others) {
		const dx = n.x - o.x;
		const dy = n.y - o.y;
		const r = Math.hypot(dx, dy);
		if (r >= APART) {
			continue;
		}
		let ux = r > 1e-6 ? dx / r : 1;
		let uy = r > 1e-6 ? dy / r : 0;
		// (A man coming through: aside, out of his way.)
		const ov = Math.hypot(o.vx ?? 0, o.vy ?? 0);
		if (ov > GIVE_PACE) {
			const ox = o.vx! / ov;
			const oy = o.vy! / ov;
			if (ux * ox + uy * oy > 0) {
				const across = -ux * oy + uy * ox;
				const s =
					Math.abs(across) > 0.15
						? Math.sign(across)
						: Math.sign(-n.vx * oy + n.vy * ox) || 1;
				const px = -oy * s + ux * 0.3;
				const py = ox * s + uy * 0.3;
				const pl = Math.hypot(px, py);
				ux = px / pl;
				uy = py / pl;
			}
		}
		// (Out toward a step off him - a step aside, not put there - and no
		// longer going into him. Off him no quicker than he gets going, from
		// however quick he was going off him already, and both reckoned from
		// how quick the man goes on away from him: a man on his way ahead
		// of him kept up with, not stopped dead behind.)
		const away = Math.min(0, (o.vx ?? 0) * ux + (o.vy ?? 0) * uy);
		const off = Math.max(0, m.vx * ux + m.vy * uy - away);
		const by = Math.min(
			APART - r,
			Math.min(ASIDE, off + d.body.go * STEP_S) * STEP_S,
		);
		const short = away + by / STEP_S - (n.vx * ux + n.vy * uy);
		n = {
			...n,
			x: n.x + ux * by,
			y: n.y + uy * by,
			vx: short > 0 ? n.vx + short * ux : n.vx,
			vy: short > 0 ? n.vy + short * uy : n.vy,
		};
	}
	return n;
};
