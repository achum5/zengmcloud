// THE FIGHT FOR IT: a miss is not always one man's as it comes down. A hand
// gets to it, up among the rest of them, and it is knocked loose again - up
// off his fingertips, out to a man of his, back to himself - and it is
// somebody's only after that.
//
// NBA tracking (SportVU 2015-16, 25 a second, 21 games, 986 misses the clock
// ran on): 15% of them had a hand on them and were in the air again, on
// gravity alone, after it - one man within 5 ft of it 10%, three 17%, five
// 37%. Off the hand of a man of the side that got it 65% (his own, bobbled,
// 25%), the other side's 35%; 0.6 s till it was somebody's at the median, a
// third of those over a second loose down on the floor first; and up half a
// foot or more off the hand on 9% of misses. Ours, knocked out to him only
// when no way off the rim got it to him: 9% of missed jumpers (NBA 14%), and
// never out of his own hands and back.
//
// Which misses are fought for, by whose hand and for how long is drawn here,
// as NBA ones were - the director leaves the time for it, as far as the
// game's clock lets it (see Director.foughtOver), and who really is under it
// then is board.ts's (see tipFor). The man the game gives the rebound to
// gets it either way.

import { COURT_H, COURT_W, type Pt } from "./geometry.ts";
import { releaseAt, stoodHeights } from "./poses.ts";
import { between } from "./learned/offRoom.ts";
import { hash01 } from "./hash01.ts";
import { sameEverywhere } from "./sameMath.ts";

type Pt3 = { x: number; y: number; z: number };

const FALL = 32.2;
const BALL_LOW = 0.39;

// The farther from the rim he is as it gets there, the likelier it is a hand
// that sends it on out to him: by that (ft), the other side's and the
// shooter's own (SportVU 2015-16, 81 games, 4,397 misses from 10 ft and out:
// 11% and 12% with him in under it, 48% and 65% with him 22 ft out, 27 and 35
// in all). (An eighth more than that here: so many have nobody near enough
// under them, or no time left, and come down as they would have. More still
// drawn gets no more of them.)
// Where he will be the director cannot say - the floor's men are worked out
// after it (learned/), told how long it was till he had it (creepIn,
// floor/inGame.ts) - so that is drawn too, as NBA ones were (HIS, ft: the
// 0th, 10th, 25th, 50th, 75th, 90th of a hundred, and the most of it).
const HIS = [
	[1, 3.8, 5.4, 7.2, 9.6, 12.7, 26],
	[1, 3.2, 4.9, 8.4, 13, 21.4, 32],
];
const FOUGHT_HIS = [3, 5, 7, 9, 12, 16, 22];
const FOUGHT = [
	[0.13, 0.21, 0.3, 0.35, 0.41, 0.47, 0.54],
	[0.14, 0.22, 0.32, 0.38, 0.43, 0.58, 0.7],
];
// Two hands on it before his: of those up for grabs this long (s), this many.
const TWICE_LEAST = 0.55;
const TWICE = 0.5;
// Whose hand: the man's who gets it, a mate's of his, one of theirs - and
// how long after it he has it (s): each row the 0th, 10th, 25th, 50th, 75th,
// 90th of a hundred, and the most of it.
export type Hand = "self" | "mate" | "other";
const WHOSE: [Hand, number][] = [
	["self", 0.25],
	["mate", 0.4],
	["other", 0.35],
];
const SHARES = [0, 0.1, 0.25, 0.5, 0.75, 0.9, 1];
const LASTS: Record<Hand, readonly number[]> = {
	self: [0.2, 0.22, 0.28, 0.38, 0.48, 0.8, 1],
	mate: [0.26, 0.32, 0.42, 0.6, 1, 1.3, 1.5],
	other: [0.26, 0.34, 0.44, 0.7, 1, 1.4, 1.6],
};
export const LEG_LEAST = 0.2;
// Farther out it takes longer to get to him, down on the floor first more
// often than not: that many ft out, 1.5 s at the median to one of the
// shooter's own and 1.3 to one of theirs (127 of them), whoever's hand it was,
// and as they were inside of 12 ft. (Up off the floor the once and past his
// hands, it is on the floor again: none longer than this.) And not out of his
// own hands, that far from where it comes down.
const LASTS_HIS = [12, 22];
const LASTS_FAR = [0.5, 0.7, 1.05, 1.4, 1.7, 1.85, 1.9];
const SELF_FAR = 14;
// How it goes off a hand (ft/s): up, and across the floor. The same rows of
// a hundred, NBA hands it was in the air off for 0.24 s or more.
export type Tap = { up: number; across: number };
const UP: Record<"self" | "off", readonly number[]> = {
	self: [-2, 1, 3.5, 5.5, 8, 11, 13],
	off: [-9, -7, -2, 2.5, 9, 11.5, 13],
};
const ACROSS: Record<"self" | "off", readonly number[]> = {
	self: [0.5, 1.6, 3.8, 5.7, 9.8, 12.4, 14],
	off: [2, 3.8, 6.3, 10.5, 16, 19, 20.3],
};

const rowAt = (row: readonly number[], v: number): number => {
	let k = 1;
	while (k < SHARES.length - 1 && v > SHARES[k]!) {
		k++;
	}
	const f = (v - SHARES[k - 1]!) / (SHARES[k]! - SHARES[k - 1]!);
	return row[k - 1]! + (row[k]! - row[k - 1]!) * f;
};

const hisAt = (r: number, t: number, own: boolean): number =>
	rowAt(HIS[own ? 1 : 0]!, hash01(r * 89 + 23, Math.round(t)));

const whoseAt = (v: number): Hand => {
	let w = v;
	for (const [k, share] of WHOSE) {
		if (w < share) {
			return k;
		}
		w -= share;
	}
	return "other";
};

// Off whose hand, the nth on it, at t (ms).
export const tapOf = (r: number, t: number, whose: Hand, n = 0): Tap => {
	const k = whose === "self" ? "self" : "off";
	const at = Math.round(t) + n * 977;
	return {
		up: rowAt(UP[k], hash01(r * 71 + 5, at)),
		across: rowAt(ACROSS[k], hash01(r * 83 + 17, at)),
	};
};
// (One nobody drew: as they went at the median.)
export const TAP: Tap = { up: 2.5, across: 9 };

export type Fight = {
	whose: Hand;
	// From the first hand on it till he has it (s).
	lasts: number;
};

// Is the miss let go at t (ms), to r, his own side's or not, fought for, and
// how.
export const fightOver = (
	r: number,
	t: number,
	own: boolean,
	// (How far from the rim he is as it gets there.)
	his = hisAt(r, t, own),
): Fight | undefined => {
	const at = Math.round(t);
	const row = FOUGHT[own ? 1 : 0]!;
	const [k, w] = between(FOUGHT_HIS, his);
	const share = row[k]! + (row[k + 1]! - row[k]!) * w;
	if (hash01(r * 29 + 13, at) >= share) {
		return undefined;
	}
	const drawn = whoseAt(hash01(r * 41 + 7, at));
	const whose = drawn === "self" && his > SELF_FAR ? "mate" : drawn;
	const [, far] = between(LASTS_HIS, his);
	const v = hash01(r * 53 + 19, at);
	return {
		whose,
		lasts: rowAt(LASTS[whose], v) * (1 - far) + rowAt(LASTS_FAR, v) * far,
	};
};

// One the director left the time for (`lasts` ms, till he has it at `top`),
// as the floor has it: whose hand first, how many of them, and how it goes
// off each.
export type Fought = {
	whose: Hand;
	lasts: number;
	taps: readonly Tap[];
};
export const foughtAs = (r: number, top: number, lasts: number): Fought => {
	const at = Math.round(top);
	let whose = whoseAt(hash01(r * 59 + 11, at));
	if (whose === "self" && lasts > SELF_MOST * 1000) {
		whose = "mate";
	}
	const twice =
		whose !== "self" &&
		lasts >= TWICE_LEAST * 1000 &&
		hash01(r * 67 + 31, at) < TWICE;
	return {
		whose,
		lasts: lasts / 1000,
		taps: (twice ? [0, 1] : [0]).map((n) => tapOf(r, top, whose, n)),
	};
};

// OFF A HAND AND TO THE NEXT. A ball knocked loose at `at`, s seconds before
// a man has it: how high he takes it - up for it again, over his head, at
// his chest, or off the floor on the hop - and how it goes to him there: of
// the ways there are, the one nearest how the hand sent it (`tap`).
export type Taking = "board" | "catchHigh" | "catch" | "snatch";
const VZ = [-9, 13] as const;
const UP_OFF = 2;
const ACROSS_OFF = 9;
export const ACROSS_MOST = 20.3;
// (He goes this far for it at his ease, ft/s, and this much faster is as
// costly as a kick NBA hands seldom give it.)
const GOES = 6.5;
const GOES_OFF = 3;
// IT GOES TO HIM, NOT HE TO IT. It is his because a hand sent it his way: the
// farther out he is, the harder it came - 3.7 ft/s of ground at the median to
// a man of the shooter's side inside 8 ft, 7.6 to one 12-18 ft out, 13.5 to
// one farther (251 of them, SportVU 2015-16, 81 games) - and he comes in for
// it 0 to 2 ft at the median from any of those. (With every hand knocking it
// alike, ours ran in 9 ft from out there.) The softer the hand, the more of
// this he comes (ft).
const COMES = 4;
// The time it takes him at the least (s): up off the floor for it (with the
// rest of them, a beat behind), or only his hands up to it. And how high he
// goes (ft).
const WAYS: { how: Taking; least: number; peaks: readonly number[] }[] = [
	{ how: "board", least: 0.3, peaks: [0.25, 0.5, 0.8, 1.2, 1.7] },
	{ how: "catchHigh", least: LEG_LEAST, peaks: [0] },
	{ how: "catch", least: 0.3, peaks: [0] },
];
// (And each foot he goes up for it as costly as this: no higher than he has to.)
const UP_COST = 0.8;
// (Off the floor as fast as this of how it came down, as board.ts has it.)
export const FLOOR_UP = 0.7;
export const FLOOR_ON = 0.75;
const DOWN_AT = [-6, -4, -2, -0.5, 1, 2.5, 4, 5.5, 7, 8.5, 10, 11.5] as const;
const IN = 1;

// His hands doing each (see poses.ts), over his feet and out in front of him.
const handsMemo = new Map<Taking, { u: number; f: number }>();
export const handsFor = (how: Taking): { u: number; f: number } => {
	let v = handsMemo.get(how);
	if (!v) {
		v = releaseAt(how, how === "catch" || how === "catchHigh" ? 0.3 : 0.36);
		handsMemo.set(how, v);
	}
	return v;
};

// OUT OF THE AIR ON HIS FEET. Coming down past where he goes up for it, it is
// his where he stands, over his head or at his chest, the ball this near his
// hands as they are for it (ft, under them and over them). NBA men out from the
// rim take most of theirs so (SportVU 2015-16, 81 games, misses from 10 ft and
// out: his side's, 12-18 ft from the rim as it gets there, 6.8 ft up at the
// median, 5-8 ft 9.7; the other side's, 40 games, 6.5 and 6.0). With nothing
// between the top of a jump and the floor, ours a foot too late to go up for it
// let it bounce, 44% of the other side's, NBA's 24.
//
// From his chest's up to the lowest he goes up off his feet for one, and nothing
// between them - by his own hands, not by feet off the floor: written in feet,
// they were a shorter-armed man's, and a real one had half a foot of air over his
// head he could neither stand under nor jump for.
const CHEST_UNDER = 0.7;
const HEAD_UNDER = 0.85;
const UP_OVER = 0.25;
const stands = sameEverywhere(() => {
	const over = handsFor("catchHigh").u - HEAD_UNDER;
	return [
		{
			how: "catch" as Taking,
			low: handsFor("catch").u - CHEST_UNDER,
			high: over,
		},
		{
			how: "catchHigh" as Taking,
			low: over,
			high: handsFor("board").u + UP_OVER,
		},
	];
});
export const STAND_LOW = stands[0]!.low;
export const standing = (z: number): Taking | undefined =>
	stands.find((s) => z >= s.low && z < s.high)?.how;

// HOW FAR HE LETS IT COME DOWN. In by the rim he goes up and gets it before
// anybody else does; the farther out he is, the more often it is let come to
// him, down to his chest or up off the floor. By how far from the rim he is as
// it gets there (ft), the share he takes off a bounce, under 5.9 ft and under
// 8.4: 3,824 boards of either side, which do not differ (SportVU 2015-16, 81
// games, misses from 10 ft and out).
const LET_FAR = [3.8, 6.5, 9.5, 14, 22];
const LET_HOP = [0.02, 0.05, 0.1, 0.23, 0.49];
const LET_LOW = [0.06, 0.15, 0.24, 0.44, 0.76];
const LET_HIGH = [0.16, 0.29, 0.41, 0.64, 0.93];
// (Those 5.9 ft, and the lowest of them off the floor, under where the hands of a
// man as tall as they are get to for one stood on the floor: 7.5 ft.)
const LOW_UNDER = 1.55;
const HOP_UNDER = 2.4;
// WHERE HE MEETS IT, the same shares of them: up off the floor (undefined), at his
// chest, over his head, or up for it off his feet, as high as he goes for one (`up`,
// ft) - how high the ball is, over where his own hands get to from the floor (`own`).
export const meetsAt = (
	his: number,
	u: number,
	own: number,
	up: number,
): number | undefined => {
	const [i, w] = between(LET_FAR, his);
	const at = (v: readonly number[]) =>
		v[i]! + (v[Math.min(i + 1, v.length - 1)]! - v[i]!) * w;
	const [hop, low, high] = [at(LET_HOP), at(LET_LOW), at(LET_HIGH)];
	const on = (a: number, b: number, from: number, to: number) =>
		from + ((to - from) * (u - a)) / Math.max(1e-6, b - a);
	return u < hop
		? undefined
		: u < low
			? on(hop, low, own - HOP_UNDER, own - LOW_UNDER)
			: u < high
				? on(low, high, own - LOW_UNDER, own)
				: own + up;
};

export type Loose = {
	how: Taking;
	// Where he is as he takes it, the ball then, and how high he goes.
	spot: Pt;
	C: Pt3;
	peak: number;
	// Down on the floor first: where, and how long after the hand (s).
	hop?: { F: Pt3; s: number };
	cost: number;
};

// NOT THROUGH THE MAN WHO KNOCKED IT. Whoever he is, he hangs right there
// under it, an arm's length off, and comes down beside it: how near his head
// it comes on its way at `v` for its first s seconds (squared, ft).
export type Knocker = {
	// Where he went up for it from, and how high he is as he gets to it.
	spot: Pt;
	peak: number;
};
// (The middle of his head, over his feet as he comes down; the ball by it
// with an inch between them.)
const HEAD_UP = stoodHeights().head;
const HEAD_CLEAR = 0.85 * 0.85;
const HEAD_STEP = 0.03;
const HEAD_COST = 12;
const byHisHead = (at: Pt3, v: Pt3, s: number, by: Knocker): number => {
	const ax = at.x - by.spot.x;
	const ay = at.y - by.spot.y;
	let least = Infinity;
	for (let u = HEAD_STEP; u < s; u += HEAD_STEP) {
		const fell = (FALL * u * u) / 2;
		const x = ax + v.x * u;
		const y = ay + v.y * u;
		const z = at.z + v.z * u - fell - Math.max(0, by.peak - fell) - HEAD_UP;
		least = Math.min(least, x * x + y * y + z * z);
	}
	return least;
};

// (`P` where he is as it is knocked loose; `by` the man whose hand it comes
// off; `ways` how he may take it, any of them if unsaid.)
export const looseTo = (
	at: Pt3,
	s: number,
	P: Pt,
	tap: Tap,
	by: Knocker,
	ways?: readonly Taking[],
	// (How high his own hands get, up for it stood on the floor, ft.)
	own = handsFor("board").u,
): Loose | undefined => {
	const dx = P.x - at.x;
	const dy = P.y - at.y;
	const d = Math.sqrt(dx * dx + dy * dy);
	const ux = d > 0.1 ? dx / d : 1;
	const uy = d > 0.1 ? dy / d : 0;
	const comes = COMES * (1 - tap.across / ACROSS_MOST);
	let best: Loose | undefined;
	// Knocked this fast across, and up: where that has him, and the cost.
	const look = (
		how: Taking,
		f: number,
		z: number,
		peak: number,
		vz: number,
		// The ball across the floor, over how much of its pace (s).
		over: number,
		hop?: { fall: number },
	) => {
		if (vz < VZ[0] || vz > VZ[1]) {
			return;
		}
		// As far toward him as NBA hands knock it, if he is that far off - and
		// all but the last few feet to him however far off he is, as hard as a
		// hand can (see COMES) - at the least far enough that he gets to it.
		const near = Math.max(0.6, d - f);
		const hard = Math.max(
			tap.across,
			Math.min(ACROSS_MOST, (near - comes) / over),
		);
		const far = Math.max(
			Math.min(near, hard * over),
			Math.min(near, near - GOES * s),
		);
		const v = far / over;
		if (v > ACROSS_MOST) {
			return;
		}
		const spot = { x: at.x + ux * (far + f), y: at.y + uy * (far + f) };
		if (
			spot.x < IN ||
			spot.x > COURT_W - IN ||
			spot.y < IN ||
			spot.y > COURT_H - IN
		) {
			return;
		}
		const goes = Math.abs(d - far - f) / s;
		let cost =
			Math.abs(vz - tap.up) / UP_OFF +
			Math.abs(v - hard) / ACROSS_OFF +
			peak * UP_COST +
			Math.max(0, goes - GOES) / GOES_OFF;
		if (best && cost >= best.cost) {
			return;
		}
		const out = { x: ux * v, y: uy * v, z: vz };
		if (byHisHead(at, out, hop ? hop.fall : s, by) < HEAD_CLEAR) {
			cost += HEAD_COST;
		}
		if (!best || cost < best.cost) {
			best = {
				how,
				spot,
				C: { x: at.x + ux * far, y: at.y + uy * far, z },
				peak,
				cost,
				...(hop
					? {
							hop: {
								F: {
									x: at.x + ux * v * hop.fall,
									y: at.y + uy * v * hop.fall,
									z: BALL_LOW,
								},
								s: hop.fall,
							},
						}
					: {}),
			};
		}
	};
	for (const { how, least, peaks } of WAYS) {
		if (s < least || (ways && !ways.includes(how))) {
			continue;
		}
		const h = handsFor(how);
		for (const peak of peaks) {
			const z = (how === "board" ? own : h.u) + peak;
			look(how, h.f, z, peak, (z - at.z) / s + (FALL * s) / 2, s);
		}
	}
	if (!ways || ways.includes("snatch")) {
		const h = handsFor("snatch");
		for (const vz of DOWN_AT) {
			const fall =
				(vz + Math.sqrt(vz * vz + 2 * FALL * Math.max(0, at.z - BALL_LOW))) /
				FALL;
			const s2 = s - fall;
			if (s2 < 0.08) {
				continue;
			}
			const up = FLOOR_UP * (FALL * fall - vz);
			const z = BALL_LOW + up * s2 - (FALL * s2 * s2) / 2;
			if (z < h.u - 0.6 || z > h.u + 0.8) {
				continue;
			}
			look("snatch", h.f, z, 0, vz, fall + FLOOR_ON * s2, { fall });
		}
	}
	return best;
};

// HIS OWN, out of his hands at z, `peak` ft up at the top of his jump, and in
// them again s seconds on: his hands still up on the way down (or stood there
// under it), or up for it again (`again` ft).
export const SELF_MOST = 1;
// (His feet down, and this long to go again, s.)
const AGAIN = 0.1;
const AGAIN_PEAKS = [0.3, 0.6, 1, 1.5] as const;
export type Own = { z: number; again?: number; cost: number };
export const ownBack = (
	z: number,
	peak: number,
	s: number,
	tap: Tap,
	u = handsFor("board").u,
): Own | undefined => {
	let best: Own | undefined;
	const look = (to: number, again?: number) => {
		const up = (to - z) / s + (FALL * s) / 2;
		const cost = Math.abs(up - tap.up) / UP_OFF + (again ?? 0) * UP_COST;
		if (up <= VZ[1] && (!best || cost < best.cost)) {
			best = { z: to, cost, ...(again === undefined ? {} : { again }) };
		}
	};
	look(u + Math.max(0, peak - (FALL * s * s) / 2));
	const down = Math.sqrt((2 * peak) / FALL) + AGAIN;
	for (const again of AGAIN_PEAKS) {
		if (s >= down + Math.sqrt((2 * again) / FALL)) {
			look(u + again, again);
		}
	}
	return best;
};
