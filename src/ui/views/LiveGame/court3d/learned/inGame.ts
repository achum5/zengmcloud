// THE LEARNED ENGINE IN THE GAME (see README.md): a shot's half-court
// possession played by the engine from where the director has the ten as it
// begins - the last 2 s of how each got there, who has it, the shot clock -
// to the game's word: the same man lets it go on the tick, from the spot
// the game has, off the same man's pass. Laid out as the floor lays its
// frames (floor/floor.ts's TapeFrame), so the floor's splice puts it in.

import { type Aim, aimsOnFloor, lostOnFloor, screensOnFloor } from "../aims.ts";
import { boardBall } from "../board.ts";
import type { BallSeg, CourtPlayer, CourtTimeline } from "../director.ts";
import { floorSpotOf } from "../evaluate.ts";
import { COURT_H, COURT_W, type Pt, rimX, type Side } from "../geometry.ts";
import type { TapeFrame } from "../floor/floor.ts";
import { offHisRun, type ShotWindow } from "../floor/inGame.ts";
import type { LearnedFrame, LearnedResult, LearnedStart } from "./engine.ts";
import { rngOf } from "./rng.ts";
import { hash01 } from "../hash01.ts";
import { inchesOf } from "../possession/gait.ts";
import { goAt, heldOdds } from "./holds.ts";
import {
	FIRST_STEP,
	GATHER_STEPS,
	PIVOT_REACH,
	STOOD_PACE,
	stepsAt,
} from "./inHand.ts";
import type { CourtRatings } from "../ratings.ts";
import { postOdds, postsHim } from "./postUp.ts";
import { passAirMs, QUICK_PASS } from "./passAir.ts";
import { ratedInputs } from "../rated/inputs.ts";
import type { Read } from "./reads.ts";
import {
	ARMS_LENGTH,
	COUNT,
	IN_ALREADY,
	throwsBy,
	toLeaveLane,
} from "../rules.ts";
import { asTraded } from "../pickUps.ts";
import { saidTouches, type Touches } from "./saidTouches.ts";
import { shotSince } from "../withinShot.ts";
import {
	type ShotLook,
	LOOK_RATED,
	lookPlace,
	ORDINARY_SHOT,
	shotLook,
} from "./shotLook.ts";
import { deeper, outMore } from "./spacing.ts";
import { systemsOf } from "./systems.ts";
import type { Engine } from "./load.ts";
import {
	afterWhole,
	besideHim,
	type Came,
	IN_AIR,
	isWhole,
	playWhole,
	type Whole,
} from "./whole.ts";

// Tries at it (another draw each) before the director keeps his: 12 trips in
// 830 left to him, 20 with three of them, building a game no slower.
const TRIES = 8;
// (And at a post-up he never backed his man down in, before the first of them
// will do.)
const POST_TRIES = 5;
// The man who blocks it, fouls him or pokes it loose this near him (feet)
// as it ends, or the director keeps his.
const ON_NEAR = 4;
// Let go no farther than this from where the game has it (feet).
const SPOT_OFF = 2;
// The engine's frames are a tenth apart; the floor's half that.
const FRAME = 100;
const HALF = 50;
// (His shot begun no longer than this before he lets it go, ms: a dunk's
// gather and rise, the slowest stroke's dip and rise.)
const SHOT_LEAD = 1200;

// A finish at the rim may be caught on his last strides into it - the
// cut, the dump-off - in his hands no later than he leaves the floor (NBA,
// 21 SportVU games, 2015-16: 19% of shots from under 4 ft caught 0.5 s or
// less before the release, 10% 0.4 s or less). A jumper, a hook, a floater,
// caught before it begins.
const OFF_THE_CATCH = new Set<string>([
	"layup",
	"fingerRoll",
	"powerLayup",
	"scoop",
	"reverseLayup",
]);
export const catchedBy = (shot: {
	t0: number;
	t1: number;
	anim: string;
	jump?: [number, number, number];
	zKeys?: [number, number][];
}): number => {
	// (A dunk: its heights keyed.)
	if (!OFF_THE_CATCH.has(shot.anim) && !shot.zKeys) {
		return shot.t0;
	}
	// (Off the floor: a jump's start, or a dunk's last height still on it.)
	let off = shot.jump?.[0];
	if (off === undefined && shot.zKeys) {
		off = 0;
		for (const [f, z] of shot.zKeys) {
			if (z > 0) {
				break;
			}
			off = f;
		}
	}
	return off === undefined ? shot.t0 : shot.t0 + off * (shot.t1 - shot.t0);
};

// Where he plays, by the game's position for him (0 a guard, 2 a center).
const poscOf = (pos: string | undefined): number => {
	switch (pos) {
		case "PG":
		case "SG":
		case "G":
			return 0;
		case "GF":
			return 0.5;
		case "PF":
			return 1.25;
		case "FC":
			return 1.5;
		case "C":
			return 2;
		default:
			return 1;
	}
};

// ...and as the tracking had it, which is what the nets learned from: the
// NBA's own listings, where 85 in 100 fives had a big man (F-C or C) and the
// tallest man was one. The game's positions go by ratings, and only 59 in 100
// of its fives had one - the nets saw no big to screen and roll. So each man's
// position is read as the NBA's for a man as tall among his five, at the same
// place among them (by how many are taller; 21 SportVU games of 2015-16).
const AS_LISTED: Record<number, number>[] = [
	{ 0: 1, 0.5: 1, 1: 1, 1.25: 1.5, 1.5: 2, 2: 2 },
	{ 0: 0, 0.5: 1, 1: 1, 1.25: 1.5, 1.5: 1.5, 2: 2 },
	{ 0: 0, 0.5: 0.5, 1: 1, 1.25: 1, 1.5: 1.5, 2: 2 },
	{ 0: 0, 0.5: 0, 1: 1, 1.25: 1, 1.5: 1.5, 2: 2 },
	{ 0: 0, 0.5: 0, 1: 0, 1.25: 1, 1.5: 1, 2: 1.5 },
];
export const asListed = (
	five: readonly { pos: string | undefined; hgt: number | undefined }[],
): number[] =>
	five.map((man) => {
		const posc = poscOf(man.pos);
		if (man.hgt === undefined) {
			return posc;
		}
		const taller = five.filter(
			(mate) => mate.hgt !== undefined && mate.hgt > man.hgt!,
		).length;
		return AS_LISTED[taller]?.[posc] ?? posc;
	});

// The engine plays toward the rim at x 5.25: the far end turned round.
const framer = (team: Side) => {
	const flip = rimX(team) > COURT_W / 2;
	return (p: Pt): [number, number] =>
		flip ? [COURT_W - p.x, COURT_H - p.y] : [p.x, p.y];
};

// The shot clock as it begins, as near as the timeline says: from when the
// ball last came to this team - and never shorter than the time to the shot.
// (Only for games whose lines carry no shot clock: the timeline runs longer
// than the game's clock through the half court - the picture runs through
// some of it fast - so this has the clock all but out at most shots.)
const shotClockAt = (
	tl: CourtTimeline,
	team: Side,
	t: number,
	toShot: number,
): number => {
	let from = t;
	let was: Side | undefined;
	for (const [at, s] of tl.poss) {
		if (at > t) {
			break;
		}
		if (s === team && was !== team) {
			from = at;
		}
		was = s;
	}
	return Math.max(toShot + 0.5, Math.min(24, 24 - (t - from) / 1000));
};

// A SCREEN, AS IT IS SET. A man off the ball screens a mate's man when he
// comes up against him - within SCR_MEET ft of him at his nearest (NBA
// screeners came within 1.8 ft at the median, 3.2 nine times in ten), the mate
// within SCR_MATE ft of his own man, the two of them not on top of each
// other (SCR_APART) - and is not running on by (SCR_PACE ft/s at most as he
// meets him: NBA screeners 3.2-3.7 at the median, 6-9 nine times in ten); the mate the man with it, or off the ball coming off it at
// SCR_CUT ft/s or more at some point (the action labeller's geometry for a
// ball screen and a screen off the ball). And he is set on it from when his
// man is SCR_FROM ft off him on his way in, to when he has gone SCR_STAY ft
// on from where he met him - as NBA screeners were: 21 SportVU games, 2,493
// ball screens and 3,265 off the ball, the defender within 5.5 ft of the
// screener 0.6 s before they met at the median (0.3 to 1.4 s, a tenth to a
// ninth of them), the screener 2 ft on from there 0.5 s after (0.2 to 1 s);
// at most SCR_BACK and SCR_ON tenths - and off it SCR_GONE tenths after
// the mate went by him (NBA screeners were going 0.1 s after the man it was
// for passed them at the median, 0.5 s eight times in ten; ours, held on
// it by the engine as long as it drew, 0.2 s and 1 s), once he is SCR_BY
// ft past. So his arms are up and he is planted as he takes the hit, not
// only once the man has gone by him (ours: the set pose on 42% of ball
// screens as they met, 9% off the ball, begun a tenth after at the median -
// the arms folded with the handler gone).
const SCR_MEET = 4;
const SCR_MATE = 10;
const SCR_APART = 2.5;
const SCR_PACE = 9;
const SCR_CUT = 6;
const SCR_FROM = 5.5;
const SCR_STAY = 2;
const SCR_BACK = 14;
const SCR_ON = 10;
const SCR_GONE = 2;
const SCR_BY = 1.5;
export const screensOf = (
	frames: { xy: Float32Array; holder: number; mu: Int8Array }[],
	O: number[],
	D: number[],
	pace: (f: number, m: number) => number,
	dist: (f: number, a: number, b: number) => number,
	// (Every screen the engine set too, as long as he stood on it, and
	// whom for.)
	sets: { m: number; a: number; b: number; u?: number }[] = [],
	// (Each one seen so, put here.)
	seen?: { m: number; a: number; b: number; u?: number }[],
): Uint8Array[] => {
	const n = frames.length;
	// (The last frame of s's screen for u, a to b: SCR_GONE after u went by
	// him, if he did.)
	const goneBy = (s: number, u: number, a: number, b: number) => {
		let p = a;
		for (let q = a; q <= b; q++) {
			if (dist(q, s, u) < dist(p, s, u)) {
				p = q;
			}
		}
		for (let q = p + 1; q <= b; q++) {
			if (dist(q, s, u) >= dist(p, s, u) + SCR_BY) {
				return Math.min(b, p + SCR_GONE);
			}
		}
		return b;
	};
	const screening = frames.map(() => new Uint8Array(10));
	// (The man on a mate: whom the engine has on him, or the nearest.)
	const manOn = (f: number, u: number) => {
		const g = frames[f]!.mu[u]!;
		if (g >= 0 && D.includes(g)) {
			return g;
		}
		let b = D[0]!;
		for (const d of D) {
			if (dist(f, u, d) < dist(f, u, b)) {
				b = d;
			}
		}
		return b;
	};
	for (const s of O) {
		for (const u of O) {
			if (u === s) {
				continue;
			}
			let f = 0;
			while (f < n) {
				// (A stretch of him up against the mate's man.)
				const on = (q: number) => {
					if (frames[q]!.holder === s) {
						return -1;
					}
					const g = manOn(q, u);
					return dist(q, s, g) <= SCR_MEET &&
						dist(q, u, g) <= SCR_MATE &&
						dist(q, s, u) > SCR_APART
						? g
						: -1;
				};
				if (on(f) < 0) {
					f++;
					continue;
				}
				let b = f;
				while (b + 1 < n && on(b + 1) >= 0) {
					b++;
				}
				// (Where they meet: nearest each other.)
				let t0 = f;
				for (let q = f; q <= b; q++) {
					if (dist(q, s, on(q)) < dist(t0, s, on(t0))) {
						t0 = q;
					}
				}
				const g = on(t0);
				let cut = false;
				for (let q = f; q <= b && !cut; q++) {
					cut = frames[q]!.holder === u || pace(q, u) >= SCR_CUT;
				}
				if (b > f && cut && pace(t0, s) <= SCR_PACE) {
					let a = t0;
					while (a > 0 && t0 - a < SCR_BACK && dist(a - 1, s, g) <= SCR_FROM) {
						a--;
					}
					const xy0 = frames[t0]!.xy;
					let e = t0;
					while (
						e + 1 < n &&
						e - t0 < SCR_ON &&
						frames[e + 1]!.holder !== s &&
						Math.hypot(
							frames[e + 1]!.xy[2 * s]! - xy0[2 * s]!,
							frames[e + 1]!.xy[2 * s + 1]! - xy0[2 * s + 1]!,
						) < SCR_STAY
					) {
						e++;
					}
					e = Math.max(t0, goneBy(s, u, a, e));
					for (let q = a; q <= e; q++) {
						screening[q]![s] = 1;
					}
					seen?.push({ m: s, a, b: e, u });
				}
				f = b + 1;
			}
		}
	}
	for (const s of sets) {
		const a = Math.max(0, s.a);
		let b = Math.min(n - 1, s.b);
		if (s.u !== undefined && s.u >= 0 && a <= b) {
			b = goneBy(s.m, s.u, a, b);
		}
		for (let f = a; f <= b; f++) {
			screening[f]![s.m] = 1;
		}
	}
	return screening;
};

// What his legs and hands are doing, in the floor's words (see inGame.ts's
// animOf): the man with it dribbling or holding it, a screen set, a
// defender on his man or helping off him, anybody going flat out running.
const wordsOf = (
	frames: LearnedFrame[],
	off: boolean[],
	// (The screens the engine had set: who, and the frames he stood on it.)
	sets: { m: number; a: number; b: number; u?: number }[] = [],
	seen?: { m: number; a: number; b: number; u?: number }[],
): string[][] => {
	const n = frames.length;
	const pace = (f: number, m: number) => {
		const a = frames[Math.max(0, f - 1)]!.xy;
		const b = frames[Math.min(n - 1, f + 1)]!.xy;
		const dt = (Math.min(n - 1, f + 1) - Math.max(0, f - 1)) / 10;
		return dt > 0
			? Math.hypot(b[2 * m]! - a[2 * m]!, b[2 * m + 1]! - a[2 * m + 1]!) / dt
			: 0;
	};
	const dist = (f: number, a: number, b: number) => {
		const xy = frames[f]!.xy;
		return Math.hypot(xy[2 * a]! - xy[2 * b]!, xy[2 * a + 1]! - xy[2 * b + 1]!);
	};
	const O = off.flatMap((x, i) => (x ? [i] : []));
	const D = off.flatMap((x, i) => (x ? [] : [i]));
	const screening = screensOf(frames, O, D, pace, dist, sets, seen);
	return frames.map((fr, f) =>
		off.map((o, m) => {
			const v = pace(f, m);
			if (o) {
				if (fr.holder === m) {
					// (As the engine had him: inHand.ts.)
					return fr.dribbles ? "dribble" : "hold";
				}
				return screening[f]![m] ? "screen" : v > 9 ? "run" : "walk";
			}
			if (v > 9) {
				return "run";
			}
			// (Down in his stance only up on the man with the ball: anybody
			// else near his own man is up on his feet, ready - from the
			// footage, an off-ball defender sat down low with his arms out
			// looks like a spider.)
			const mu = fr.mu[m]!;
			return mu === fr.holder && dist(f, m, mu) < 8 ? "slide" : "help";
		}),
	);
};

// HIS PIVOT FOOT. A man with the ball in his hands, not yet bounced, may
// gather it - caught on the move, the step he catches it on and two more to
// stop - and then his pivot foot is down: he turns on it, he does not walk.
// The engine's men go as NBA men's tracked middles went, a holder's drifting
// a foot or two as he jabs, pivots, looks (no-dribble touches: 1.9 ft from
// catch to let-go at the middle, NBA and ours alike); drawn, that drift was
// steps - happy feet, a travel every time. So from where his gather stops
// him he stays put till the ball leaves his hands or goes to the floor -
// the engine's way for him taken up again from there, eased back onto it
// over EASE_BACK tenths - or as long as it takes to get back on it no
// faster than EASE_TOP ft/s, his own way's pace and the easing together,
// where the engine's way had gone on far from where he stood (a man pinned
// through a long hold, then 30-50 ft/s back onto his way as he let it go: 63
// of the 65 tenths over 30 ft/s in four whole games). Given it again before he
// is back on it, he has it where he is. The shooter who lets it go from his
// hands, no bounce, is planted where he lets it go (the game's spot), eased
// onto it through his gather. A man going on with it, past his gather, bounces it -
// see inHand.ts and noCarry.ts.
//
// He is planted, not nailed: his foot is down there, and the rest of him goes on
// over it as his way has him, leaning, turning, rising into his shot, for as far
// as a man gets over his own foot (OVER_FOOT ft; PIVOT_REACH for the one who
// shoots). Only a way that goes on farther than that is held back. (Every holder
// was stopped dead at the end of his gather and hurried after: past 25 ft/s/s in
// 1.5% of a holder's moments, NBA men .4 - the engine's own way for him had .4 all
// along, 1-1-2027.)
//
// He pulls up onto that foot: from as late in his
// gather as stops him there no harder than PULL_UP ft/s/s, or from the catch -
// so letting it go before he has stopped, he throws it in his stride. And off
// again he gets going from the pace he is going at, no harder than PUSH_OFF.
// (He used to be stood on the spot from one tenth to the next, whatever he
// came at, and up to the engine's pace for him in the one after he threw it:
// 15 ft/s, nothing, and 15 ft/s again inside a third of a second, three or
// four times a game - 2026-12-27.)
// (Steps counted as noCarry.ts counts them; slower than STOOD_PACE ft/s, he
// has stopped.)
const OVER_FOOT = 1.5;
const EASE_BACK = 5;
const BACK_MOST = 60;
const EASE_TOP = 18;
const PULL_UP = 20;
const PUSH_OFF = 22;
// (The man it starts with, had it this long already (tenths): stopped.)
const HAD_STOPPED = 5;

// (The tenth his gather is done, of a touch from tenth c to tenth e - if it is
// by then: rid of it or off on his dribble sooner, he never stopped for it.)
const gatheredBy = (
	way: readonly ArrayLike<number>[],
	m: number,
	c: number,
	e: number,
	height: number | undefined,
): number | undefined => {
	const inches = inchesOf(height);
	let steps = 0;
	// (His first step with it down: over that, till it leaves his hands.)
	let on: [number, number] | undefined;
	for (let k = c; k < e; k++) {
		const a = way[k]!;
		const b = way[k + 1]!;
		const v =
			Math.hypot(b[2 * m]! - a[2 * m]!, b[2 * m + 1]! - a[2 * m + 1]!) * 10;
		if (k > c && v < STOOD_PACE) {
			return k;
		}
		if (
			on &&
			Math.hypot(b[2 * m]! - on[0], b[2 * m + 1]! - on[1]) > PIVOT_REACH
		) {
			return k;
		}
		steps += stepsAt(v, inches);
		if (steps >= GATHER_STEPS) {
			return k + 1;
		}
		if (steps >= FIRST_STEP) {
			on ??= [b[2 * m]!, b[2 * m + 1]!];
		}
	}
	return undefined;
};

// HE GOES ON, SO HE BOUNCES IT. The net that lays the whole possession says how
// likely he is on his dribble at each moment, and the tenth he picks it up is a
// guess out of that. Past his gather and still going, he has not picked it up
// yet: his dribble goes on till what is left of his way with it is his gather, or
// he is as good as standing (GOES_ON ft). Caught on the run and never bounced, it
// is down SOON tenths after. Nor does he go anywhere with it before his dribble:
// off from where he had stopped with it, it is down as he goes, and caught on the
// run and gone on with, the same SOON after. (Not so, he was stood where his steps
// were up while his way went on without him, and ran after it at 32 ft/s as he let
// it go - or stood four seconds short of half court, his team over its eight.)
// (Still about where he stopped with it, ft.)
const GOES_ON = 1;
const SOON = 2;
const STANDS = 1;
const bounceOn = (
	frames: LearnedFrame[],
	inchesFor: (m: number) => number | undefined,
	throwsIn: boolean,
): void => {
	const way = frames.map((fr) => fr.xy);
	for (let c = 0, e = 0; c < frames.length; c = e + 1) {
		const m = frames[c]!.holder;
		for (e = c; frames[e + 1]?.holder === m;) {
			e++;
		}
		if (m < 0 || (throwsIn && c === 0)) {
			continue;
		}
		const far = (j: number, k: number) =>
			Math.hypot(
				way[k]![2 * m]! - way[j]![2 * m]!,
				way[k]![2 * m + 1]! - way[j]![2 * m + 1]!,
			);
		const down = (k: number) => {
			frames[k]!.dribbles = true;
			frames[k]!.ball[2] = 2.5;
		};
		let last = e;
		while (last >= c && !frames[last]!.dribbles) {
			last--;
		}
		const from = last < c ? c + SOON : last + 1;
		let first = c;
		while (first < last && !frames[first]!.dribbles) {
			first++;
		}
		const stop =
			first < last ? gatheredBy(way, m, c, first, inchesFor(m)) : undefined;
		if (stop !== undefined && far(stop, first) > GOES_ON) {
			let off = c + SOON;
			if (far(stop, stop + 1) * 10 < STOOD_PACE) {
				for (off = stop; far(stop, off + 1) < STANDS;) {
					off++;
				}
			}
			for (let k = off; k < first; k++) {
				down(k);
			}
		}
		const goesOn = (k: number): boolean => {
			const g = gatheredBy(way, m, k, e, inchesFor(m));
			return g !== undefined && far(g, e) > GOES_ON;
		};
		for (let k = from; k < e && goesOn(k); k++) {
			down(k);
		}
	}
};

// How he pulls up, along the way he came: from which tenth, where he is at
// each from it on, and how far he goes in the next (ft).
type PullUp = {
	from: number;
	at: (k: number) => readonly [number, number];
	goes: (k: number) => readonly [number, number];
};
const pullUp = (
	way: readonly ArrayLike<number>[],
	m: number,
	c: number,
	g: number,
): PullUp => {
	const x = (k: number) => way[k]![2 * m]!;
	const y = (k: number) => way[k]![2 * m + 1]!;
	const between = (j: number, k: number) =>
		Math.hypot(x(k) - x(j), y(k) - y(j));
	// (How far there is to go from each tenth: his way's own length.)
	const rest: number[] = [];
	rest[g] = 0;
	for (let k = g - 1; k >= c; k--) {
		rest[k] = rest[k + 1]! + between(k, k + 1);
	}
	// (As fast as he came to it, ft/s.)
	const paceAt = (k: number) =>
		k > 0 ? between(k - 1, k) * 10 : k < g ? between(k, k + 1) * 10 : 0;
	let from = g;
	while (from > c && paceAt(from) ** 2 > 2 * PULL_UP * rest[from]!) {
		from--;
	}
	const v = paceAt(from);
	const far = rest[from]!;
	// (Slowing evenly, over this long (s).)
	const over = v > 0 ? (2 * far) / v : 0;
	const at = (k: number): readonly [number, number] => {
		const s = (k - from) / 10;
		let go = s >= over ? far : v * s * (1 - s / (2 * over));
		for (let j = from; j < g; j++) {
			const d = rest[j]! - rest[j + 1]!;
			if (go < d) {
				const u = go / d;
				return [x(j) + (x(j + 1) - x(j)) * u, y(j) + (y(j + 1) - y(j)) * u];
			}
			go -= d;
		}
		return [x(g), y(g)];
	};
	return {
		from,
		at,
		goes: (k) => {
			const a = at(k);
			const b = at(k + 1);
			return [b[0] - a[0], b[1] - a[1]];
		},
	};
};

const plantHolds = (
	frames: LearnedFrame[],
	words: string[][],
	shooter: number,
	shoots: boolean,
	// (Up for it off his run: in the air from there to his spot.)
	runsUp: boolean,
	had: number,
	inchesFor: (m: number) => number | undefined,
	// (He has it out of bounds to throw in as it begins: on his way out there
	// with it, no gather of his, no travel of his either.)
	throwsIn: boolean,
): void => {
	const n = frames.length;
	// (The engine's way for each - eased, his eased way: see the end.)
	const eng = frames.map((fr) => Float32Array.from(fr.xy));
	// (The game's spot for the shot.)
	const spotX = frames[n - 1]?.xy[2 * shooter] ?? 0;
	const spotY = frames[n - 1]?.xy[2 * shooter + 1] ?? 0;
	const move = (f: number, m: number, dx: number, dy: number) => {
		const fr = frames[f]!;
		fr.xy[2 * m] = eng[f]![2 * m]! + dx;
		fr.xy[2 * m + 1] = eng[f]![2 * m + 1]! + dy;
		if (fr.holder === m) {
			fr.ball[0] += dx;
			fr.ball[1] += dy;
		}
	};
	// (Whether man m goes no faster than EASE_TOP from tenth a to tenth b,
	// put off the engine's way for him by what `by` says - or no faster than it
	// had him going anyway.)
	const easy = (
		m: number,
		a: number,
		b: number,
		by: (k: number) => readonly [number, number],
	): boolean => {
		let top = EASE_TOP;
		let goes = 0;
		for (let k = a; k < b; k++) {
			const dx = eng[k + 1]![2 * m]! - eng[k]![2 * m]!;
			const dy = eng[k + 1]![2 * m + 1]! - eng[k]![2 * m + 1]!;
			const p = by(k);
			const q = by(k + 1);
			top = Math.max(top, Math.hypot(dx, dy) * 10);
			goes = Math.max(
				goes,
				Math.hypot(dx + q[0] - p[0], dy + q[1] - p[1]) * 10,
			);
		}
		return goes <= top;
	};
	let f = 0;
	while (f < n) {
		const m = frames[f]!.holder;
		if (m < 0 || words[f]![m] !== "hold") {
			f++;
			continue;
		}
		// (A stretch of his, held: caught at c - before the window for the
		// man it starts with - to e, the last tenth before it leaves his
		// hands or goes down.)
		const c = f;
		let e = c;
		while (
			e + 1 < n &&
			frames[e + 1]!.holder === m &&
			words[e + 1]![m] === "hold"
		) {
			e++;
		}
		if (throwsIn && c === 0) {
			f = e + 1;
			continue;
		}
		const shot = shoots && m === shooter && e === n - 1;
		if (shot && runsUp) {
			break;
		}
		// (Thrown, it leaves his hands when the floor throws it, at tenth r: no
		// sooner than an NBA pass that far, thrown hard, is in the air before the
		// catch - see passAir.ts - however long the engine had it in the air.)
		let r = e + 1;
		if (r < n && frames[r]!.holder < 0) {
			let c2 = r;
			while (c2 < n && frames[c2]!.holder < 0) {
				c2++;
			}
			const j = c2 < n ? frames[c2]!.holder : -1;
			if (j >= 0) {
				const d = Math.hypot(
					eng[c2]![2 * j]! - eng[e]![2 * m]!,
					eng[c2]![2 * j + 1]! - eng[e]![2 * m + 1]!,
				);
				const need = passAirMs("straight", d, QUICK_PASS);
				r = Math.max(r, c2 - Math.round(need / 100));
			}
		}
		// His gather: to where he has stopped, or taken his steps with it. (Not
		// done with it as it leaves his hands: he goes on as he was.)
		const done =
			c === 0 && had >= HAD_STOPPED
				? c
				: gatheredBy(eng, m, c, r - 1, inchesFor(m));
		if (done === undefined && !shot) {
			f = e + 1;
			continue;
		}
		if (done !== undefined) {
			const reach = shot ? PIVOT_REACH : OVER_FOOT;
			const stays = eng
				.slice(done, Math.min(r, n))
				.every(
					(at) =>
						Math.hypot(
							at[2 * m]! - eng[done]![2 * m]!,
							at[2 * m + 1]! - eng[done]![2 * m + 1]!,
						) <= reach,
				);
			if (stays) {
				f = e + 1;
				continue;
			}
		}
		let g = done ?? e;
		// (Planted at P from g; the shooter at his spot, eased onto it - no
		// faster than EASE_TOP ft/s, his plant put off till then where the
		// engine had him catch it far from it - or start with it, stopped,
		// far from it: off a board, say.)
		const px = shot ? spotX : eng[g]![2 * m]!;
		const py = shot ? spotY : eng[g]![2 * m + 1]!;
		if (shot) {
			const late = (): boolean => {
				const ox = px - eng[g]![2 * m]!;
				const oy = py - eng[g]![2 * m + 1]!;
				return g === c
					? ox !== 0 || oy !== 0
					: !easy(m, c, g, (k) => [
							(ox * (k - c)) / (g - c),
							(oy * (k - c)) / (g - c),
						]);
			};
			while (g < e && late()) {
				g++;
			}
		}
		if (shot && g > c) {
			const ox = px - eng[g]![2 * m]!;
			const oy = py - eng[g]![2 * m + 1]!;
			for (let k = c + 1; k < g; k++) {
				const u = (k - c) / (g - c);
				move(k, m, ox * u, oy * u);
			}
		}
		const pull = shot ? undefined : pullUp(eng, m, c, g);
		const put = (k: number) => {
			const at = pull?.at(k) ?? [px, py];
			move(k, m, at[0] - eng[k]![2 * m]!, at[1] - eng[k]![2 * m + 1]!);
		};
		// (Till it leaves his hands.)
		for (let k = pull?.from ?? g; k < r; k++) {
			put(k);
		}
		if (r >= n) {
			break;
		}
		// (Back onto the engine's way for him from there, on from as fast as he is
		// going: how far off it he is, and how much slower he goes than it has
		// him, both eased out.)
		const last = frames[r - 1]!.xy;
		const ox = last[2 * m]! - eng[r - 1]![2 * m]!;
		const oy = last[2 * m + 1]! - eng[r - 1]![2 * m + 1]!;
		const goes = pull?.goes(r - 1) ?? [0, 0];
		const wx = goes[0] - (eng[r]![2 * m]! - eng[r - 1]![2 * m]!);
		const wy = goes[1] - (eng[r]![2 * m + 1]! - eng[r - 1]![2 * m + 1]!);
		// (A smoothstep's top pace is 1.5 times its mean. And he gets going
		// hardest as he sets off: 4 times what he is short of over how long.)
		let back = Math.max(
			EASE_BACK,
			Math.ceil((15 * Math.hypot(ox, oy)) / EASE_TOP) - 1,
			Math.min(Math.ceil((400 * Math.hypot(wx, wy)) / PUSH_OFF) - 1, n - 1 - r),
		);
		const left = (k: number): readonly [number, number] => {
			const u = Math.min(1, (k - r + 1) / (back + 1));
			const a = 1 - u * u * (3 - 2 * u);
			const b = u * (1 - u) * (1 - u) * (back + 1);
			return [ox * a + wx * b, oy * a + wy * b];
		};
		// (As long as that takes: the shot up before he is back on it, he is still
		// on his way - but for the man who takes it, there by then.)
		const mostBack = shoots && m === shooter ? n - r : BACK_MOST;
		while (
			back < mostBack &&
			!easy(m, r - 1, Math.min(n - 1, r + back), left)
		) {
			back++;
		}
		for (let k = r; k < n && k < r + back; k++) {
			const by = left(k);
			const x = eng[k]![2 * m]! + by[0];
			const y = eng[k]![2 * m + 1]! + by[1];
			move(k, m, x - eng[k]![2 * m]!, y - eng[k]![2 * m + 1]!);
			eng[k]![2 * m] = x;
			eng[k]![2 * m + 1] = y;
		}
		f = e + 1;
	}
};

// Whether they hold it first, and till how long before the shot (holds.ts).
const holdOf = (
	win: ShotWindow,
	t: number,
	seed: number,
): { go: number } | undefined => {
	if (
		win.left === undefined ||
		win.chinned ||
		hash01(seed, 7919) >=
			heldOdds({
				trip: win.over === undefined ? t : (win.release - win.over) / 1000,
				left: win.left,
				last: win.last === true,
				lead: win.lead ?? 0,
			})
	) {
		return undefined;
	}
	const go = goAt(t, hash01(seed, 7927));
	return go < t ? { go } : undefined;
};

// How good a look he gets, by whether it goes in and how good he is from
// there (shotLook.ts).
const lookOfShot = (
	win: ShotWindow,
	his: CourtRatings | undefined,
	seed: number,
): ShotLook => {
	const place = lookPlace(
		win.kind === "three",
		Math.hypot(win.at.x - rimX(win.team), win.at.y - COURT_H / 2),
	);
	const rated = his?.[LOOK_RATED[place]];
	return shotLook(
		place,
		win.made,
		typeof rated === "number" ? rated : ORDINARY_SHOT[place],
		rngOf((seed ^ 0x6a09e667) >>> 0),
	);
};

// THE TURNOVERS THE ENGINE PLAYS UP TO: the man who loses it with it there
// as the game takes it, nobody else in on it - thrown away, a travel, the
// shot clock - so the half court before it is the engine's, as a shot's is,
// not the director's script (Alex 2026-12-05: a man wide open at the block,
// the paint empty, throwing it away).
export const learnedLoss = (win: ShotWindow): boolean =>
	win.lose?.how === "keep";

// Since when `team` have had it over half court by t, nobody else on it since:
// from when the count in the lane runs (Rule 10 VI). As far back as it takes.
const overSince = (tl: CourtTimeline, team: Side, t: number): number => {
	let since = t;
	for (let j = tl.ball.length - 1; j >= 0; j--) {
		const s = tl.ball[j]!;
		if (s.t0 > t) {
			continue;
		}
		const pid =
			s.kind === "hold"
				? s.pid
				: s.kind === "fly" && "pid" in s.from && "pid" in s.to
					? s.from.pid
					: undefined;
		const tr = pid === undefined ? undefined : tl.tracks.get(pid);
		if (!tr || tr.team !== team || t - since > COUNT * FRAME) {
			break;
		}
		const over = (f: number) => {
			const p = floorSpotOf(tr, f);
			return !!p && Math.abs(p.x - rimX(team)) < COURT_W / 2;
		};
		if (!over(s.t0)) {
			// (Brought over in this one.)
			while (s.kind === "hold" && since - FRAME > s.t0 && over(since - FRAME)) {
				since -= FRAME;
			}
			break;
		}
		since = s.t0;
	}
	return since;
};

// Who had the ball (his place among the ten, -1 in the air) and whether he was
// on his dribble, each tenth of the 2 s before.
const ballWas = (
	tl: CourtTimeline,
	idx: ReadonlyMap<number, number>,
	ta: number,
): { m: number; dribbles: boolean }[] => {
	const out: { m: number; dribbles: boolean }[] = [];
	for (let k = 0; k <= 20; k++) {
		const t = ta - k * FRAME;
		const s = tl.ball.findLast((b) => b.t0 <= t);
		out.push(
			s?.kind === "hold"
				? { m: idx.get(s.pid) ?? -1, dribbles: s.style !== "hold" }
				: { m: -1, dribbles: false },
		);
	}
	return out;
};
// (Tries at the whole of it, another draw each - and with a throw-in first: one the
// net has go another way goes that way again.)
const WHOLE_TRIES = 4;
const IN_TRIES = 2;
// (Nobody runs faster, ft/s: a play somebody would have to is not played.)
const TOP_RUN = 30;

// The window's start put on the tenth before the shot, so the engine's
// frames fall on it.
export const learnedTa = (win: ShotWindow): number =>
	win.release - Math.floor((win.release - win.ta) / FRAME) * FRAME;

// The ten as the engine is told of them.
const menOf = (
	rt: Engine["settings"]["rt"],
	players: readonly CourtPlayer[],
	ten: ReadonlyMap<number, { team: Side }>,
	off: Side,
): LearnedStart["men"] => {
	const pids = [...ten.keys()];
	const pos = new Map(players.map((p) => [p.pid, p.pos]));
	const rated = new Map(players.map((p) => [p.pid, p.ratings]));
	const listed = new Map<number, number>();
	for (const team of [0, 1]) {
		const five = pids.filter((pid) => ten.get(pid)!.team === team);
		const posc = asListed(
			five.map((pid) => ({ pos: pos.get(pid), hgt: rated.get(pid)?.hgt })),
		);
		for (const [k, pid] of five.entries()) {
			listed.set(pid, posc[k]!);
		}
	}
	return pids.map((pid) => ({
		pid,
		off: ten.get(pid)!.team === off,
		posc: listed.get(pid)!,
		...(rt ? { rt: ratedInputs(rated.get(pid), rt.keys, rt.mu, rt.sd) } : {}),
	}));
};

// Whom each defender has on the trip, and whether the game says so (see Turn).
// - and, two of theirs whose men trade them on the way, which.
type Whom = {
	men: ReadonlyMap<number, number>;
	said?: boolean;
	trade?: readonly [number, number];
};
const byNow = ({ men, trade }: Whom): Whom => ({ men: asTraded(men, trade) });
const hasOf = ({ men }: Whom, pids: readonly number[]) => ({
	has: pids.map((pid) => pids.indexOf(men.get(pid) ?? -1)),
});

// ON FROM THE SHOT - or from as he loses it (whole.ts, afterWhole): where each
// of the ten is from as it leaves his hand till somebody has it, as NBA men went from how they were and
// were going. `at`: where the k-th of them is then, and was before it.
export type OnFromShot = {
	pids: readonly number[];
	at: (k: number, t: number) => Pt | undefined;
	// Who has it next, where he is then (out of the net, where the ball is), and
	// when he has it and the ball is at the rim (ms).
	by: number;
	spot: Pt;
	t: number;
	rim: number;
};
export const learnedAfter = (
	W: Whole,
	tl: CourtTimeline,
	players: readonly CourtPlayer[],
	win: ShotWindow,
	on: OnFromShot,
	seed: number,
	whom?: Whom,
): ((k: number, t: number) => Pt) | undefined => {
	const { pids } = on;
	const n = Math.max(2, Math.ceil((on.t - win.release) / FRAME));
	const t0 = on.t - n * FRAME;
	const toE = framer(win.team);
	const idx = new Map(pids.map((p, i) => [p, i]));
	const ten = new Map(
		pids.map((pid) => [pid, { team: tl.tracks.get(pid)!.team }]),
	);
	const shooter = idx.get(win.shooter);
	const by = idx.get(on.by);
	if (shooter === undefined || by === undefined || pids.length !== 10) {
		return undefined;
	}
	const since = shotSince(tl.cuts, t0);
	const hist: [number, number][][] = [];
	for (let k = 0; k <= 20; k++) {
		hist.push(
			pids.map((_, m) => {
				const p = on.at(m, Math.max(since, t0 - k * FRAME));
				return p ? toE(p) : hist[k - 1]![m]!;
			}),
		);
	}
	const way = afterWhole(
		W,
		{
			men: menOf(W.settings.rt, players, ten, win.team),
			hist,
			holder: shooter,
			...(whom?.said ? hasOf(byNow(whom), pids) : {}),
			sc: 24,
			ballWas: ballWas(tl, idx, t0),
		},
		{
			how: win.lose ? "took" : win.made ? "net" : "board",
			t: n / 10,
			rim: win.lose ? 0 : (on.rim - t0) / 1000,
			shooter,
			kind: win.kind,
			from: toE(win.at),
			by,
			spot: toE(on.spot),
		},
		seed,
	);
	for (let k = 3; k <= n; k++) {
		for (let c = 0; c < 20; c += 2) {
			const dx = way[k]![c]! - way[k - 3]![c]!;
			const dy = way[k]![c + 1]! - way[k - 3]![c + 1]!;
			if (Math.hypot(dx, dy) > TOP_RUN * 0.3) {
				return undefined;
			}
		}
	}
	// (Between two tenths, the curve through the four about them.)
	return (m, t) => {
		const u = Math.max(0, Math.min(n, (t - t0) / FRAME));
		const f = Math.min(n - 1, Math.floor(u));
		const w = u - f;
		const c = (q: 0 | 1) => {
			const at = (j: number) => way[Math.max(0, Math.min(n, j))]![2 * m + q]!;
			const [a, b] = [at(f), at(f + 1)];
			const va = (b - at(f - 1)) / (f > 0 ? 2 : 1);
			const vb = (at(f + 2) - a) / (f + 1 < n ? 2 : 1);
			return (
				a +
				w * (va + w * (3 * (b - a) - 2 * va - vb + w * (va + vb - 2 * (b - a))))
			);
		};
		const [x, y] = [c(0), c(1)];
		return rimX(win.team) > COURT_W / 2
			? { x: COURT_W - x, y: COURT_H - y }
			: { x, y };
	};
};

// The floor's frames for the window - from learnedTa(win) to the shot, t
// from then - or none if the engine could not get there.
export const learnedFrames = (
	N: Engine,
	tl: CourtTimeline,
	players: readonly CourtPlayer[],
	win: ShotWindow,
	ten: Map<number, { team: Side; at: Pt }>,
	holderPid: number,
	seed: number,
	era?: number,
	// (Whom each defender has this trip: see ../pickUps.ts.)
	whom?: Whom,
	// (How they came by the ball: see whole.ts.)
	came: Came = "cut",
	// Begun as he has it off the shot, on from there - not free to do anything
	// with it till `busy`, ms - or with it out of bounds, the clock to start as
	// it is caught at `in`.
	begun?: { busy?: number; in?: number },
	// (Who the game has with the ball on the way, if it says: see saidTouches.ts.)
	touches?: { touches: Touches; clock: number; traded?: number },
):
	| {
			frames: TapeFrame[];
			out?: ShotWindow["out"];
			hisRun?: number;
			// (Played as a post-up: postUp.ts.)
			post?: true;
			// What each of them is after through it (see ../aims.ts).
			aims: Map<number, Aim[]>;
	  }
	| undefined => {
	const ta = learnedTa(win);
	const n = Math.round((win.release - ta) / FRAME);
	const toE = framer(win.team);
	const onWhom = whom && byNow(whom);
	const pids = [...ten.keys()];
	const idx = new Map(pids.map((p, i) => [p, i]));
	const rated = new Map(players.map((p) => [p.pid, p.ratings]));
	const holder = idx.get(holderPid);
	const shooter = idx.get(win.shooter);
	if (holder === undefined || shooter === undefined) {
		return undefined;
	}
	const men = menOf(N.settings.rt, players, ten, win.team);
	if (!men[holder]!.off || !men[shooter]!.off) {
		return undefined;
	}
	// (How each got there: where the director had him each tenth of the 2 s
	// before - or, where he has none, the nearest he has; none from before the
	// picture cut to this.)
	const since = shotSince(tl.cuts, ta);
	const hist: [number, number][][] = [];
	for (let k = 0; k <= 20; k++) {
		hist.push(
			pids.map((pid, m) => {
				const tr = tl.tracks.get(pid);
				const p = tr
					? floorSpotOf(tr, Math.max(since, ta - k * FRAME))
					: undefined;
				return p ? toE(p) : (hist[k - 1]?.[m] ?? toE(ten.get(pid)!.at));
			}),
		);
	}
	// (Caught just before the start: how long he has had it - less than 0,
	// still on its way to him.)
	let before: BallSeg | undefined;
	for (const s of tl.ball) {
		if (s.t0 > ta) {
			break;
		}
		if (!(s.kind === "hold" && s.pid === holderPid)) {
			before = s;
		}
	}
	const held =
		before?.kind === "fly" && "pid" in before.to && before.to.pid === holderPid
			? (ta - before.t1) / FRAME
			: undefined;
	// (And how long each has been in the lane by then with nothing to excuse
	// him, since they have had it over half court: rules.ts.)
	const laned = new Array<number>(10).fill(0);
	const over = overSince(tl, win.team, ta);
	const joined = tl.liveJoins?.from ?? -Infinity;
	for (const [m, man] of men.entries()) {
		for (
			let k = 0;
			k <= COUNT && ta - k * FRAME >= Math.max(over, since);
			k++
		) {
			const at = (pid: number, else_: Pt): [number, number] => {
				const tr = tl.tracks.get(pid);
				return toE((tr && floorSpotOf(tr, ta - k * FRAME)) ?? else_);
			};
			const [x, y] = at(pids[m]!, ten.get(pids[m]!)!.at);
			if (
				toLeaveLane(x, y) === 0 ||
				(!man.off &&
					men.some((o) => {
						const [ox, oy] = at(o.pid, ten.get(o.pid)!.at);
						return o.off && Math.hypot(ox - x, oy - y) < ARMS_LENGTH;
					}))
			) {
				break;
			}
			laned[m] = k;
			if (ta - (k + 1) * FRAME < joined) {
				laned[m] = Math.min(COUNT, k + IN_ALREADY);
				break;
			}
		}
	}
	// (The man it starts with: on his dribble if the director has him on it
	// then - unless he has just come down with it off the glass, chinned;
	// if not, had it since his catch.)
	let then: BallSeg | undefined;
	for (const s of tl.ball) {
		if (s.t0 > ta) {
			break;
		}
		then = s;
	}
	const dribbles =
		win.chinned !== true &&
		then?.kind === "hold" &&
		then.pid === holderPid &&
		then.style !== "hold";
	// (Each team's system of play, where the planner has them: systems.ts.)
	const sets = isWhole(N) ? undefined : N.settings.sets;
	const tidOf = (side: Side) => players.find((p) => p.team === side)?.tid;
	const start: LearnedStart = {
		men,
		hist,
		holder,
		// (The whole possession's net goes by what the game says alone: where it
		// says nothing, by who is near whom - see whole.ts tenOf.)
		...(onWhom && (whom.said || !isWhole(N)) ? hasOf(onWhom, pids) : {}),
		...(sets
			? {
					sys: systemsOf(sets, tidOf(win.team), tidOf(win.team === 0 ? 1 : 0)),
				}
			: {}),
		// (Where today's men stand, not 2015-16's: spacing.ts.)
		out: men.map((m) => (m.off ? outMore(rated.get(m.pid), era) : 0)),
		back: deeper(era),
		...(begun?.busy !== undefined
			? { held: (ta - begun.busy) / FRAME }
			: held !== undefined && held < 20
				? { held }
				: {}),
		...(win.chinned ? { board: true } : {}),
		...(dribbles ? { dribbles: true } : {}),
		lane: laned,
		// (The sim's own shot clock at the shot, where its lines carry one, and
		// the window back from it - no more than a full clock.)
		sc:
			win.scShot === undefined
				? shotClockAt(tl, win.team, ta, n / 10)
				: Math.max(n / 10 + 0.5, Math.min(24, win.scShot + n / 10)),
	};
	const ast = win.ast === undefined ? -1 : (idx.get(win.ast) ?? -1);
	// (Caught by the time the director has his shot begin - down into his
	// jumper, gathered into his last strides - not flying in to his hands
	// up at his set point, the shot already on its way up. A lob he goes up
	// to meet is the floor's to throw, as often as NBA ones are: see
	// lobs.ts. Not the director's alley-oop kept - caught up there off
	// whatever pass the engine throws, whenever it gets there.)
	const shot = win.lose
		? undefined
		: tl.tracks
				.get(win.shooter)
				?.acts.find(
					(a) =>
						a.t0 < win.release &&
						a.t1 > win.release &&
						win.release - a.t0 <= SHOT_LEAD,
				);
	// (Or the pass he throws away: in his hands by when his arms go up with it.)
	const throws = win.lose
		? tl.tracks
				.get(win.shooter)
				?.acts.find(
					(a) =>
						a.t0 < win.release &&
						a.t1 > win.release &&
						a.anim.startsWith("pass"),
				)
		: undefined;
	// (The man in on it - who blocks it, fouls him, pokes it loose.)
	const onPid = win.cut?.on ?? win.lose?.on?.pid;
	const on = onPid === undefined ? undefined : idx.get(onPid);
	if (onPid !== undefined && (on === undefined || men[on]!.off)) {
		return undefined;
	}
	// (And on whom, if not the man with it: the man he fouls off the ball.)
	const toPid = win.lose?.on?.to;
	const onTo = toPid === undefined ? shooter : idx.get(toPid);
	if (onTo === undefined || !men[onTo]!.off) {
		return undefined;
	}
	// (Or where: the lane of a pass he jumps.)
	const spot = win.lose?.on?.spot ? toE(win.lose.on.at) : undefined;
	const holds = holdOf(win, n / 10, seed);
	const his = rated.get(win.shooter);
	const posts =
		win.lose || win.ast !== undefined || holder === shooter
			? 0
			: postOdds(
					win.kind,
					shot?.anim ?? "",
					Math.hypot(win.at.x - rimX(win.team), win.at.y - COURT_H / 2),
					(holds?.go ?? n / 10) - 1,
					win.made === true,
					postsHim(
						his,
						rated.get(
							pids.find((pid) => onWhom?.men.get(pid) === win.shooter) ?? -1,
						),
					),
				);
	// (Who comes down with the miss, one of his own.)
	const miss =
		win.made || win.lose
			? undefined
			: boardBall(tl.ball, win.team, win.release, win.shooter);
	const board = miss && idx.get(miss.r);
	const look = win.lose ? undefined : lookOfShot(win, his, seed);
	const result: LearnedResult = {
		shooter,
		...(look ? { look } : {}),
		...(typeof his?.hgt === "number" && typeof his.drb === "number"
			? { rated: { hgt: his.hgt, drb: his.drb } }
			: {}),
		...(board !== undefined && men[board]!.off ? { board } : {}),
		...(hash01(seed, 6607) < posts ? { post: true as const } : {}),
		...(on !== undefined ? { on } : {}),
		...(onTo !== shooter ? { onTo } : {}),
		...(win.cut?.foul ? { onFoul: true as const } : {}),
		...(win.cut && !win.cut.foul ? { onBlock: true as const } : {}),
		...(spot ? { onAt: spot } : {}),
		ast: ast >= 0 && men[ast]!.off ? ast : -1,
		...(win.lose ? {} : { made: win.made }),
		...(win.said === "stepBack" ? { stepsBack: true as const } : {}),
		...(shot?.rim ? { dunks: true as const } : {}),
		...(win.said ? { said: win.said } : {}),
		kind: win.kind,
		t: n / 10,
		// (And the trip's, from the last of the ten over half court.)
		...(win.over !== undefined && !win.lose
			? { trip: Math.max(0.1, (win.release - win.over) / 1000) }
			: {}),
		spot: toE(win.at),
		...holds,
		...(shot ? { catchBy: (win.release - catchedBy(shot)) / 1000 } : {}),
		...(throws ? { catchBy: (win.release - throws.t0) / 1000 } : {}),
	};
	let got: LearnedFrame[] | undefined;
	let gotOut: { m: number; run: number } | undefined;
	let gotReads: Read[] = [];
	let hisRun: number | undefined;
	let post = false;
	let posted = false;
	let gotSets: { m: number; a: number; b: number; u?: number }[] = [];
	const near = (g: { frames: LearnedFrame[] }) => {
		const xy = g.frames.at(-1)!.xy;
		return (
			on === undefined ||
			Math.hypot(
				xy[2 * on]! - (spot?.[0] ?? xy[2 * onTo]!),
				xy[2 * on + 1]! - (spot?.[1] ?? xy[2 * onTo + 1]!),
			) <= ON_NEAR
		);
	};
	// (The whole possession at once, where that is on: whole.ts. Whom he fouls
	// off the ball is where the first of them has him: he goes there.)
	const W = isWhole(N) ? N : undefined;
	const takesOut =
		begun?.in !== undefined
			? { in: (begun.in - ta) / 1000 }
			: begun && came === "made"
				? {}
				: undefined;
	const thrownBy = takesOut && {
		caught:
			takesOut.in === undefined
				? throwsBy(hist[0]![holder]![0]) + IN_AIR
				: Math.round(takesOut.in * 10),
	};
	const said = (
		W && touches
			? saidTouches(touches, {
					holder: holderPid,
					ender: win.shooter,
					n,
					...thrownBy,
				})
			: undefined
	)?.map(({ pid, at }) => ({ m: idx.get(pid) ?? -1, at }));
	const saysWho = said?.every(({ m }) => men[m]?.off) === true;
	// (Two of theirs whose men trade them on the way, if it is once this has begun.)
	const trade =
		whom?.trade && touches?.traded !== undefined
			? {
					of: [
						idx.get(whom.trade[0]) ?? -1,
						idx.get(whom.trade[1]) ?? -1,
					] as const,
					at: n - 10 * (touches.traded - touches.clock),
				}
			: undefined;
	const trades =
		trade && trade.at > 0 && trade.of.every((m) => men[m]?.off)
			? { ...hasOf(whom!, pids), trade }
			: undefined;
	let hisAt: [number, number] | undefined;
	const tries = takesOut ? IN_TRIES : WHOLE_TRIES;
	for (let k = 0; W && !got && k < tries; k++) {
		const g = playWhole(
			W,
			{
				...start,
				ballWas: ballWas(tl, idx, ta),
				came,
				...(takesOut ? { takesOut } : {}),
				...(saysWho ? { said } : {}),
				...(k === 0 ? trades : undefined),
			},
			hisAt ? { ...result, onAt: hisAt } : result,
			seed * 7 + (hisAt ? 0 : k),
		);
		if (!g) {
			continue;
		}
		if (
			g.endHolder === shooter &&
			g.passed &&
			!g.caughtLate &&
			g.fastest <= TOP_RUN &&
			near(g)
		) {
			got = g.frames;
		} else if (onTo !== shooter) {
			const { xy } = g.frames.at(-1)!;
			hisAt = besideHim(xy[2 * onTo]!, xy[2 * onTo + 1]!);
		}
	}
	for (
		let k = 0;
		!isWhole(N) && (got ? result.post && !posted && k < POST_TRIES : k < TRIES);
		k++
	) {
		const g = N.play(N, start, result, seed * 7 + k);
		if (
			g.endHolder === shooter &&
			g.shotMiss <= SPOT_OFF &&
			!g.caughtLate &&
			g.frames.length === n + 1 &&
			near(g) &&
			(!got || g.posted)
		) {
			posted = g.posted;
			got = g.frames;
			gotSets = g.sets;
			gotOut = g.out;
			gotReads = g.reads;
			hisRun = g.hisRun;
			post = g.post;
		}
	}
	if (!got) {
		return undefined;
	}
	// Back to the court, every half tenth: between two of the engine's
	// frames, the curve through the four about them.
	const sgn = rimX(win.team) > COURT_W / 2 ? -1 : 1;
	const back = (x: number, y: number): [number, number] =>
		sgn < 0 ? [COURT_W - x, COURT_H - y] : [x, y];
	const inchesFor = (m: number) => tl.gaits?.get(pids[m]!)?.inches;
	if (W) {
		bounceOn(got, inchesFor, takesOut !== undefined);
	}
	const words = wordsOf(
		got,
		men.map((m) => m.off),
		W ? [] : gotSets,
		// (The whole possession's screens are what its men did, not a plan.)
		W ? gotSets : undefined,
	);
	plantHolds(
		got,
		words,
		shooter,
		!win.lose,
		!win.lose && offHisRun(tl, win) !== undefined,
		held ?? 0,
		inchesFor,
		takesOut !== undefined,
	);
	const at = (f: number, m: number, c: 0 | 1) =>
		got[Math.max(0, Math.min(n, f))]!.xy[2 * m + c]!;
	const mid = (f: number, m: number, c: 0 | 1) =>
		(-at(f - 1, m, c) +
			9 * at(f, m, c) +
			9 * at(f + 1, m, c) -
			at(f + 2, m, c)) /
		16;
	const out: TapeFrame[] = [];
	for (let f = 0; f <= n; f++) {
		for (const h of f < n ? [0, 1] : [0]) {
			const fr = got[f]!;
			const p: TapeFrame["p"] = pids.map((pid, m) => {
				const x = h ? mid(f, m, 0) : at(f, m, 0);
				const y = h ? mid(f, m, 1) : at(f, m, 1);
				const [gx, gy] = back(x, y);
				const dx = at(f + 1, m, 0) - at(f - 1, m, 0);
				const dy = at(f + 1, m, 1) - at(f - 1, m, 1);
				return [
					pid,
					Math.round(gx * 100) / 100,
					Math.round(gy * 100) / 100,
					Math.round(Math.atan2(sgn * dy, sgn * dx) * 100) / 100,
					words[f]![m]!,
					1,
				];
			});
			const b = fr.ball;
			const nb = got[Math.min(n, f + 1)]!.ball;
			const [bx, by] = back(
				h ? (b[0] + nb[0]) / 2 : b[0],
				h ? (b[1] + nb[1]) / 2 : b[1],
			);
			out.push({
				t: f * FRAME + h * HALF,
				f: 1,
				b: [
					Math.round(bx * 100) / 100,
					Math.round(by * 100) / 100,
					Math.round((h ? (b[2] + nb[2]) / 2 : b[2]) * 100) / 100,
					fr.holder >= 0 ? pids[fr.holder]! : -1,
				],
				p,
			});
		}
	}
	return {
		frames: out,
		...(gotOut ? { out: { pid: pids[gotOut.m]!, run: gotOut.run } } : {}),
		...(hisRun === undefined ? {} : { hisRun }),
		...(post ? { post: true as const } : {}),
		aims: new Map(
			men.map((man, m): [number, Aim[]] => [
				man.pid,
				man.off
					? screensOnFloor(
							// (In the way of whoever has the man it is for, as he
							// gets there.)
							gotSets.flatMap((s) => {
								const f = got[Math.min(n, Math.max(0, s.a))]!;
								const whom =
									s.m === m && s.u !== undefined && s.u >= 0
										? pids[f.mu[s.u]!]
										: undefined;
								return whom === undefined || s.b < 0
									? []
									: [{ a: Math.max(0, s.a), b: s.b, whom }];
							}),
							ta,
							FRAME,
						)
					: lostOnFloor(
							aimsOnFloor(
								got.map((fr) => pids[fr.mu[m]!] ?? -1),
								ta,
								FRAME,
							),
							gotReads.filter((q) => q.who === m && q.what === "lost"),
							ta,
							FRAME,
						),
			]),
		),
	};
};
