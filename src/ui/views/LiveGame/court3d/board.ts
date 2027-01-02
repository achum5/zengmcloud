// THE BOARD: a miss off the rim to the man the game says gets it, from where
// all ten really are.
//
// The director throws every shot at the rim and plays the miss off it (see
// physics.ts findShot) toward where it has the rebounder as the shot goes
// up - and then, for a half-court shot, the floor (floor/inGame.ts) moves
// all ten from where they really are, and the ball still came off toward
// a spot nobody was near: the rebounder sprinted in from 12 ft past men of
// theirs with the position (NBA tracking, offensive boards: a man of theirs
// 2+ ft nearer the ball as it hit the rim 58% of the time to the NBA's 29%,
// over 14 ft/s 35% to 8%), or it sat on the floor while he got there.
//
// So for a miss come down with in the air, the shot is thrown again - the
// same miss (rimmed out, bricked, short, long, off the side) - and of the
// ways it can come off, the one he gets to first at an NBA pace from where
// he is, men of theirs not on the spot before him: long off a three to the
// man out on the floor, off the far side to the man on the weak side, up
// over the man boxing him out. Still taken when the game has it (the clock
// true to the sim), by the same man. Worked out once, as the game is staged;
// nothing more every frame.

import {
	attackDir,
	COURT_H,
	COURT_W,
	type Pt,
	rimX,
	type Side,
} from "./geometry.ts";
import type { Finish } from "../../../../common/liveGameWording.basketball.ts";
import type { BallSeg, Fx } from "./director.ts";
import {
	type FoundShot,
	kindOf,
	lingerCost,
	missStyleOf,
	type MissStyle,
	playShot,
	type ShotKind,
	type ShotPlay,
	type ShotWant,
	picked,
	shotTries,
	touchHeard,
	ballInPlay,
} from "./physics.ts";
import {
	type BackUp,
	type Carom,
	caromFrom,
	caromOf,
	farCost,
} from "./carom.ts";
import {
	type Fought,
	handsFor,
	LEG_LEAST,
	meetsAt,
	looseTo,
	type Own,
	ownBack,
	SELF_MOST,
	standing,
	TAP,
	type Taking,
} from "./fight.ts";
import { boxesOut } from "./glass.ts";
import { bodyOf, releaseAt } from "./poses.ts";
import { sameEverywhere } from "./sameMath.ts";
import { hash01 } from "./hash01.ts";
import { hisLeap } from "./upForIt.ts";
import {
	clearOfIt,
	tipLeap,
	tipReach,
	tipsAt,
	tipsFrom,
	upForGrabs,
} from "./tipIn.ts";

type Pt3 = { x: number; y: number; z: number };

const BOARD_G = 32.2;

// As director.ts: up for a rebound, at the top of his jump this long after
// he leaves the floor (ms), the whole of it this long. (For one off the
// floor, on the hop: on the spot this long before.)
export const BOARD_UP_MS = 400;
export const BOARD_JUMP_MS = 1100;
export const BOARD_STRIDE_MS = 150;
// His hands at the top of it over his feet, and out in front of him (ft).
// A man this tall (inches, or a typical one): it is his own arms that get to it.
const handsMemo = new Map<string, { u: number; f: number }>();
const handsOf = (
	anim: "board" | "rebound",
	inches?: number,
): { u: number; f: number } => {
	const key = `${anim}${inches}`;
	let v = handsMemo.get(key);
	if (!v) {
		const { u, f } = sameEverywhere(() =>
			releaseAt(anim, BOARD_UP_MS / BOARD_JUMP_MS, bodyOf(inches)),
		);
		v = { u, f };
		handsMemo.set(key, v);
	}
	return v;
};
export const boardHands = (inches?: number) => handsOf("board", inches);
// Off the floor on the hop, his hands as he takes it (see director.ts
// chaseDown): this high, out in front of him this far - the ball between
// these heights.
let snatchAt: { u: number; f: number } | undefined;
export const snatchHands = (): { u: number; f: number } => {
	snatchAt ??= (() => {
		const v = releaseAt("snatch", 0.36);
		return { u: v.u, f: v.f };
	})();
	return snatchAt;
};
export const SNATCH_MS: [number, number] = [200, 350];
// A hand to it and no more ("rebound"): the same jump, the arms up.
const tipHands = (inches?: number) => handsOf("rebound", inches);
// WHEN NO WAY OFF THE RIM GETS IT TO HIM (or only past men of theirs, flat
// out): a man right under where it comes down - his own, or theirs - gets a
// fingertip to it, and it is knocked out to him. Tried when the best way
// off the rim is as costly as this; as costly as TIP_COST itself. The man
// who tips it is TIP_NEAR of where he goes up for it (ft) as it comes down;
// it flies off his hand to the man who gets it in between TIP_FLY (ms), no
// farther than TIP_FAR (ft).
const TIP_OVER = 1.4;
// (Fought for, and no way of it this good: not.)
const FIGHT_MOST = 5;
// The kinds of miss the game's line on it stands for (see director.ts
// shootAtRim), and how costly a kind other than the one it was.
const kindsFor = (finish: Finish | undefined, was: ShotKind): ShotKind[] =>
	finish === "rimOut"
		? ["rimOut", "rollOut"]
		: finish === "rollOut"
			? ["rollOut", "rimOut"]
			: finish === "brick"
				? ["brick"]
				: finish === "airball" || was === "air"
					? ["air"]
					: ["off", "rimOut", "brick"];
const KIND_COST = 0.3;
// Taken no sooner than this off the rim (s): about as soon as the director
// has a man up for one (see reboundOff).
const LEAST_OFF = 0.04;
const TIP_COST = 1.4;
const TIP_NEAR = 3.5;
const TIP_FLY: [number, number] = [380, 2200];
const TIP_FAR = 30;
// (Off his fingertips no faster across the floor than a tap sends it: see
// ACROSS_MOST in fight.ts. NBA misses, the ball over 5 ft up turning 60
// degrees or more on its way down to the man who gets it, then on 4 ft or
// more to his hands (SportVU 2015-16, 60 games, 263 such: median 10.8 ft/s,
// that the 90th percentile; 21 held out, 95, 17.5). Ours, its flight only as
// long as the game had him take it in, went on off the hand at up to 31
// ft/s - back the way it came, flat, into his hands from the elbow: 20 ft/s
// or more 2.0 a game, NBA 0.47.)
// The second hand on it, this long after the first (ms), and no farther off
// it than he goes in that (ft); and of the first hands, this many looked on
// from.
const SECOND_IN = [240, 320, 420, 540] as const;
const SECOND_FAR = 6;
const SECOND_FROM = 12;
const SECOND_WAYS: readonly Taking[] = ["board", "catchHigh"];
// This much the worse for each foot he is off it.
const TIP_OFF_IT = 0.15;
// Off another's hand than the one it was drawn to be; and up for grabs this
// much longer or shorter than there was time left for (s).
const WHOSE_COST = 0.6;
const LASTS_OFF = 0.5;
// The more men this near where he goes up for it (ft), the more hands up at
// it (NBA: tipped 10% of the time with one within 5 ft of it, 35% with
// five): worth this for each of them, up to so many.
const CROWD = 5;
const CROWD_WORTH = 0.2;
const CROWD_MOST = 4;
const BOARD_BALL_R = 0.39;
// Off the floor it comes up this much of as fast as it came down (and on
// across it at this much of its pace), as the director has it.
const FLOOR_UP = 0.7;
const FLOOR_ON = 0.75;
// Taken off the floor on the hop rather than in the air: as costly as this.
const HOP_COST = 3;
// Taken where he stands (see fight.ts standing), each man that near it as
// costly as this, up to so many: among them he goes up and gets it.
const STAND_COST = 0.3;
const STAND_MOST = 3;
// (And so much for each foot it comes over his hands or under them, drawn in
// to them out of the air.)
const OFF_HANDS = 1;
// How high he goes up for it (ft off the floor, his feet), between these. He meets
// it as high as NBA men meet theirs (see fight.ts meetsAt, upForIt.ts hisLeap): each
// foot higher or lower than that as costly as this. (Nor a hand to it so much higher
// than this.)
const PEAK = [0.15, 2.6] as const;
const HIGHER_COST = 1.5;
const LOWER_COST = 1;
const HOP_LET = 0.5;
const TIP_HIGH = 1;
// Tried this many ways (see physics.ts shotTries).
const BOARD_TRIES = 96;
// (And this many more like the best of those, if it is worse than this.)
const BOARD_LIKE = 96;
const BOARD_GOOD = 0.8;
// NBA rebounders, half-court misses, 21 SportVU games: top speed on the
// way to it median 7.5 ft/s offensive, 6.4 defensive, 90th percentile 13.4 /
// 11.4 - an even pace there, as fast as this costs nothing (ft/s), and this
// much faster as costly as a man of theirs on the spot; past this harder
// still (each ft/s as costly as this), and past this, no.
const PACE_EASY = 6;
const PACE_COST = 4;
const PACE_MOST = 11;
const PACE_HARD = 9;
const PACE_HARD_COST = 0.6;
const LEAVE_COST = 1;
// (One who goes straight back up with it comes in harder: NBA ones 10 ft from
// the rim a second before it gets there, 2.5 as they take it - this much
// more.)
const UP_HARDER = 3;
const UP_LEAVE_COST = 0.3;
// (And past men of theirs nearer it than he was, no costlier than this.)
export const UP_PAST = 1;
// Not on a man of theirs as it gets to the rim, on the way he goes off (see
// leaveFor): as costly as this.
const BOX_COST = 0.4;
// PUT STRAIGHT BACK UP, it is one he gets near enough to do that from: each
// foot too far off as costly as this. (Come down with wherever he was, 15 to
// 25 ft out, he laid it up from out there half a second on, the ball in the
// rim at 100-150 ft/s: one putback in five let go over 6 ft from it.)
const BACK_UP_COST = 0.5;
const TIP_UP_COST = 1.5;
// KNOCKED AWAY OFF HIM soon after he has it, it is one he can bring to where
// that is, the man who does it there: each foot too far off as costly as this.
// (Taken 17 ft from there, the ball shot across the floor to it in a tenth of a
// second, off a man nowhere near him.)
const LOST_COST = 1.5;
// Not off the floor: his spot this far in from the lines at least (ft).
const IN_FROM = 1;

export type BoardMan = {
	pid: number;
	team: Side;
	// Where he is on the floor at t (ms), as near as can be said before
	// anybody has gone anywhere: the glass table, or the director.
	at: (t: number) => Pt;
};

export type BoardAsk = {
	// The shooting side (the rim it attacks), and when the shot is let go.
	side: Side;
	R: number;
	// Out of his hands from here, getting to the rim in between these (ms).
	from: Pt3;
	flight: [number, number];
	// The miss the game had: its kind and how it missed, and when it was
	// decided (the line on it, ms).
	kind: ShotKind;
	// How the game's line has it miss, if it says (see liveGameWording's
	// finishOf) - the kinds of miss that go with that, as the director has
	// them (see shootAtRim).
	finish?: Finish;
	style: MissStyle;
	line: number;
	// When the rebound is come down with (ms) - kept.
	top: number;
	// Who gets it, where he is as it goes up and how fast he is going, and
	// from when he can go after it (ms).
	r: number;
	team: Side;
	P: Pt;
	go: number;
	// How tall he is (inches) and how he jumps (0 to 1), if the game knows.
	inches?: number;
	jmp?: number;
	// His ways to the glass with the rest, on his man, if he is on it - as
	// he has it drawn, then others he may as well have taken: he goes for the
	// ball off one of them, no sooner than he has to (see leaveFor).
	ways?: ((t: number) => Pt)[];
	// Where the director had him come down with it (he is eased back onto
	// the director's way from there).
	was: Pt;
	// Put straight back up by him, tipped or gathered first: where he goes up
	// with it, and how far off that he may be as he comes down with it and
	// still be there for it (ft).
	up?: { how: BackUp; at: Pt; far: number };
	// (Tipped: the way the director had it come off to him, as good as any.)
	had?: FoundShot;
	// Knocked away off him, or lost off him, soon after: where he has it as it
	// goes, and how far off that he may come down with it and be there by then.
	lost?: { at: Pt; far: number };
	others: BoardMan[];
	// Who shot it.
	shooter: number;
	seed: number;
	// Fought for, as the director left the time for it (see fight.ts): a hand
	// on it first, or two, before it comes to him.
	fought?: Fought;
};

// A hand on it, up for it at the top of his jump: who, where the ball is and
// when, where he goes up from, and how high.
export type BoardTip = {
	pid: number;
	at: Pt3;
	t: number;
	spot: Pt;
	peak: number;
};

export type BoardPick = {
	found: FoundShot;
	// Off the floor on the hop (where and when it hits the floor), not in
	// the air.
	hop?: { F: Pt3; land: number };
	// Knocked loose on the way to him, off a man's fingertips - his own,
	// bobbled, or another's - and off another's after that.
	tips?: BoardTip[];
	// How he takes it off the last of them (see fight.ts), and when he is up
	// for it first, if not as he takes it (his own, bobbled) - and how high
	// he goes up for it again then, if he does.
	how?: Taking;
	upAt?: number;
	again?: number;
	// At the rim, out of the play there (ms).
	A: number;
	out: number;
	// The line on it: its last touch on the way to being decided (ms).
	line: number;
	// Where the ball is as he comes down with it, his feet then, and how high
	// he goes.
	C: Pt3;
	spot: Pt;
	peak: number;
	// When he goes for it (ms), and off which of his ways to the glass.
	go: number;
	way: number;
	score: number;
};

// A ball's play at the rim (see physics.ts), its line: the last touch on
// the way to being decided - or that, if none.
export const lineOf = (play: ShotPlay): number =>
	play.touches.filter((h) => h.t <= play.decided).at(-1)?.t ?? play.decided;

// Of the way there, how far along at u of the time: up to speed over the
// first quarter, as fast through the middle, easing off over the last (as
// THE BOARD's man runs to his spot - see floor/inGame.ts).
export const evenRun = (u: number): number => {
	const r = 0.25;
	const top = 1 / (1 - r);
	return u < r
		? (top * u * u) / (2 * r)
		: u > 1 - r
			? 1 - (top * (1 - u) * (1 - u)) / (2 * r)
			: top * (u - r / 2);
};

// UP FOR IT ON THE RUN: from p, going v (ft/s) at t0, to `spot` under the ball
// at `top` the easiest way there is - pushing hardest as he sets off, less and
// less on the way, not at all as he gets there - and on through the air as he
// comes down, pulling up over the last of it. So he is going 1.5 times his
// pace over all of it less half of how he was going, that much the more round
// or out the less it took him in. NBA rebounders' own: 7,655 of them, either
// side's (SportVU 2015-16, 81 games), taking it going 1.5 to 1.6 times their
// pace over the last .6 s less .6 to .7 of how they were going before that,
// however high they took it, within 1.3 ft/s. (Up to one even pace and on at
// it, as he had it, he was still running in at the rim as he took it, and
// stood under it with it.) (`v1` how he is going as he takes it, ft/s; not on
// past the lines.)
// AND WITH THE BALL. Off the rim it goes out over the floor at 6 to 9 ft/s, and
// he is on his way with it already as it comes into his hands: of 3,491 taken
// over 8 ft up, his way is that much (HIS_WAY) of the above and that much
// (BALLS_WAY) of the ball's (`ball`, ft/s). Going out from the rim at .8 ft/s,
// the shooter's own, and off with it from there; ours were still coming in at
// 1.5, and stood where they came down with it.
const HIS_WAY = 0.86;
const BALLS_WAY = 0.09;
export const BOARD_COAST = 0.35;
export type UpTo = { v1: Pt; at: (t: number) => Pt };
export const upTo = (
	p: Pt,
	v: Pt,
	t0: number,
	top: number,
	spot: Pt,
	ball?: Pt,
): UpTo => {
	const T = Math.max(0.15, (top - t0) / 1000);
	const x = spot.x - p.x;
	const y = spot.y - p.y;
	const push = { x: hardest(x, v.x, T), y: hardest(y, v.y, T) };
	const v1 = { x: v.x + (push.x * T) / 2, y: v.y + (push.y * T) / 2 };
	// (As much the faster or slower by then, there all the same.)
	const more = ball
		? {
				x: (HIS_WAY - 1) * v1.x + BALLS_WAY * ball.x,
				y: (HIS_WAY - 1) * v1.y + BALLS_WAY * ball.y,
			}
		: { x: 0, y: 0 };
	v1.x += more.x;
	v1.y += more.y;
	const room = Math.min(
		v1.x > 0 ? (COURT_W - IN_FROM - spot.x) / v1.x : Infinity,
		v1.x < 0 ? (IN_FROM - spot.x) / v1.x : Infinity,
		v1.y > 0 ? (COURT_H - IN_FROM - spot.y) / v1.y : Infinity,
		v1.y < 0 ? (IN_FROM - spot.y) / v1.y : Infinity,
	);
	const on = Math.max(0.05, Math.min(BOARD_COAST, room));
	return {
		v1,
		at: (t) => {
			const s = T + (t - top) / 1000;
			if (s >= T) {
				const k = on * (1 - Math.exp((T - s) / on));
				return { x: spot.x + v1.x * k, y: spot.y + v1.y * k };
			}
			const u = Math.max(0, s);
			const k = (u * u) / 2 - (u * u * u) / (6 * T);
			const m = (u * u * (u - T)) / (T * T);
			return {
				x: p.x + v.x * u + push.x * k + more.x * m,
				y: p.y + v.y * u + push.y * k + more.y * m,
			};
		},
	};
};
// (How the ball goes over the floor into his hands at `top` (ms), ft/s, as he
// takes it out of the air: off the rim, or the last hand on it.)
export const ballsWay = (pick: BoardPick, top: number): Pt | undefined => {
	if (pick.hop || pick.upAt !== undefined) {
		return undefined;
	}
	const tip = pick.tips?.at(-1);
	const from = tip ? tip.at : pick.found.play.end.p;
	const s = (top - (tip ? tip.t : pick.out)) / 1000;
	return s > 0.1
		? { x: (pick.C.x - from.x) / s, y: (pick.C.y - from.y) / s }
		: undefined;
};
// (How hard he pushes off, ft/s a second, to be `d` ft on in T s, going v.)
const hardest = (d: number, v: number, T: number): number =>
	(3 * (d - v * T)) / (T * T);

// When the man who gets it goes to `spot` for it, off which of his ways to
// the glass, from where, how he runs there (see upTo): not till it comes off
// the rim (at A) - before that he is on the glass like the rest of them,
// boxing out his man, as NBA rebounders were (4.2 ft from where they took it
// as it got to the rim) - or as long before that as he needs to be there at
// PACE_EASY, pushing no harder than LEAVE_ACC (ft/s, a second) to get up to
// it. The man it comes to is one whose way had him going there: his own way
// if he can so late, else another he may as well have been on - and of
// those, one that has him on a man of theirs as it gets there (`on`), which
// is worth going this much sooner off (LEAVE_BOX steps): NBA defenders who
// got the board were boxing out half as often again as the ones who did not
// (17% to 12%). (Looked at every LEAVE_STEP ms; `spotOf` where he is to go,
// from P. `still`: stopped there for it, off the floor.)
const LEAVE_STEP = 50;
const LEAVE_ACC = 11;
const LEAVE_BOX = 3;
// (Up to an even run over its first quarter: this times the ft over the
// seconds of it squared.)
const EVEN_ACC = 1 / (0.25 * (1 - 0.25));
const harder = ({ up }: BoardAsk) => (up ? UP_HARDER : 0);
type Leave = { go: number; way: number; P: Pt; v: Pt; pace: number };
const NOT_GOING: Pt = { x: 0, y: 0 };
const leaveFor = (
	ask: BoardAsk,
	spotOf: (P: Pt) => Pt,
	A: number,
	on: readonly boolean[] | undefined,
	still: boolean,
): Leave => {
	const by = still ? ask.top - BOARD_STRIDE_MS : ask.top;
	const first = Math.max(ask.R, ask.go);
	const { ways } = ask;
	let best: Leave = { go: first, way: 0, P: ask.P, v: NOT_GOING, pace: 0 };
	let least = Infinity;
	const look = (go: number, way: number): boolean => {
		const P = ways ? ways[way]!(go) : ask.P;
		const spot = spotOf(P);
		const x = spot.x - P.x;
		const y = spot.y - P.y;
		const s = Math.max(150, by - go) / 1000;
		const was = ways ? ways[way]!(go - LEAVE_STEP) : P;
		const k = 1000 / LEAVE_STEP;
		const v = { x: (P.x - was.x) * k, y: (P.y - was.y) * k };
		let pace: number;
		let push: number;
		if (still) {
			const e = EVEN_ACC / (s * s);
			pace = Math.hypot(x, y) / s;
			push = Math.hypot(x * e - v.x / BOARD_COAST, y * e - v.y / BOARD_COAST);
		} else {
			const px = hardest(x, v.x, s);
			const py = hardest(y, v.y, s);
			pace = Math.hypot(v.x + (px * s) / 2, v.y + (py * s) / 2);
			push = Math.hypot(px, py);
		}
		const hard = Math.max(pace / PACE_EASY, ways ? push / LEAVE_ACC : 0);
		if (hard < least) {
			least = hard;
			best = { go, way, P, v, pace };
		}
		return hard <= 1;
	};
	if (ways) {
		const last = Math.floor(Math.min(A, by - LEAVE_LEAST) / LEAVE_STEP);
		for (let n = last; n * LEAVE_STEP > first; n--) {
			for (const way of ways.keys()) {
				if (
					(!on || on[way] || n <= last - LEAVE_BOX) &&
					look(n * LEAVE_STEP, way)
				) {
					return best;
				}
			}
		}
	}
	look(first, 0);
	return best;
};
// (Gone this long before he has it at the least, ms.)
export const LEAVE_LEAST = 300;

const tooFar = ({ at, far }: { at: Pt; far: number }, spot: Pt): number =>
	Math.max(0, Math.hypot(spot.x - at.x, spot.y - at.y) - far);
// (Too far off to go straight back up with it, or to be where it is knocked
// away off him: see BACK_UP_COST, LOST_COST.)
const backUpCost = ({ up, lost }: BoardAsk, spot: Pt): number =>
	(up
		? tooFar(up, spot) * (up.how === "tip" ? TIP_UP_COST : BACK_UP_COST)
		: 0) + (lost ? tooFar(lost, spot) * LOST_COST : 0);

const inside = (p: Pt, k: number) =>
	p.x >= k && p.x <= COURT_W - k && p.y >= k && p.y <= COURT_H - k;

// Where a ball out of the play at the rim at `p`, going `v`, is s seconds on.
const after = (p: Pt3, v: Pt3, s: number): Pt3 => ({
	x: p.x + v.x * s,
	y: p.y + v.y * s,
	z: p.z + v.z * s - 0.5 * BOARD_G * s * s,
});

export const pickBoard = (asked: BoardAsk): BoardPick | undefined => {
	// (His ways to the glass read off once a moment.)
	const ask: BoardAsk = asked.ways
		? {
				...asked,
				ways: asked.ways.map((way) => {
					const seen = new Map<number, Pt>();
					return (t) => {
						let q = seen.get(t);
						if (!q) {
							q = way(t);
							seen.set(t, q);
						}
						return q;
					};
				}),
			}
		: asked;
	const { side, R, top } = ask;
	const rim = { x: rimX(side), y: COURT_H / 2 };
	const dir = attackDir(side);
	// (Behind the glass: never down there off the rim in the air.)
	const glassX = rimX(side) + dir * 1.25;
	const hands = boardHands(ask.inches);
	// (As much higher or lower than a typical man's they all are.)
	const taller = hands.u - boardHands().u;
	let seed = Math.round(ask.seed * 2 ** 31);
	const rand = () => {
		seed = (seed + 0x6d2b79f5) | 0;
		let x = Math.imul(seed ^ (seed >>> 15), 1 | seed);
		x = (x + Math.imul(x ^ (x >>> 7), 61 | x)) ^ x;
		return ((x ^ (x >>> 14)) >>> 0) / 4294967296;
	};
	// (Missed as it may be, for how the game had it miss: a plain miss off
	// the rim any plain way; rimmed out, rimmed or rolled out.)
	// (And the kind it did miss, if the director found none of those.)
	const kinds = [...new Set([...kindsFor(ask.finish, ask.kind), ask.kind])];
	const want: ShotWant = { made: false, kinds };
	const theirs = ask.others.filter((m) => m.team !== ask.team);
	const mine = ask.others.filter((m) => m.team === ask.team);
	// (Where each is as the ball gets to the rim, and as it is come down
	// with, for the tries that get there then: read once each.)
	const memo = new Map<BoardMan, Map<number, Pt>>();
	const atOf = (m: BoardMan, t: number) => {
		const k = Math.round(t / 25);
		let his = memo.get(m);
		if (!his) {
			his = new Map();
			memo.set(m, his);
		}
		let q = his.get(k);
		if (!q) {
			q = m.at(k * 25);
			his.set(k, q);
		}
		return q;
	};
	// (Which of his ways has him boxing a man of theirs out as it gets to the
	// rim - if any of them does.)
	const onAt = new Map<number, boolean[]>();
	const boxing = (A: number): boolean[] | undefined => {
		if (!ask.ways || ask.team === side) {
			return undefined;
		}
		const t = Math.round(A / LEAVE_STEP) * LEAVE_STEP;
		let on = onAt.get(t);
		if (!on) {
			on = ask.ways.map((way) => {
				const P = way(t);
				return theirs.some((m) => boxesOut(P, atOf(m, t), rim));
			});
			onAt.set(t, on);
		}
		return on.includes(true) ? on : undefined;
	};
	// (How far out it drops, drawn: see carom.ts - he as far from the rim as
	// his way has him as it gets there.)
	const far = Math.hypot(ask.from.x - rim.x, ask.from.y - rim.y);
	const his = ask.ways
		? ask.ways[0]!(R + (ask.flight[0] + ask.flight[1]) / 2)
		: ask.P;
	const drawn = caromFrom(
		ask.shooter,
		R,
		far,
		Math.hypot(his.x - rim.x, his.y - rim.y),
		ask.up?.how,
		ask.team === side,
		!!ask.fought,
	);
	// (Where he is to meet it, drawn too.)
	const outs = Math.hypot(his.x - rim.x, his.y - rim.y);
	const meets = hash01(ask.r * 41 + 13, Math.round(R));
	const hops = meetsAt(outs, meets, hands.u, 0) === undefined;
	let best: BoardPick | undefined;
	const tries: FoundShot[] = [];
	const men = theirs.concat(mine);
	// (Tried again, half as many again a little wider, if none got there.)
	const wide: [number, number] = [ask.flight[0] * 0.95, ask.flight[1] * 1.05];
	// (Tipped back up, it is his as soon as it is off the iron: see tipIn.ts.)
	const tips = ask.up?.how === "tip";
	const reach = tipReach(ask.inches);
	const leaps = tipLeap(ask.r, R, ask.jmp);
	const passes = function* () {
		if (tips && ask.had) {
			yield ask.had;
		}
		yield* shotTries(side, ask.from, ask.flight, want, rand, BOARD_TRIES);
		// (A shade off the best of them, if it is not near what was drawn.)
		if (best && best.score > BOARD_GOOD) {
			yield* shotTries(
				side,
				ask.from,
				ask.flight,
				want,
				rand,
				BOARD_LIKE,
				() => best?.found,
			);
		}
		if (!best || best.score > TIP_OVER) {
			yield* shotTries(side, ask.from, wide, want, rand, BOARD_TRIES / 2);
		}
	};
	// FOUGHT FOR (see fight.ts): of the ways it comes off the rim, one that
	// comes down to a hand there, and off it. (Nobody under any of them: come
	// down with like the rest.)
	if (ask.fought) {
		for (const f of shotTries(
			side,
			ask.from,
			ask.flight,
			want,
			rand,
			BOARD_TRIES,
		)) {
			if (kinds.includes(f.kind)) {
				tries.push(f);
			}
		}
		const tip = tipFor(ask, tries, men, atOf, boxing, drawn);
		if (tip && tip.score < FIGHT_MOST) {
			picked(side, tip.found);
			return tip;
		}
		tries.length = 0;
	}
	for (const f of passes()) {
		const play = f.play;
		if (!kinds.includes(f.kind)) {
			continue;
		}
		tries.push(f);
		const A = R + f.handoff;
		const e = tips ? clearOfIt(play) : play.end;
		const out = A + e.t;
		const s = (top - out) / 1000;
		if (s < (tips ? 0 : LEAST_OFF)) {
			continue;
		}
		let B = after(e.p, e.v, s);
		let hop: BoardPick["hop"];
		let cost = 0;
		let low: Taking | undefined;
		let spot: Pt;
		let peak = B.z - hands.u;
		const tipped = tips
			? tipsAt(side, B, e.v.z - BOARD_G * s, reach, leaps)
			: undefined;
		if (tips && tipped === undefined) {
			continue;
		}
		// (Coming down into his hands, up as high as a man goes - not under
		// the glass, nor off the floor.)
		if (tipped !== undefined) {
			peak = tipped;
			spot = tipsFrom(side, B);
		} else if (
			e.v.z - BOARD_G * s <= 2 &&
			peak >= PEAK[0] &&
			peak <= PEAK[1] &&
			(B.x - glassX) * -dir >= 0.4
		) {
			const back0 = { x: B.x - rim.x, y: B.y - rim.y };
			const bl = Math.hypot(back0.x, back0.y);
			const back =
				bl > 0.5 ? { x: back0.x / bl, y: back0.y / bl } : { x: -dir, y: 0 };
			spot = { x: B.x + back.x * hands.f, y: B.y + back.y * hands.f };
		} else if (
			(low = e.v.z - BOARD_G * s <= 2 ? standing(B.z - taller) : undefined) &&
			(B.x - glassX) * -dir >= 0.4
		) {
			// Down to him where he stands, over his head or at his chest: his
			// hands out to it on his side of it.
			const from = ask.ways ? ask.ways[0]!(A) : ask.P;
			const u0 = { x: from.x - B.x, y: from.y - B.y };
			const ul = Math.hypot(u0.x, u0.y) || 1;
			const { u, f } = handsFor(low);
			spot = { x: B.x + (u0.x / ul) * f, y: B.y + (u0.y / ul) * f };
			peak = 0;
			let crowd = 0;
			for (const m of men) {
				const q = atOf(m, top);
				crowd += Math.hypot(q.x - spot.x, q.y - spot.y) < CROWD ? 1 : 0;
			}
			cost =
				STAND_COST * Math.min(crowd, STAND_MOST) +
				OFF_HANDS * Math.abs(B.z - taller - u);
		} else {
			// Down on the floor first, and up off it into his hands on the hop.
			const fall =
				(e.v.z +
					Math.sqrt(
						e.v.z * e.v.z + 2 * BOARD_G * Math.max(0, e.p.z - BOARD_BALL_R),
					)) /
				BOARD_G;
			const land = out + fall * 1000;
			const s2 = (top - land) / 1000;
			const F = {
				x: e.p.x + e.v.x * fall,
				y: e.p.y + e.v.y * fall,
				z: BOARD_BALL_R,
			};
			const vin = Math.max(0, BOARD_G * fall - e.v.z);
			const h0 = Math.max(
				0.4,
				Math.min(3.2, (FLOOR_UP * vin) ** 2 / (2 * BOARD_G)),
			);
			const up = Math.sqrt(2 * BOARD_G * h0);
			const sn = snatchHands();
			if (s2 < 0.08 || s2 > (2 * up) / BOARD_G || !inside(F, 0.5)) {
				continue;
			}
			B = {
				x: F.x + e.v.x * FLOOR_ON * s2,
				y: F.y + e.v.y * FLOOR_ON * s2,
				z: BOARD_BALL_R + up * s2 - 0.5 * BOARD_G * s2 * s2,
			};
			if (B.z < sn.u - 0.6 || B.z > sn.u + 0.8) {
				continue;
			}
			const from = ask.ways ? ask.ways[0]!(A) : ask.P;
			const u0 = { x: from.x - B.x, y: from.y - B.y };
			const ul = Math.hypot(u0.x, u0.y) || 1;
			spot = { x: B.x + (u0.x / ul) * sn.f, y: B.y + (u0.y / ul) * sn.f };
			hop = { F, land };
			peak = 0;
			cost = hops ? 0 : HOP_COST;
		}
		if (!inside(spot, IN_FROM)) {
			continue;
		}
		// His run to it: as late as he can go, off which of his ways.
		const on = boxing(A);
		const { go, way, P, v, pace } = leaveFor(ask, () => spot, A, on, !!hop);
		if (pace > PACE_MOST + harder(ask)) {
			continue;
		}
		let score =
			cost +
			farCost(caromOf(play, rim), drawn) +
			Math.max(0, pace - PACE_EASY - harder(ask)) / PACE_COST +
			Math.max(0, pace - PACE_HARD - harder(ask)) * PACE_HARD_COST;
		// (Off his man for it before it is there.)
		score +=
			(Math.max(0, A - go) / 1000) * (ask.up ? UP_LEAVE_COST : LEAVE_COST);
		if (on && !on[way]) {
			score += BOX_COST;
		}
		// As it gets to the rim: how far he still is from the spot, and the
		// nearest of theirs.
		const at = go < A ? upTo(P, v, go, top, spot).at(A) : P;
		const meAtRim = Math.hypot(spot.x - at.x, spot.y - at.y);
		let them = Infinity;
		let onIt = Infinity;
		for (const m of theirs) {
			const q = atOf(m, A);
			them = Math.min(them, Math.hypot(q.x - spot.x, q.y - spot.y));
			const q2 = atOf(m, top);
			onIt = Math.min(onIt, Math.hypot(q2.x - spot.x, q2.y - spot.y));
		}
		// (As high as men meet theirs.)
		if (!hop && !tips) {
			const off = Math.hypot(spot.x - rim.x, spot.y - rim.y);
			const up = hisLeap(ask.r, R, ask.jmp, off, onIt);
			const to = meetsAt(outs, meets, hands.u, up);
			const d = to === undefined ? 0 : B.z - to;
			score +=
				to === undefined ? HOP_LET : d > 0 ? d * HIGHER_COST : -d * LOWER_COST;
		}
		// (A man of theirs nearer it as it comes off: he has to go round
		// him - up over him, a little nearer.)
		score += Math.min(
			ask.up ? UP_PAST : Infinity,
			Math.max(0, meAtRim - them - 1) / 2,
		);
		// (One of theirs stood on the spot as he goes up.)
		score += Math.max(0, 3 - onIt) * 0.4;
		// (Nor a man of his own there before him.)
		let mate = Infinity;
		for (const m of mine) {
			const q = atOf(m, top);
			mate = Math.min(mate, Math.hypot(q.x - spot.x, q.y - spot.y));
		}
		score += Math.max(0, 2.5 - mate) * 0.3;
		// (Missed the way it was to: and on time.)
		if (missStyleOf(side, ask.from, play) !== ask.style) {
			score += 0.5;
		}
		if (f.kind !== ask.kind) {
			score += KIND_COST;
		}
		const line = A + lineOf(play);
		score += Math.abs(line - ask.line) / 400;
		score += Math.max(0, play.decided - 1600) / 2000 + lingerCost(play);
		// (As near the director's spot as can be: he is eased back onto it
		// from there with the ball.)
		score += Math.hypot(spot.x - ask.was.x, spot.y - ask.was.y) / 15;
		score += backUpCost(ask, spot);
		if (!best || score < best.score) {
			best = {
				found: f,
				A,
				out,
				line,
				C: B,
				spot,
				peak,
				go,
				way,
				score,
				...(low ? { how: low } : {}),
				...(hop ? { hop } : {}),
			};
		}
	}
	// (No way of it to his hand up there: as the director had it.)
	if (!best && tips) {
		return undefined;
	}
	if ((!best || best.score > TIP_OVER) && !tips) {
		const tip = tipFor(ask, tries, men, atOf, boxing, drawn);
		if (tip && (!best || tip.score < best.score)) {
			best = tip;
		}
	}
	if (best) {
		best.found = tips ? upForGrabs(side, best.found) : picked(side, best.found);
	}
	return best;
};

// The way off the rim (of those tried) that comes down to a man's
// fingertips right where he is, and on off them to the man who gets it - his
// own, up for it himself and it out of his hands, or another's.
type First = {
	f: FoundShot;
	A: number;
	out: number;
	tip: BoardTip;
	// Into his own hands again.
	own?: Own;
	// (What it costs before he is looked at.)
	score: number;
};
const tipFor = (
	ask: BoardAsk,
	tries: FoundShot[],
	men: BoardMan[],
	atOf: (m: BoardMan, t: number) => Pt,
	boxing: (A: number) => boolean[] | undefined,
	drawn: Carom,
): BoardPick | undefined => {
	const { side, top, fought } = ask;
	const rim = { x: rimX(side), y: COURT_H / 2 };
	const dir = attackDir(side);
	const glassX = rimX(side) + dir * 1.25;
	const th = tipHands();
	const least = fought ? LEG_LEAST * 1000 : TIP_FLY[0];
	const tapAt = (n: number) => fought?.taps[n] ?? TAP;
	// Up for it with the ball at B: where he goes up from.
	const under = (B: Pt3): Pt | undefined => {
		if ((B.x - glassX) * -dir < 0.4) {
			return undefined;
		}
		const b0 = { x: B.x - rim.x, y: B.y - rim.y };
		const bl = Math.hypot(b0.x, b0.y);
		const back = bl > 0.5 ? { x: b0.x / bl, y: b0.y / bl } : { x: -dir, y: 0 };
		const spot = { x: B.x + back.x * th.f, y: B.y + back.y * th.f };
		return inside(spot, IN_FROM) ? spot : undefined;
	};
	const firsts: First[] = [];
	for (const f of tries) {
		const play = f.play;
		const A = ask.R + f.handoff;
		const out = A + play.end.t;
		const e = play.end;
		let base: number | undefined;
		for (let t = out + 80; t <= top - least; t += 40) {
			if (top - t > TIP_FLY[1]) {
				continue;
			}
			const s = (t - out) / 1000;
			const at = after(e.p, e.v, s);
			const peak = at.z - th.u;
			if (peak < PEAK[0]) {
				break;
			}
			if (e.v.z - BOARD_G * s > 2 || peak > PEAK[1]) {
				continue;
			}
			const spot = under(at);
			if (!spot) {
				continue;
			}
			if (base === undefined) {
				base = (fought ? 0 : TIP_COST) + farCost(caromOf(play, rim), drawn);
				if (missStyleOf(side, ask.from, play) !== ask.style) {
					base += 0.5;
				}
				if (f.kind !== ask.kind) {
					base += KIND_COST;
				}
				base += Math.abs(A + lineOf(play) - ask.line) / 400;
				base += Math.max(0, play.decided - 1600) / 2000 + lingerCost(play);
			}
			const lasts = (top - t) / 1000;
			const tooHigh = Math.max(0, peak - TIP_HIGH) * HIGHER_COST;
			// (Where the most of them are, and for as long as there was time.)
			let near = TIP_NEAR;
			let who: BoardMan | undefined;
			let crowd = 0;
			for (const m of men) {
				const q = atOf(m, t - BOARD_UP_MS);
				const d = Math.hypot(q.x - spot.x, q.y - spot.y);
				crowd += d < CROWD ? 1 : 0;
				if (d < near) {
					near = d;
					who = m;
				}
			}
			const score =
				base +
				tooHigh +
				(fought
					? Math.abs(lasts - fought.lasts) / LASTS_OFF -
						Math.min(crowd, CROWD_MOST) * CROWD_WORTH
					: 0);
			// (Out of his own hands, and back into them.)
			if (fought?.taps.length === 1 && lasts <= SELF_MOST) {
				const own = ownBack(
					at.z,
					peak,
					lasts,
					tapAt(0),
					boardHands(ask.inches).u,
				);
				if (own) {
					firsts.push({
						f,
						A,
						out,
						tip: { pid: ask.r, at, t, spot, peak },
						own,
						score:
							score + own.cost + (fought.whose === "self" ? 0 : WHOSE_COST),
					});
				}
			}
			// (The man right there, not up with the shot.)
			if (who) {
				const whose = who.team === ask.team ? "mate" : "other";
				firsts.push({
					f,
					A,
					out,
					tip: { pid: who.pid, at, t, spot, peak },
					score:
						score +
						near * TIP_OFF_IT +
						(fought && fought.whose !== whose ? WHOSE_COST : 0),
				});
			}
		}
	}
	firsts.sort((a, b) => a.score - b.score);
	let best: BoardPick | undefined;
	const take = (
		a: First,
		score: number,
		{ go, way }: Leave,
		pick: Pick<BoardPick, "C" | "spot" | "peak" | "tips"> & Partial<BoardPick>,
	) => {
		if (!best || score < best.score) {
			best = {
				found: a.f,
				A: a.A,
				out: a.out,
				line: a.A + lineOf(a.f.play),
				go,
				way,
				score,
				...pick,
			};
		}
	};
	const wayCost = (a: First, leave: Leave, spot: Pt) => {
		const on = boxing(a.A);
		return (
			Math.max(0, leave.pace - PACE_EASY) / PACE_COST +
			Math.max(0, leave.pace - PACE_HARD) * PACE_HARD_COST +
			(on && !on[leave.way] ? BOX_COST : 0) +
			Math.hypot(spot.x - ask.was.x, spot.y - ask.was.y) / 15 +
			backUpCost(ask, spot)
		);
	};
	// Back into his own hands as he comes down, or up again.
	const again = (a: First, own: Own) => {
		const { at, t, spot } = a.tip;
		const leave = leaveFor(
			{ ...ask, top: t },
			() => spot,
			a.A,
			boxing(a.A),
			false,
		);
		if (leave.pace > PACE_MOST) {
			return;
		}
		const down = upTo(leave.P, leave.v, leave.go, t, spot).at(top);
		take(a, a.score + wayCost(a, leave, spot), leave, {
			C: {
				x: down.x - (spot.x - at.x),
				y: down.y - (spot.y - at.y),
				z: own.z,
			},
			spot,
			peak: Math.max(PEAK[0], at.z - tipHands(ask.inches).u),
			how: "board",
			upAt: t,
			...(own.again === undefined ? {} : { again: own.again }),
			tips: [a.tip],
		});
	};
	// Off the last hand on it (the first, or one after it) into his: from
	// where he is as he goes, his way to it.
	const last = (a: First, tips: BoardTip[], cost: number) => {
		const by = tips.at(-1)!;
		const { at, t } = by;
		const s = (top - t) / 1000;
		const tap = tapAt(tips.length - 1);
		const own = boardHands(ask.inches).u;
		const leave = leaveFor(
			ask,
			(q) => looseTo(at, s, q, tap, by, undefined, own)?.spot ?? q,
			a.A,
			boxing(a.A),
			false,
		);
		const to = looseTo(at, s, leave.P, tap, by, undefined, own);
		if (
			!to ||
			leave.pace > PACE_MOST ||
			Math.hypot(at.x - to.spot.x, at.y - to.spot.y) > TIP_FAR ||
			!inside(to.spot, IN_FROM)
		) {
			return;
		}
		take(a, a.score + cost + to.cost + wayCost(a, leave, to.spot), leave, {
			C: to.C,
			spot: to.spot,
			peak: to.peak,
			how: to.how,
			tips,
			...(to.hop ? { hop: { F: to.hop.F, land: t + to.hop.s * 1000 } } : {}),
		});
	};
	// TWICE: off that hand to another there, and off his to the man who gets
	// it.
	if (fought && fought.taps.length > 1) {
		for (const a of firsts.slice(0, SECOND_FROM)) {
			for (const ms of SECOND_IN) {
				const t = a.tip.t + ms;
				if (top - t < least) {
					break;
				}
				for (const m of men) {
					if (m.pid === a.tip.pid) {
						continue;
					}
					const q = atOf(m, t - BOARD_UP_MS);
					if (
						Math.hypot(q.x - a.tip.at.x, q.y - a.tip.at.y) >
						SECOND_FAR + th.f
					) {
						continue;
					}
					const to = looseTo(
						a.tip.at,
						ms / 1000,
						q,
						tapAt(0),
						a.tip,
						SECOND_WAYS,
					);
					if (!to || Math.hypot(to.spot.x - q.x, to.spot.y - q.y) > TIP_NEAR) {
						continue;
					}
					last(
						a,
						[
							a.tip,
							{
								pid: m.pid,
								at: to.C,
								t,
								spot: to.spot,
								peak: Math.max(PEAK[0], to.peak),
							},
						],
						to.cost,
					);
				}
			}
		}
		if (best) {
			return best;
		}
	}
	for (const a of firsts) {
		if (best && (best as BoardPick).score <= a.score) {
			break;
		}
		if (a.own) {
			again(a, a.own);
		} else {
			last(a, [a.tip], 0);
		}
	}
	return best;
};

// The miss as the game had it, off the ball's way from the release (see
// director.ts playAtRim): out of the shooter's hands (`at`, the shot's fly),
// played at the rim (the path after it), off the rim into the rebounder's
// hands (a fly to him) - and him with it. Undefined unless it is just that.
export type BoardBall = {
	shot: number;
	// The ball in his hands (its index), and whether it came off the floor.
	hold: number;
	hop: boolean;
	// Off a man's hand on the way (see fight.ts), and how long after that he
	// has it (ms).
	fought?: number;
	r: number;
	top: number;
	A: number;
	from: Pt3;
	flight: [number, number];
	play: ShotPlay;
	had: FoundShot;
};
// (Over this high (ft) it is off a hand, not the floor.)
const HAND_OVER = 3;
export const boardBall = (
	ball: readonly BallSeg[],
	side: Side,
	R: number,
	shooter: number,
): BoardBall | undefined => {
	const i = ball.findIndex(
		(b) =>
			b.kind === "fly" &&
			b.t0 === R &&
			"pid" in b.from &&
			b.from.pid === shooter &&
			!("pid" in b.to),
	);
	const s1 = ball[i];
	const s2 = ball[i + 1];
	// Off the rim into his hands - or off a hand on the way, or down on the
	// floor, and up off it into them on the hop.
	const s3 = ball[i + 2];
	let k = i + 2;
	let hand: number | undefined;
	let hop = false;
	for (; k < i + 5; k++) {
		const s = ball[k];
		if (
			s?.kind !== "fly" ||
			"pid" in s.to ||
			"pid" in s.from ||
			ball[k + 1]?.t0 !== s.t1
		) {
			break;
		}
		if (s.to.z > HAND_OVER) {
			hand = s.t1;
		} else {
			hop = true;
		}
	}
	const s4 = ball[k];
	const s5 = ball[k + 1];
	if (
		s1?.kind !== "fly" ||
		"pid" in s1.to ||
		s2?.kind !== "path" ||
		s2.t0 !== s1.t1 ||
		s3?.kind !== "fly" ||
		"pid" in s3.from ||
		s4?.kind !== "fly" ||
		"pid" in s4.from ||
		!("pid" in s4.to) ||
		s4.to.pid === shooter ||
		s5?.kind !== "hold" ||
		s5.pid !== s4.to.pid ||
		s5.t0 !== s4.t1
	) {
		return undefined;
	}
	// Back from where the play at the rim took it over, to his hands: a
	// thrown ball, straight on across the floor, up and down under gravity.
	const p = s1.to;
	const v = s2.v0;
	const tau = (s1.t1 - R) / 1000;
	if (!(tau > 0)) {
		return undefined;
	}
	const from = {
		x: p.x - v.x * tau,
		y: p.y - v.y * tau,
		z: p.z - v.z * tau - 0.5 * BOARD_G * tau * tau,
	};
	// (Getting to the rim's height in about as long as it did.)
	const vz0 = v.z + BOARD_G * tau;
	const under = vz0 * vz0 - 2 * BOARD_G * (10 - from.z);
	const T = under > 0 ? (vz0 + Math.sqrt(under)) / BOARD_G : tau;
	const play = playShot(side, p, v);
	return {
		shot: i,
		hold: k + 1,
		hop,
		...(hand === undefined ? {} : { fought: s4.t1 - hand }),
		r: s4.to.pid,
		top: s4.t1,
		A: s1.t1,
		from,
		flight: [T * 950, T * 1050],
		play,
		had: {
			aim: {
				x: from.x + v.x * T,
				y: from.y + v.y * T,
				z: from.z + vz0 * T - 0.5 * BOARD_G * T * T,
			},
			flight: T * 1000,
			handoff: tau * 1000,
			p,
			v,
			play,
			kind: kindOf(play),
		},
	};
};

// The ball put on the way picked (see pickBoard): out of his hands, at the
// rim, off it to the rebounder - taken when it was - and the rim shaking
// each time it hits it, not when the old one did.
export const boardOnBall = (
	tl: { ball: BallSeg[]; fx: Fx[] },
	at: BoardBall,
	pick: BoardPick,
	rimSide: Side,
	spinPerS: number,
) => {
	const s1 = tl.ball[at.shot]!;
	const s2 = tl.ball[at.shot + 1]!;
	const s4 = tl.ball[at.hold - 1]!;
	if (s1.kind !== "fly" || s2.kind !== "path" || s4.kind !== "fly") {
		return;
	}
	const f = pick.found;
	const oldA = s2.t0;
	const oldOut = s2.t1;
	const e = { ...f.play.end.p };
	// (Off a man's fingertips, or the floor, on the way.)
	const off: BallSeg[] = [];
	let from = e;
	let t0 = pick.out;
	for (const mid of [
		...(pick.tips ?? []),
		...(pick.hop ? [{ at: pick.hop.F, t: pick.hop.land, pid: undefined }] : []),
	]) {
		off.push({
			kind: "fly",
			t0,
			t1: mid.t,
			from,
			to: { ...mid.at },
			...(mid.pid === undefined ? {} : { by: mid.pid }),
		});
		from = { ...mid.at };
		t0 = mid.t;
	}
	off.push({ ...s4, t0, from });
	tl.ball.splice(
		at.shot,
		at.hold - at.shot,
		{ ...s1, t1: pick.A, to: { ...f.p } },
		{
			...ballInPlay(f.play, pick.A),
			v0: f.v,
			roll0: (spinPerS * f.handoff) / 1000,
			spin: spinPerS,
			way: Math.atan2(f.p.y - at.from.y, f.p.x - at.from.x),
		},
		...off,
	);
	// (The old one's clanks off, on the same rim.)
	let rim = rimSide;
	const kept = tl.fx.filter((x) => {
		const gone = x.kind === "clank" && x.t >= oldA - 1 && x.t <= oldOut + 1;
		if (gone && x.rim !== undefined) {
			rim = x.rim;
		}
		return !gone;
	});
	for (const h of f.play.touches) {
		if (h.t <= f.play.decided + 1) {
			kept.push({ kind: "clank", t: pick.A + h.t, rim, ...touchHeard(h) });
		}
	}
	kept.sort((a, b) => a.t - b.t);
	tl.fx.length = 0;
	tl.fx.push(...kept);
};
