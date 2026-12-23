// THE LEARNED ENGINE IN THE GAME (see README.md): a shot's half-court
// possession played by the engine from where the director has the ten as it
// begins - the last 2 s of how each got there, who has it, the shot clock -
// to the game's word: the same man lets it go on the tick, from the spot
// the game has, off the same man's pass. Laid out as the floor lays its
// frames (floor/floor.ts's TapeFrame), so the floor's splice puts it in.

import type { BallSeg, CourtPlayer, CourtTimeline } from "../director.ts";
import { floorSpotOf } from "../evaluate.ts";
import { COURT_H, COURT_W, type Pt, rimX, type Side } from "../geometry.ts";
import type { TapeFrame } from "../floor/floor.ts";
import type { ShotWindow } from "../floor/inGame.ts";
import {
	type LearnedFrame,
	type LearnedResult,
	type LearnedStart,
	playLearned,
	RIM_X,
	RIM_Y,
} from "./engine.ts";
import { firstBounceOdds } from "./firstBounce.ts";
import { hash01 } from "../stepper.ts";
import { inchesOf, stepsPerSecond } from "../possession/gait.ts";
import { goAt, heldOdds } from "./holds.ts";
import type { Nets } from "./nets.ts";
import { passAirMs } from "./passAir.ts";
import { ratedInputs } from "../rated/inputs.ts";
import { deeper, outMore } from "./spacing.ts";
import { systemsOf } from "./systems.ts";

// Tries at it (another draw each) before the director keeps his.
const TRIES = 3;
// The man who blocks it, fouls him or pokes it loose this near him (feet)
// as it ends, or the director keeps his.
const ON_NEAR = 4;
// Let go no farther than this from where the game has it (feet).
const SPOT_OFF = 2;
// The engine's frames are a tenth apart; the floor's half that.
const FRAME = 100;
const HALF = 50;
// The shooter caught it this long before his shot at the most (tenths), he
// shoots it off the catch, no bounce first. (NBA, 13 games: of shots caught
// from a mate 0.6 to 1.2 s before the shot 7% had a dribble first, 1.2 to
// 1.5 s 56%, 1.5 to 2 s 89%.)
const CATCH_SHOOT = 12;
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
	shooter: number,
	// The man it starts with: already on his dribble, or had it this many
	// tenths (caught just before the start, or off a board, chinned).
	first: { bounced: boolean; had: number },
	// The window ends in his shot (not a turnover), and its draws.
	shoots: boolean,
	seed: number,
	// (The screens the engine had set: who, and the frames he stood on it.)
	sets: { m: number; a: number; b: number; u?: number }[] = [],
	inchesFor: (m: number) => number | undefined = () => undefined,
): string[][] => {
	const n = frames.length;
	const way = frames.map((fr) => fr.xy);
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
	const screening = screensOf(frames, O, D, pace, dist, sets);
	// (Caught: held till his first bounce, if it comes, as NBA men's came
	// - see firstBounce.ts - then bounced till he lets it go. The man it
	// starts with as the director has him. The shooter's own last catch,
	// his shot that soon after it: caught and shot, not bounced first -
	// what steps he takes with it are seen to by noCarry.ts.)
	const ends = new Int32Array(n);
	for (let f = n - 1; f >= 0; f--) {
		const h = frames[f]!.holder;
		ends[f] = f + 1 < n && frames[f + 1]!.holder === h ? ends[f + 1]! : f;
	}
	const [rx, ry] = [RIM_X, RIM_Y];
	let caught = -1;
	for (let f = n - 1; f > 0; f--) {
		if (frames[f]!.holder === shooter && frames[f - 1]!.holder !== shooter) {
			caught = f;
			break;
		}
	}
	const shotOff = caught > 0 && n - 1 - caught <= CATCH_SHOOT;
	let had = frames[0]?.holder ?? -1;
	let since = -first.had;
	let bounced = first.bounced;
	let went = 0;
	// (Off with it from here, if not before: see setsOffAt.)
	const offWith = (m: number, f: number): number =>
		m < 0
			? Infinity
			: setsOffAt(
					way,
					m,
					f,
					ends[f]!,
					f === 0 && first.had >= HAD_STOPPED,
					inchesFor(m),
				);
	let goes = offWith(had, 0);
	return frames.map((fr, f) => {
		if (fr.holder !== had) {
			had = fr.holder;
			since = f;
			bounced = false;
			went = 0;
			goes = offWith(had, f);
		}
		return off.map((o, m) => {
			const v = pace(f, m);
			if (o) {
				if (fr.holder === m) {
					if (shotOff && m === shooter && f >= caught) {
						return "hold";
					}
					if (!bounced) {
						const xy = fr.xy;
						if (f > since && f > 0) {
							const w = frames[f - 1]!.xy;
							went += Math.hypot(
								xy[2 * m]! - w[2 * m]!,
								xy[2 * m + 1]! - w[2 * m + 1]!,
							);
						}
						let room = Infinity;
						for (const d of D) {
							room = Math.min(room, dist(f, m, d));
						}
						const end = ends[f]!;
						bounced =
							f >= goes ||
							hash01(seed * 31 + m, f) <
								firstBounceOdds({
									since: Math.max(0, f - since) / 10,
									left: (end - f) / 10,
									pace: v,
									room,
									rim: Math.hypot(xy[2 * m]! - rx, xy[2 * m + 1]! - ry),
									shot: shoots && m === shooter && end === n - 1,
									went,
								});
					}
					return bounced ? "dribble" : "hold";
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
		});
	});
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
// see firstBounce.ts (how far he has come with it, how fast) and noCarry.ts.
// (Steps counted as noCarry.ts counts them; slower than STOOD_PACE ft/s, he
// has stopped.)
const GATHER_STEPS = 2;
const STOOD_PACE = 1.5;
const EASE_BACK = 5;
const EASE_TOP = 18;
// (The man it starts with, had it this long already (tenths): stopped.)
const HAD_STOPPED = 5;
// (A pass thrown hard, of all those that far: see passRoll in passAir.ts.)
const QUICK_PASS = 0.85;

// (The tenth his gather is done, of a touch from tenth c to tenth e.)
const gatheredBy = (
	way: readonly ArrayLike<number>[],
	m: number,
	c: number,
	e: number,
	height: number | undefined,
): number => {
	const inches = inchesOf(height);
	let steps = 0;
	for (let k = c; k < e; k++) {
		const a = way[k]!;
		const b = way[k + 1]!;
		const v =
			Math.hypot(b[2 * m]! - a[2 * m]!, b[2 * m + 1]! - a[2 * m + 1]!) * 10;
		if (k > c && v < STOOD_PACE) {
			return k;
		}
		steps += stepsPerSecond("walk", v, inches) / 10;
		if (steps >= GATHER_STEPS) {
			return k + 1;
		}
	}
	return e;
};

// AND HE GOES NOWHERE WITH IT IN HIS HANDS. Where the engine has him on his
// way from there - further off than his hips get from a pivot foot, OFF_IT
// feet - he puts it on the floor as he sets off, his last tenth within a foot
// of it: his way is the engine's all along. (Drawn by firstBounce.ts alone,
// one touch in twenty stood on it while the engine walked him 4 to 28 ft on,
// then had it to make up: a passer at 28 ft/s, a man at 34 into a foul.) Not
// with less than BOUNCE_ROOM tenths of it left: that is a step into his pass.
const OFF_IT = 4;
const SETS_OFF = 1;
const BOUNCE_ROOM = 4;
export const setsOffAt = (
	way: readonly ArrayLike<number>[],
	m: number,
	c: number,
	e: number,
	stood: boolean,
	height: number | undefined,
): number => {
	const g = stood ? c : gatheredBy(way, m, c, e, height);
	const px = way[g]![2 * m]!;
	const py = way[g]![2 * m + 1]!;
	let off = g;
	for (let k = g; k <= e; k++) {
		const d = Math.hypot(way[k]![2 * m]! - px, way[k]![2 * m + 1]! - py);
		if (d <= SETS_OFF) {
			off = k;
		} else if (d > OFF_IT) {
			return e - off >= BOUNCE_ROOM ? off + 1 : Infinity;
		}
	}
	return Infinity;
};

const plantHolds = (
	frames: LearnedFrame[],
	words: string[][],
	shooter: number,
	shoots: boolean,
	had: number,
	inchesFor: (m: number) => number | undefined,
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
	// put off the engine's way for him by (ox, oy) as much as w says - or no
	// faster than it had him going anyway.)
	const easy = (
		m: number,
		a: number,
		b: number,
		ox: number,
		oy: number,
		w: (k: number) => number,
	): boolean => {
		let top = EASE_TOP;
		let goes = 0;
		for (let k = a; k < b; k++) {
			const dx = eng[k + 1]![2 * m]! - eng[k]![2 * m]!;
			const dy = eng[k + 1]![2 * m + 1]! - eng[k]![2 * m + 1]!;
			const d = w(k + 1) - w(k);
			top = Math.max(top, Math.hypot(dx, dy) * 10);
			goes = Math.max(goes, Math.hypot(dx + ox * d, dy + oy * d) * 10);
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
		const shot = shoots && m === shooter && e === n - 1;
		// His gather: to where he has stopped, or taken his steps with it.
		let g =
			c === 0 && had >= HAD_STOPPED
				? c
				: gatheredBy(eng, m, c, e, inchesFor(m));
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
					: !easy(m, c, g, ox, oy, (k) => (k - c) / (g - c));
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
		for (let k = g; k <= e; k++) {
			move(k, m, px - eng[k]![2 * m]!, py - eng[k]![2 * m + 1]!);
		}
		// (Thrown, it leaves his hands when the floor throws it: no sooner
		// than an NBA pass that far, thrown hard, is in the air before the
		// catch - see passAir.ts - however long the engine had it in the air.
		// Planted till then.)
		let r = e + 1;
		if (r < n && frames[r]!.holder < 0) {
			let c2 = r;
			while (c2 < n && frames[c2]!.holder < 0) {
				c2++;
			}
			const j = c2 < n ? frames[c2]!.holder : -1;
			if (j >= 0) {
				const d = Math.hypot(eng[c2]![2 * j]! - px, eng[c2]![2 * j + 1]! - py);
				const need = passAirMs("straight", d, QUICK_PASS);
				r = Math.max(r, c2 - Math.round(need / 100));
			}
		}
		for (let k = e + 1; k < r; k++) {
			move(k, m, px - eng[k]![2 * m]!, py - eng[k]![2 * m + 1]!);
		}
		// (Back onto the engine's way for him from there.)
		const ox = px - eng[r - 1]![2 * m]!;
		const oy = py - eng[r - 1]![2 * m + 1]!;
		// (A smoothstep's top pace is 1.5 times its mean.)
		let back = Math.max(
			EASE_BACK,
			Math.ceil((15 * Math.hypot(ox, oy)) / EASE_TOP) - 1,
		);
		const left = (k: number): number => {
			const u = Math.min(1, (k - r + 1) / (back + 1));
			return 1 - u * u * (3 - 2 * u);
		};
		while (r + back < n && !easy(m, r - 1, r + back, ox, oy, left)) {
			back++;
		}
		for (let k = r; k < n && k < r + back; k++) {
			const x = eng[k]![2 * m]! + ox * left(k);
			const y = eng[k]![2 * m + 1]! + oy * left(k);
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

// THE TURNOVERS THE ENGINE PLAYS UP TO: the man who loses it with it there
// as the game takes it, nobody else in on it - thrown away, a travel, the
// shot clock - so the half court before it is the engine's, as a shot's is,
// not the director's script (Alex 2026-12-05: a man wide open at the block,
// the paint empty, throwing it away).
export const learnedLoss = (win: ShotWindow): boolean =>
	win.lose?.how === "keep";

// The window's start put on the tenth before the shot, so the engine's
// frames fall on it.
export const learnedTa = (win: ShotWindow): number =>
	win.release - Math.floor((win.release - win.ta) / FRAME) * FRAME;

// The floor's frames for the window - from learnedTa(win) to the shot, t
// from then - or none if the engine could not get there.
export const learnedFrames = (
	N: Nets,
	tl: CourtTimeline,
	players: readonly CourtPlayer[],
	win: ShotWindow,
	ten: Map<number, { team: Side; at: Pt }>,
	holderPid: number,
	seed: number,
	era?: number,
	// (Whom each defender has this trip: see ../pickUps.ts.)
	onWhom?: ReadonlyMap<number, number>,
):
	| { frames: TapeFrame[]; out?: ShotWindow["out"]; hisRun?: number }
	| undefined => {
	const ta = learnedTa(win);
	const n = Math.round((win.release - ta) / FRAME);
	const toE = framer(win.team);
	const pids = [...ten.keys()];
	const idx = new Map(pids.map((p, i) => [p, i]));
	const pos = new Map(players.map((p) => [p.pid, p.pos]));
	const rated = new Map(players.map((p) => [p.pid, p.ratings]));
	const rt = N.settings.rt;
	const holder = idx.get(holderPid);
	const shooter = idx.get(win.shooter);
	if (holder === undefined || shooter === undefined) {
		return undefined;
	}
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
	const men: LearnedStart["men"] = pids.map((pid) => ({
		pid,
		off: ten.get(pid)!.team === win.team,
		posc: listed.get(pid)!,
		...(rt ? { rt: ratedInputs(rated.get(pid), rt.keys, rt.mu, rt.sd) } : {}),
	}));
	if (!men[holder]!.off || !men[shooter]!.off) {
		return undefined;
	}
	// (How each got there: where the director had him each tenth of the 2 s
	// before - or, where he has none, the nearest he has.)
	const hist: [number, number][][] = [];
	for (let k = 0; k <= 20; k++) {
		hist.push(
			pids.map((pid, m) => {
				const tr = tl.tracks.get(pid);
				const p = tr ? floorSpotOf(tr, ta - k * FRAME) : undefined;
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
	// (Each team's system of play, where the planner has them: systems.ts.)
	const sets = N.settings.sets;
	const tidOf = (side: Side) => players.find((p) => p.team === side)?.tid;
	const start: LearnedStart = {
		men,
		hist,
		holder,
		...(onWhom
			? {
					has: pids.map((pid) => idx.get(onWhom.get(pid) ?? -1) ?? -1),
				}
			: {}),
		...(sets
			? {
					sys: systemsOf(sets, tidOf(win.team), tidOf(win.team === 0 ? 1 : 0)),
				}
			: {}),
		// (Where today's men stand, not 2015-16's: spacing.ts.)
		out: men.map((m) => (m.off ? outMore(rated.get(m.pid), era) : 0)),
		back: deeper(era),
		...(held !== undefined && held < 20 ? { held } : {}),
		...(win.chinned ? { board: true } : {}),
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
	const result: LearnedResult = {
		shooter,
		...(on !== undefined ? { on } : {}),
		...(onTo !== shooter ? { onTo } : {}),
		...(win.cut?.foul ? { onFoul: true as const } : {}),
		...(spot ? { onAt: spot } : {}),
		ast: ast >= 0 && men[ast]!.off ? ast : -1,
		...(win.lose ? {} : { made: win.made }),
		kind: win.kind,
		t: n / 10,
		// (And the trip's, from the last of the ten over half court.)
		...(win.over !== undefined && !win.lose
			? { trip: Math.max(0.1, (win.release - win.over) / 1000) }
			: {}),
		spot: toE(win.at),
		...holdOf(win, n / 10, seed),
		...(shot ? { catchBy: (win.release - catchedBy(shot)) / 1000 } : {}),
	};
	let got: LearnedFrame[] | undefined;
	let gotOut: { m: number; run: number } | undefined;
	let hisRun: number | undefined;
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
	for (let k = 0; k < TRIES && !got; k++) {
		const g = playLearned(N, start, result, seed * 7 + k);
		if (
			g.endHolder === shooter &&
			g.shotMiss <= SPOT_OFF &&
			!g.caughtLate &&
			g.frames.length === n + 1 &&
			near(g)
		) {
			got = g.frames;
			gotSets = g.sets;
			gotOut = g.out;
			hisRun = g.hisRun;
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
	const inchesFor = (m: number) => tl.gaits?.get(pids[m]!)?.inches;
	const words = wordsOf(
		got,
		men.map((m) => m.off),
		shooter,
		{
			bounced:
				win.chinned !== true &&
				then?.kind === "hold" &&
				then.pid === holderPid &&
				then.style !== "hold",
			had: win.chinned === true ? 0 : Math.max(0, held ?? 0),
		},
		!win.lose,
		seed,
		gotSets,
		inchesFor,
	);
	plantHolds(got, words, shooter, !win.lose, held ?? 0, inchesFor);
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
	};
};
