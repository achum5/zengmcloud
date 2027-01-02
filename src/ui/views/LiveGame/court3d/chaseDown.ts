import { GRAVITY } from "./bounce.ts";
import type { BallSeg, CourtTimeline, Track } from "./director.ts";
import { floorSpotOf, runSpotOf } from "./evaluate.ts";
import { COURT_H, COURT_W, type Pt, type Pt3 } from "./geometry.ts";
import { along, asHeIs, ballTo, goingAt, layRuns, TICK } from "./poster.ts";
import type { AnimName } from "./poses.ts";
import type { RatingKey } from "./ratings.ts";
import { hash01 } from "./hash01.ts";

// RUN DOWN FROM BEHIND. A man in on his own at the rim, one of theirs after
// him the length of the floor: the last of it flat out, off the one foot ten
// feet short of him, carried by him through the air with a hand up over his
// shoulder at the ball on its way to the glass - and on, past the rim, down
// on that same foot and a few strides more before he can stop.
//
// In NBA tracking (21 games, 178 blocks) that is one block in forty, one
// every four or five games: the man blocking it 4 to 6 feet farther from the rim a
// second before it, the two of them at 20 ft/s and more; half a second before
// it the man with the ball down to 12-15 to finish, him still at 18-20; and
// 9-12 half a second after it, carried on by.
//
// Nobody is told to do it. The game says whose block it was; once everybody
// is where he ends up, a man who is behind the ball on the way in, on the run,
// and can get there in the air as men can, goes and gets it that way. Who
// isn't, or can't, blocks it as he does any other. When it is blocked, and
// what comes of it, are as they were.

type Level = (pid: number, keys: RatingKey[]) => number | undefined;

// In at the rim: the shot let go no farther out than this (feet).
const AT_RIM = 6;
// After him: this much farther from the rim than he is, this long before the
// block (ms), and going this fast at the least over the time before it
// (ft/s), the man he is after too.
const BEHIND_AT = 900;
const BEHIND = 1.5;
const RUN_LEAST = 14;
const FLED_LEAST = 11;
// HIS JUMP: how high (feet, a poor and a great leaper), how far through it he
// gets to the ball, how fast he goes through the air (ft/s).
const UP_FT: [number, number] = [2.3, 1.3];
const MET = 0.49;
const AIR_FTPS = [10.5, 12, 13.5, 15, 16.5];
const AIR_OWN = 15;
// Which way he goes through it: so far round (radians) from the way the man
// he is after goes in.
const AIR_WAYS = [-0.7, -0.5, -0.3, -0.15, 0, 0.15, 0.3, 0.5, 0.7];
// Into it over the last this long before he leaves the floor (ms), from the
// way he was going: no faster than a man runs, nor quicker on and off it than
// his shoes hold (ft/s, ft/s2).
const RUN_UPS = [900, 1150, 1400, 1700, 2000, 2400];
const RUN_MOST = 22.5;
// (Never up to this, he was only trailing in.)
const FLAT_OUT = 13;
const HOLDS = 24;
// THE BALL HE GETS TO: on its way from the hand to the glass, this far along
// it a tenth of a second (and no farther than this), up here.
const ALONG = 0.24;
const ALONG_MOST = 0.75;
const BALL_LOW = 9.9;
const BALL_HIGH = 10.7;
const HAND_OUT = 0.8;
const GLASS_IN = 4;
const SQUARE = 0.9;
// His hand from his middle as he gets there: on ahead, and out to its side -
// straight up at it, reached on for it over the man's shoulder, or across.
const REACHES = [
	[0.95, 0.75],
	[1.55, 0.6],
	[1.2, 1.2],
	[0.5, 1.2],
] as const;
// Clear of it once it is off his hand (feet), as long as it is up by him
// (ms).
const OFF_BALL = 1.3;
const OFF_BALL_MS = 700;
// Past the man with it no nearer than this, middle to middle (feet); and
// past anybody.
const PAST = 1.75;
const PAST_OTHERS = 1.9;
// (More than this in the way of it, all told: he can't.)
const COST_MOST = 4;
// The basket's own: the glass, not to go up into; the padded base behind the
// line, not to run into; and how far past the line there is to go (feet).
const GLASS_HALF = 3.6;
const BASE_HALF = 3.4;
const BASE_FROM = -1.2;
const PAST_LINE = 4.2;
const HEAD_UP = 6.7;
const GLASS_LOW = 9;
// DOWN, and slowing: over his feet again this long after he lands (ms), then
// as hard as he can (ft/s2), coming round to where he was going to be.
const LANDED = 130;
const SLOWS = 19;
const BACK_TOP = 17;
// The act either side of his time in the air (ms).
const BEFORE = 300;
const AFTER = 150;
// His hand on the ball from this long before it to this long after (ms).
const HAND_IN = 130;
const HAND_OFF = 110;

const len = (x: number, y: number): number => Math.sqrt(x * x + y * y);

// THE MAN WITH IT, going in ahead of him: he isn't pulling up for anybody.
// Up on the run at this much (ft/s, the most he can still get up at first),
// from as far back as it takes him.
const GOES_UP = [13, 12, 11, 10, 9];
const FLEES_MOST = 20.5;
const FLEES_HOLDS = 22;
const IN_FROM = 900;
// (Going, with nothing in his hands.)
const GOING = new Set<AnimName>(["walk", "jog", "run", "sprint"]);
// Slower than this as he goes up (ft/s), nobody is running him down.
const IN_LEAST = 7;

type Block = {
	seg: BallSeg & { kind: "fly" };
	tr: Track;
	by: Track;
	at: number;
	go: number;
	// The end: which way along the floor its line is, the line's x and the
	// rim's.
	dir: 1 | -1;
	line: number;
	rim: Pt;
};
const blocksIn = (tl: CourtTimeline, from: number): Block[] => {
	const out: Block[] = [];
	for (const s of tl.ball) {
		if (
			s.kind !== "fly" ||
			s.t0 < from ||
			!("pid" in s.from) ||
			!("pid" in s.to)
		) {
			continue;
		}
		const by = tl.tracks.get(s.from.pid);
		const tr = tl.tracks.get(s.to.pid);
		if (
			!by ||
			!tr ||
			by.team === tr.team ||
			!tr.acts.some((a) => a.anim === "block" && a.t0 < s.t1 && a.t1 > s.t1) || // (A dunk he meets up over the rim some other way.)
			by.acts.some((a) => a.rim && a.t0 < s.t0 && a.t1 > s.t0)
		) {
			continue;
		}
		const S = floorSpotOf(by, s.t0);
		if (!S) {
			continue;
		}
		const dir = S.x > COURT_W / 2 ? 1 : -1;
		const line = dir === 1 ? COURT_W : 0;
		const rim = { x: line - dir * 5.25, y: COURT_H / 2 };
		if (len(S.x - rim.x, S.y - rim.y) <= AT_RIM) {
			out.push({ seg: s, tr, by, at: s.t1, go: s.t0, dir, line, rim });
		}
	}
	return out;
};

// From P going V to Q going W in s seconds: where he is at each of its ticks,
// the fastest he goes and the hardest he changes it.
export type Way = { at: (t: number) => Pt; fast: number; hard: number };
export const wayTo = (P: Pt, V: Pt, Q: Pt, W: Pt, s: number): Way => {
	const c = (p: number, v: number, q: number, w: number) => {
		const d = q - p;
		return [
			(3 * d) / (s * s) - (2 * v + w) / s,
			(v + w) / (s * s) - (2 * d) / (s * s * s),
		] as const;
	};
	const [ax, bx] = c(P.x, V.x, Q.x, W.x);
	const [ay, by] = c(P.y, V.y, Q.y, W.y);
	let fast = 0;
	for (let k = 0; k <= 8; k++) {
		const t = (s * k) / 8;
		fast = Math.max(
			fast,
			len(V.x + 2 * ax * t + 3 * bx * t * t, V.y + 2 * ay * t + 3 * by * t * t),
		);
	}
	return {
		at: (t) => ({
			x: P.x + V.x * t + ax * t * t + bx * t * t * t,
			y: P.y + V.y * t + ay * t * t + by * t * t * t,
		}),
		fast,
		hard: Math.max(2 * len(ax, ay), 2 * len(ax + 3 * bx * s, ay + 3 * by * s)),
	};
};

// (Nearer his own way than this, ft, he is on it, whoever else is there.)
const ROUNDS = 3;
// ON FROM WHERE HE LANDS, going V: carried on till he is over his feet, then
// slowing as hard as he can and round onto the way he was going to be on,
// from every tick to the next. Till when, or never (further past the line
// than there is floor).
export const carriesOn = (
	tr: Track,
	t0: number,
	Q: Pt,
	V: Pt,
	line: number,
	dir: 1 | -1,
	// (Round whoever is in his way: what he heads for now, going v from p to q.)
	round?: (p: Pt, v: Pt, q: Pt, t: number) => Pt,
): { till: number; at: Pt[] } | undefined => {
	const at = [Q];
	let P = Q;
	let v = V;
	const dt = TICK / 1000;
	for (let k = 1; k < 200; k++) {
		const t = t0 + k * TICK;
		const W = runSpotOf(tr, t);
		if (t - t0 > LANDED) {
			const w = goingAt(tr, t);
			// (At him as fast as he can still pull up in what is left.)
			const dx = W.x - P.x;
			const dy = W.y - P.y;
			const far = len(dx, dy);
			if (far < 0.12 && len(w.x - v.x, w.y - v.y) < 1.5) {
				at.push(W);
				return { till: t, at };
			}
			const close = Math.min(far * 3.2, Math.sqrt(2 * SLOWS * 0.6 * far));
			const h = far > ROUNDS ? round?.(P, v, W, t) : undefined;
			const hx = h ? h.x - P.x : dx;
			const hy = h ? h.y - P.y : dy;
			const to = (h ? len(hx, hy) : far) || 1;
			let wx = w.x + (hx / to) * close;
			let wy = w.y + (hy / to) * close;
			const pace = len(wx, wy);
			if (pace > BACK_TOP) {
				wx *= BACK_TOP / pace;
				wy *= BACK_TOP / pace;
			}
			const cx = wx - v.x;
			const cy = wy - v.y;
			const c = len(cx, cy);
			const k1 = Math.min(1, (SLOWS * dt) / (c || 1));
			v = { x: v.x + cx * k1, y: v.y + cy * k1 };
		}
		P = { x: P.x + v.x * dt, y: P.y + v.y * dt };
		const out = (line - P.x) * dir;
		if (
			out < -PAST_LINE ||
			(out < BASE_FROM && Math.abs(P.y - COURT_H / 2) < BASE_HALF)
		) {
			return undefined;
		}
		at.push(P);
	}
	return undefined;
};

// HE GOES IN AT A RUN, whoever is after him: let go of where he was going to
// let go of it, and then, but up to it and through it at the pace of a man on
// his own at the rim - off the floor going it, down going it - not slowed up
// under it first. (His runs as they were, to go back to.)
const goesIn = (tl: CourtTimeline, b: Block, from: number, upTo: number) => {
	const { by, go, dir, line } = b;
	const was = by.moves;
	const act = by.acts.find((a) => a.t0 < go && a.t1 > go && a.jump);
	if (!act?.jump || act.rim) {
		return was;
	}
	const D = act.t1 - act.t0;
	const up = act.t0 + act.jump[0] * D;
	const down = act.t0 + act.jump[1] * D;
	const S = runSpotOf(by, go);
	const A = runSpotOf(by, go - IN_FROM);
	const far = len(S.x - A.x, S.y - A.y);
	const g = goingAt(by, up);
	const pace = len(g.x, g.y);
	if (up >= go || down <= go || far < 3) {
		return was;
	}
	const f = { x: (S.x - A.x) / far, y: (S.y - A.y) / far };
	const needed = Math.min(ballTo(tl, by.pid, down) - 80, upTo);
	for (const v of GOES_UP) {
		if (v < pace + 1) {
			return was;
		}
		const V = { x: f.x * v, y: f.y * v };
		const spot = (t: number): Pt => ({
			x: S.x + (V.x * (t - go)) / 1000,
			y: S.y + (V.y * (t - go)) / 1000,
		});
		let run: { t0: number; way: Way } | undefined;
		for (const ms of RUN_UPS) {
			const t0 = up - ms;
			if (t0 < from) {
				break;
			}
			const way = wayTo(
				runSpotOf(by, t0),
				goingAt(by, t0),
				spot(up),
				V,
				ms / 1000,
			);
			if (
				way.fast <= FLEES_MOST &&
				way.hard <= FLEES_HOLDS &&
				(!run || way.hard < run.way.hard)
			) {
				run = { t0, way };
			}
		}
		const on = run && carriesOn(by, down, spot(down), V, line, dir);
		if (run && on && on.till < needed) {
			const { t0, way } = run;
			layRuns(
				by,
				t0,
				on.till,
				(t) =>
					t <= up
						? way.at((t - t0) / 1000)
						: t <= down
							? spot(t)
							: along(on.at, down, t),
				// (On his dribble as he was.)
				(x, t) => {
					const his = was.find((m) => m.t0 <= t && m.t1 > t)?.anim;
					return his && !GOING.has(his) ? his : x < 6 ? "walk" : "run";
				},
				tl.cuts,
			);
			return was;
		}
	}
	return was;
};

// (Who ran down whom, when, how fast he was going, how high he got up.)
export type ChasedDown = {
	by: number;
	on: number;
	t: number;
	pace: number;
	high: number;
};
export const runsHimDown = (
	tl: CourtTimeline,
	level: Level,
	from = -Infinity,
	upTo = Infinity,
): ChasedDown[] => {
	const out: ChasedDown[] = [];
	for (const b of blocksIn(tl, from)) {
		const got = goesAfter(tl, b, level, from, upTo);
		if (got) {
			out.push(got);
		}
	}
	return out;
};

const goesAfter = (
	tl: CourtTimeline,
	b: Block,
	level: Level,
	from: number,
	upTo: number,
): ChasedDown | undefined => {
	const { tr, by, at, dir, line, rim } = b;
	const fromRim = (P: Pt) => len(P.x - rim.x, P.y - rim.y);
	const S0 = floorSpotOf(by, at - BEHIND_AT);
	const P0 = floorSpotOf(tr, at - BEHIND_AT);
	const S = floorSpotOf(by, b.go);
	if (!S0 || !P0 || !S || fromRim(P0) - fromRim(S0) < BEHIND) {
		return undefined;
	}
	const fastest = (who: Track): number => {
		let v = 0;
		for (let t = at - 1700; t <= at - 500; t += 100) {
			const g = goingAt(who, t);
			v = Math.max(v, len(g.x, g.y));
		}
		return v;
	};
	if (fastest(tr) < RUN_LEAST || fastest(by) < FLED_LEAST) {
		return undefined;
	}
	const was = goesIn(tl, b, from, upTo);
	const going = goingAt(by, b.go - 350);
	if (len(going.x, going.y) < IN_LEAST) {
		by.moves = was;
		return undefined;
	}
	// The way he goes in, and where the ball is as he gets to it: from his
	// hand up onto the glass.
	const A = runSpotOf(by, b.go - 350);
	let F = { x: S.x - A.x, y: S.y - A.y };
	let l = len(F.x, F.y);
	if (l < 1) {
		F = { x: rim.x - S.x, y: rim.y - S.y };
		l = len(F.x, F.y) || 1;
	}
	F = { x: F.x / l, y: F.y / l };
	const R = { x: rim.x - S.x, y: rim.y - S.y };
	const r = len(R.x, R.y) || 1;
	const hand = {
		x: S.x + (R.x / r) * Math.min(HAND_OUT, r),
		y: S.y + (R.y / r) * Math.min(HAND_OUT, r),
	};
	const glass = {
		x: line - dir * (GLASS_IN + 0.4),
		y: rim.y + Math.max(-SQUARE, Math.min(SQUARE, S.y - rim.y)),
	};
	const k = Math.min(ALONG_MOST, (ALONG * (at - b.go)) / 100);
	const beat = Math.round(at / 11);
	const jmp = level(tr.pid, ["jmp"]) ?? 0.5;
	const high =
		(UP_FT[0] + UP_FT[1] * jmp) * (0.95 + 0.1 * hash01(tr.pid * 7 + 3, beat));
	const ball: Pt3 = {
		x: hand.x + (glass.x - hand.x) * k,
		y: hand.y + (glass.y - hand.y) * k,
		z: BALL_LOW + (BALL_HIGH - BALL_LOW) * k,
	};
	const air = 2 * Math.sqrt((2 * high) / GRAVITY);
	const up = at - air * MET * 1000;
	const down = up + air * 1000;
	const needed = Math.min(ballTo(tl, tr.pid, down) - 80, upTo);
	// (Everybody else about him then.)
	const others: Track[] = [];
	for (const o of tl.tracks.values()) {
		if (o !== tr && o !== by && o.pid >= 0) {
			const P = floorSpotOf(o, at);
			if (P && len(P.x - S.x, P.y - S.y) < 16) {
				others.push(o);
			}
		}
	}
	// (Where it goes off his hand.)
	const next = tl.ball.find((s) => s.t0 >= at - 1 && s !== b.seg);
	const off =
		next?.kind === "fly" && !("pid" in next.to)
			? { to: next.to, ms: next.t1 - at }
			: undefined;
	const ballAt = (t: number): Pt3 | undefined => {
		if (!off || t > at + off.ms) {
			return undefined;
		}
		const u = (t - at) / off.ms;
		const s = off.ms / 1000;
		return {
			x: ball.x + (off.to.x - ball.x) * u,
			y: ball.y + (off.to.y - ball.y) * u,
			z: ball.z + (off.to.z - ball.z) * u + (GRAVITY / 2) * s * s * u * (1 - u),
		};
	};
	const heading = Math.atan2(F.y, F.x);
	type Pick = {
		cost: number;
		right: boolean;
		V: Pt;
		U: Pt;
		t0: number;
		run: Way;
		on: { till: number; at: Pt[] };
	};
	let best: Pick | undefined;
	for (const pace of AIR_FTPS) {
		for (const turn of AIR_WAYS) {
			const h = heading + turn;
			const f = { x: Math.cos(h), y: Math.sin(h) };
			const V = { x: f.x * pace, y: f.y * pace };
			for (const reach of REACHES) {
				for (const right of [true, false]) {
					// (His right is (-f.y, f.x): the floor's y runs toward the
					// camera.)
					const q = right ? reach[1] : -reach[1];
					const M = {
						x: ball.x - f.x * reach[0] + f.y * q,
						y: ball.y - f.y * reach[0] - f.x * q,
					};
					const spot = (t: number): Pt => ({
						x: M.x + (V.x * (t - at)) / 1000,
						y: M.y + (V.y * (t - at)) / 1000,
					});
					let cost: number =
						Math.abs(turn) * 0.5 +
						Math.abs(pace - AIR_OWN) * 0.12 +
						(right ? 0 : 0.1) +
						(reach === REACHES[0] ? 0 : 0.15);
					for (let t = up - 160; t <= down + 40 && cost < COST_MOST; t += 40) {
						const P = spot(t);
						const T = runSpotOf(by, t);
						cost += Math.max(0, PAST - len(P.x - T.x, P.y - T.y)) * 1.2;
						for (const o of others) {
							const O = runSpotOf(o, t);
							cost +=
								Math.max(0, PAST_OTHERS - len(P.x - O.x, P.y - O.y)) * 0.6;
						}
						// (His head up at the glass.)
						const s = (t - up) / 1000;
						const z = s <= 0 ? 0 : (GRAVITY / 2) * s * (air - s);
						const glassOff = (line - P.x) * dir - GLASS_IN;
						if (
							z + HEAD_UP > GLASS_LOW &&
							Math.abs(glassOff) < 0.9 &&
							Math.abs(P.y - rim.y) < GLASS_HALF
						) {
							cost += 0.8;
						}
					}
					if (cost > (best?.cost ?? COST_MOST)) {
						continue;
					}
					const U = spot(up);
					let run: { t0: number; way: Way; cost: number } | undefined;
					for (const ms of RUN_UPS) {
						const t0 = up - ms;
						if (t0 < from) {
							break;
						}
						const way = wayTo(
							runSpotOf(tr, t0),
							goingAt(tr, t0),
							U,
							V,
							ms / 1000,
						);
						const over =
							Math.max(0, way.fast - RUN_MOST) +
							Math.max(0, FLAT_OUT - way.fast) +
							Math.max(0, way.hard - HOLDS);
						if (over > 0) {
							continue;
						}
						const c =
							way.hard * 0.03 + ms * 0.0003 - Math.min(way.fast, 21) * 0.12;
						if (!run || c < run.cost) {
							run = { t0, way, cost: c };
						}
					}
					if (!run || cost + run.cost > (best?.cost ?? COST_MOST)) {
						continue;
					}
					const on = carriesOn(tr, down, spot(down), V, line, dir);
					if (!on || on.till > needed) {
						continue;
					}
					for (let t = at + 120; t < at + OFF_BALL_MS; t += 40) {
						const B = ballAt(t);
						if (!B) {
							break;
						}
						const P = t < down ? spot(t) : along(on.at, down, t);
						const s = Math.max(0, (down - t) / 1000);
						const z = (GRAVITY / 2) * s * (air - s);
						if (B.z < z + HEAD_UP + 0.8 && B.z > z) {
							cost += Math.max(0, OFF_BALL - len(B.x - P.x, B.y - P.y)) * 1.5;
						}
					}
					if (cost + run.cost > (best?.cost ?? COST_MOST)) {
						continue;
					}
					best = {
						cost: cost + run.cost,
						right,
						V,
						U,
						t0: run.t0,
						run: run.way,
						on,
					};
				}
			}
		}
	}
	if (!best) {
		by.moves = was;
		return undefined;
	}
	const { V, U, t0, run, on, right } = best;
	const way = (t: number): Pt =>
		t <= up
			? run.at((t - t0) / 1000)
			: t <= down
				? {
						x: U.x + (V.x * (t - up)) / 1000,
						y: U.y + (V.y * (t - up)) / 1000,
					}
				: along(on.at, down, t);
	const block = tr.acts.find(
		(a) => a.anim === "block" && a.t0 < at && a.t1 > at,
	)!;
	layRuns(
		tr,
		t0,
		on.till,
		asHeIs(tr, t0, on.till, way),
		(v) => (v < 6 ? "walk" : "run"),
		tl.cuts,
	);
	const a0 = up - BEFORE;
	const a1 = down + AFTER;
	tr.acts = tr.acts.flatMap((x) =>
		x === block
			? []
			: x.t1 <= t0 || x.t0 >= a1
				? [x]
				: x.t0 < t0 && t0 - x.t0 > 200
					? [{ ...x, t1: t0 }]
					: [],
	);
	const D = a1 - a0;
	tr.acts.push({
		t0: a0,
		t1: a1,
		anim: "chaseDown",
		look: { x: U.x + V.x * 3, y: U.y + V.y * 3 },
		jump: [(up - a0) / D, (down - a0) / D, high],
		tap: {
			at: ball,
			w: [
				[(at - HAND_IN - a0) / D, 0],
				[(at - a0) / D, 1],
				[(at + HAND_OFF - a0) / D, 0],
			],
		},
		...(right ? {} : { mirror: true as const }),
	});
	tr.acts.sort((x, y) => x.t0 - y.t0);
	tr.arms = tr.arms.filter((g) => g.t1 <= t0 || g.t0 >= a1);
	// (Off the hand he got to it with.)
	const hit = right ? "near" : "far";
	b.seg.to = { pid: tr.pid, hand: hit };
	if (next?.kind === "fly" && "pid" in next.from && next.from.pid === tr.pid) {
		next.from = { pid: tr.pid, hand: hit };
	}
	const f = tl.fx.find((x) => x.kind === "block" && Math.abs(x.t - at) < 2);
	if (f) {
		f.on = by.pid;
	}
	return { by: tr.pid, on: by.pid, t: at, pace: run.fast, high };
};
