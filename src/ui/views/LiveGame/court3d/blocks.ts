import { GRAVITY } from "./bounce.ts";
import { carriesOn, type Way, wayTo } from "./chaseDown.ts";
import type { Act, BallSeg, CourtTimeline, Track } from "./director.ts";
import { evalBall, runSpotOf } from "./evaluate.ts";
import { COURT_H, COURT_W, type Pt, type Pt3 } from "./geometry.ts";
import { type Body, bodyOf, standingReach } from "./poses.ts";
import { along, asHeIs, ballTo, goingAt, isAt, layRuns } from "./poster.ts";
import type { RatingKey } from "./ratings.ts";
import { hash01 } from "./hash01.ts";

// HIS HAND ON THE BALL. The game says who blocks which shot, and the floor has him
// on his way in as NBA men who blocked one came (learned/closeRuns.ts). What is left
// is the block itself, settled here once everybody is where he ends up: where the
// ball is as it leaves the shooter's hand, and from where, how high and with which
// hand this man gets to it.
//
// He is an arm's length from the ball and no nearer the shooter than two bodies are:
// so in front of it or beside it, whichever he came by, and never up through the
// shooter's back to it. He goes up no higher than he has to, and goes on through the
// air the way he was going as he left the floor. A block laid out before that - so
// far off the rim, three feet up, every one the same - had him land wherever his run
// took him.

type Level = (pid: number, keys: RatingKey[]) => number | undefined;

// THE BALL, off the shooter's hand: how long it is in the air from so far out (s,
// and s more a foot), how much of the way to where his hand is on it (ms on in the
// flight, the least and the most).
const FLIGHT: [number, number] = [0.45, 0.028];
const RIM_UP = 10.3;
const MET_MS: [number, number] = [5, 60];
// HIS HAND ON IT: so far under his fingers, all the way up (ft). His middle from
// the ball, the nearest and the farthest; and from the shooter's middle.
export const PALM = 0.3;
const ARM: [number, number] = [0.7, 1.6];
const ARM_MOST = 1.9;
const BODIES = 1.75;
const OTHERS = 1.7;
// (His shoulder so much nearer it than his middle is, his arm and hand so long: the
// farther off it is, the lower he reaches.)
const SHOULDER = 0.45;
export const ARM_LONG = 0.343;
export const lowerBy = (off: number, long: number): number => {
	const h = Math.min(long * 0.95, Math.max(0, off - SHOULDER));
	return long - Math.sqrt(long * long - h * h);
};
// How high he can go (ft: a poor and a great leaper), and the least it takes.
export const UP_MOST: [number, number] = [1.7, 1.2];
const UP_LEAST = 0.45;
// (The top of it, before or after his hand is on it, ms.)
const TOP: [number, number] = [-45, 55];
// THROUGH THE AIR: what he keeps of the way he was going, turned so far (radians),
// and no faster than this (ft/s).
const KEEPS = [1, 0.75, 0.5, 0.25, 0.05];
const TURNS = [0, 0.35, -0.35, 0.8, -0.8];
const AIR_MOST = 11;
// INTO IT over the last so long before he leaves the floor (ms), no faster nor
// harder than men run (ft/s, ft/s2).
const RUN_UPS = [300, 450, 600, 800, 1000, 1300, 1700];
const RUN_MOST = 21;
// (And faster than this nobody runs: on his way at a sprint, and to pull up for it,
// he went faster still to be there in time. He goes up from his own run then.)
const RUN_TOP = 30;
const HOLDS = 30;
// WHERE HE GOES UP: there as he gets to it on his run, or so much sooner on it (ms) - he
// goes up where he has him, not round him first: what it counts for each radian more he
// is round behind him than SOONER before, and for each foot he is held up.
const MEETS = [0, 90, 180, 280];
const SOONER = 300;
const ROUND = 2.2;
const HELD_UP = 0.18;
// (The act: his hand on it so much of the way through, see poses.ts block.)
const HIT = 0.42;
const ACT_LEAST = 750;
const LOOKS = 40;
// (His arm on its way to it, and off it, so long before and after, ms.)
const HAND_IN = 190;
const HAND_ON = 30;
const HAND_OFF = 170;

const len = (x: number, y: number): number => Math.sqrt(x * x + y * y);
// His hand on the ball at t, of an act from a0 to a1.
export const handOnto = (
	ball: Pt3,
	t: number,
	a0: number,
	a1: number,
): NonNullable<Act["tap"]> => {
	const D = a1 - a0;
	return {
		at: ball,
		w: [
			[(t - HAND_IN - a0) / D, 0],
			[(t - a0) / D, 1],
			[(t + HAND_ON - a0) / D, 1],
			[(t + HAND_OFF - a0) / D, 0],
		],
	};
};
// HIS RUN UP TO IT: at U by then (ms), going V - off the way he is on no sooner
// than `from`, whichever of them asks the least of him.
export type RunUp = { t0: number; way: Way; cost: number };
// (Where he is and how he is going, so long before he goes up at `up`.)
export type From = { ago: number; P: Pt; V: Pt };
export const startsFor = (
	tr: Track,
	up: number,
	from: number,
	ups: readonly number[] = RUN_UPS,
): From[] => {
	const out: From[] = [];
	for (const ago of ups) {
		const t0 = up - ago;
		if (t0 < from) {
			break;
		}
		out.push({ ago, P: runSpotOf(tr, t0), V: goingAt(tr, t0) });
	}
	return out;
};
export const runsUpTo = (
	starts: readonly From[],
	U: Pt,
	V: Pt,
	up: number,
): RunUp | undefined => {
	let run: RunUp | undefined;
	for (const { ago, P, V: V0 } of starts) {
		const way = wayTo(P, V0, U, V, ago / 1000);
		if (way.fast > RUN_TOP) {
			continue;
		}
		const cost =
			Math.max(0, way.fast - RUN_MOST) * 0.6 +
			Math.max(0, way.hard - HOLDS) * 0.12 +
			way.hard * 0.02 +
			ago * 0.0003;
		if (!run || cost < run.cost) {
			run = { t0: up - ago, way, cost };
		}
	}
	return run;
};
type Fly = BallSeg & { kind: "fly" };

// Where he stands for a ball at Q, coming to P by himself: no farther from there than
// it takes.
export const standsAt = (
	P: Pt,
	Q: Pt,
	S: Pt,
	rim: Pt,
	apart = BODIES,
	far = ARM[1],
): Pt => {
	let { x, y } = P;
	const off = (C: Pt, r: number, nearer: boolean) => {
		let dx = x - C.x;
		let dy = y - C.y;
		let d = len(dx, dy);
		if (nearer ? d <= r : d >= r) {
			return;
		}
		if (d < 0.05) {
			dx = rim.x - C.x;
			dy = rim.y - C.y;
			d = len(dx, dy) || 1;
		}
		x = C.x + (dx / d) * r;
		y = C.y + (dy / d) * r;
	};
	for (let k = 0; k < 24; k++) {
		off(Q, far, true);
		off(Q, ARM[0], false);
		off(S, apart, false);
	}
	return { x, y };
};

export type Met = { by: number; on: number; t: number; at: Pt3; high: number };

export const meetsTheBall = (
	tl: CourtTimeline,
	level: Level,
	from = -Infinity,
	upTo = Infinity,
): Met[] => {
	const out: Met[] = [];
	const bodies = new Map<number, Body>();
	const bodyFor = (pid: number): Body => {
		let b = bodies.get(pid);
		if (!b) {
			b = bodyOf(tl.gaits?.get(pid)?.inches);
			bodies.set(pid, b);
		}
		return b;
	};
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
		const act = tr?.acts.find(
			(a) => a.anim === "block" && a.t0 < s.t1 && a.t1 > s.t1,
		);
		if (by && tr && act && by.team !== tr.team) {
			const got = meets(tl, s, by, tr, act, level, bodyFor, from, upTo);
			if (got) {
				out.push(got);
			}
		}
	}
	return out;
};

const meets = (
	tl: CourtTimeline,
	seg: Fly,
	by: Track,
	tr: Track,
	act: Act,
	level: Level,
	bodyFor: (pid: number) => Body,
	from: number,
	upTo: number,
): Met | undefined => {
	const [go, at] = [seg.t0, seg.t1];
	const let0 = evalBall(tl, go, bodyFor);
	if (!let0) {
		return undefined;
	}
	const S = isAt(by, at);
	const dir = S.x > COURT_W / 2 ? 1 : -1;
	const line = dir === 1 ? COURT_W : 0;
	const rim = { x: line - dir * 5.25, y: COURT_H / 2 };
	const beat = Math.round(at / 11);
	const his = (k: number) => hash01(tr.pid * 17 + k, beat);
	// WHERE THE BALL IS: on its way, as soon after it is gone as he can get to it.
	const tall = standingReach(bodyFor(tr.pid)) - PALM;
	const jmp = level(tr.pid, ["jmp"]) ?? 0.5;
	const most = UP_MOST[0] + UP_MOST[1] * jmp;
	const far = len(rim.x - let0.x, rim.y - let0.y);
	const dunk = by.acts.some((a) => a.rim && a.t0 < go && a.t1 > go);
	const air = FLIGHT[0] + FLIGHT[1] * far;
	const vz = (RIM_UP - let0.z) / air + (GRAVITY / 2) * air;
	const on = (ms: number): Pt3 => {
		const u = ms / 1000;
		return {
			x: let0.x + ((rim.x - let0.x) * u) / air,
			y: let0.y + ((rim.y - let0.y) * u) / air,
			z: let0.z + vz * u - (GRAVITY / 2) * u * u,
		};
	};
	const here = runSpotOf(tr, at);
	const stands = standsAt(here, on(MET_MS[0]), S, rim);
	const reach =
		tall -
		lowerBy(
			len(stands.x - on(MET_MS[0]).x, stands.y - on(MET_MS[0]).y),
			tall * ARM_LONG,
		);
	let ms = dunk ? 0 : MET_MS[0] + (MET_MS[1] - MET_MS[0]) * his(1);
	while (ms > 0 && on(ms).z > reach + most) {
		ms -= 5;
	}
	const ball = on(Math.max(0, ms));
	ball.z = Math.min(ball.z, reach + most);
	// HIS JUMP.
	const late = (TOP[0] + (TOP[1] - TOP[0]) * his(2)) / 1000;
	const high = Math.min(
		most + 0.1,
		Math.max(UP_LEAST, ball.z - reach) + (GRAVITY / 2) * late * late,
	);
	const half = Math.sqrt((2 * high) / GRAVITY) * 1000;
	const up = at + late * 1000 - half;
	const down = up + 2 * half;
	const needed = Math.min(ballTo(tl, tr.pid, at + 1) - 60, upTo);
	// (How far round behind him, from the rim's side of him: radians.)
	const roundHim = (P: Pt, C: Pt): number => {
		const [rx, ry, px, py] = [rim.x - C.x, rim.y - C.y, P.x - C.x, P.y - C.y];
		return Math.abs(Math.atan2(rx * py - ry * px, rx * px + ry * py));
	};
	const was = roundHim(runSpotOf(tr, at - SOONER), isAt(by, at - SOONER));
	const spots = MEETS.map((ago) => {
		const P = ago === 0 ? here : runSpotOf(tr, at - ago);
		const M = standsAt(P, ball, S, rim);
		return {
			M,
			cost:
				Math.max(0, roundHim(M, S) - was) * ROUND +
				len(M.x - here.x, M.y - here.y) * HELD_UP,
		};
	});
	const others: Track[] = [];
	for (const o of tl.tracks.values()) {
		if (o !== tr && o !== by && o.pid >= 0) {
			const P = isAt(o, at);
			if (len(P.x - S.x, P.y - S.y) < 14) {
				others.push(o);
			}
		}
	}
	const going = goingAt(tr, up);
	const pace = len(going.x, going.y);
	type Pick = {
		cost: number;
		M: Pt;
		V: Pt;
		U: Pt;
		t0: number;
		run: Way;
		on: { till: number; at: Pt[] };
	};
	const starts = startsFor(tr, up, from);
	let best: Pick | undefined;
	for (const { M, cost: there } of spots) {
		for (const keep of KEEPS) {
			for (const turn of TURNS) {
				const v = Math.min(AIR_MOST, pace * keep);
				const h = Math.atan2(going.y, going.x) + turn;
				const V = { x: Math.cos(h) * v, y: Math.sin(h) * v };
				const spot = (t: number): Pt => ({
					x: M.x + (V.x * (t - at)) / 1000,
					y: M.y + (V.y * (t - at)) / 1000,
				});
				let cost = there + (1 - keep) * 1.2 + Math.abs(turn) * 0.7;
				for (let t = up - 120; t <= down + 120; t += LOOKS) {
					const P = spot(t);
					const T = isAt(by, t);
					cost += Math.max(0, BODIES - 0.1 - len(P.x - T.x, P.y - T.y)) * 1.6;
					for (const o of others) {
						const O = isAt(o, t);
						cost += Math.max(0, OTHERS - len(P.x - O.x, P.y - O.y)) * 0.5;
					}
				}
				if (best && cost >= best.cost) {
					continue;
				}
				const U = spot(up);
				const run = runsUpTo(starts, U, V, up);
				if (!run || (best && cost + run.cost >= best.cost)) {
					continue;
				}
				const after = carriesOn(tr, down, spot(down), V, line, dir);
				if (!after || after.till > needed) {
					continue;
				}
				best = {
					cost: cost + run.cost,
					M,
					V,
					U,
					t0: run.t0,
					run: run.way,
					on: after,
				};
			}
		}
	}
	// (No time to get back to where he is to be next - after the ball himself, more
	// often than not: up from his own run then, the ball met as near to it as he
	// reaches.)
	const M = best?.M ?? isAt(tr, at);
	if (best) {
		const { V, U, t0, run, on: after } = best;
		layRuns(
			tr,
			t0,
			after.till,
			asHeIs(tr, t0, after.till, (t) =>
				t <= up
					? run.at((t - t0) / 1000)
					: t <= down
						? {
								x: U.x + (V.x * (t - up)) / 1000,
								y: U.y + (V.y * (t - up)) / 1000,
							}
						: along(after.at, down, t),
			),
			(v) => (v < 6 ? "walk" : "run"),
			tl.cuts,
		);
	} else {
		const off = len(ball.x - M.x, ball.y - M.y);
		const k = Math.min(1, ARM_MOST / Math.max(0.1, off));
		ball.x = M.x + (ball.x - M.x) * k;
		ball.y = M.y + (ball.y - M.y) * k;
	}
	// THE HAND: the one on the ball's side of him, turned to the shooter - his right,
	// more often, with it right in front of him.
	const fx = S.x - M.x;
	const fy = S.y - M.y;
	const aside =
		((ball.x - M.x) * fy - (ball.y - M.y) * fx) / Math.max(0.5, len(fx, fy));
	// (The floor's y runs toward the camera: his left is (fy, -fx).)
	const left = Math.abs(aside) > 0.35 ? aside > 0 : his(3) < 0.3;
	const D = Math.max(
		ACT_LEAST,
		(at - up + 60) / (HIT - 0.04),
		(down - at + 60) / (1 - HIT - 0.04),
	);
	const a0 = at - HIT * D;
	const a1 = a0 + D;
	tr.acts = tr.acts.flatMap((x) =>
		x === act
			? []
			: x.t1 <= a0 || x.t0 >= a1
				? [x]
				: x.t0 < a0 && a0 - x.t0 > 200
					? [{ ...x, t1: a0 }]
					: [],
	);
	const { mirror: _, ...plain } = act;
	tr.acts.push({
		...plain,
		t0: a0,
		t1: a1,
		look: { x: S.x, y: S.y },
		jump: [(up - a0) / D, (down - a0) / D, high],
		oneHand: left ? "L" : "R",
		reach: true,
		handTo: { at: ball, t: at },
		tap: handOnto(ball, at, a0, a1),
		...(left ? { mirror: true as const } : {}),
	});
	tr.acts.sort((x, y) => x.t0 - y.t0);
	const hand = left ? "far" : "near";
	seg.to = { pid: tr.pid, hand };
	const next = tl.ball.find((s) => s.t0 >= at - 1 && s !== seg);
	if (next?.kind === "fly" && "pid" in next.from && next.from.pid === tr.pid) {
		next.from = { pid: tr.pid, hand };
	}
	return { by: tr.pid, on: by.pid, t: at, at: ball, high };
};
