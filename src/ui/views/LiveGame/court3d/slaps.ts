import { benchLife } from "./benchLife.ts";
import { type Chairs, chairsFor } from "./benchChairs.ts";
import { ringHuddle, ringPlan } from "./benchRing.ts";
import type { BenchFrame } from "./benchStand.ts";
import type { CourtTimeline, SitDown } from "./director.ts";
import {
	bodyPoint,
	type PlayerState,
	poseOf,
	toBody,
	whereIs,
} from "./evaluate.ts";
import {
	benchLaneY,
	benchX,
	type Pt,
	type Pt3,
	seatSpot,
	type Side,
} from "./geometry.ts";
import { COACH_Y } from "./crew.ts";
import { ownDraw } from "./ownTime.ts";
import { type Body, type HandOn, skeleton, type V3 } from "./poses.ts";

// HANDS THAT MEET. Two men slapping hands as one goes by the other - the man
// coming off along his bench, the five coming in to a timeout past those out
// to meet them - or a hand laid on another man's shoulder. When, and who, is
// worked out from where they are going to be; the hands themselves as they
// are drawn, from where the two of them are then: each reaches with the arm
// on the other's side to the one spot between them, so the palms are on each
// other whatever else either is doing - running, sat, stood.

export type Hands =
	// `a` and `b` slap hands at t: up high, or down between them.
	| { kind: "slap"; a: number; b: number; t: number; high: boolean }
	// `a`'s hand on `b`'s shoulder from t0 to t1.
	| { kind: "shoulder"; a: number; b: number; t0: number; t1: number };

// A slap: the hand on its way up to it, on the other one, and down again
// (ms); drawn back from it before it lands, and through it after (feet).
const SLAP = { up: 330, on: 45, down: 300, back: 0.75, through: 0.3 } as const;
const HAND = { half: 0.28, palm: 0.055 } as const;
// The hand onto his shoulder and off it (ms); and patted, as he gets up off
// his chair.
const SHOULDER = { on: 420, off: 260, pat: 0.16 } as const;
// How far a man leans to one he can't quite get to (degrees, so many a foot).
const LEAN = { most: 14, ft: 18 } as const;

// THE MAN COMING OFF, down his bench to his chair: a slap of the hands with
// those sat along it as he goes by, not all of them - no two closer together
// than this (ms), so many at the most, no further from him than this (feet);
// none in the last of it (ms), stepping back into his chair; and nobody has to
// reach round behind him for it (the cosine of how far round).
const ALONG = {
	gap: 560,
	most: 6,
	near: 3.35,
	back: 9000,
	last: 480,
	side: -0.2,
	odds: 0.95,
} as const;

const smooth = (x: number) => {
	const k = Math.min(1, Math.max(0, x));
	return k * k * (3 - 2 * k);
};
const norm = (p: Pt3): Pt3 => {
	const l = Math.hypot(p.x, p.y, p.z) || 1;
	return { x: p.x / l, y: p.y / l, z: p.z / l };
};

type Slap = Hands & { kind: "slap" };
type Way = { t: number; P: Pt }[];
// (How near a way comes to a spot, and when.)
const nearest = (way: Way, Q: Pt) => {
	let best: { t: number; d: number; P: Pt } | undefined;
	for (const { t, P } of way) {
		const d = Math.hypot(P.x - Q.x, P.y - Q.y);
		if (!best || d < best.d) {
			best = { t, d, P };
		}
	}
	return best;
};
// His way in off the floor to his chair, from where he is near enough the
// bench for anybody to get to him.
const wayOf = (tl: CourtTimeline, sd: SitDown): Way => {
	const from = Math.max(
		sd.t - ALONG.back,
		tl.tracks.get(sd.pid)?.shown.findLast(([t, on]) => on && t < sd.t)?.[0] ??
			-Infinity,
	);
	const way: Way = [];
	for (let t = from; t < sd.t - ALONG.last; t += 50) {
		const P = whereIs(tl, sd.pid, t);
		if (P.y < benchLaneY() + 5) {
			way.push({ t, P });
		}
	}
	return way;
};
const apartFrom = (t: number, all: readonly Slap[]) =>
	all.every((o) => Math.abs(o.t - t) > ALONG.gap);

const alongOf = new WeakMap<SitDown, Slap[]>();
export const slapsAlong = (
	f: BenchFrame,
	chairs: Chairs,
	sd: SitDown,
): readonly Slap[] => {
	const had = alongOf.get(sd);
	if (had) {
		return had;
	}
	const out: Slap[] = [];
	alongOf.set(sd, out);
	const way = wayOf(f.tl, sd);
	const own = chairs.at(sd.pid, sd.t);
	const could: { pid: number; t: number }[] = [];
	for (const pid of chairs.men[sd.team]) {
		const k = chairs.at(pid, sd.t);
		if (pid === sd.pid || k === undefined || k === own) {
			continue;
		}
		const at = nearest(way, seatSpot(sd.team, k));
		if (
			at &&
			at.d < ALONG.near &&
			ownDraw(pid, sd.t, 11) < ALONG.odds &&
			sitsThere(f, chairs, pid, sd.team, at.t)
		) {
			could.push({ pid, t: at.t });
		}
	}
	could.sort((a, b) => a.t - b.t);
	for (const c of could) {
		if (out.length < ALONG.most && apartFrom(c.t, out)) {
			out.push({ kind: "slap", a: sd.pid, b: c.pid, t: c.t, high: false });
		}
	}
	return out;
};
// AND WITH HIS COACH, if he goes by him, the coach stood facing the floor he
// is coming off: where the coach is then, not where he is now.
export type CoachAt = (team: Side, t: number) => PlayerState | undefined;
const coachOf = new WeakMap<SitDown, Slap[]>();
const slapsCoach = (
	f: BenchFrame,
	chairs: Chairs,
	sd: SitDown,
	coachAt: CoachAt,
): readonly Slap[] => {
	const had = coachOf.get(sd);
	if (had) {
		return had;
	}
	const out: Slap[] = [];
	coachOf.set(sd, out);
	const way = wayOf(f.tl, sd);
	let at = nearest(way, { x: benchX(sd.team), y: COACH_Y });
	let coach: PlayerState | undefined;
	for (let k = 0; k < 2 && at; k++) {
		coach = coachAt(sd.team, at.t);
		at = coach && nearest(way, coach);
	}
	if (!coach || !at || at.d > ALONG.near || at.d < 1.3 || coach.board) {
		return out;
	}
	const round = Math.atan2(at.P.y - coach.y, at.P.x - coach.x) - coach.yaw;
	if (
		Math.cos(round) > ALONG.side &&
		apartFrom(at.t, slapsAlong(f, chairs, sd))
	) {
		out.push({ kind: "slap", a: sd.pid, b: coach.pid, t: at.t, high: false });
	}
	return out;
};
// Whether he is sat in his chair then, his hands free.
const BUSY = /Drink|Towel|Wipe|Head$/;
const sitsThere = (
	f: BenchFrame,
	chairs: Chairs,
	pid: number,
	team: Side,
	t: number,
): boolean => {
	const { tl } = f;
	const tr = tl.tracks.get(pid);
	if (
		tr?.shown.findLast(([at]) => at <= t + 400)?.[1] ||
		(tl.checkIns ?? []).some(
			(c) => c.pid === pid && c.t0 < t + 700 && c.t1 > t - 700,
		) ||
		(tl.sitDowns ?? []).some(
			(o) => o.pid === pid && o.t > t - 1200 && o.t < t + 6000,
		)
	) {
		return false;
	}
	const h = ringHuddle(tl, team, t + 400);
	const m = h && ringPlan(f, h, chairs).men.get(pid);
	if (m && t + 700 > m.legs[0]!.t0 && t - 700 < m.legs.at(-1)!.t1) {
		return false;
	}
	const k = chairs.at(pid, t)!;
	const how = benchLife(tl, pid, team, k, t, t, () => undefined);
	return !BUSY.test(how.anim);
};

// THE HANDS SLAPPED ALONG A BENCH from a to b (ms), as heard: every one
// worked out by then (see sound/bench.ts) - with his coach's only once the
// picture has it.
export const benchSlaps = (
	f: BenchFrame,
	a: number,
	b: number,
	each: (s: { a: number; b: number; t: number }) => void,
) => {
	for (const sd of f.tl.sitDowns ?? []) {
		if (a < sd.t && b > sd.t - ALONG.back) {
			const chairs = chairsFor(f.tl, f.roster, NOBODY);
			for (const list of [slapsAlong(f, chairs, sd), coachOf.get(sd)]) {
				for (const s of list ?? []) {
					if (s.t >= a && s.t < b) {
						each(s);
					}
				}
			}
		}
	}
};

// Everything hands are doing at t (none: nobody's).
export const handsAt = (f: BenchFrame, coachAt?: CoachAt): Hands[] => {
	const { tl } = f;
	const { t } = f.moment;
	const out: Hands[] = [];
	const live = (h: Hands) =>
		h.kind === "slap"
			? t > h.t - SLAP.up && t < h.t + SLAP.on + SLAP.down
			: t > h.t0 && t < h.t1;
	for (const team of [0, 1] as const) {
		const h = ringHuddle(tl, team, t);
		if (h && t < h.t1 + 500) {
			const chairs = chairsFor(tl, f.roster, NOBODY);
			out.push(...ringPlan(f, h, chairs).hands.filter(live));
		}
	}
	for (const sd of tl.sitDowns ?? []) {
		if (t < sd.t && t > sd.t - ALONG.back) {
			const chairs = chairsFor(tl, f.roster, NOBODY);
			out.push(...slapsAlong(f, chairs, sd).filter(live));
			if (coachAt) {
				out.push(...slapsCoach(f, chairs, sd, coachAt).filter(live));
			}
		}
	}
	return out;
};
const NOBODY: ReadonlySet<number> = new Set();

type Arm = { root: Pt3; side: 1 | -1; reach: number };
// (A drawn left for right man's arms are the other way round.)
const armsOf = (st: PlayerState, body: Body) => {
	const sk = skeleton(body, poseOf(st));
	const reach = (body.upper + body.fore) * 0.96;
	return {
		R: { root: bodyPoint(st, sk.armR.root), side: -1, reach } as Arm,
		L: { root: bodyPoint(st, sk.armL.root), side: 1, reach } as Arm,
		neck: bodyPoint(st, sk.chest),
	};
};
const wayIn = (st: PlayerState, v: Pt3): V3 =>
	toBody(st, { x: st.x + v.x, y: st.y + v.y, z: st.z + v.z });
const minus = (a: Pt3, b: Pt3, k: number): Pt3 => ({
	x: a.x - b.x * k,
	y: a.y - b.y * k,
	z: a.z - b.z * k,
});

const reachesTo = (
	st: PlayerState,
	arm: Arm,
	wrist: Pt3,
	fingers: Pt3,
	palm: Pt3,
	w: number,
	// How he bends to it: over, or down behind the man he has it on.
	most: number = LEAN.most,
): PlayerState => {
	const far =
		Math.hypot(
			wrist.x - arm.root.x,
			wrist.y - arm.root.y,
			wrist.z - arm.root.z,
		) - arm.reach;
	const lean = Math.min(most, Math.max(0, far) * LEAN.ft) * w;
	const side = {
		x: Math.sin(st.yaw) * arm.side,
		y: -Math.cos(st.yaw) * arm.side,
	};
	const on: HandOn = {
		at: toBody(st, wrist),
		fingers: wayIn(st, norm(fingers)),
		palm: wayIn(st, norm(palm)),
		elbow: wayIn(st, norm({ x: side.x * 0.6, y: side.y * 0.6, z: -0.85 })),
		w,
	};
	const key = arm.side < 0 ? "R" : "L";
	// (That hand on something already, more than this: it stays there.)
	if ((st.hold?.[key]?.w ?? 0) > w) {
		return st;
	}
	return {
		...st,
		hold: {
			knee: 0,
			nod: 0,
			...st.hold,
			lean: (st.hold?.lean ?? 0) + lean,
			[key]: on,
		},
	};
};
// Which arm: the one on the other man's side - straight out in front of him,
// the one whose palm faces the way it has to.
const AHEAD = 0.6;
const armFor = (
	st: PlayerState,
	arms: { R: Arm; L: Arm },
	to: Pt3,
	palm: Pt3,
): Arm => {
	const c = Math.cos(st.yaw);
	const s = Math.sin(st.yaw);
	const dx = to.x - st.x;
	const dy = to.y - st.y;
	const a = Math.atan2(dx * s - dy * c, dx * c + dy * s);
	if (Math.abs(a) > AHEAD) {
		return a > 0 ? arms.L : arms.R;
	}
	// (His right palm faces to his left.)
	return palm.x * s - palm.y * c > 0 ? arms.R : arms.L;
};

const slapped = (
	A: PlayerState,
	B: PlayerState,
	h: Hands & { kind: "slap" },
	t: number,
	bodyFor: (pid: number) => Body,
): [PlayerState, PlayerState] => {
	const dt = t - h.t;
	const w =
		dt < 0 ? smooth(1 + dt / SLAP.up) : 1 - smooth((dt - SLAP.on) / SLAP.down);
	if (w <= 0) {
		return [A, B];
	}
	const a = armsOf(A, bodyFor(A.pid));
	const b = armsOf(B, bodyFor(B.pid));
	const flat = norm({ x: B.x - A.x, y: B.y - A.y, z: 0 });
	// The way the hands come together: across the line between the two of
	// them, `a`'s the way he is going (or, stood, his right hand's way in).
	let n = { x: -flat.y, y: flat.x, z: 0 };
	const c = Math.cos(A.yaw);
	const s = Math.sin(A.yaw);
	const ahead = n.x * c + n.y * s;
	const inward = n.x * s - n.y * c;
	if ((Math.abs(ahead) > 0.35 ? ahead : inward) < 0) {
		n = { x: -n.x, y: -n.y, z: 0 };
	}
	const m = { x: -n.x, y: -n.y, z: 0 };
	const mid = {
		x: (a.neck.x + b.neck.x) / 2,
		y: (a.neck.y + b.neck.y) / 2,
		z: 0,
	};
	const armA = armFor(A, a, mid, n);
	const armB = armFor(B, b, mid, m);
	const low = Math.min(armA.root.z, armB.root.z);
	mid.x = (armA.root.x + armB.root.x) / 2;
	mid.y = (armA.root.y + armB.root.y) / 2;
	// (One of them sat: up to him from the one, down to him from the other.)
	const apart = Math.abs(armA.root.z - armB.root.z);
	mid.z = h.high ? low + 1.15 : low - 0.9 + apart * 0.75;
	// (Drawn back from it on its way there, and on through it a little.)
	const off =
		dt < 0
			? -SLAP.back * smooth(-dt / SLAP.up)
			: SLAP.through * smooth(dt / 160);
	const hand = (st: PlayerState, arm: Arm, to: Pt3, dir: Pt3) => {
		const fingers = norm({
			x: to.x * (h.high ? 0.25 : 0.8),
			y: to.y * (h.high ? 0.25 : 0.8),
			z: h.high ? 1 : 0.55,
		});
		const at = {
			x: mid.x + dir.x * (off - HAND.palm),
			y: mid.y + dir.y * (off - HAND.palm),
			z: mid.z - (dt < 0 && !h.high ? 0.35 * smooth(-dt / SLAP.up) : 0),
		};
		return reachesTo(st, arm, minus(at, fingers, HAND.half), fingers, dir, w);
	};
	return [
		hand(A, armA, flat, n),
		hand(B, armB, { x: -flat.x, y: -flat.y, z: 0 }, m),
	];
};

const onShoulder = (
	A: PlayerState,
	B: PlayerState,
	h: Hands & { kind: "shoulder" },
	t: number,
	bodyFor: (pid: number) => Body,
): PlayerState => {
	const w = Math.min(
		smooth((t - h.t0) / SHOULDER.on),
		smooth((h.t1 - t) / SHOULDER.off),
	);
	if (w <= 0) {
		return A;
	}
	const a = armsOf(A, bodyFor(A.pid));
	const b = armsOf(B, bodyFor(B.pid));
	// (His own way: the one hand or the other, on that side of him.)
	const right = ownDraw(h.a, h.t0, 21) < 0.6;
	const arm = right ? a.R : a.L;
	const his = right ? b.R : b.L;
	const c = Math.cos(B.yaw);
	const s = Math.sin(B.yaw);
	// Patted, as it breaks up: off it and back on, twice.
	const last = h.t1 - SHOULDER.off - t;
	const pat =
		last < 700 && last > 0
			? SHOULDER.pat * Math.abs(Math.sin((last / 350) * Math.PI))
			: 0;
	// Over the top of it from behind: his palm on it, his fingers down the
	// front.
	const fingers = norm({ x: c, y: s, z: -0.35 });
	const at = {
		x: his.root.x * 0.8 + b.neck.x * 0.2,
		y: his.root.y * 0.8 + b.neck.y * 0.2,
		z: his.root.z + 0.26 + pat,
	};
	return reachesTo(
		A,
		arm,
		minus(at, fingers, HAND.half),
		fingers,
		{ x: 0, y: 0, z: -1 },
		w,
		22,
	);
};

// EVERYBODY, THEIR HANDS WHERE THEY MEET.
export const handsMeet = (
	all: PlayerState[],
	hands: readonly Hands[],
	t: number,
	bodyFor: (pid: number) => Body,
): PlayerState[] => {
	if (hands.length === 0) {
		return all;
	}
	const at = new Map(all.map((st, i) => [st.pid, i]));
	const out = [...all];
	for (const h of hands) {
		const i = at.get(h.a);
		const j = at.get(h.b);
		if (i === undefined || j === undefined) {
			continue;
		}
		if (h.kind === "slap") {
			[out[i], out[j]] = slapped(out[i]!, out[j]!, h, t, bodyFor);
		} else {
			out[i] = onShoulder(out[i]!, out[j]!, h, t, bodyFor);
		}
	}
	return out;
};
