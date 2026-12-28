import { type Acted, faced } from "./action.ts";
import type { BallSeg, Leg, Part, PlayKind } from "./director.ts";
import type { Role } from "./formations.ts";
import { type Dir, dist, FIELD_W, type Pt, type Side } from "./geometry.ts";
import { moveKind, type Move } from "./poses.ts";
import { wrapUp } from "./wrapUp.ts";

// A PLAY ON THE NFL'S OWN TIME. action.ts says what everybody does on a run
// or a pass, and where - every block, cut, throw and tackle of it clear of the
// others - at a pace all its own: every man at full tilt four tenths of a
// second after the snap, all of them off at once, a run over the moment
// somebody gets to him. The NFL's tracking (1,860 plays, every man ten times a
// second: see tools/field3d-tape/nflCompare.py) has real men building up to it
// over a second and a half and more, each on his own count, and a man with the
// ball slowed to half his pace before he is down.
//
// So the play is laid out as ever, then put on that clock - ONE clock for all
// of them, slow off the snap, so men who meet still meet, and nobody runs
// through anybody he did not before. Each has a little of his own on top of
// it: off the ball sooner or later than the next man, back with the rest by
// the time he has anything to do with them. What takes as long as it takes -
// a dive, a throw, a leap - still does.
//
// And the whole of it moves over the field as real ones do: a run flows to
// the side it goes, the pocket gives ground.
//
// The new 3D only (see FieldInput.nfl): the live field of today is laid out
// as it was.

export type NflTimeInput = {
	kind: PlayKind;
	offense: Side;
	dir: Dir;
	losX: number;
	snap: number;
	parts: Part[];
	r: () => number;
};

// The play's own time, a step this long (ms) of it at a time.
const STEP = 10;

// HOW MUCH OF THE PLAY GOES BY in a second of it, as laid out: this much as
// the ball is snapped, up to the rest over so long (ms) - on a run; before a
// throw; with it in the air; after a catch, or with a man away with it. Slowed
// down to END over the last of it before he is brought down (over so long, ms
// as laid out), or to OUT_END, out of bounds or in for a score with nobody on
// him; back up to all of it over AFTER_MS once he is.
const OFF = 0.52;
const OFF_MS = 1050;
const RUN_OFF_MS = 1250;
const RUN = 0.85;
const PASS = 0.96;
const AIR = 0.95;
const AWAY = 0.9;
const END = 0.34;
const END_MS = 800;
const OUT_END = 0.8;
// ONLY THE MEN AT IT are slowed with him: anybody this far (feet) from where
// it ends, there and then, all the way to this far, goes on at his own pace -
// on the run still as it is over, as most of the NFL's are - and is back on
// the one clock so long (ms) after.
const AT_IT_FT = [6, 12] as const;
const AT_IT_OUT_MS = 2600;
const AFTER_MS = 900;
// (A ball loose on the turf: all of it, from over so long before it is out to
// over so long after somebody has it.)
const LOOSE_IN_MS = 250;
// (Somebody this near him at the end of it, feet: brought down.)
const DOWN_FT = 7;

// OFF THE BALL, each on his own count: this much sooner or later than the
// clock has them (ms) - most of them near the least of it, a few well after -
// and back on it by LAG_OUT ms after the snap, or by when he first has
// something to do with somebody else.
const LAG: Record<string, [number, number]> = {
	QB: [0, 60],
	RB: [0, 160],
	WR: [0, 140],
	TE: [0, 150],
	OL: [20, 140],
	DL: [-40, 110],
	LB: [-60, 180],
	CB: [60, 260],
	S: [-60, 320],
};
const LAG_OUT = 1900;
// (No more of the time he has till then than this.)
const LAG_SHARE = 0.4;

// (An act longer than this many times what it takes is done in what it
// takes, and he is that much later into it - with the clock again over so
// long before it, and after, ms.)
const DRAWN_OUT = 1.2;
const INTO_MS = 700;
const OUT_OF_MS = 500;
// (On the run as the ball is snapped, feet a second; and the ball to him then:
// back with the rest over so long, ms.)
const MOTION_FPS = 8;
const MOTION_OUT_MS = 1600;
// (Never quicker through what he does than this many times.)
const HURRY = 1.5;
const HURRY_MOST = 2.2;

// (See eases: over so long either side, one standard deviation; back to it
// as laid out over so long either side of what he has to be on time for;
// looked at this often, ms. As good as there, or off: this near, feet.)
const EASE_MS = 320;
const TIED_MS = 480;
const EASE_STEP = 40;
const MEET_MS = 500;
const NEAR_FT = 0.05;
const HAIR_FT = 0.01;
const EVEN = (() => {
	const half = Math.ceil((2.5 * EASE_MS) / EASE_STEP);
	const w = Array.from({ length: half + 1 }, (_, k) => {
		const z = (k * EASE_STEP) / EASE_MS;
		return Math.exp((-z * z) / 2);
	});
	const all = w[0]! + 2 * w.slice(1).reduce((a, b) => a + b, 0);
	return w.map((x) => x / all);
})();

// NO MAN GETS GOING, STOPS OR TURNS HARDER THAN HE HAS TO (see rounded): his
// way over the field is the one that asks the least of his legs, all of it at
// once, for how far it is off the way laid out for him - looked at this often
// (ms), over about so long either way (ms) - and none off it at all where he
// has to be somewhere on time: so much more held to it there.
const ROUND_STEP = 40;
const ROUND_MS = 300;
const ROUND_BY = (ROUND_MS / ROUND_STEP) ** 4;
const HELD_MOST = 1e5;
// (The way nearest to `v` for how hard it bends: held to it by `hold` at each
// step, against its second differences, squared, times `stiff`.)
const eased4 = (
	v: Float64Array,
	hold: Float64Array,
	stiff: number,
): Float64Array => {
	const m = v.length;
	const d = new Float64Array(m);
	const e = new Float64Array(m);
	const f = new Float64Array(m);
	const x = new Float64Array(m);
	for (let i = 0; i < m; i++) {
		d[i] = hold[i]!;
		x[i] = hold[i]! * v[i]!;
	}
	for (let i = 0; i + 2 < m; i++) {
		d[i] = d[i]! + stiff;
		d[i + 1] = d[i + 1]! + 4 * stiff;
		d[i + 2] = d[i + 2]! + stiff;
		e[i] = e[i]! - 2 * stiff;
		e[i + 1] = e[i + 1]! - 2 * stiff;
		f[i] = f[i]! + stiff;
	}
	// (Five numbers a row, taken apart as they come.)
	for (let i = 0; i < m; i++) {
		if (i + 1 < m) {
			const q = e[i]! / d[i]!;
			d[i + 1] = d[i + 1]! - q * e[i]!;
			e[i + 1] = e[i + 1]! - q * f[i]!;
			x[i + 1] = x[i + 1]! - q * x[i]!;
			e[i] = q;
		}
		if (i + 2 < m) {
			const q = f[i]! / d[i]!;
			d[i + 2] = d[i + 2]! - q * f[i]!;
			x[i + 2] = x[i + 2]! - q * x[i]!;
			f[i] = q;
		}
	}
	for (let i = m - 1; i >= 0; i--) {
		x[i] =
			x[i]! / d[i]! -
			(i + 1 < m ? e[i]! * x[i + 1]! : 0) -
			(i + 2 < m ? f[i]! * x[i + 2]! : 0);
	}
	return x;
};

// A RUN FLOWS to the side it goes: all of them over with it, this far (feet)
// three seconds in, more or less, up to it over so long (ms). Less of it for
// one that goes wide as it is, and near the sideline it goes to.
const FLOW_FT = [10, 6] as const;
const FLOW_MS = 900;
const FLOW_WIDE_FT = 60;
const FLOW_EDGE_FT = 6;
const FLOW_ROOM_FT = 32;
// THE POCKET GIVES GROUND: this far three seconds in (feet), from so long
// after the snap (ms) - all of it behind the line, none of it this far past.
const POCKET_FT = [6, 2] as const;
const POCKET_FROM_MS = 700;
const POCKET_PAST_FT = 10;
// AND NOBODY RUNS ON RAILS: their ways bent gently, all of them together - so
// men who meet still do - by this many slow waves over the field, so long
// (feet) and up to so much (feet) three seconds in, across it and along it,
// each on by up to so much (radians) a second. Less of it, over so long (ms),
// round where the throw comes down and where the play ends.
const WAVES = 3;
const WAVE_LONG_FT = [140, 260] as const;
const WAVE_MOST = 1.5;
const WAVE_FT = { across: 12, along: 6 } as const;
const WAVE_MS = 2200;
const WAVE_BY = 0.8;
const EXACT_MS = 1300;
const EXACT_END_MS = 1800;
const EXACT_FT = 8;
const HOME_MS = 1800;
const EXACT_OUT_FT = 35;
// (Over with it no quicker than this, feet a second - nor stood: on his feet
// over with it if it takes him along at a walk or more.)
const CARRY_FPS = 7;
const FLAT_OUT = 31;
// (Over: back again at this much, and this share of what he goes.)
const BACK_FPS = 3;
const BACK_SHARE = 0.35;
const CARRY_END_FPS = 2;
const CARRY_END_MS = 1800;
const STOOD_FPS = 1;
const LOOP_FPS = 3;

// (See apart: no nearer than this, feet, over so long either side of it, ms.)
const APART_FT = 2.3;
// (And over a man who is down, or busy with something.)
const OVER_FT = 1.6;
const APART_MS = 600;
const APART_TRIES = 3;
const ASIDE_FPS = 5;
// (A leg shorter than this, ms: none of it.)
const BLINK_MS = 25;
// (What he does put in pieces this long, ms: his pace changes through it.)
const PIECE_MS = 160;
const FIRST_PIECE = 0.4;
// (He sees who has it this long after, ms: see wrapUp.ts.)
const SEES_MS = 250;
// (Who is by whom, looked at this often, ms.)
const LOOK_MS = 100;

const GROUP: Partial<Record<Role, keyof typeof LAG>> = {
	QB: "QB",
	RB: "RB",
	FB: "RB",
	X: "WR",
	Z: "WR",
	SL: "WR",
	SL2: "WR",
	TE: "TE",
	TE2: "TE",
	C: "OL",
	LG: "OL",
	RG: "OL",
	LT: "OL",
	RT: "OL",
	DE: "DL",
	DT: "DL",
	NT: "DL",
	SAM: "LB",
	MIKE: "LB",
	WILL: "LB",
	BUCK: "LB",
	CB: "CB",
	NB: "CB",
	FS: "S",
	SS: "S",
};

// (His strides, by how fast: what a man at that pace is doing. One he was
// told to go in is kept while it is anywhere near.)
const GAIT_BAND: Partial<Record<Move, [number, number]>> = {
	walk: [0, 8],
	jog: [4.5, 14],
	run: [9.5, 23],
	sprint: [16, 40],
};
const gaitAt = (move: Move, fps: number): Move => {
	const band = GAIT_BAND[move];
	return !band || (fps >= band[0] && fps <= band[1])
		? move
		: fps < 6.5
			? "walk"
			: fps < 12.5
				? "jog"
				: fps < 21
					? "run"
					: "sprint";
};
// Going down with it, or down: it is over (see onNflTime).
const FELLED = new Set<Move>([
	"tackled",
	"tackledBack",
	"dive",
	"smother",
	"smothered",
	"diveCatch",
	"prone",
	"supine",
	"qbSlide",
	"slid",
	"sitUp",
	"kneelDown",
	"getUp",
	"getUpBack",
	"stand",
	"hands",
]);
// (Going down: and who puts him down, no further from him than this, feet.)
const FALLS = new Set<Move>(["tackled", "tackledBack"]);
const FELLED_FT = 3.4;
// (A hand up, from no further than this, feet.)
const HELP_FT = 6;
// (Across the field to where he gets it, feet a second, his start in it.)
const ACROSS_FPS = 20;
// (A line of the sim's this long (ms) after he has it: of what came of it.)
const SETTLED_MS = 250;

// NOT A GAIT FOR A STEP: building up to a run out of his stance he runs, in
// short steps - he does not walk, then jog, then run - and slowing out of
// one, the same the other way. One gone in for less than this (ms) on his way
// up to a quicker one: that one. Any other, for less than this: the one
// before it, if he can go this fast in it.
const GAIT_UP_MS = 650;
const GAIT_LEAST_MS = 350;
const GAITS: Move[] = ["walk", "jog", "run", "sprint"];
const paceIn = (l: Leg) =>
	l.t1 > l.t0 ? (dist(l.from, l.to) * 1000) / (l.t1 - l.t0) : 0;
const steadyGaits = (legs: Leg[]) => {
	const runs: { a: number; b: number; g: number }[] = [];
	legs.forEach((l, k) => {
		const g = GAITS.indexOf(l.move);
		const last = runs.at(-1);
		if (last && last.g === g) {
			last.b = k;
		} else {
			runs.push({ a: k, b: k, g });
		}
	});
	const short = (q: (typeof runs)[number], ms: number) =>
		q.g >= 0 && legs[q.b]!.t1 - legs[q.a]!.t0 < ms;
	const as = (q: (typeof runs)[number], g: number) => {
		q.g = g;
		for (let k = q.a; k <= q.b; k++) {
			legs[k]!.move = GAITS[g]!;
		}
	};
	// (Into the next, from the last back; then out of the one before.)
	for (let i = runs.length - 2; i >= 0; i--) {
		const g = runs[i + 1]!.g;
		if (short(runs[i]!, GAIT_UP_MS) && g > runs[i]!.g) {
			as(runs[i]!, g);
		}
	}
	for (let i = 1; i < runs.length; i++) {
		const q = runs[i]!;
		const g = runs[i - 1]!.g;
		if (
			short(q, GAIT_LEAST_MS) &&
			(g > q.g ||
				(g >= 0 &&
					legs
						.slice(q.a, q.b + 1)
						.every((l) => paceIn(l) <= GAIT_BAND[GAITS[g]!]![1])))
		) {
			as(q, g);
		}
	}
};
// NO MORE OF THEM THAN IT TAKES: pieces of his way that run on as one - the
// same thing done, facing the same way, him nowhere further off it than
// this (feet) - are one, up to so long (ms). (Not the first off a stand:
// see FIRST_PIECE.)
const ONE_FT = 0.04;
const ONE_YAW = 0.03;
const ONE_MS = 450;
const asOne = (legs: Leg[]): Leg[] => {
	const out: Leg[] = [];
	const goesOn = (a: Leg, b: Leg) =>
		a.move === b.move &&
		moveKind(a.move) === "cycle" &&
		a.ball === b.ball &&
		a.arms === undefined &&
		b.arms === undefined &&
		!a.turn &&
		!b.turn &&
		!a.span &&
		!b.span &&
		a.mirrored === b.mirrored &&
		(a.yaw === undefined) === (b.yaw === undefined) &&
		Math.abs((a.yaw ?? 0) - (b.yaw ?? 0)) < ONE_YAW;
	for (let i = 0; i < legs.length;) {
		const l = legs[i]!;
		let e = i;
		const prev = legs[i - 1];
		if (!prev || moveKind(prev.move) === "cycle") {
			for (let k = i + 1; k < legs.length; k++) {
				const to = legs[k]!;
				const ms = to.t1 - l.t0;
				if (!goesOn(legs[k - 1]!, to) || !goesOn(l, to) || ms > ONE_MS) {
					break;
				}
				const near = legs.slice(i, k).every((q) => {
					const w = ms > 0 ? (q.t1 - l.t0) / ms : 1;
					const x = l.from.x + (to.to.x - l.from.x) * w - q.to.x;
					const y = l.from.y + (to.to.y - l.from.y) * w - q.to.y;
					return x * x + y * y < ONE_FT * ONE_FT;
				});
				if (!near) {
					break;
				}
				e = k;
			}
		}
		out.push(e > i ? { ...l, t1: legs[e]!.t1, to: legs[e]!.to } : l);
		i = e + 1;
	}
	return out;
};
// Flat on the turf, or getting up off it: not carried along by anything.
const GROUNDED = new Set<Move>([
	"prone",
	"smothered",
	"supine",
	"getUp",
	"getUpBack",
]);
const ON_FEET = (m: Move) => !GROUNDED.has(m) && moveKind(m) !== "act";
// Having to do with somebody else.
const LOCKED = new Set<Move>(["engage", "drive"]);
const LOCKED_FT = 4.5;

const clamp01 = (x: number) => Math.min(1, Math.max(0, x));
const eased = (x: number) => {
	const u = clamp01(x);
	return u * u * (3 - 2 * u);
};

// Time by step, and between: past the end of it, on at the same rate.
class Clock {
	readonly at: Float64Array;
	constructor(at: Float64Array) {
		this.at = at;
	}
	// (From the snap, ms, both.)
	of(u: number): number {
		if (u <= 0) {
			return u;
		}
		const n = this.at.length - 1;
		const k = Math.floor(u / STEP);
		if (k >= n) {
			return this.at[n]! + (u - n * STEP);
		}
		const w = u / STEP - k;
		return this.at[k]! * (1 - w) + this.at[k + 1]! * w;
	}
}

// A piece of what a man does, on his own time: how fast he was to go in it as
// laid out (feet a second), the way he faces, and how free he is as it ends
// (see eases).
type Piece = {
	leg: Leg;
	asked: number;
	yaw: number;
	free: number;
	loose: number;
};

// Where the ball changes hands, or is let go or caught.
type Turn = { t: number; pid: number };

// Whoever brings a man down in it, on him before he goes (see wrapUp.ts): to
// him from when he has the ball - or it is on its way to him - and a moment to
// see it.
const bringDown = (
	{ holds = [], ball, whistle }: Acted,
	{ parts, r, snap }: NflTimeInput,
) => {
	wrapUp(
		parts,
		holds.map((h) => {
			const k = ball.findLastIndex(
				(s) => s.kind === "held" && s.pid === h.of && s.t0 < whistle,
			);
			const was = ball[k - 1];
			const t0 = (was?.kind === "fly" ? was : ball[k])?.t0 ?? snap;
			return { ...h, from: Math.max(snap, t0) + SEES_MS };
		}),
		r,
	);
};

export const onNflTime = (acted: Acted, input: NflTimeInput): Acted => {
	const { kind, offense, dir, losX, snap, parts, r } = input;
	const kick = kind !== "run" && kind !== "pass";
	const since = (t: number) => t - snap;
	const segs = acted.ball;
	const heldAt = (t: number) => {
		const s = segs.findLast((z) => z.t0 <= t);
		return s?.kind === "held" ? s.pid : undefined;
	};
	const partOf = new Map(parts.map((p) => [p.pid, p]));

	// ---- what happens in it --------------------------------------------------

	// (Into the hands of the man it is snapped to.)
	const snapper = parts.find((p) => p.team === offense && p.role === "C");
	const got = segs.find(
		(s): s is Extract<BallSeg, { kind: "held" }> =>
			s.kind === "held" && s.pid !== snapper?.pid && s.t0 >= snap - 1,
	);
	const gotAt = got ? since(got.t0) : 0;
	const thrown =
		kind === "pass"
			? segs.find(
					(s): s is Extract<BallSeg, { kind: "fly" }> =>
						s.kind === "fly" && s.spiral === true && since(s.t0) > gotAt,
				)
			: undefined;
	const throwAt = thrown ? since(thrown.t0) : Infinity;
	const arriveAt = thrown ? since(thrown.t1) : Infinity;
	const on = (l: Leg, t: number): Pt => {
		const u = l.t1 > l.t0 ? clamp01((t - l.t0) / (l.t1 - l.t0)) : 1;
		return {
			x: l.from.x + (l.to.x - l.from.x) * u,
			y: l.from.y + (l.to.y - l.from.y) * u,
		};
	};
	const where = (p: Part, t: number): Pt =>
		on(p.legs.findLast((l) => l.t0 <= t) ?? p.legs[0]!, t);
	// The man it ends with, and when it is over: as he goes down for the last
	// time with it - or, not brought down, at the whistle.
	const last = segs.findLast((s) => s.t0 <= acted.whistle);
	const carrier = last?.kind === "held" ? partOf.get(last.pid) : undefined;
	let over = acted.whistle;
	if (carrier && last) {
		for (const l of carrier.legs.toReversed()) {
			if (l.t0 >= over) {
				continue;
			}
			if (!FELLED.has(l.move)) {
				break;
			}
			over = Math.max(last.t0, l.t0);
		}
	}
	const n = Math.ceil((since(over) + AT_IT_OUT_MS) / STEP);
	const endAt = carrier ? where(carrier, over) : undefined;
	const down =
		carrier !== undefined &&
		endAt !== undefined &&
		!acted.out &&
		parts.some(
			(p) => p.team !== carrier.team && dist(where(p, over), endAt) < DOWN_FT,
		);
	// (A kick is on the clock it is laid out on, but for how it ends: nobody
	// brought down with it, all of it.)
	if (kick && !down) {
		bringDown(acted, input);
		return acted;
	}
	const overAt = since(over);

	// WHERE IT HAS TO BE as laid out, there and then: over, there; and before
	// that, as the sim's own line for it comes, with the man who has it then -
	// a catch made and brought down, stripped, picked up. (The first throw
	// and the handoffs aside.)
	const musts: { t: number; at: Pt; pid?: number }[] = [];
	{
		const must = (t: number, pid: number | undefined, at?: Pt) => {
			const p = pid === undefined ? undefined : partOf.get(pid);
			const there = at ?? (p ? where(p, snap + t) : undefined);
			if (!there || t > overAt || musts.some((q) => Math.abs(q.t - t) < 60)) {
				return;
			}
			musts.push({ t, at: there, ...(p ? { pid: p.pid } : {}) });
		};
		must(overAt, carrier?.pid);
		let handled = -Infinity;
		segs.forEach((s, k) => {
			const next = segs[k + 1];
			const t = since(s.t0);
			if (t <= gotAt || s === thrown) {
				return;
			}
			if (s.kind === "held") {
				const from = segs[k - 1];
				if (from?.kind === "held" || from === thrown) {
					handled = t;
				} else {
					must(t, s.pid);
				}
			} else {
				const from = segs[k - 1];
				must(t, from?.kind === "held" ? from.pid : undefined);
				if (s.kind === "fly" && next?.kind !== "held") {
					must(since(s.t1), undefined, s.to);
				}
			}
		});
		for (const at of acted.at.values()) {
			const t = since(at);
			if (t > handled + SETTLED_MS && t > gotAt + SETTLED_MS && t > throwAt) {
				must(t, heldAt(at));
			} else if (!thrown && t > Math.max(handled, gotAt) + SETTLED_MS) {
				must(t, heldAt(at));
			}
		}
		musts.sort((a, b) => a.t - b.t);
	}

	// ---- the one clock -------------------------------------------------------

	const steady = (u: number) =>
		kick
			? 1
			: kind === "run" || u >= arriveAt
				? kind === "run"
					? RUN
					: AWAY
				: u >= throwAt
					? AIR
					: PASS;
	const slowest = carrier === undefined ? 1 : down ? END : OUT_END;
	const base = new Float64Array(n + 1);
	// (How much sooner by it, there and then, nobody slowed at the end of it.)
	const sooner = new Float64Array(n + 1);
	let kEnd = 1;
	for (let j = 0; j < n; j++) {
		const u = (j + 0.5) * STEP;
		let k = steady(u);
		if (u < throwAt && !kick) {
			k =
				OFF +
				(k - OFF) * eased(base[j]! / (kind === "run" ? RUN_OFF_MS : OFF_MS));
		}
		// (A loose ball bounces, and is gone after, as quick as it does.)
		const loose = Math.max(
			0,
			...(acted.loose ?? []).map((q) =>
				eased(
					1 -
						Math.max(since(q.t0) - u, u - Math.max(overAt, since(q.t1)), 0) /
							LOOSE_IN_MS,
				),
			),
		);
		let whole = 0;
		if (loose > 0) {
			k += (1 - k) * loose;
			kEnd = k;
		} else if (u < overAt) {
			if (overAt - u < END_MS && (!thrown || u >= arriveAt)) {
				whole = 1 / k;
				k = Math.min(k, slowest + (k - slowest) * eased((overAt - u) / END_MS));
			}
			kEnd = k;
		} else {
			k = kEnd + (1 - kEnd) * eased((u - overAt) / AFTER_MS);
		}
		base[j + 1] = base[j]! + STEP / k;
		sooner[j + 1] =
			sooner[j]! + (whole > 0 ? STEP * Math.max(0, 1 / k - whole) : 0);
	}
	const clock = new Clock(base);

	// ---- each man's own ------------------------------------------------------

	// (When he gets the ball, or it goes from him.)
	const turns: Turn[] = [];
	segs.forEach((s, k) => {
		if (s.kind === "held") {
			turns.push({ t: since(s.t0), pid: s.pid });
			const next = segs[k + 1];
			if (next) {
				turns.push({ t: since(next.t0), pid: s.pid });
			}
		}
	});
	// HE BUILDS UP TO A PACE AND EASES OFF IT: along the way he was going to go
	// (see above), how far along it he is at a time evened out over EASE_MS
	// either side - not where what he does is with somebody else, or an act of
	// his own, nor as he is brought down.
	// (Locked up with somebody, each tenth of a second of it: near a man of the
	// other side, one of them at least in a block.)
	const LOOKS = Math.ceil((n * STEP) / LOOK_MS);
	const lockedUp = new Map(parts.map((p) => [p, new Uint8Array(LOOKS + 1)]));
	{
		const looks = parts.map((p) => {
			let k = 0;
			return Array.from({ length: LOOKS + 1 }, (_, i) => {
				const t = snap + i * LOOK_MS;
				while (k + 1 < p.legs.length && p.legs[k + 1]!.t0 <= t) {
					k++;
				}
				const l = p.legs[k]!;
				return { at: on(l, t), blocks: LOCKED.has(l.move) };
			});
		});
		for (let a = 0; a < parts.length; a++) {
			for (let b = a + 1; b < parts.length; b++) {
				if (parts[a]!.team === parts[b]!.team) {
					continue;
				}
				for (let i = 0; i <= LOOKS; i++) {
					const x = looks[a]![i]!;
					const y = looks[b]![i]!;
					if ((x.blocks || y.blocks) && dist(x.at, y.at) < LOCKED_FT) {
						lockedUp.get(parts[a]!)![i] = 1;
						lockedUp.get(parts[b]!)![i] = 1;
					}
				}
			}
		}
	}
	// (How far each is from the end of it, as one of the men at it, 0, to one
	// off by himself, 1: a man in a block then as the man he is on.)
	const apartFromIt = new Map<Part, number>();
	if (endAt) {
		const alone = (p: Part) =>
			p === carrier
				? 0
				: eased(
						(dist(where(p, over), endAt) - AT_IT_FT[0]) /
							(AT_IT_FT[1] - AT_IT_FT[0]),
					);
		const from = Math.max(0, Math.floor((overAt - END_MS) / LOOK_MS));
		const till = Math.min(LOOKS, Math.ceil((overAt + END_MS) / LOOK_MS));
		for (const p of parts) {
			let w = alone(p);
			for (let i = from; i <= till && w > 0; i++) {
				if (lockedUp.get(p)![i] !== 1) {
					continue;
				}
				const t = snap + i * LOOK_MS;
				for (const o of parts) {
					if (o.team !== p.team && dist(where(o, t), where(p, t)) < LOCKED_FT) {
						w = Math.min(w, alone(o));
					}
				}
			}
			apartFromIt.set(p, w);
		}
	}
	const eases = (
		p: Part,
		at: Float64Array,
	): { free: Float64Array; loose: Float64Array } => {
		// (How far he has gone, by the play's own time - and how free he is.)
		const gone = new Float64Array(n + 1);
		const free = new Float64Array(n + 1).fill(1);
		// (And but for being in a block: the two of them bent alike there.)
		const loose = new Float64Array(n + 1).fill(1);
		const tied = (a: number, b: number, block = false) => {
			const from = at[Math.min(n, Math.max(0, Math.round(a / STEP)))]!;
			const till = at[Math.min(n, Math.max(0, Math.round(b / STEP)))]!;
			// (Out from it either way, no further than it reaches.)
			const j0 = Math.min(n, Math.max(0, Math.round(a / STEP)));
			const tie = (j: number): boolean => {
				const off = Math.max(from - at[j]!, at[j]! - till, 0);
				if (off >= TIED_MS) {
					return false;
				}
				const w = eased(off / TIED_MS);
				free[j] = Math.min(free[j]!, w);
				if (!block) {
					loose[j] = Math.min(loose[j]!, w);
				}
				return true;
			};
			for (let j = j0; j >= 0 && tie(j); j--) {}
			for (let j = j0 + 1; j <= n && tie(j); j++) {}
		};
		let j = 0;
		let s = 0;
		for (const l of p.legs) {
			const a = since(l.t0);
			const b = since(l.t1);
			const way = dist(l.from, l.to);
			if (b <= 0) {
				continue;
			}
			for (; j <= n && j * STEP <= b; j++) {
				gone[j] = s + way * (b > a ? clamp01((j * STEP - a) / (b - a)) : 1);
			}
			s += way;
			if (moveKind(l.move) === "act" || l.arms === "catch") {
				tied(a, b);
			}
		}
		// (Into a block and out of it, the two of them alike: only the middle
		// of it.)
		const held = lockedUp.get(p)!;
		for (let i = 0; i <= LOOKS; i++) {
			let e = i;
			while (held[e] === 1) {
				e++;
			}
			if ((e - i) * LOOK_MS > MEET_MS) {
				tied(i * LOOK_MS + MEET_MS, (e - 1) * LOOK_MS, true);
			}
			i = e;
		}
		for (; j <= n; j++) {
			gone[j] = s;
		}
		for (const q of turns) {
			if (q.pid === p.pid) {
				tied(q.t, q.t);
			}
		}
		for (const q of meets) {
			if (q.of.includes(p.pid)) {
				tied(q.t, q.t);
			}
		}
		for (const q of musts) {
			if (
				q.pid === p.pid ||
				(q.t === overAt && dist(where(p, over), q.at) < DOWN_FT)
			) {
				tied(q.t, q.t);
			}
		}
		// (And as laid out from there on.)
		tied(n * STEP, n * STEP);
		// (The same by the clock.)
		const m = Math.ceil(at[n]! / EASE_STEP) + 1;
		const by = new Float64Array(m + 1);
		const let0 = new Float64Array(m + 1);
		for (let i = 0, k = 0; i <= m; i++) {
			const t = i * EASE_STEP;
			while (k < n && at[k + 1]! < t) {
				k++;
			}
			const w =
				k < n && at[k + 1]! > at[k]!
					? clamp01((t - at[k]!) / (at[k + 1]! - at[k]!))
					: 1;
			const k1 = Math.min(n, k + 1);
			by[i] = gone[k]! * (1 - w) + gone[k1]! * w;
			let0[i] = free[k]! * (1 - w) + free[k1]! * w;
		}
		const half = Math.ceil((2.5 * EASE_MS) / EASE_STEP);
		const kernel = EVEN;
		const even = new Float64Array(m + 1);
		let early = 0;
		for (let i = 0; i <= m; i++) {
			if (let0[i] === 0) {
				even[i] = by[i]!;
				continue;
			}
			let sum = 0;
			for (let q = -half; q <= half; q++) {
				sum += by[Math.min(m, Math.max(0, i + q))]! * kernel[Math.abs(q)]!;
			}
			// (Off from where he stood, not a step on from it.)
			if (i === 0) {
				early = sum - by[0]!;
			}
			sum -= early * (1 - eased((i * EASE_STEP) / (3 * EASE_MS)));
			even[i] = by[i]! + (sum - by[i]!) * let0[i]!;
			if (i > 0) {
				even[i] = Math.max(even[i]!, even[i - 1]!);
			}
		}
		// (When he is so far along it now: there, off the last of where he was
		// before it; stood, from when he is as good as there till he is on his
		// way again.)
		const when = (x: number): number => {
			let lo = 0;
			let hi = m;
			while (hi - lo > 1) {
				const mid = (lo + hi) >> 1;
				if (even[mid]! < x) {
					lo = mid;
				} else {
					hi = mid;
				}
			}
			const d = even[hi]! - even[lo]!;
			return (lo + (d > 0 ? clamp01((x - even[lo]!) / d) : 1)) * EASE_STEP;
		};
		const now = Float64Array.from(at);
		for (let a = 1; a <= n;) {
			const moving = gone[a]! - gone[a - 1]! > 1e-6;
			if (moving) {
				if (free[a]! > 0) {
					// (As good as there is there. And no later than he is free to be.)
					now[a] =
						at[a]! +
						(when(gone[a]! - HAIR_FT) - at[a]!) * Math.min(1, 2 * free[a]!);
				}
				a++;
				continue;
			}
			// (An act on the spot: in its own time.)
			if (free[a] === 0) {
				a++;
				continue;
			}
			let b = a;
			while (b < n && free[b + 1]! > 0 && gone[b + 1]! - gone[b]! <= 1e-6) {
				b++;
			}
			// (Stood from a - 1 to b.)
			const t0 =
				free[a - 1]! > 0 && a > 1
					? Math.max(now[a - 1]!, when(gone[a - 1]! - NEAR_FT))
					: now[a - 1]!;
			const t1 =
				b < n && free[b + 1]! > 0
					? Math.max(t0, when(gone[b]! + NEAR_FT))
					: Math.max(t0, at[b]!);
			for (let i = a; i <= b; i++) {
				now[i] = t0 + ((t1 - t0) * (i - a + 1)) / (b - a + 1);
			}
			a = b + 1;
		}
		at[0] = 0;
		for (let i = 1; i <= n; i++) {
			at[i] = Math.max(
				at[i - 1]! +
					Math.max(
						STEP / HURRY_MOST,
						((gone[i]! - gone[i - 1]!) * 1000) / FLAT_OUT,
					),
				now[i]!,
			);
		}
		return { free, loose };
	};
	// HAND TO HAND, the two of them at one time: by the clock - or as laid out,
	// to a man on the run as the ball is snapped, who has nothing to build up
	// to (a jet sweep).
	const meets: {
		t: number;
		at: number;
		of: [number, number];
		early: boolean;
		// (The second of them to the first: he is on the turf.)
		help?: true;
	}[] = [];
	segs.forEach((s, k) => {
		const next = segs[k + 1];
		if (s.kind !== "held" || next?.kind !== "held") {
			return;
		}
		const t = since(next.t0);
		const taker = partOf.get(next.pid);
		if (t <= gotAt || !taker) {
			return;
		}
		const early =
			dist(where(taker, snap), where(taker, snap + 100)) * 10 > MOTION_FPS;
		// (Not before he can be there: from across the field, on a reverse.)
		let goesAt = t;
		let far = 0;
		for (const l of taker.legs) {
			if (l.t1 > snap && l.t0 < next.t0) {
				const to = Math.min(l.t1, next.t0);
				const way = dist(on(l, Math.max(l.t0, snap)), on(l, to));
				if (way > 0) {
					goesAt = Math.min(goesAt, Math.max(0, since(l.t0)));
					far += way;
				}
			}
		}
		meets.push({
			t,
			at: early
				? t
				: Math.max(clock.of(t), clock.of(goesAt) + (far * 1000) / ACROSS_FPS),
			of: [s.pid, next.pid],
			early,
		});
	});
	// (Nor is a man put on his back, but by the one who does it: a shove, a
	// block he goes over in - there with him as he goes, by the one clock.)
	for (const p of parts) {
		p.legs.forEach((l, k) => {
			const t = since(l.t0);
			if (
				!FALLS.has(l.move) ||
				t <= gotAt ||
				t >= overAt - 60 ||
				k === 0 ||
				FALLS.has(p.legs[k - 1]!.move) ||
				GROUNDED.has(p.legs[k - 1]!.move)
			) {
				return;
			}
			let by: Part | undefined;
			let near = FELLED_FT;
			for (const o of parts) {
				if (o.team === p.team) {
					continue;
				}
				// (His hands on him, before anybody only near.)
				const d =
					dist(where(o, l.t0), l.from) -
					(o.legs.findLast((q) => q.t0 <= l.t0)?.arms === "shove"
						? FELLED_FT
						: 0);
				if (d < near) {
					near = d;
					by = o;
				}
			}
			if (by) {
				meets.push({
					t,
					at: clock.of(t),
					of: [p.pid, by.pid],
					early: false,
				});
			}
		});
	}
	// (And a hand up, there with him as he takes it.)
	for (const p of parts) {
		for (const l of p.legs) {
			if (l.move !== "helpUp" || l.t0 <= snap) {
				continue;
			}
			let best: { t: number; pid: number } | undefined;
			let near = HELP_FT;
			for (const o of parts) {
				const up = o.legs.find(
					(q) =>
						(q.move === "getUp" || q.move === "getUpBack") &&
						q.t0 < l.t1 &&
						q.t1 > l.t0,
				);
				const d = up && o !== p ? dist(up.from, l.from) : Infinity;
				if (up && d < near) {
					near = d;
					best = { t: since(Math.max(up.t0, l.t0)), pid: o.pid };
				}
			}
			if (best) {
				meets.push({
					t: best.t,
					at: clock.of(best.t),
					of: [best.pid, p.pid],
					early: false,
					help: true,
				});
			}
		}
	}
	meets.sort((a, b) => a.t - b.t);
	const clockOf = (
		p: Part,
	): { own: Clock; free: Float64Array; loose: Float64Array } => {
		const [least, more] = kick ? [0, 0] : LAG[GROUP[p.role] ?? "LB"]!;
		const count = r();
		const met = meets.filter((q) => q.of.includes(p.pid));
		const legs = p.legs.filter((l) => l.t1 > snap);
		const acts = (l: Leg) => moveKind(l.move) === "act";
		const goes = legs.find(
			(l) => l.t1 > snap && (l.from.x !== l.to.x || l.from.y !== l.to.y),
		);
		const goesAt = goes ? Math.max(0, since(goes.t0)) : 0;
		const busy = legs.find(
			(l) =>
				l.t0 > snap && (acts(l) || LOCKED.has(l.move) || l.ball !== undefined),
		);
		const busyAt = Math.min(
			LAG_OUT,
			busy ? since(busy.t0) : Infinity,
			overAt,
			arriveAt,
		);
		const room = Math.max(0, clock.of(busyAt) - clock.of(goesAt));
		const late = Math.min(
			room * LAG_SHARE,
			least + more * -Math.log(1 - 0.95 * count),
		);
		const own = new Float64Array(n + 1);
		// (Nor late off to somebody who is waiting for him.)
		if (busyAt > goesAt && !met.some((q) => !q.help && q.of[0] !== p.pid)) {
			for (let j = 0; j <= n; j++) {
				const u = (j * STEP - goesAt) / (busyAt - goesAt);
				own[j] = late * (1 - eased(u));
			}
		}
		const alone = apartFromIt.get(p) ?? 0;
		if (alone > 0 && sooner[n]! > 0) {
			for (let j = 0; j <= n; j++) {
				own[j]! -=
					alone * sooner[j]! * (1 - eased((j * STEP - overAt) / AT_IT_OUT_MS));
			}
		}
		// Done in the time it takes, on the clock where it has to be. (Not into
		// what he did before it.)
		let till = -1;
		const set = (
			a: number,
			b: number,
			on: number,
			at = clock.of(on) + own[Math.min(n, Math.round(on / STEP))]!,
			outOf = OUT_OF_MS,
		) => {
			// (Past the end of the clock: all of them on the one.)
			if (a >= n * STEP) {
				return;
			}
			const j0 = Math.max(0, Math.ceil(a / STEP));
			const j1 = Math.min(n, Math.max(j0, Math.floor(b / STEP)));
			const need = (j: number) => at + (j * STEP - on) - base[j]!;
			const before = need(j0);
			const after = need(j1);
			for (let j = j0; j <= j1; j++) {
				own[j] = need(j);
			}
			const i0 = Math.max(0, till + 1, j0 - INTO_MS / STEP);
			for (let j = i0; j < j0; j++) {
				const w = eased((j - i0) / Math.max(1, j0 - i0));
				own[j] = own[j]! * (1 - w) + before * w;
			}
			const i1 = Math.min(n, j1 + outOf / STEP);
			for (let j = j1 + 1; j <= i1; j++) {
				const w = eased((i1 - j) / Math.max(1, i1 - j1));
				own[j] = own[j]! * (1 - w) + after * w;
			}
			till = j1;
		};
		// (The snap gets to him when it gets to him.)
		if (got?.pid === p.pid && gotAt > 0) {
			set(0, gotAt, 0);
		}
		for (let k = 0; k < legs.length; k++) {
			// (Taking it, or giving it, in his stride.)
			while (met[0] && met[0].t < since(legs[k]!.t1)) {
				const q = met[0];
				if (acts(legs[k]!) && since(legs[k]!.t0) >= gotAt) {
					break;
				}
				met.shift();
				// (On the run as it is snapped: by his own time all the way to it.)
				const from = q.early && q.of[1] === p.pid ? 0 : q.t;
				set(from, q.t, q.t, q.at, q.early ? MOTION_OUT_MS : OUT_OF_MS);
			}
			if (!acts(legs[k]!) || since(legs[k]!.t0) < gotAt) {
				continue;
			}
			let e = k;
			while (
				e + 1 < legs.length &&
				acts(legs[e + 1]!) &&
				legs[e + 1]!.t0 - legs[e]!.t1 < 1
			) {
				e++;
			}
			const a = since(legs[k]!.t0);
			const b = since(legs[e]!.t1);
			k = e;
			if (b <= a || a >= n * STEP) {
				continue;
			}
			const meet = met.find((q) => q.t >= a - 30 && q.t <= b + 30);
			if (meet) {
				met.splice(met.indexOf(meet), 1);
				set(a, b, meet.t, meet.at, meet.early ? MOTION_OUT_MS : OUT_OF_MS);
				continue;
			}
			const ownAt = (u: number) =>
				clock.of(u) + own[Math.min(n, Math.round(u / STEP))]!;
			const takes = (ownAt(b) - ownAt(a)) / (b - a);
			if (takes <= DRAWN_OUT && takes >= 1 / DRAWN_OUT) {
				continue;
			}
			const turn = turns.find(
				(q) => q.pid === p.pid && q.t >= a - 30 && q.t <= b + 30,
			);
			const on = turn
				? turn.t
				: overAt > a && overAt < b
					? overAt
					: a >= overAt - 60
						? a
						: b;
			set(a, b, on);
		}
		const at = new Float64Array(n + 1);
		for (let j = 1; j <= n; j++) {
			at[j] = Math.max(at[j - 1]! + STEP / HURRY, base[j]! + own[j]!);
		}
		const ties = eases(p, at);
		return { own: new Clock(at), ...ties };
	};

	// ---- where it all goes ---------------------------------------------------

	const end = clock.of(overAt);
	// (How much of it by so long after the snap, ms: three seconds, all of
	// it - and more, on as it goes, till he is down.)
	const muchBy = (t: number, from: number, up: number) => {
		const at = Math.min(t, end) - from;
		if (at <= 0) {
			return 0;
		}
		// (Up to its rate over `up`, evenly - and at it.)
		const gone = at < up ? (at * at) / (2 * up) : at - up / 2;
		return gone / (3000 - from - up / 2);
	};
	const spread = ([mid, more]: readonly [number, number]) =>
		Math.max(0, mid + more * 1.2 * (r() + r() + r() - 1.5));
	const wide = spread(FLOW_FT);
	const deep = spread(POCKET_FT);
	const start = got
		? where(partOf.get(got.pid) ?? parts[0]!, snap)
		: { x: losX, y: FIELD_W / 2 };
	const across = endAt ? endAt.y - start.y : 0;
	const side = Math.abs(across) > 1 ? Math.sign(across) : r() < 0.5 ? 1 : -1;
	const flow =
		kind === "run" && !acted.out
			? side * wide * clamp01(1 - Math.abs(across) / FLOW_WIDE_FT)
			: 0;
	// (How far past the line, feet.)
	const past = (p: Pt) => (p.x - losX) * dir;
	const behind = (p: Pt) => 1 - eased((past(p) + 1) / (POCKET_PAST_FT + 1));
	// (Not where the play has to end in it: that is where the sim says.)
	const pocket =
		kind === "pass" && thrown && (!endAt || behind(endAt) === 0)
			? -dir * deep
			: 0;
	// (Exactly where it was laid out by then, round there: where the throw
	// comes down, and where the sim says it ends.)
	const exact: { at: Pt; t: number; ms: number }[] = [
		...(thrown ? [{ at: thrown.to, t: clock.of(arriveAt), ms: EXACT_MS }] : []),
		...musts.map((q) => ({ at: q.at, t: clock.of(q.t), ms: EXACT_END_MS })),
	];
	const waves = Array.from({ length: kick ? 0 : WAVES }, () => {
		const way = r() * 2 * Math.PI;
		const long = WAVE_LONG_FT[0] + (WAVE_LONG_FT[1] - WAVE_LONG_FT[0]) * r();
		const k = (2 * Math.PI) / long;
		return {
			kx: Math.cos(way) * k,
			ky: Math.sin(way) * k,
			at: r() * 2 * Math.PI,
			by: (r() * 2 - 1) * WAVE_BY,
			x: (r() * 2 - 1) * WAVE_FT.along,
			y: (r() * 2 - 1) * WAVE_FT.across,
		};
	});
	// How far he is moved, there and then.
	const shift = (p: Pt, t: number): Pt => {
		let x = 0;
		let y = 0;
		const much = Math.min(WAVE_MOST, muchBy(t, 0, WAVE_MS));
		if (much > 0) {
			let left = 1;
			for (const q of exact) {
				left *=
					1 -
					eased((t - q.t + q.ms) / (q.ms * 0.75)) *
						(1 - eased((dist(p, q.at) - EXACT_FT) / EXACT_OUT_FT));
			}
			const secs = Math.min(t, end) / 1000;
			for (const w of waves) {
				const u = Math.sin(w.kx * p.x + w.ky * p.y + w.at + w.by * secs);
				x += w.x * u;
				y += w.y * u;
			}
			x *= much * left;
			y *=
				much * left * eased((Math.min(p.y, FIELD_W - p.y) - FLOW_EDGE_FT) / 25);
		}
		if (flow !== 0) {
			const room = flow > 0 ? FIELD_W - p.y : p.y;
			y +=
				flow *
				muchBy(t, 0, FLOW_MS) *
				eased((room - FLOW_EDGE_FT) / FLOW_ROOM_FT);
		}
		if (pocket !== 0) {
			x += pocket * muchBy(t, POCKET_FROM_MS, 600) * behind(p);
		}
		return { x, y };
	};

	// ---- put on it -----------------------------------------------------------

	// (Round his cuts, not off one line onto another: where he is evened out
	// over ROUND_MS either side.)
	const rounded = (out: { leg: Leg; loose: number }[]) => {
		const first = out[0]?.leg;
		const last = out.at(-1)?.leg;
		if (!first || !last) {
			return;
		}
		// (Where he is, and how free, by the step.)
		const m = Math.max(4, Math.ceil((last.t1 - first.t0) / ROUND_STEP) + 1);
		const way = [new Float64Array(m), new Float64Array(m)] as const;
		const hold = new Float64Array(m);
		let k = 0;
		for (let i = 0; i < m; i++) {
			const t = Math.min(last.t1, first.t0 + i * ROUND_STEP);
			while (k + 1 < out.length && out[k]!.leg.t1 < t) {
				k++;
			}
			const { leg, loose } = out[k]!;
			const w = leg.t1 > leg.t0 ? clamp01((t - leg.t0) / (leg.t1 - leg.t0)) : 1;
			way[0][i] = leg.from.x + (leg.to.x - leg.from.x) * w;
			way[1][i] = leg.from.y + (leg.to.y - leg.from.y) * w;
			const was = out[k - 1]?.loose ?? 0;
			const f = was + (loose - was) * w;
			hold[i] = f > 0 ? Math.min(HELD_MOST, 1 / (f * f)) : HELD_MOST;
		}
		hold[0] = HELD_MOST;
		hold[m - 1] = HELD_MOST;
		const ways = way.map((v) => eased4(v, hold, ROUND_BY));
		let from = first.from;
		for (const { leg, loose } of out) {
			let to = leg.to;
			if (loose > 0) {
				const u = (leg.t1 - first.t0) / ROUND_STEP;
				const i = Math.min(m - 2, Math.floor(u));
				const [x, y] = ways.map((v) => v[i]! + (v[i + 1]! - v[i]!) * (u - i));
				to = { x: x!, y: y! };
			}
			leg.from = from;
			leg.to = to;
			from = to;
		}
	};
	// NOT INTO EACH OTHER: two men on their feet coming nearer than men do,
	// each on his own time now, bent round each other - over so long either
	// side of it, whichever of them is freer to the more. (Not a man and the
	// one he is to bring down, nor two in a block: they are as they were.)
	const apart = (all: { p: Part; out: Piece[] }[]) => {
		const looks = Math.ceil((end + AFTER_MS) / LOOK_MS);
		const men = all.map(({ p, out }) => {
			let k = 0;
			return {
				p,
				out,
				at: Array.from({ length: looks + 1 }, (_, i) => {
					const t = snap + i * LOOK_MS;
					while (k + 1 < out.length && out[k + 1]!.leg.t0 <= t) {
						k++;
					}
					const q = out[k];
					if (!q) {
						return undefined;
					}
					const u =
						q.leg.t1 > q.leg.t0
							? clamp01((t - q.leg.t0) / (q.leg.t1 - q.leg.t0))
							: 1;
					return {
						x: q.leg.from.x + (q.leg.to.x - q.leg.from.x) * u,
						y: q.leg.from.y + (q.leg.to.y - q.leg.from.y) * u,
						up: ON_FEET(q.leg.move),
						blocks: LOCKED.has(q.leg.move),
						free: q.free,
					};
				}),
				x: new Float64Array(looks + 1),
				y: new Float64Array(looks + 1),
			};
		});
		for (let pass = 0; pass < APART_TRIES; pass++) {
			for (let a = 0; a < men.length; a++) {
				for (let b = a + 1; b < men.length; b++) {
					const m = men[a]!;
					const o = men[b]!;
					const same = m.p.team === o.p.team;
					if (!same && (m.p === carrier || o.p === carrier)) {
						continue;
					}
					for (let i = 0; i <= looks; i++) {
						// (How near they come, and when, each time they do.)
						let near = Infinity;
						let when = -1;
						let dx = 0;
						let dy = 0;
						const from = i;
						for (; i <= looks; i++) {
							const q = m.at[i];
							const z = o.at[i];
							if (
								!q ||
								!z ||
								(!q.up && !z.up) ||
								(!same && q.blocks && z.blocks)
							) {
								break;
							}
							const x = q.x + m.x[i]! - z.x - o.x[i]!;
							const y = q.y + m.y[i]! - z.y - o.y[i]!;
							const d = Math.sqrt(x * x + y * y);
							if (d >= (q.up && z.up ? APART_FT : OVER_FT)) {
								break;
							}
							if (d < near) {
								near = d;
								when = i;
								dx = x;
								dy = y;
							}
						}
						if (when < 0) {
							continue;
						}
						const till = i - 1;
						if (near < 0.2) {
							dx = 0;
							dy = a % 2 === 0 ? 1 : -1;
							near = 0;
						} else {
							dx /= near;
							dy /= near;
						}
						const fm = m.at[when]!.free + 0.05;
						const fo = o.at[when]!.free + 0.05;
						const down = !m.at[when]!.up || !o.at[when]!.up;
						const by = (down ? OVER_FT : APART_FT) - near;
						const out = APART_MS / LOOK_MS;
						const lo = Math.max(0, Math.floor(from - out));
						const hi = Math.min(looks, Math.ceil(till + out));
						for (let k = lo; k <= hi; k++) {
							const w =
								by *
								eased(1 - Math.max(from - k, k - till, 0) / out) *
								(k * LOOK_MS < APART_MS ? eased((k * LOOK_MS) / APART_MS) : 1);
							const wm = ((w * fm) / (fm + fo)) * (m.at[k]?.free ?? 0);
							const wo = ((w * fo) / (fm + fo)) * (o.at[k]?.free ?? 0);
							m.x[k]! += dx * wm;
							m.y[k]! += dy * wm;
							o.x[k]! -= dx * wo;
							o.y[k]! -= dy * wo;
						}
					}
				}
			}
		}
		// (Over no quicker than he steps aside, on and back: less of it by where
		// he has to be, not more of it there.)
		const step = (ASIDE_FPS * LOOK_MS) / 1000;
		for (const m of men) {
			for (const v of [m.x, m.y]) {
				const slower = (k: number, by: number) => {
					const z = v[k]!;
					const b = v[by]!;
					v[k] =
						z > 0
							? Math.min(z, Math.max(0, b) + step)
							: Math.max(z, Math.min(0, b) - step);
				};
				for (let k = 1; k <= looks; k++) {
					slower(k, k - 1);
				}
				for (let k = looks - 1; k >= 0; k--) {
					slower(k, k + 1);
				}
			}
			const by = (t: number): Pt => {
				const u = Math.min(looks, Math.max(0, (t - snap) / LOOK_MS));
				const k = Math.min(looks - 1, Math.floor(u));
				const w = u - k;
				return {
					x: m.x[k]! * (1 - w) + m.x[k + 1]! * w,
					y: m.y[k]! * (1 - w) + m.y[k + 1]! * w,
				};
			};
			for (const { leg } of m.out) {
				const a = by(leg.t0);
				const b = by(leg.t1);
				leg.from = { x: leg.from.x + a.x, y: leg.from.y + a.y };
				leg.to = { x: leg.to.x + b.x, y: leg.to.y + b.y };
			}
		}
	};
	const clocks = new Map<number, Clock>();
	const moved = new Map<number, { t: number; by: Pt }[]>();
	const byThen = (pid: number, t: number): Pt => {
		const track = moved.get(pid);
		if (!track) {
			return { x: 0, y: 0 };
		}
		const k = track.findLastIndex((q) => q.t <= t);
		const a = track[Math.max(0, k)]!;
		const b = track[k + 1];
		if (!b || b.t <= a.t) {
			return a.by;
		}
		const w = clamp01((t - a.t) / (b.t - a.t));
		return {
			x: a.by.x + (b.by.x - a.by.x) * w,
			y: a.by.y + (b.by.y - a.by.y) * w,
		};
	};
	const own = new Map(parts.map((p) => [p, clockOf(p)]));
	for (const [p, q] of own) {
		clocks.set(p.pid, q.own);
	}
	// (Still so far over, the man who has to be there: that much back, all of
	// them round there with him.)
	const offs: { at: Pt; t: number; by: Pt }[] = [];
	const back = (p: Pt, t: number): Pt => {
		let x = 0;
		let y = 0;
		for (const q of offs) {
			const w =
				eased((t - q.t) / HOME_MS + 1) *
				(1 - eased((dist(p, q.at) - EXACT_FT) / EXACT_OUT_FT));
			x += q.by.x * w;
			y += q.by.y * w;
		}
		return { x, y };
	};
	// (And two who meet - see meets - each half of the way to the other that
	// they are off it: before it, and on from it.)
	// (`to`: and over from it, how far over that is, to a man on the turf.)
	const owed = new Map<number, { t: number; by: Pt; to?: Pt }[]>();
	const putOn = (p: Part): { before: Leg[]; out: Piece[] } => {
		const { own: mine, free, loose } = own.get(p)!;
		const has =
			owed.has(p.pid) ||
			turns.some((q) => q.pid === p.pid) ||
			musts.some((q) => q.pid === p.pid);
		const track = [{ t: 0, by: { x: 0, y: 0 } }];
		moved.set(p.pid, track);
		// (Over so far - with his share of `offs`, and without.)
		let by: Pt = { x: 0, y: 0 };
		let rest: Pt = { x: 0, y: 0 };
		const before: Leg[] = [];
		// (In pieces, on his own time: where each ends, the way he faces, and
		// how free he is as it does.)
		const out: Piece[] = [];
		let yaw = p.legs[0]?.yaw ?? 0;
		for (const l of p.legs) {
			const way = dist(l.from, l.to);
			const faces =
				(l.yaw ??
					(way > 0 ? Math.atan2(l.to.y - l.from.y, l.to.x - l.from.x) : yaw)) +
				(l.turn ?? 0);
			if (l.t1 <= snap) {
				before.push(l);
				yaw = faces;
				continue;
			}
			const kindOf = moveKind(l.move);
			const u0 = since(l.t0);
			const u1 = since(l.t1);
			const first = Math.max(0, u0);
			// (Past the end of the clock it goes on at the one rate: in one.)
			const lastAt = Math.min(u1, n * STEP);
			const cuts =
				kindOf === "cycle" && !l.turn && !l.span && first < lastAt
					? Math.max(1, Math.round((lastAt - first) / PIECE_MS))
					: 1;
			const ends = Array.from(
				{ length: cuts },
				(_, i) => first + ((lastAt - first) * (i + 1)) / cuts,
			);
			// (Off from a stand: the first of it on its own, a short one, up from
			// nothing - see pace.ts, SNAP_STEP_MS.)
			const from0 = out.at(-1)?.leg.move ?? before.at(-1)?.move;
			if (cuts > 1 && from0 !== undefined && moveKind(from0) !== "cycle") {
				ends.unshift(first + (ends[0]! - first) * FIRST_PIECE);
			}
			if (cuts > 1 && lastAt < u1) {
				ends.push(u1);
			} else {
				ends[ends.length - 1] = u1;
			}
			let was = 0;
			for (const at of ends) {
				// (The first of them from before the snap, if it is.)
				const u = at === u1 ? 1 : (at - u0) / (u1 - u0);
				const t0 =
					out.at(-1)?.leg.t1 ?? before.at(-1)?.t1 ?? snap + mine.of(u0);
				const t1 = Math.max(t0, snap + mine.of(at));
				const from = {
					x: l.from.x + (l.to.x - l.from.x) * was + by.x,
					y: l.from.y + (l.to.y - l.from.y) * was + by.y,
				};
				const to = {
					x: l.from.x + (l.to.x - l.from.x) * u,
					y: l.from.y + (l.to.y - l.from.y) * u,
				};
				const secs = (t1 - t0) / 1000;
				// (Nor at more than a man can run.)
				const wayX = to.x + by.x - from.x;
				const wayY = to.y + by.y - from.y;
				const upTo = (dx: number, dy: number, most: number): number => {
					const d = Math.sqrt(dx * dx + dy * dy);
					let f = d > most ? most / d : 1;
					for (
						let i = 0;
						i < 4 && Math.hypot(wayX + dx * f, wayY + dy * f) > FLAT_OUT * secs;
						i++
					) {
						f /= 2;
					}
					return f;
				};
				if (GROUNDED.has(l.move) || secs <= 0) {
					// (As he is.)
				} else if (t0 - snap < end) {
					const want = shift(to, t1 - snap);
					const dx = want.x - rest.x;
					const dy = want.y - rest.y;
					// (Quicker, as he comes to where it has to be over.)
					const f = upTo(
						dx,
						dy,
						(CARRY_FPS +
							CARRY_END_FPS * eased((t1 - snap - end) / CARRY_END_MS + 1)) *
							secs,
					);
					if (
						way > 0 ||
						kindOf === "cycle" ||
						(Math.hypot(dx, dy) * f) / secs >= STOOD_FPS
					) {
						rest = { x: rest.x + dx * f, y: rest.y + dy * f };
					}
					const less = back(to, t1 - snap);
					const had = by;
					by = { x: rest.x - less.x, y: rest.y - less.y };
					for (const q of owed.get(p.pid) ?? []) {
						const w = eased(1 - Math.abs(t1 - snap - q.t) / HOME_MS);
						by.x += q.by.x * w;
						by.y += q.by.y * w;
					}
					// (Flat out as it is: not brought back over any quicker than
					// that - but for the man it is about.)
					if (way > 0 && !has) {
						const x = by.x - had.x;
						const y = by.y - had.y;
						const f = upTo(x, y, Infinity);
						by = { x: had.x + x * f, y: had.y + y * f };
					}
				} else if (way > 0) {
					// (It is over: back to where he was to be as he goes on from there.)
					const home = owed.get(p.pid)?.find((q) => q.to && q.t > t0 - snap + 1)
						?.to ?? { x: 0, y: 0 };
					const dx = home.x - by.x;
					const dy = home.y - by.y;
					const f = upTo(dx, dy, BACK_FPS * secs + BACK_SHARE * way);
					by = { x: by.x + dx * f, y: by.y + dy * f };
				}
				const leg: Leg = {
					...l,
					t0,
					t1,
					from,
					to: { x: to.x + by.x, y: to.y + by.y },
				};
				if (l.arms && ends.length > 1) {
					const [p0, p1] = l.armsSpan ?? [0, 1];
					leg.armsSpan = [p0 + (p1 - p0) * was, p0 + (p1 - p0) * u];
				}
				out.push({
					leg,
					asked: u1 > u0 ? (way * 1000) / (u1 - u0) : 0,
					yaw: faces,
					free: free[Math.min(n, Math.max(0, Math.round(at / STEP)))]!,
					loose: loose[Math.min(n, Math.max(0, Math.round(at / STEP)))]!,
				});
				track.push({ t: t1 - snap, by });
				was = u;
			}
			yaw = faces;
		}
		return { before, out };
	};
	for (const q of meets) {
		const [a, b] = q.of.map((pid) => {
			putOn(partOf.get(pid)!);
			return byThen(pid, clocks.get(pid)!.of(q.t));
		}) as [Pt, Pt];
		const x = (b.x - a.x) / 2;
		const y = (b.y - a.y) / 2;
		q.of.forEach((pid, k) => {
			const by = q.help
				? k === 0
					? { x: 0, y: 0 }
					: { x: -2 * x, y: -2 * y }
				: k === 0
					? { x, y }
					: { x: -x, y: -y };
			const all = owed.get(pid) ?? [];
			all.push({
				t: clocks.get(pid)!.of(q.t),
				by,
				...(q.help && k === 1 ? { to: a } : {}),
			});
			owed.set(pid, all);
		});
	}
	for (const q of musts) {
		const p = q.pid === undefined ? undefined : partOf.get(q.pid);
		if (p) {
			putOn(p);
			const t = clocks.get(p.pid)!.of(q.t);
			offs.push({ at: q.at, t, by: byThen(p.pid, t) });
		} else {
			// (On the grass there, with nobody on it yet.)
			const t = clock.of(q.t);
			const by = shift(q.at, t);
			const less = back(q.at, t);
			offs.push({ at: q.at, t, by: { x: by.x - less.x, y: by.y - less.y } });
		}
	}
	const going = parts.map((p) => ({ p, ...putOn(p) }));
	for (const { out } of going) {
		rounded(out);
	}
	apart(going);
	for (const { p, before, out } of going) {
		// (What he is doing at the pace he is at now - stood, and taken along:
		// over there in short steps, or back, or at a walk.)
		const done: Leg[] = [];
		for (const { leg, asked, yaw: at } of out) {
			const pace = paceIn(leg);
			const kindOf = moveKind(leg.move);
			// (A blink of it: the last of what he was doing before it.)
			const prev = done.at(-1);
			if (
				prev &&
				leg.t1 - leg.t0 < BLINK_MS &&
				kindOf !== "act" &&
				moveKind(prev.move) === "cycle" &&
				prev.ball === leg.ball &&
				prev.arms === undefined &&
				leg.arms === undefined
			) {
				prev.t1 = leg.t1;
				prev.to = leg.to;
				continue;
			}
			if (
				!GROUNDED.has(leg.move) &&
				((kindOf === "still" && pace > asked + STOOD_FPS) ||
					(kindOf === "loop" && pace > asked + LOOP_FPS))
			) {
				leg.move = "walk";
				leg.yaw = at;
			}
			if (kindOf !== "act" && pace > 0 && !leg.turn) {
				const now = faced(
					gaitAt(leg.move, pace),
					leg.yaw,
					leg.from,
					leg.to,
					pace,
					done.at(-1),
				);
				leg.move = now.move;
				if (now.yaw === undefined) {
					delete leg.yaw;
				} else {
					leg.yaw = now.yaw;
				}
			}
			done.push(leg);
		}
		steadyGaits(done);
		p.legs.splice(0, p.legs.length, ...before, ...asOne(done));
	}
	const timeOf = (t: number, pid: number | undefined) =>
		snap +
		((pid === undefined ? undefined : clocks.get(pid)) ?? clock).of(since(t));

	// The ball: from his hands, on his time, to the next man's on his - up in
	// the air as much longer as that is, that much higher.
	// (`lies`: how far over it is where it was last let lie, or came down.)
	let lies: Pt = { x: 0, y: 0 };
	const lands = (p: Pt, t: number): Pt => {
		if (t > end) {
			return { x: 0, y: 0 };
		}
		const by = shift(p, t);
		const less = back(p, t);
		return { x: by.x - less.x, y: by.y - less.y };
	};
	const ball = segs.map((s, k): BallSeg => {
		if (since(s.t0) <= 0 && s.kind !== "fly") {
			return s;
		}
		const from = segs[k - 1];
		const giver = from?.kind === "held" ? from.pid : undefined;
		if (s.kind === "held") {
			return { ...s, t0: timeOf(s.t0, giver ?? s.pid) };
		}
		const t0 = timeOf(s.t0, giver);
		const a = giver === undefined ? lies : byThen(giver, t0 - snap);
		if (s.kind === "spot") {
			lies = a;
			return { ...s, t0, at: { ...s.at, x: s.at.x + a.x, y: s.at.y + a.y } };
		}
		const to = segs[k + 1];
		const taker = to?.kind === "held" ? to.pid : undefined;
		const t1 = Math.max(t0 + 1, timeOf(s.t1, taker));
		const b =
			taker === undefined ? lands(s.to, t1 - snap) : byThen(taker, t1 - snap);
		lies = b;
		const longer = s.t1 > s.t0 ? (t1 - t0) / (s.t1 - s.t0) : 1;
		return {
			...s,
			t0,
			t1,
			from: { ...s.from, x: s.from.x + a.x, y: s.from.y + a.y },
			to: { ...s.to, x: s.to.x + b.x, y: s.to.y + b.y },
			peak: s.peak * longer * longer,
		};
	});
	const then = (t: number) => snap + clock.of(since(t));
	const there = (p: Pt, t: number): Pt => {
		const by = lands(p, then(t) - snap);
		return { x: p.x + by.x, y: p.y + by.y };
	};
	const whistle = then(acted.whistle);
	bringDown({ ...acted, ball, whistle }, input);
	return {
		...acted,
		at: new Map([...acted.at].map(([i, t]) => [i, then(t)])),
		ball,
		whistle,
		...(acted.follow !== undefined ? { follow: then(acted.follow) } : {}),
		...(acted.until !== undefined ? { until: then(acted.until) } : {}),
		...(acted.party
			? {
					party: {
						...acted.party,
						from: then(acted.party.from),
						at: there(acted.party.at, acted.party.from),
					},
				}
			: {}),
		...(acted.qbRue
			? {
					qbRue: {
						...acted.qbRue,
						t0: then(acted.qbRue.t0),
						t1: then(acted.qbRue.t1),
					},
				}
			: {}),
	};
};
