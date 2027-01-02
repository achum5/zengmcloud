import type { StoodOut } from "./gpu/props.ts";
import { type BenchPose, underEase } from "./benchLife.ts";
import type { Chairs } from "./benchChairs.ts";
import {
	atChair,
	BENCH_EASE,
	type BenchFrame,
	benchPhase,
	turnTo,
	WALK_STRIDE,
} from "./benchStand.ts";
import { checkingInAt } from "./checkInWalk.ts";
import type { CourtTimeline, Huddle } from "./director.ts";
import { type Blend, type PlayerState, shownAt, whereIs } from "./evaluate.ts";
import {
	behindChair,
	benchLaneY,
	benchX,
	type Chair,
	huddleCoach,
	benchEnd,
	huddleFace,
	huddleFlanks,
	huddleSecondRow,
	pathAt,
	type Pt,
	seatSpot,
	type Side,
	standSpot,
} from "./geometry.ts";
import { ownDraw, ownTime, ownTurns } from "./ownTime.ts";
import { ANIMS, type AnimName, type HoldOn, type V3 } from "./poses.ts";
import type { Hands } from "./slaps.ts";

// THE BENCH OVER A BREAK. The whistle, and it is all up: some of them pick
// up their chairs and carry them out in front of the bench for the five
// coming off - each set down where one of them sits, and the man who brought
// it stood behind it - and the rest go out onto the floor to meet the five,
// clapping, a slap of the hands with each man as he goes by (see slaps.ts).
// Then in round the chairs, listening in; and as it breaks up, each with his
// chair back to where it goes, and sat down in it.
//
// Each man's part in it is a list of LEGS worked out once a huddle: from when
// to when, along what way, facing which, his chair in his hands or not. What
// he is at any moment is read off them - and so is where his chair is.

// (Back in their chairs this long after it, all of them - ms.)
export const RING_KEEP = 12_000;
// How many of the bench bring a chair.
const CARRIERS = 5;
// The pace (feet a second) of a man carrying one, of those on their way out to
// meet the five, and of them all in round the chairs and back to their own.
const PACE = { carry: 5.6, out: 9.5, round: 5.2 } as const;
// (A walk up to this fast, a jog past it.)
const JOGS = 7.2;
// Up off the bench: the first of them so soon after the whistle, and the ones
// with a chair to bring after them (ms).
const UP_OUT: [number, number] = [120, 700];
const UP_CARRY: [number, number] = [80, 600];
// (So far of the way straight in behind where it goes, feet.)
const STRAIGHT = 1.2;
// (Not longer over it than this, s.)
const CARRY_LONGEST = 1.35;
// How far in front of him its middle is as he carries it, and how high off
// the floor; where his hands are on it, out to either side, and up (feet).
const CARRY = { ahead: 1.45, up: 0.62, side: 0.84, hand: 1.62 } as const;
// (A man's hips as he sits are this far behind the middle of his chair.)
const CHAIR_AHEAD = 0.1;
// Room kept between two of them on their way (feet), looked at every LOOK ms,
// a man setting off that much later till he has it.
const CLEAR = 1.5;
// (Any nearer and their shoulders touch.)
const BRUSH = 1.25;
const LOOK = 100;
const STANDS_CLEAR = 3000;
const TRIES = 30;
const WAITS = 0.04;
const LATE = 0.02;
// Off the floor as the break is called, a man is turned round at his chair
// this long after he gets to it (see scene.ts sitDownState), and off out of it
// again no sooner than this after (ms) - if there is this much of it left.
export const SIT_TURN = 420;
const STOOD = 300;
const WORTH_IT = 5000;
const FURTHER = 2.5;
// Out meeting them: this near the way of a man coming in (feet: not in it,
// and near enough to slap his hand).
const MEET: [number, number] = [2, 3.7];
const MEET_GAP = 480;

type Leg = {
	t0: number;
	t1: number;
	path: Pt[];
	len: number;
	// How far along his stride he is as it starts, and which way his legs go.
	stride0: number;
	way: 1 | -1;
	yaw0: number;
	yaw: number | "along";
	turn: number;
	// (How far round he has to come over that, and which way.)
	round: number;
	anim: AnimName;
	// Up out of his chair over it, or down into it.
	seat?: "up" | "down";
	// From how much to how much over it: his hands on his chair, how far down
	// to it he is, how far up off the floor it is, and turned round in his
	// hands (0 it faces him, 1 away from him) - and where it stands, if this is
	// him picking it up there or putting it down.
	chair?: {
		hands: Ramp;
		down: Ramp;
		lift: Ramp;
		spin: Ramp;
		stands?: Chair;
	};
};
type Ramp = readonly [number, number];
type Step = {
	ms?: number;
	pace?: number;
	path?: Pt[];
	yaw: Leg["yaw"];
	turn?: number;
	back?: boolean;
	seat?: Leg["seat"];
	chair?: Leg["chair"];
};
type RingMan = {
	pid: number;
	legs: Leg[];
	seat: Pt;
	// Where he stands listening, from when to when.
	spot: Pt;
	from: number;
	to: number;
	// Out to meet them: clapping, from when to when.
	claps?: [number, number];
	// The chair he carries: whose it is on the floor, and its place there.
	carries?: { for: number; home: Chair; out: Chair };
	// (On into the game from here as it ends: no way back.)
	goes?: number;
};
export type Ring = {
	men: Map<number, RingMan>;
	hands: Hands[];
	done: number;
	// The chairs nobody brings: there as they get to them, as they ever were.
	rest: Chair[];
	h: Huddle;
};

const smooth = (x: number) => {
	const k = Math.min(1, Math.max(0, x));
	return k * k * (3 - 2 * k);
};
const mix = (a: number, b: number, u: number) => a + (b - a) * u;
const dist = (a: Pt, b: Pt) => Math.hypot(a.x - b.x, a.y - b.y);
// (From a man to the nearest of a straight way.)
const fromLine = (P: Pt, a: Pt, b: Pt) => {
	const x = b.x - a.x;
	const y = b.y - a.y;
	const u = ((P.x - a.x) * x + (P.y - a.y) * y) / (x * x + y * y || 1);
	const k = Math.min(1, Math.max(0, u));
	return Math.hypot(a.x + x * k - P.x, a.y + y * k - P.y);
};
const wrapped = (a: number) => Math.atan2(Math.sin(a), Math.cos(a));
const yawTo = (a: Pt, b: Pt) => Math.atan2(b.y - a.y, b.x - a.x);
const lengthOf = (path: Pt[]) => {
	let len = 0;
	for (let n = 1; n < path.length; n++) {
		len += dist(path[n - 1]!, path[n]!);
	}
	return len;
};
// (Into a walk and out of it, not at its full pace from the first step.)
const gone = (u: number) => 0.55 * u + 0.45 * smooth(u);

// Where he is on it, and how far along.
const legAt = (l: Leg, t: number): Pt & { s: number } => {
	const u = Math.min(1, Math.max(0, (t - l.t0) / Math.max(1, l.t1 - l.t0)));
	const s = gone(u) * l.len;
	const { x, y } = l.len > 0 ? pathAt(l.path, s / l.len) : l.path[0]!;
	return { x, y, s };
};
const legPlace = (l: Leg, t: number): Pt & { yaw: number; s: number } => {
	const p = legAt(l, t);
	const { s } = p;
	let yaw: number;
	if (l.yaw === "along") {
		const a = pathAt(l.path, Math.max(0, s - 0.9) / l.len);
		const b = pathAt(l.path, Math.min(l.len, s + 0.9) / l.len);
		yaw = yawTo(a, b);
	} else {
		yaw = l.yaw;
	}
	return {
		x: p.x,
		y: p.y,
		// (Round the one way all along, the way he has to go by the end of the
		// turn - not now one way, now the other, on a path that curves as he does.)
		yaw:
			l.yaw0 +
			(l.round + wrapped(yaw - l.yaw0 - l.round)) * smooth((t - l.t0) / l.turn),
		s,
	};
};

// The legs of one part of it, one after another from `at`.
const legsOf = (steps: Step[], at: number, from: Pt, yaw0: number): Leg[] => {
	const out: Leg[] = [];
	let t = at;
	let P = from;
	let yaw = yaw0;
	let stride = 0;
	for (const s of steps) {
		const path = s.path ? [P, ...s.path] : [P];
		const len = lengthOf(path);
		const ms = s.ms ?? (len / (s.pace ?? PACE.round)) * 1000 + 220;
		const jogs = (s.pace ?? 0) > JOGS;
		const l: Leg = {
			t0: t,
			t1: t + ms,
			path,
			len,
			stride0: stride,
			way: s.back ? -1 : 1,
			yaw0: yaw,
			yaw: len < 0.05 && s.yaw === "along" ? yaw : s.yaw,
			turn: Math.min(ms, s.turn ?? 380),
			round: 0,
			anim: jogs ? "jog" : "walk",
			...(s.seat ? { seat: s.seat } : {}),
			...(s.chair ? { chair: s.chair } : {}),
		};
		if (l.yaw === "along") {
			const { s: on } = legAt(l, t + l.turn);
			l.round = wrapped(
				yawTo(
					pathAt(path, Math.max(0, on - 0.9) / len),
					pathAt(path, Math.min(len, on + 0.9) / len),
				) - yaw,
			);
		} else {
			l.round = wrapped(l.yaw - yaw);
		}
		out.push(l);
		const end = legPlace(l, l.t1);
		// (Off from standing on a step with both feet down, not one foot up in
		// the air in the middle of a stride.)
		stride = standsOn(l) ? 0 : strideAt(l, end);
		t = l.t1;
		P = path.at(-1)!;
		yaw = end.yaw;
	}
	return out;
};
// How far through his stride he is on it: by how far he has gone - or, coming
// round on the spot, by how far round.
const strideAt = (l: Leg, p: { yaw: number; s: number }) => {
	const long = l.anim === "jog" ? JOG_STRIDE : WALK_STRIDE;
	const round = Math.abs(
		Math.atan2(Math.sin(p.yaw - l.yaw0), Math.cos(p.yaw - l.yaw0)),
	);
	return (
		l.stride0 + (l.len > 0.5 ? (l.way * p.s) / long : (round / Math.PI) * 0.9)
	);
};
const JOG_STRIDE = ANIMS.jog.kind === "cycle" ? ANIMS.jog.stride : 6.2;

const whereMan = (m: RingMan, t: number): Pt => {
	let last: Leg | undefined;
	for (const l of m.legs) {
		if (t < l.t0) {
			break;
		}
		last = l;
	}
	return last ? legAt(last, t) : (m.legs[0]?.path[0] ?? m.seat);
};

// In his hands: where a chair is, from where he is.
const carriedAt = (P: Pt & { yaw: number }, lift: number, spin: number) => ({
	x: P.x + Math.cos(P.yaw) * CARRY.ahead,
	y: P.y + Math.sin(P.yaw) * CARRY.ahead,
	z: lift * CARRY.up,
	yaw: P.yaw + Math.PI * (1 - spin),
});
const ramp = (r: Ramp, u: number) => mix(r[0], r[1], smooth(u));
const NO: Ramp = [0, 0];
const ALL: Ramp = [1, 1];
const IN: Ramp = [0, 1];
const OUT: Ramp = [1, 0];

const outTo = (c: Chair, d: number): Pt => ({
	x: c.x - Math.cos(c.yaw) * d,
	y: c.y - Math.sin(c.yaw) * d,
});

// The way straight back from behind it, as far as the row behind.
const behind = (out: Chair): Pt[] => {
	const p = outTo(out, CARRY.ahead + STRAIGHT);
	return [p, { x: p.x, y: -2.6 }];
};

// Up out of his chair, round to it and hold of it; up off the floor with it,
// back a step out of the row; round and out with it, turning it about in his
// hands on the way; down where it goes, behind it.
const carryOut = (seat: Pt, home: Chair, out: Chair): Step[] => {
	const lane = { x: seat.x, y: Math.max(seat.y, benchLaneY()) };
	const at = { x: seat.x, y: home.y + CARRY.ahead };
	const there = [...behind(out).reverse(), outTo(out, CARRY.ahead)];
	return [
		{ ms: 420, path: [at], yaw: Math.PI / 2, seat: "up" },
		{
			ms: 440,
			yaw: -Math.PI / 2,
			turn: 400,
			chair: { hands: IN, down: IN, lift: NO, spin: NO },
		},
		{
			ms: 260,
			yaw: -Math.PI / 2,
			chair: { hands: ALL, down: [1, 0.15], lift: IN, spin: NO, stands: home },
		},
		{
			ms: 430,
			path: [lane],
			yaw: -Math.PI / 2,
			back: true,
			chair: { hands: ALL, down: [0.15, 0], lift: ALL, spin: NO },
		},
		{
			// (Further to go, quicker about it: the five are on their way.)
			pace: Math.max(PACE.carry, lengthOf([lane, ...there]) / CARRY_LONGEST),
			// (Straight in behind it, between those either side.)
			path: there,
			yaw: "along",
			turn: 560,
			chair: { hands: ALL, down: NO, lift: ALL, spin: IN },
		},
		{
			ms: 340,
			yaw: out.yaw,
			chair: { hands: ALL, down: IN, lift: OUT, spin: ALL, stands: out },
		},
		{
			ms: 320,
			path: [behindChair(out)],
			yaw: out.yaw,
			back: true,
			chair: { hands: OUT, down: OUT, lift: NO, spin: ALL, stands: out },
		},
	];
};
const carryBack = (seat: Pt, home: Chair, out: Chair): Step[] => {
	const lane = { x: seat.x, y: Math.max(seat.y, benchLaneY()) };
	const at = { x: seat.x, y: home.y + CARRY.ahead };
	return [
		{
			ms: 300,
			path: [outTo(out, CARRY.ahead)],
			yaw: out.yaw,
			chair: { hands: IN, down: IN, lift: NO, spin: ALL, stands: out },
		},
		{
			ms: 260,
			yaw: out.yaw,
			chair: { hands: ALL, down: [1, 0.15], lift: IN, spin: ALL, stands: out },
		},
		{
			pace: PACE.carry * 0.9,
			path: [...behind(out), lane, at],
			yaw: "along",
			turn: 620,
			chair: { hands: ALL, down: [0.15, 0], lift: ALL, spin: OUT },
		},
		{
			ms: 340,
			yaw: -Math.PI / 2,
			chair: { hands: ALL, down: IN, lift: OUT, spin: NO, stands: home },
		},
		{
			ms: 460,
			yaw: Math.PI / 2,
			turn: 440,
			chair: { hands: OUT, down: OUT, lift: NO, spin: NO },
		},
		{ ms: BENCH_EASE, path: [seat], yaw: Math.PI / 2, seat: "down" },
	];
};
// How far out from the lane in front of the bench, or in from it, men go
// along it the one way and the other (feet): clear of the knees of the men sat
// there, and of those stood behind the chairs.
const LANE_SIDES = [-0.7, 0.2] as const;
// The way between the lane in front of the bench and somewhere round the
// chairs: out past the end of the row, not through it.
// (`back`: his way back from there, turned about by whoever asks. `over`: on
// the other side of the lane from his own, that one not being clear.)
const roundTo = (
	team: Side,
	seat: Pt,
	to: Pt,
	back = false,
	over = false,
): Pt[] => {
	const cx = benchX(team);
	const goes = to.y < 0.5 ? to.x - seat.x : to.x - cx;
	// (Two men along it opposite ways each keep to his own side of it, and go
	// by each other, not through.)
	const lane = {
		x: seat.x,
		y: seat.y + LANE_SIDES[(goes >= 0 === back) !== over ? 1 : 0],
	};
	if (to.y < 0.5) {
		// (Along the lane till he is behind it, then up to it.)
		return [lane, { x: to.x, y: lane.y }, to];
	}
	const s = to.x >= cx ? 1 : -1;
	const way = [lane];
	if ((lane.x - cx) * s < END[0].out) {
		const end = pastEnd(team, s, 0);
		// (Straight for it across the open floor, out to meet them: nobody is
		// stood behind the chairs yet.)
		way.push(to.y > 5 ? { x: end.x, y: -2.4 } : end);
	}
	way.push(pastEnd(team, s, 1));
	if (to.y > 5) {
		way.push(pastEnd(team, s, 2), shortOf(team, to));
	}
	return [...way, to];
};
// (Up to where he meets them from in front of the chairs, not along the line
// of the others out there.)
const shortOf = (team: Side, G: Pt): Pt => ({
	x: G.x + (G.x >= benchX(team) ? 0.8 : -0.8),
	y: 5.9,
});
// (Out past an end of the row: beside the men behind the chairs, beside the
// one at the end of it, and out in front of him.)
const END = [
	{ out: 10.7, y: -4.2 },
	{ out: 10.8, y: 3.2 },
	{ out: 9.9, y: 5.8 },
] as const;
const pastEnd = (team: Side, side: 1 | -1, k: 0 | 1 | 2): Pt => ({
	x: benchX(team) + side * END[k].out,
	y: END[k].y,
});

// Worked out once: all of it in one go the moment it is needed, if it has not
// been a little at a time on the frames before (ringAhead) - it is a few
// frames' worth of work, and nobody waits for it as the whistle goes.
const rings = new WeakMap<Huddle, Ring>();
const ahead = new WeakMap<
	Huddle,
	{ of: string; steps: Generator<void, Ring> }
>();
// (What it is worked out from. More of the game in since: begun again.)
const madeOf = ({ tl }: BenchFrame) =>
	[tl.huddles, tl.checkIns, tl.sitDowns].map((l) => l?.length ?? 0).join();
export const ringPlan = (f: BenchFrame, h: Huddle, chairs: Chairs): Ring => {
	let ring = rings.get(h);
	if (!ring) {
		const begun = ahead.get(h);
		const steps =
			begun?.of === madeOf(f) ? begun.steps : planning(f, h, chairs);
		let step = steps.next();
		while (!step.done) {
			step = steps.next();
		}
		ring = step.value;
		rings.set(h, ring);
		ahead.delete(h);
	}
	return ring;
};
const AHEAD = 6000;
const AHEAD_MS = 0.6;
export const ringAhead = (f: BenchFrame, chairs: Chairs) => {
	const { t } = f.moment;
	const h = f.tl.huddles?.find(
		(x) => x.called > t && x.called < t + AHEAD && !rings.has(x),
	);
	if (!h) {
		return;
	}
	const of = madeOf(f);
	let begun = ahead.get(h);
	if (begun?.of !== of) {
		begun = { of, steps: planning(f, h, chairs) };
		ahead.set(h, begun);
	}
	const till = performance.now() + AHEAD_MS;
	do {
		const step = begun.steps.next();
		if (step.done) {
			rings.set(h, step.value);
			ahead.delete(h);
			return;
		}
	} while (performance.now() < till);
};
function* planning(
	f: BenchFrame,
	h: Huddle,
	chairs: Chairs,
): Generator<void, Ring> {
	const { tl } = f;
	const team = h.team;
	const cx = benchX(team);
	// (A period begun with them all in it already - see the director's
	// beginsPeriod: as it was, the chairs out, each of them in his place.)
	const settled = h.t0 <= h.called;
	const sat = new Set(h.seats.map((x) => x.pid));
	// Whoever is on into the game straight from it, his place there his way
	// in starts from (see the director's outOfHuddle).
	const on = new Map(
		(tl.checkIns ?? [])
			.filter(
				(c) =>
					c.team === team &&
					c.path.length === 1 &&
					c.t1 > h.called &&
					c.t1 < h.t1 + 2700,
			)
			.map((c) => [c.pid, c]),
	);
	// Still on his way off the floor as it is called, subbed out at it: when he
	// is at his chair (never in time: not in it).
	const offAt = new Map<number, number>();
	for (const p of f.roster) {
		if (p.team === team && !sat.has(p.pid) && shownAt(tl, p.pid, h.called)) {
			const sd = tl.sitDowns?.find((x) => x.pid === p.pid && x.t > h.called);
			offAt.set(
				p.pid,
				sd && sd.t < h.t1 - WORTH_IT ? sd.t + SIT_TURN : Infinity,
			);
		}
	}
	const chairOfHis = (pid: number) =>
		chairs.at(pid, offAt.has(pid) ? offAt.get(pid)! : h.called);
	// Who is on the bench for it: but for any about to be down at the table,
	// from their seats.
	const men = f.roster
		.filter(
			(p) =>
				p.team === team &&
				!sat.has(p.pid) &&
				offAt.get(p.pid) !== Infinity &&
				chairOfHis(p.pid) !== undefined &&
				!tl.checkIns?.some(
					(c) =>
						c.pid === p.pid &&
						c.path.length > 1 &&
						c.t1 > h.called &&
						c.t0 < h.t1 + 7000,
				),
		)
		.map((p) => ({ pid: p.pid, k: chairOfHis(p.pid)! }))
		.sort((a, b) => a.k - b.k);
	const free = men.filter((m) => !on.has(m.pid));
	// WHO BRINGS A CHAIR: with enough of them, every other man along the
	// bench from the middle of it, so each has room to turn round with his.
	const by = free
		.filter((m) => !offAt.has(m.pid))
		.sort(
			(a, b) =>
				Math.abs(seatSpot(team, a.k).x - cx) -
				Math.abs(seatSpot(team, b.k).x - cx),
		);
	const bring: typeof free = [];
	for (const apart of [2, 1]) {
		for (const m of by) {
			if (
				bring.length < CARRIERS &&
				!bring.includes(m) &&
				bring.every((o) => Math.abs(o.k - m.k) >= apart)
			) {
				bring.push(m);
			}
		}
	}
	bring.sort((a, b) => a.k - b.k);
	// (In the order they are sat along the bench, so nobody walks through the
	// man next to him - and the five's chairs in theirs along the floor.)
	const places = [...h.seats].sort((a, b) => a.at.x - b.at.x);
	const skip = Math.floor((places.length - bring.length) / 2);
	const carries = new Map(
		bring.map((m, i) => {
			const s = places[skip + i]!;
			const seat = seatSpot(team, m.k);
			const mid = {
				x: s.at.x + Math.cos(s.at.yaw) * CHAIR_AHEAD,
				y: s.at.y + Math.sin(s.at.yaw) * CHAIR_AHEAD,
				yaw: s.at.yaw,
			};
			const home = { x: seat.x, y: seat.y + CHAIR_AHEAD, yaw: Math.PI / 2 };
			return [m.pid, { for: s.pid, home, out: mid }];
		}),
	);
	// The others, round them: those on their way in where that starts, the
	// rest at the ends of the row and behind it, each on his own side.
	const taken = [...on.values()].map((c) => c.path[0]!);
	const spots = [...huddleFlanks(team), ...huddleSecondRow(team)].filter((s) =>
		taken.every((o) => dist(o, s) > 1.4),
	);
	const rest = free.filter((m) => !carries.has(m.pid));
	// (The one nearest each of them, the places at the ends of the row before
	// those behind it: nobody from one end of the bench round to the other.)
	const open: Pt[] = [];
	for (const m of rest) {
		const { x } = seatSpot(team, m.k);
		let best: Pt | undefined;
		let least = Infinity;
		for (const [i, s] of spots.entries()) {
			const far = Math.abs(s.x - x) + i * FURTHER;
			if (far < least && !open.includes(s)) {
				best = s;
				least = far;
			}
		}
		if (best) {
			open.push(best);
		}
	}
	open.sort((a, b) => a.x - b.x);
	const spotOf = new Map<number, Pt>(
		rest.slice(0, open.length).map((m, i) => [m.pid, open[i]!]),
	);
	for (const [pid, c] of on) {
		spotOf.set(pid, c.path[0]!);
	}

	// Everybody about whose way is not this plan's: the five coming in and
	// going out again, those taken off on their way to their chairs, those on
	// their way to the table - where each is, every LOOK ms.
	const from = settled ? h.called : h.called - 200;
	const to = h.t1 + RING_KEEP;
	const n = Math.ceil((to - from) / LOOK) + 1;
	const sampled = (at: (t: number) => Pt | undefined) =>
		Array.from({ length: n }, (_, k) => at(from + k * LOOK));
	const five: { pid: number; at: Pt[] }[] = [];
	for (const { pid } of h.seats) {
		five.push({ pid, at: sampled((t) => whereIs(tl, pid, t)) as Pt[] });
		yield;
	}
	const others: { pid: number; at: (Pt | undefined)[] }[] = [...five];
	for (const sd of tl.sitDowns ?? []) {
		if (
			sd.team === team &&
			!sat.has(sd.pid) &&
			sd.t > h.called &&
			sd.t - 6000 < to
		) {
			others.push({
				pid: sd.pid,
				at: sampled((t) =>
					t > sd.t - 6000 && t <= sd.t ? whereIs(tl, sd.pid, t) : undefined,
				),
			});
			yield;
		}
	}
	for (const c of tl.checkIns ?? []) {
		if (c.team === team && c.path.length > 1 && c.t1 > from && c.t0 < to) {
			others.push({
				pid: c.pid,
				at: sampled((t) =>
					t >= c.t0 && t <= c.t1 ? checkingInAt(c, t, true) : undefined,
				),
			});
		}
	}
	// (And those on into the game from it, once they are.)
	for (const [pid, c] of on) {
		others.push({
			pid,
			at: sampled((t) => (t > c.t1 ? whereIs(tl, pid, t) : undefined)),
		});
		yield;
	}
	// (When each of the five is at his chair, about to sit.)
	const downOf = (pid: number) =>
		tl.tracks
			.get(pid)
			?.acts.find((a) => a.anim === "chairDown" && a.t0 >= h.called);
	const seatedAt = (pid: number) => downOf(pid)?.t1 ?? h.t0 + 1500;
	// (Out of this one: the end of a period has them sat there still as it
	// ends, and up out of the break before it is no word on this one.)
	const upAt = (pid: number) =>
		tl.tracks
			.get(pid)
			?.acts.findLast(
				(a) => a.anim === "chairUp" && a.t0 >= h.called && a.t1 <= h.t1 + 100,
			)?.t1 ?? h.t1;
	const firstUp = Math.min(...h.seats.map((s) => upAt(s.pid)));
	const lastDown = Math.max(...h.seats.map((s) => seatedAt(s.pid)));

	// WHERE TO MEET THEM: off to the side of the way the most of them come
	// in by, clear of where the coach goes round to them, and of each other.
	const K = huddleCoach(team);
	const meets: Pt[] = [];
	const met = new Map<number, number>();
	// (Not where the last of his way out there goes by another of them.)
	const goesBy = (G: Pt, o: Pt) => {
		const S = shortOf(team, G);
		return (
			fromLine(o, pastEnd(team, G.x >= cx ? 1 : -1, 2), S) < CLEAR ||
			fromLine(o, S, G) < CLEAR
		);
	};
	const meetAt = (
		pid: number,
		lane: Pt,
		spot: Pt,
		up: number,
	): Pt | undefined => {
		if (settled) {
			return undefined;
		}
		const down = Math.min(n - 1, Math.floor((lastDown - from) / LOOK));
		let best: Pt | undefined;
		let most = 0.35;
		for (let y = 7.8; y <= 13; y += 0.9) {
			for (let dx = -12.3; dx <= 12.4; dx += 0.9) {
				const G = { x: cx + dx, y };
				if (
					// (On the side he will be on after.)
					dx * (spot.x - cx) < 0 ||
					dist(G, K) < 4 ||
					Math.abs(dx) + (y - 7.8) * 0.2 < 2.2 ||
					meets.some((o) => dist(o, G) < 2.7)
				) {
					continue;
				}
				if (meets.some((o) => goesBy(G, o) || goesBy(o, G))) {
					continue;
				}
				const way = roundTo(team, lane, G);
				const there = up + 450 + (lengthOf(way) / PACE.out) * 1000 + 250;
				let good = 0;
				for (const { pid: who, at } of five) {
					let near = Infinity;
					let when = 0;
					const k0 = Math.floor((there - 900 - from) / LOOK) + 1;
					for (let k = Math.max(0, k0); k <= down; k++) {
						const P = at[k]!;
						const d = (P.x - G.x) ** 2 + (P.y - G.y) ** 2;
						if (d < near) {
							near = d;
							when = from + k * LOOK;
						}
					}
					near = Math.sqrt(near);
					if (near < MEET[0]) {
						good = -Infinity;
						break;
					}
					if (near < MEET[1] && when > there) {
						good += 1 / (1 + (met.get(who) ?? 0));
					}
				}
				good -= Math.abs(G.x - lane.x) * 0.02 + (y - 7.8) * 0.03;
				good += ownDraw(pid, h.called, Math.round(dx * 3 + y * 40)) * 0.1;
				if (good > most) {
					most = good;
					best = G;
				}
			}
		}
		return best;
	};

	type Part = {
		pid: number;
		at: number;
		// (`over`: see roundTo.)
		steps: (from: Pt, over: boolean) => Step[];
		what: "out" | "in" | "back";
		until?: number;
	};
	const parts: Part[] = [];
	const first = ownTurns([...carries.keys()], h.called, ...UP_CARRY);
	const plan = new Map<number, RingMan>();
	const face = huddleFace(team);
	for (const m of men) {
		const { pid } = m;
		const seat = seatSpot(team, m.k);
		yield;
		const c = carries.get(pid);
		const spot = c ? behindChair(c.out) : spotOf.get(pid);
		if (!spot) {
			// (More of them than there is room for: the last along stay sat.)
			continue;
		}
		const goes = on.get(pid)?.t0;
		const man: RingMan = {
			pid,
			legs: [],
			seat,
			spot,
			from: 0,
			to: 0,
			...(c ? { carries: c } : {}),
			...(goes === undefined ? {} : { goes }),
		};
		plan.set(pid, man);
		const front = standSpot(seat);
		const lane = { x: seat.x, y: Math.max(seat.y, benchLaneY()) };
		const k = Math.abs(spot.x - cx);
		if (c) {
			parts.push(
				{
					pid,
					at: h.called + first.get(pid)!,
					steps: () => carryOut(seat, c.home, c.out),
					what: "out",
				},
				{
					pid,
					at: upAt(c.for) + 120 + ownTime(pid, h.t1, 0, 350),
					steps: () => carryBack(seat, c.home, c.out),
					what: "back",
				},
			);
			continue;
		}
		// (Just in off the floor: stood there at his chair, and out from it.)
		const in_ = offAt.get(pid);
		const up = in_ ?? h.called + ownTime(pid, h.called, ...UP_OUT);
		if (in_ !== undefined) {
			man.legs = legsOf(
				[{ ms: STOOD, yaw: Math.PI / 2 }],
				in_,
				front,
				Math.PI / 2,
			);
		}
		// (Not if he is on into the game too soon to be back round from it.)
		const G =
			in_ !== undefined || (goes !== undefined && goes < lastDown + 3600)
				? undefined
				: meetAt(pid, lane, spot, up);
		if (G) {
			meets.push(G);
		}
		const rise: Step[] =
			in_ === undefined
				? [{ ms: 420, path: [front], yaw: Math.PI / 2, seat: "up" }]
				: [];
		if (G) {
			parts.push({
				pid,
				at: up,
				steps: (_, over) => [
					...rise,
					{
						pace: PACE.out,
						path: roundTo(team, lane, G, false, over),
						yaw: "along",
					},
				],
				what: "out",
			});
			for (const { pid: who, at } of five) {
				if (
					at.some((P, i) => from + i * LOOK > up + 1500 && dist(P, G) < MEET[1])
				) {
					met.set(who, (met.get(who) ?? 0) + 1);
				}
			}
			parts.push({
				pid,
				at: 0,
				steps: () => [
					{
						path:
							spot.y > 0.5
								? [shortOf(team, G), spot]
								: [
										shortOf(team, G),
										pastEnd(team, G.x >= cx ? 1 : -1, 2),
										pastEnd(team, G.x >= cx ? 1 : -1, 1),
										pastEnd(team, G.x >= cx ? 1 : -1, 0),
										{ x: spot.x, y: lane.y },
										spot,
									],
						yaw: "along",
						turn: 480,
					},
				],
				what: "in",
			});
		} else {
			parts.push({
				pid,
				at: up,
				steps: (_, over) => [
					...rise,
					{ path: roundTo(team, lane, spot, false, over), yaw: "along" },
				],
				what: "out",
			});
		}
		if (goes === undefined) {
			parts.push({
				pid,
				// (Them first, out of the way of the five and of the chairs.)
				at: firstUp - 800 + ownTime(pid, h.t1, 0, 900) + k * 30,
				steps: (_, over) => [
					{
						path: [
							...roundTo(team, lane, spot, true, over).reverse().slice(1),
							front,
						],
						yaw: "along",
						turn: 520,
					},
					{ ms: 420, yaw: Math.PI / 2, turn: 400 },
					{ ms: BENCH_EASE, path: [seat], yaw: Math.PI / 2, seat: "down" },
				],
				what: "back",
			});
		}
	}

	// EACH SET OFF WHEN HE HAS ROOM: one after another in the order they
	// would, a moment later if his way is not clear of everybody else then.
	const track = new Map<number, Pt[]>();
	const retrack = (m: RingMan, k0 = 0) => {
		const at = track.get(m.pid) ?? Array.from<Pt>({ length: n });
		for (let k = k0; k < n; k++) {
			at[k] = whereMan(m, from + k * LOOK);
		}
		track.set(m.pid, at);
	};
	for (const m of plan.values()) {
		retrack(m);
		yield;
	}
	const hands: Hands[] = [];
	// (How much too near anybody his way takes him: 0, all of it clear. No
	// further than `most`, past which it is no use to him.)
	const crowds = (m: RingMan, legs: Leg[], most: number): number => {
		let sum = 0;
		const near = (Q: Pt, P: Pt) => {
			const x = Q.x - P.x;
			const y = Q.y - P.y;
			const dd = x * x + y * y;
			if (dd >= CLEAR * CLEAR) {
				return;
			}
			const d = Math.sqrt(dd);
			sum += Math.max(0, CLEAR - d) ** 2 + Math.max(0, BRUSH - d) * 12;
		};
		// (The man whose chair he has for him, on his way to it - not once he
		// is up out of it again and off.)
		const own = m.legs.length === 0 ? m.carries?.for : undefined;
		const last = legs.at(-1)!;
		for (const l of legs) {
			// (And stood there a while after: nobody on his way through it.)
			const until = l === last ? l.t1 + STANDS_CLEAR : l.t1;
			for (let t = l.t0; t < until; t += LOOK) {
				const k = Math.round((t - from) / LOOK);
				if (k < 0 || k >= n) {
					continue;
				}
				const P = legAt(l, t);
				for (const [pid, at] of track) {
					if (pid !== m.pid) {
						near(at[k]!, P);
					}
				}
				for (const o of others) {
					const Q = o.pid !== own && o.pid !== m.pid && o.at[k];
					if (Q) {
						near(Q, P);
					}
				}
				if (sum >= most) {
					return sum;
				}
			}
		}
		return sum;
	};
	const slapped = (m: RingMan, a: number): number => {
		// Those he slaps hands with as they go by: each as near as he comes,
		// no two at once - and when he is done.
		const G = whereMan(m, a);
		const mine: { t: number; who: number }[] = [];
		for (const { pid: who, at } of five) {
			let near = Infinity;
			let when = 0;
			const k0 = Math.max(0, Math.ceil((a + 200 - from) / LOOK));
			for (let k = k0; k < n && from + k * LOOK < seatedAt(who) - 900; k++) {
				const d = dist(at[k]!, G);
				if (d < near) {
					near = d;
					when = from + k * LOOK;
				}
			}
			if (
				near < MEET[1] + 0.3 &&
				mine.every((o) => Math.abs(o.t - when) > MEET_GAP) &&
				hands.every(
					(o) =>
						o.kind !== "slap" || o.b !== who || Math.abs(o.t - when) > MEET_GAP,
				)
			) {
				mine.push({ t: when, who });
			}
		}
		for (const { t, who } of mine) {
			hands.push({
				kind: "slap",
				a: m.pid,
				b: who,
				t,
				high: ownDraw(m.pid, t, 7) < 0.3,
			});
		}
		return mine.length > 0 ? Math.max(...mine.map((o) => o.t)) + 380 : a + 500;
	};
	const queue = [...parts];
	while (queue.length > 0) {
		yield;
		// (The chairs before anybody on the way out: the five are on their way
		// to them. Those out to meet them next. And the chairs after everybody
		// on the way back.)
		const turn = ({ pid, what }: Part) =>
			what === "back"
				? carries.has(pid)
					? 4
					: 3
				: what === "in"
					? 2
					: carries.has(pid)
						? 0
						: queue.some((o) => o.pid === pid && o.what === "in")
							? 1
							: 2;
		queue.sort((a, b) => turn(a) - turn(b) || a.at - b.at || a.pid - b.pid);
		// (In round the chairs once he is done out there: not before he is.)
		const i = queue.findIndex((p) => p.what !== "in" || p.at > 0);
		const p = queue.splice(Math.max(0, i), 1)[0]!;
		const m = plan.get(p.pid)!;
		const last = m.legs.at(-1);
		const P = last ? last.path.at(-1)! : m.seat;
		const yaw = last
			? p.what === "back"
				? yawTo(m.spot, m.carries ? outTo(m.carries.out, -3) : face)
				: m.claps
					? facesIn(team, P)
					: legPlace(last, last.t1).yaw
			: Math.PI / 2;
		const t0 =
			settled && p.what === "out" && !offAt.has(p.pid)
				? h.called - 30_000
				: p.at;
		const byThen =
			p.what === "out" && m.carries
				? (downOf(m.carries.for)?.t0 ?? Infinity) + 350
				: Infinity;
		let legs: Leg[] = [];
		let least = Infinity;
		for (let k = 0; k < (t0 < h.called ? 1 : TRIES); k++) {
			if (k * WAITS >= least) {
				break;
			}
			const at = Math.max(t0 + k * LOOK * 1.5, last ? last.t1 : -Infinity);
			// (On his own side of the lane, or - somebody in his way - the other.)
			let clear = false;
			for (const other of [false, true]) {
				const tried = legsOf(
					p.steps(P, other),
					at,
					P,
					// (Turned to them some of the way, as he waits at his chair.)
					last && p.what === "out"
						? turnTo(yaw, yawTo(P, face), smooth((at - last.t1) / 420))
						: yaw,
				);
				// (Waiting costs a little too: not for ever, for a brush past. And
				// a chair not down for the man on his way to sit in it, far more.)
				const waited =
					k * WAITS + Math.max(0, tried.at(-1)!.t0 - byThen) * LATE;
				const near = crowds(m, tried, least - waited);
				if (near + waited < least) {
					legs = tried;
					least = near + waited;
				}
				clear = near === 0;
				if (clear || m.carries) {
					break;
				}
			}
			if (clear) {
				break;
			}
			yield;
		}
		m.legs.push(...legs);
		retrack(m);
		const end = legs.at(-1)!.t1;
		const settle = queue.find((o) => o.pid === p.pid && o.what === "in");
		if (p.what === "out" && settle) {
			const done = slapped(m, end);
			m.claps = [end, done];
			settle.at = done;
		} else if (p.what !== "back") {
			m.from = end;
			m.to = m.goes ?? Infinity;
		}
		if (p.what === "back") {
			m.to = legs[0]!.t0;
		}
	}

	// HIS HAND ON THE MAN'S SHOULDER WHOSE CHAIR HE BROUGHT, some of them:
	// from a while after he sits till he gets up, a pat or two as he does.
	for (const m of plan.values()) {
		const c = m.carries;
		if (c && ownDraw(m.pid, h.called, 3) < 0.65) {
			const a = Math.max(m.from + 200, seatedAt(c.for) + 100);
			const b = upAt(c.for) - 520;
			if (b - a > 700) {
				hands.push({
					kind: "shoulder",
					a: m.pid,
					b: c.for,
					t0: settled ? h.called - 1000 : a + ownTime(m.pid, a, 0, 500),
					t1: b,
				});
			}
		}
	}
	const ring: Ring = {
		men: plan,
		hands,
		done: Math.max(h.t1, ...[...plan.values()].map((m) => m.legs.at(-1)!.t1)),
		rest: places
			.filter((s) => ![...carries.values()].some((c) => c.for === s.pid))
			.map(({ at }) => ({
				x: at.x + Math.cos(at.yaw) * CHAIR_AHEAD,
				y: at.y + Math.sin(at.yaw) * CHAIR_AHEAD,
				yaw: at.yaw,
			})),
		h,
	};
	return ring;
}
// When the last of a huddle's ring is back sat in his chair.
export const ringDone = (f: BenchFrame, h: Huddle, chairs: Chairs): number =>
	ringPlan(f, h, chairs).done;

// The break a bench is up for at t. (A highlight cut to since it was called:
// none of it is in the picture - they are sat in their places as it opens,
// not still on their way back.)
export const ringHuddle = (
	tl: CourtTimeline,
	team: Side,
	t: number,
): Huddle | undefined => {
	const h = tl.huddles?.findLast((x) => x.team === team && t >= x.called);
	return h &&
		t < h.t1 + RING_KEEP &&
		!(tl.clips ?? []).some((c) => c > h.called && c <= t)
		? h
		: undefined;
};

// (Out meeting them, he faces them as they come.)
const facesIn = (team: Side, P: Pt) => yawTo(P, { x: benchX(team), y: 20 });

// HOW HE STANDS THERE LISTENING, his own way: hands on his hips, his arms
// folded, down on his knees with his hands, behind his back.
const LISTENS: readonly AnimName[] = [
	"hips",
	"crossed",
	"crouch",
	"handsBack",
	"hips",
	"easy",
];
// AS IT BREAKS UP, some of them clap: from when (none: not him), and how far
// through it he is by t - by the game's clock, so that it is heard as it is
// seen (see sound/bench.ts).
const clapsFrom = (h: Huddle, m: RingMan): number | undefined =>
	ownDraw(m.pid, h.t1, 6) < (m.carries ? 0.35 : 0.7)
		? m.to - 1300 + ownTime(m.pid, h.t1, 0, 500)
		: undefined;
const CLAP = ANIMS.clap;
const CLAP_MS = (CLAP.n / CLAP.fps) * 1000;
const clapPhase = (t: number, from: number) => (t - from) / CLAP_MS;

// WHAT IS HEARD OF IT: chairs picked up and set down again, where each stands;
// the hands slapped; and each man clapping as it breaks up, from when to when.
export type RingHeard =
	| { kind: "up" | "down"; t: number; at: Pt }
	| { kind: "slap"; t: number; a: number; b: number; at: Pt }
	| { kind: "claps"; t: number; till: number; round: number; at: Pt };
export const ringHeard = (ring: Ring): RingHeard[] => {
	const out: RingHeard[] = [];
	for (const m of ring.men.values()) {
		for (const l of m.legs) {
			const c = l.chair;
			if (c?.stands && c.lift[0] !== c.lift[1]) {
				const up = c.lift[1] > c.lift[0];
				out.push({
					kind: up ? "up" : "down",
					t: up ? l.t0 + (l.t1 - l.t0) * OFF_FLOOR : l.t1,
					at: c.stands,
				});
			}
		}
		const from = clapsFrom(ring.h, m);
		if (from !== undefined && Number.isFinite(m.to)) {
			out.push({
				kind: "claps",
				t: from,
				till: m.to,
				round: CLAP_MS,
				at: m.spot,
			});
		}
	}
	for (const s of ring.hands) {
		const at = s.kind === "slap" && ring.men.get(s.b)?.spot;
		if (s.kind === "slap" && at) {
			out.push({ kind: "slap", t: s.t, a: s.a, b: s.b, at });
		}
	}
	return out.sort((a, b) => a.t - b.t);
};
// (Its feet off the floor so far into lifting it.)
const OFF_FLOOR = 0.12;

const holdOf = (hands: number, down: number, lift: number): HoldOn => {
	const hand = (side: 1 | -1) => {
		const fingers: V3 = { f: 0.75, s: -side * 0.35, u: -0.55 };
		return {
			at: {
				f: CARRY.ahead - 0.42,
				s: side * CARRY.side,
				u: CARRY.hand + lift * CARRY.up,
			},
			fingers,
			palm: { f: 0, s: -side, u: 0.1 },
			elbow: { f: -0.55, s: side * 0.6, u: -0.55 },
			w: hands,
		};
	};
	return {
		lean: 6 * hands + 22 * down,
		knee: 26 * down,
		nod: 8 * down,
		R: hand(-1),
		L: hand(1),
	};
};

// Whether he is stood easy all through it: up out of his chair, or at the one in
// his hands.
const standsOn = (l: Leg) =>
	l.seat !== undefined ||
	(l.len < 0.5 && !!l.chair && Math.abs(turnBy(l)) < 0.5);
// How a leg of his has him, by where he is on it: stood easy, or on his way.
const drawnOn = (
	l: Leg,
	P: { yaw: number; s: number },
): Pick<Blend, "anim" | "phase" | "stepLen"> => {
	return standsOn(l)
		? { anim: "easy", phase: 0 }
		: {
				anim: l.anim,
				phase: strideAt(l, P),
				// (Coming round on the spot, on short steps: not a stride swung
				// into the chair in front of him.)
				...(l.len < 0.5 ? { stepLen: ROUND_STEP } : {}),
			};
};
export const ringState = (
	f: BenchFrame,
	chairs: Chairs,
	pid: number,
	team: Side,
	t: number,
	// (How he is at his chair otherwise: sat his own way, or on his feet.)
	rest: () => BenchPose,
	// (And which way his head is turned there, watching.)
	look: () => number,
): PlayerState | undefined => {
	const h = ringHuddle(f.tl, team, t);
	const m = h && ringPlan(f, h, chairs).men.get(pid);
	if (
		!h ||
		!m ||
		t < m.legs[0]!.t0 ||
		(t >= m.legs.at(-1)!.t1 && t >= m.to && m.goes === undefined)
	) {
		return undefined;
	}
	const now = f.now ?? t;
	const base = { pid, team, shown: true, z: 0 };
	const i = m.legs.findLastIndex((l) => t >= l.t0);
	const l = m.legs[i]!;
	// (How he stands between them: out there clapping them in; then round
	// the chairs, his own way - and, some of them, a clap as it breaks up.)
	const listens =
		LISTENS[Math.floor(ownDraw(pid, h.called, 5) * LISTENS.length)]!;
	const breaks = clapsFrom(h, m) ?? Infinity;
	const loop = (anim: AnimName) => ({
		anim,
		phase:
			t >= breaks && anim === "clap"
				? clapPhase(t, breaks)
				: benchPhase(anim, now, pid),
	});
	// (Out meeting them, he claps till he is off round the chairs himself.)
	const met = m.claps
		? (m.legs.find((x) => x.t0 >= m.claps![1])?.t0 ?? m.claps[1])
		: -Infinity;
	const standing = (at: number): AnimName =>
		at < met || at >= breaks ? "clap" : listens;
	// (Stood there from the end of leg `of`, out of how that had him.)
	const stoodAt = (
		of: Leg,
		t: number,
	): Pick<Blend, "anim" | "phase" | "from"> => {
		const own = standing(t);
		const w = 1 - smooth((t - of.t1) / 320);
		const was = own === "clap" && t >= met ? 1 - smooth((t - breaks) / 300) : 0;
		return {
			...loop(own),
			...(w > 0
				? { from: { ...drawnOn(of, legPlace(of, of.t1)), w } }
				: was > 0
					? { from: { ...loop(listens), w: was } }
					: {}),
		};
	};
	if (t >= l.t1) {
		// STOOD THERE.
		const P = legPlace(l, l.t1);
		const out = t < met;
		const face = out
			? facesIn(team, P)
			: yawTo(P, m.carries ? outTo(m.carries.out, -3) : huddleFace(team));
		const since = t - l.t1;
		return {
			...base,
			x: P.x,
			y: P.y,
			yaw: turnTo(P.yaw, face, smooth(since / 420)),
			...stoodAt(l, t),
			moving: false,
		};
	}
	const u = (t - l.t0) / (l.t1 - l.t0);
	const P = legPlace(l, t);
	const at = { ...base, x: P.x, y: P.y, yaw: P.yaw };
	// (From how he was at his chair to in front of it - or back.)
	const between = (up: number): Pt => {
		const own = rest();
		const S = atChair(m.seat, own);
		const E = l.seat === "up" ? l.path.at(-1)! : l.path[0]!;
		return { x: mix(S.x, E.x, up), y: mix(S.y, E.y, up) };
	};
	const prev = m.legs[i - 1];
	const ended = prev && drawnOn(prev, legPlace(prev, prev.t1));
	if (l.seat === "up") {
		return {
			...at,
			...between(smooth(u)),
			...underEase({ anim: "easy", phase: 0 }, { ...rest(), w: 1 - smooth(u) }),
			look: look() * (1 - smooth(u)),
			moving: false,
		};
	}
	if (l.seat === "down") {
		return {
			...at,
			...between(1 - smooth(u)),
			...underEase(rest(), {
				...(ended ?? { anim: "easy", phase: 0 }),
				w: 1 - smooth(u),
			}),
			look: look() * smooth(u),
			moving: false,
		};
	}
	// ON HIS WAY: out of how he was stood, or the step before.
	const still = l.len < 0.5 && !!l.chair;
	const w = 1 - smooth((t - l.t0) / 280);
	// (One step straight on from the last: nothing to come out of.)
	const drawn = drawnOn(l, P);
	const before =
		prev && l.t0 - prev.t1 > 1
			? stoodAt(prev, l.t0 - 1)
			: !ended
				? { anim: "easy" as const, phase: 0 }
				: ended.anim !== drawn.anim || ended.stepLen !== drawn.stepLen
					? ended
					: undefined;
	const c = l.chair;
	return {
		...at,
		...drawn,
		moving: !still,
		...(before && w > 0 ? { from: { ...before, w } } : {}),
		...(c
			? { hold: holdOf(ramp(c.hands, u), ramp(c.down, u), ramp(c.lift, u)) }
			: {}),
	};
};
// (Of a full one.)
const ROUND_STEP: [number, number] = [0.3, 0.3];
const turnBy = (l: Leg) =>
	typeof l.yaw === "number"
		? Math.atan2(Math.sin(l.yaw - l.yaw0), Math.cos(l.yaw - l.yaw0))
		: 0;

// WHERE THE CHAIRS ARE at t: every one not in its place on the bench. In
// somebody's hands, or out on the floor (z: how high off it) - and which
// place of the bench each is from (`from`: nothing stood there meanwhile).
const chairOf = (
	m: RingMan,
	t: number,
): (Chair & { z: number }) | undefined => {
	const c = m.carries;
	if (!c) {
		return undefined;
	}
	let last: Leg | undefined;
	let set: Chair = c.home;
	for (const l of m.legs) {
		if (t < l.t0) {
			break;
		}
		last = l;
		if (l.chair?.stands && t >= l.t1) {
			set = l.chair.stands;
		}
	}
	const h = last?.chair;
	if (!last || !h || t >= last.t1) {
		return set === c.home ? undefined : { ...set, z: 0 };
	}
	const u = (t - last.t0) / (last.t1 - last.t0);
	const lift = ramp(h.lift, u);
	if (lift === 0) {
		return set === c.home ? undefined : { ...set, z: 0 };
	}
	// (Its turn in his hands is over the middle of the way.)
	const P = legPlace(last, t);
	const spin = mix(h.spin[0], h.spin[1], smooth((u - 0.15) / 0.65));
	const held = carriedAt(P, lift, spin);
	if (!h.stands) {
		return held;
	}
	return {
		x: mix(h.stands.x, held.x, lift),
		y: mix(h.stands.y, held.y, lift),
		z: held.z,
		yaw: turnTo(h.stands.yaw, held.yaw, lift),
	};
};
const outAt = new WeakMap<Huddle, { key: string; out: StoodOut[] }>();
export const chairsOf = (
	f: BenchFrame,
	h: Huddle,
	chairs: Chairs,
	t: number,
): StoodOut[] => {
	const ring = ringPlan(f, h, chairs);
	const out: StoodOut[] = [];
	for (const m of ring.men.values()) {
		const c = chairOf(m, t);
		if (c) {
			out.push({ ...c, team: benchEnd(h.team), from: m.carries!.home });
		}
	}
	if (t >= h.t0 && t < h.t1) {
		out.push(...ring.rest.map((c) => ({ ...c, z: 0, team: benchEnd(h.team) })));
	}
	// (The same ones handed back for as long as none of them moves: they go
	// to the card once.)
	const key = out.map((c) => `${c.x},${c.y},${c.z},${c.yaw}`).join(" ");
	const had = outAt.get(h);
	if (had?.key === key) {
		return had.out;
	}
	outAt.set(h, { key, out });
	return out;
};
