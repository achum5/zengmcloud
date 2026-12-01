// THE BENCH AS REAL BENCHES ARE (Alex 2026-12-01: "make them look like real
// humans on the bench like irl nba players do"), from his 1080p game
// videos, bench by bench, possession by possession:
//
// - Watching the play, every man sat, each his own way and holding it for
//   a good while - most bent forward, forearms on their thighs, hands
//   together between their knees; others with their arms folded on their
//   knees, sat back with them folded, a hand at the chin, hands on the
//   knees, slumped back - their heads on the ball. Now and then two next to
//   each other talk, one turned to the other.
// - His team's basket: a man or two clap, or pump a fist, sat where they
//   are. A three, a dunk, an and-one, a block: some of the bench up out of
//   their chairs - arms up, pointing out at the man who did it, a fist, a
//   clap, hands on heads - and the rest clapping or thrown back in their
//   chairs, each a beat apart; then all sat again.
// - The other team's: nothing from most of them; a man with his hands on
//   his head, or his head dropped.
// - The ball dead (the walk to the line, a substitution, the walk to a
//   timeout): a stretch, a face wiped, more of them talking.
//
// All of it a pure function of the game's time (and the man): the same
// at the same moment however it is got to (a replay, a seek, the frame
// made ahead - see momentAt).

import type { CourtTimeline, Fx } from "./director.ts";
import type { Blend } from "./evaluate.ts";
import { ANIMS, type AnimName } from "./poses.ts";

// HOW EACH SITS WATCHING, and how often (out of the weights' sum).
const WAYS: [AnimName, number][] = [
	["benchLean", 30],
	["benchFold", 12],
	["benchBack", 11],
	["benchChin", 11],
	["benchKnees", 12],
	["benchSlump", 9],
	["sit", 15],
];
const WAYS_SUM = WAYS.reduce((s, [, w]) => s + w, 0);
// Every way of sitting a bench man watches in, and the talking and the
// nodding along: held still a long while (made ready again only every so
// many frames on the card - see gpu/scene.ts SLOW_ANIMS).
export const BENCH_WATCHING: ReadonlySet<AnimName> = new Set([
	...WAYS.map(([a]) => a),
	"benchTalk",
	"benchNod",
]);
// And all the bench's that are sat in the chair (not seen in the floor's
// shine: see gpu/scene.ts SAT_ANIMS).
export const BENCH_SAT: ReadonlySet<AnimName> = new Set([
	...BENCH_WATCHING,
	"benchClap",
	"benchFist",
	"benchJolt",
	"benchHead",
	"benchDrop",
	"benchStretch",
	"benchWipe",
]);

// How long he keeps one way of sitting before he shifts (game ms): his own
// length, somewhere between these.
const WAY_MIN = 16_000;
const WAY_MAX = 42_000;
// Shifting from one way to the next, and into and out of anything he does
// sat or up (ms).
const WAY_EASE = 900;
const ACT_EASE = 380;
// (Up out of his chair and back down into it; round to the man next to him
// and back - from as far round the other way as the ball can have him.)
const UP_EASE = 450;
const TALK_EASE = 750;
const easeOf = (d: { up?: boolean; look?: number }): number =>
	d.look !== undefined ? TALK_EASE : d.up ? UP_EASE : ACT_EASE;

// A number 0 to 1 for these, the same every time.
const hash = (a: number, b: number, c = 0): number => {
	let h = Math.imul(a | 0, 0x27d4eb2d) ^ Math.imul(b | 0, 0x165667b1);
	h = Math.imul(h ^ (c | 0), 0x9e3779b1);
	h ^= h >>> 15;
	h = Math.imul(h, 0x85ebca77);
	h ^= h >>> 13;
	return (h >>> 0) / 4294967296;
};

const wayPick = (r: number): AnimName => {
	let x = r * WAYS_SUM;
	for (const [a, w] of WAYS) {
		x -= w;
		if (x < 0) {
			return a;
		}
	}
	return WAYS[0]![0];
};

// His way of sitting at t: which, from when; and the one before it.
const wayAt = (pid: number, t: number) => {
	const len = WAY_MIN + hash(pid, 11) * (WAY_MAX - WAY_MIN);
	const off = hash(pid, 12) * len;
	const k = Math.floor((t + off) / len);
	return {
		anim: wayPick(hash(pid, 13, k)),
		from: k * len - off,
		was: wayPick(hash(pid, 13, k - 1)),
	};
};

// Where he is in a loop: at its own pace on the wall clock (see scene.ts
// benchPhase), each man a little out of step with the next.
export const loopPhase = (anim: AnimName, now: number, pid: number): number => {
	const a = ANIMS[anim];
	const perSecond = a.kind === "loop" ? a.fps / a.n : 0.25;
	return (now / 1000) * perSecond + ((Math.abs(pid) * 0.37) % 1);
};

// HOW HE IS WATCHING at t, nothing else on: his way of sitting, shifted
// into over a moment from the last.
export const benchWatching = (
	pid: number,
	t: number,
	now: number,
): { anim: AnimName; phase: number; from?: Blend } => {
	const w = wayAt(pid, t);
	const u = (t - w.from) / WAY_EASE;
	const st = { anim: w.anim, phase: loopPhase(w.anim, now, pid) };
	if (u >= 1 || w.was === w.anim) {
		return st;
	}
	const e = 1 - Math.max(0, u);
	return {
		...st,
		from: {
			anim: w.was,
			phase: loopPhase(w.was, now, pid),
			w: e * e * (3 - 2 * e),
		},
	};
};

// ---- what the game gives them to react to -------------------------------------

// Each team's plays the bench reacts to, in order: its own baskets (`big`:
// a three, a dunk, an and-one - and its blocks) and the other team's big
// ones.
type Play = { t: number; mine: boolean; big: boolean };
const playsOf = new WeakMap<CourtTimeline, [Play[], Play[]]>();
const plays = (tl: CourtTimeline, team: 0 | 1): Play[] => {
	let p = playsOf.get(tl);
	if (!p) {
		p = [[], []];
		const fx: Fx[] = tl.fx;
		for (let k = 0; k < fx.length; k++) {
			const f = fx[k]!;
			if (f.team === undefined) {
				continue;
			}
			const big =
				f.kind === "roar" || f.kind === "block"
					? true
					: f.kind === "cheer"
						? // (A cheer with its roar on its heels is the roar's.)
							!fx.some(
								(g) =>
									g.kind === "roar" &&
									g.team === f.team &&
									Math.abs(g.t - f.t) < 400,
							)
							? false
							: undefined
						: undefined;
			if (big === undefined) {
				continue;
			}
			for (const side of [0, 1] as const) {
				const mine = f.team === side;
				// (Theirs only the big ones.)
				if (!mine && !big) {
					continue;
				}
				p[side].push({ t: f.t, mine, big });
			}
		}
		for (const list of p) {
			list.sort((a, b) => a.t - b.t);
		}
		playsOf.set(tl, p);
	}
	return p[team];
};
// The last at or before t, as an index.
const lastAt = <T extends { t: number }>(list: T[], t: number): number => {
	let lo = 0;
	let hi = list.length - 1;
	let at = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (list[mid]!.t <= t) {
			at = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return at;
};
const calmOf = new WeakMap<CourtTimeline, { t: number; t1: number }[]>();
const deadSpan = (tl: CourtTimeline, t: number): boolean => {
	let c = calmOf.get(tl);
	if (!c) {
		c = (tl.calm ?? []).map(([t0, t1]) => ({ t: t0, t1 }));
		calmOf.set(tl, c);
	}
	const k = lastAt(c, t);
	return k >= 0 && t < c[k]!.t1;
};

// ---- what he does ---------------------------------------------------------------

// Something he does over a span: its anim, from when to when (game ms) -
// a loop's phase on the wall clock - and his head turned (degrees: see
// PlayerState.look) or the whole of it the other way round.
export type BenchDoing = {
	anim: AnimName;
	t0: number;
	t1: number;
	look?: number;
	mirror?: boolean;
	// Up out of his chair for it.
	up?: boolean;
};

// HIS REACTION TO A PLAY OF HIS TEAM'S, OR THEIRS (or none).
// (How long each takes, ms.)
const LONG: Partial<Record<AnimName, number>> = {
	benchClap: 1700,
	benchFist: 1500,
	benchJolt: 1900,
	benchHead: 2300,
	benchDrop: 2200,
	benchUpArms: 2300,
	benchUpPoint: 2100,
	benchUpFist: 1900,
	benchUpClap: 2200,
	benchUpHead: 2200,
};
const reaction = (pid: number, p: Play): BenchDoing | undefined => {
	const r = hash(pid, Math.round(p.t), 21);
	const pick = hash(pid, Math.round(p.t), 22);
	// (Each a beat apart from the next man.)
	const delay = 60 + hash(pid, Math.round(p.t), 23) * 380;
	const doing = (anim: AnimName, up = false): BenchDoing => ({
		anim,
		t0: p.t + delay,
		t1: p.t + delay + (LONG[anim] ?? 2000) * (0.9 + 0.25 * pick),
		...(pick < 0.5 ? { mirror: true } : {}),
		...(up ? { up } : {}),
	});
	if (p.mine && p.big) {
		// Some of them up out of their chairs, the rest sat clapping or
		// thrown back in them; a few just watching on.
		if (r < 0.5) {
			const ups: AnimName[] = [
				"benchUpArms",
				"benchUpArms",
				"benchUpPoint",
				"benchUpFist",
				"benchUpClap",
				"benchUpHead",
			];
			return doing(ups[Math.floor(pick * ups.length)]!, true);
		}
		if (r < 0.9) {
			const sat: AnimName[] = [
				"benchClap",
				"benchClap",
				"benchFist",
				"benchJolt",
			];
			return doing(sat[Math.floor(pick * sat.length)]!);
		}
		return undefined;
	}
	if (p.mine) {
		// An ordinary basket: a man or two.
		return r < 0.2 ? doing(pick < 0.65 ? "benchClap" : "benchFist") : undefined;
	}
	// Theirs: most do nothing.
	return r < 0.12
		? doing("benchHead")
		: r < 0.2
			? doing("benchDrop")
			: undefined;
};

// The man sat in a seat on the bench all through a span (game ms), if
// one is: not on the floor, not on his way to the table or up for
// anything else then. (Anything two of them do together needs both.)
export type BenchSeat = (
	seat: number,
	t0: number,
	t1: number,
) => number | undefined;

// HIS REACTIONS, ONE AT A TIME: to each play in turn, unless he is still
// at the last one then (the latest few, far enough back to see a run of
// them whole - each over within a few seconds of its play).
const RUN_BACK = 15_000;
const reactionAt = (
	tl: CourtTimeline,
	pid: number,
	team: 0 | 1,
	t: number,
): BenchDoing | undefined => {
	const list = plays(tl, team);
	const k1 = lastAt(list, t);
	let k0 = k1;
	while (k0 > 0 && t - list[k0 - 1]!.t < RUN_BACK) {
		k0--;
	}
	let on: BenchDoing | undefined;
	let busy = -Infinity;
	for (let k = Math.max(0, k0); k <= k1; k++) {
		const d = reaction(pid, list[k]!);
		if (d && d.t0 - easeOf(d) >= busy) {
			on = d;
			busy = d.t1 + easeOf(d);
		}
	}
	return on && t < busy ? on : undefined;
};
// Whether he reacts to anything over a span (and so has no time for
// anything else then).
const reactsIn = (
	tl: CourtTimeline,
	pid: number,
	team: 0 | 1,
	a: number,
	b: number,
): boolean => {
	const list = plays(tl, team);
	for (let k = lastAt(list, b); k >= 0; k--) {
		const p = list[k]!;
		if (p.t < a - 4000) {
			break;
		}
		const d = reaction(pid, p);
		if (d && d.t0 - easeOf(d) < b && d.t1 + easeOf(d) > a) {
			return true;
		}
	}
	return false;
};

// THE BALL DEAD: now and then a stretch, a face wiped. (So long a slot, ms;
// how likely in one.)
const DEAD_SLOT = 7000;
const DEAD_ODDS = 0.25;
const deadAct = (
	tl: CourtTimeline,
	pid: number,
	team: 0 | 1,
	seat: number,
	t: number,
	sat: BenchSeat,
): BenchDoing | undefined => {
	const k = Math.floor((t + hash(pid, 31) * DEAD_SLOT) / DEAD_SLOT);
	const s0 = k * DEAD_SLOT - hash(pid, 31) * DEAD_SLOT;
	if (hash(pid, 32, k) >= DEAD_ODDS) {
		return undefined;
	}
	const anim: AnimName = hash(pid, 33, k) < 0.5 ? "benchStretch" : "benchWipe";
	const t0 = s0 + hash(pid, 34, k) * 2000;
	const t1 = t0 + (anim === "benchStretch" ? 3000 : 2200);
	// (Only once the ball is dead, and over before it is live again.)
	const a = t0 - ACT_EASE;
	const b = t1 + ACT_EASE;
	if (
		!deadSpan(tl, t0) ||
		!deadSpan(tl, t1) ||
		sat(seat, a, b) !== pid ||
		reactsIn(tl, pid, team, a, b)
	) {
		return undefined;
	}
	// (Nor turned to talk to the man next to him then.)
	for (
		let slot = Math.floor(a / TALK_SLOT) - 1;
		slot <= Math.floor(b / TALK_SLOT);
		slot++
	) {
		const talk = talkAct(tl, team, seat, slot, sat);
		if (talk && talk.t0 - TALK_EASE < b && talk.t1 + TALK_EASE > a) {
			return undefined;
		}
	}
	return { anim, t0, t1 };
};

// TWO NEXT TO EACH OTHER TALKING: the men sat on the bench in pairs, each
// with the man next along (past any empty chair - a man out on the floor),
// each slot paired off the other way from the last; now and then a pair of
// them turned to each other, one talking, the other nodding along. (So
// long, ms; how likely with the ball live, and dead.)
const TALK_SLOT = 11_000;
const TALK_ODDS = 0.3;
const TALK_ODDS_DEAD = 0.55;
const TALK_LOOK = 62;
// (The chairs on a bench, at the most.)
const CHAIRS = 20;
// The chairs of the men sat on a bench all through a slot, in order along
// it.
const satOf = new WeakMap<CourtTimeline, Map<number, number[]>>();
const satThrough = (
	tl: CourtTimeline,
	team: 0 | 1,
	k: number,
	sat: BenchSeat,
): number[] => {
	let m = satOf.get(tl);
	if (!m) {
		m = new Map();
		satOf.set(tl, m);
	}
	let on = m.get(k * 2 + team);
	if (!on) {
		on = [];
		for (let c = 0; c < CHAIRS; c++) {
			if (
				sat(c, k * TALK_SLOT - TALK_EASE, (k + 1) * TALK_SLOT + TALK_EASE) !==
				undefined
			) {
				on.push(c);
			}
		}
		m.set(k * 2 + team, on);
	}
	return on;
};
const talkAct = (
	tl: CourtTimeline,
	team: 0 | 1,
	seat: number,
	k: number,
	sat: BenchSeat,
): BenchDoing | undefined => {
	const on = satThrough(tl, team, k, sat);
	const j = on.indexOf(seat);
	if (j < 0) {
		return undefined;
	}
	const pair = Math.floor((j + (k % 2)) / 2);
	const first = pair * 2 - (k % 2);
	const other = on[j === first ? first + 1 : first];
	if (other === undefined) {
		return undefined;
	}
	const key = team * 97 + pair;
	const s0 = k * TALK_SLOT;
	const odds = deadSpan(tl, s0 + TALK_SLOT / 2) ? TALK_ODDS_DEAD : TALK_ODDS;
	if (hash(key, 41, k) >= odds) {
		return undefined;
	}
	const t0 = s0 + 600 + hash(key, 42, k) * 2500;
	const t1 = t0 + 3500 + hash(key, 43, k) * 4000;
	// (Neither taken up with a play then.)
	const a = t0 - TALK_EASE;
	const b = t1 + TALK_EASE;
	for (const c of [seat, other]) {
		if (reactsIn(tl, sat(c, a, b)!, team, a, b)) {
			return undefined;
		}
	}
	// (The one further along the bench is further along the floor - to his
	// right as he faces it, his head turned that way: round the way his yaw
	// turns less.)
	const talker =
		hash(key, 44, k) < 0.5 ? Math.min(seat, other) : Math.max(seat, other);
	return {
		anim: seat === talker ? "benchTalk" : "benchNod",
		t0,
		t1,
		look: other > seat ? -TALK_LOOK : TALK_LOOK,
	};
};

// WHAT HE IS DOING AT t, if anything besides watching: his reaction to the
// last play (if it is still on), else a dead-ball thing, else talking. The
// latest one that covers t, from a little before it on (to blend out of).
export const benchDoing = (
	tl: CourtTimeline,
	pid: number,
	team: 0 | 1,
	seat: number,
	t: number,
	sat: BenchSeat,
): BenchDoing | undefined => {
	const react = reactionAt(tl, pid, team, t);
	if (react && t >= react.t0) {
		return react;
	}
	const dead = deadAct(tl, pid, team, seat, t, sat);
	if (dead && t >= dead.t0 && t < dead.t1 + easeOf(dead)) {
		return dead;
	}
	// (This slot's, or the last's still going.)
	const k = Math.floor(t / TALK_SLOT);
	for (const slot of [k, k - 1]) {
		const talk = talkAct(tl, team, seat, slot, sat);
		if (talk && t >= talk.t0 && t < talk.t1 + easeOf(talk)) {
			return talk;
		}
	}
	return undefined;
};

// How a bench man is posed at t, eased in and out of what he was before.
export type BenchPose = {
	anim: AnimName;
	phase: number;
	from?: Blend;
	mirror?: boolean;
};
// HOW HE IS AT t ON THE BENCH: watching his way, or doing something, blended
// into it and out of it - and his head turned to the man he talks to, and
// how far (0 to 1) that is in place of following the ball.
export const benchLife = (
	tl: CourtTimeline,
	pid: number,
	team: 0 | 1,
	seat: number,
	t: number,
	now: number,
	sat: BenchSeat,
): BenchPose & { look: number; lookW: number } => {
	const watching = benchWatching(pid, t, now);
	const d = benchDoing(tl, pid, team, seat, t, sat);
	if (!d || t < d.t0) {
		return { ...watching, look: 0, lookW: 0 };
	}
	const a = ANIMS[d.anim];
	const doing = {
		anim: d.anim,
		phase:
			a.kind === "act"
				? Math.min(1, Math.max(0, (t - d.t0) / (d.t1 - d.t0)))
				: loopPhase(d.anim, now, pid),
		...(d.mirror ? { mirror: true } : {}),
	};
	const ease = easeOf(d);
	const inW = smooth(1 - (t - d.t0) / ease);
	const outW = smooth((t - d.t1) / ease);
	// (Turned to the man he talks to over the same moment.)
	const lookW = d.look === undefined ? 0 : 1 - Math.max(inW, outW);
	const look = d.look ?? 0;
	if (t >= d.t1) {
		// Done: back to watching, out of it.
		return under(watching, { ...doing, w: 1 - outW }, look, lookW);
	}
	return {
		...doing,
		...(inW > 0 ? { from: { ...watching, w: inW } } : {}),
		look,
		lookW,
	};
};
const smooth = (x: number): number => {
	const e = Math.min(1, Math.max(0, x));
	return e * e * (3 - 2 * e);
};
const under = (
	top: BenchPose,
	m: Blend,
	look: number,
	lookW: number,
): BenchPose & { look: number; lookW: number } => ({
	...underEase(top, m),
	look,
	lookW,
});

// A pose with what it eases out of under it too, as much as `m.w` of it
// still showing: posed as `top` (itself perhaps still easing out of the
// last), then that much of `m` over it. (A blend's own blend is in it
// first: `top` easing out of B by wl, under M by wm, is `top` easing out of
// M by 1 - (1 - wm)(1 - wl), and M out of B by what of B is left in that.)
export const underEase = (top: BenchPose, m: Blend): BenchPose => {
	if (m.w <= 0) {
		return top;
	}
	const b = top.from;
	if (!b || b.w <= 0) {
		return { ...top, from: m };
	}
	const w1 = 1 - (1 - m.w) * (1 - b.w);
	return {
		...top,
		from: { ...m, w: w1, from: { ...b, w: ((1 - m.w) * b.w) / w1 } },
	};
};
