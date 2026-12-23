// OFF HIS FEET. A man caught or knocked off balance goes the way it took
// him, as real men do (see moves/falls.ts, from game film): back on his
// heels and caught, a hand down to the floor, or all the way down onto his
// seat - his own pace carrying him on into it - up off the floor, and back
// at a run to where the play has him by then.
//
// This is the whole of one man's going, laid into the play: which way he
// goes, where that takes him, and his way back. What it takes to put him
// there is for whatever does it to say (a crossover: see beaten.ts).

import type { Act, CourtTimeline, Move, Track } from "./director.ts";
import {
	evalPlayer,
	floorSpotOf,
	forgetRuns,
	forgetTurns,
	SEP_MS,
} from "./evaluate.ts";
import {
	type Fell,
	fellMs,
	goneAt,
	spreadAt,
	type TakeName,
	TAKES,
} from "./moves/falls.ts";
import { bodyOf } from "./poses.ts";
import { type Sample, STEP_MS, toMoves } from "./stepper.ts";

type Pt = { x: number; y: number };

// How badly: a step to catch himself, a hand to the floor, or right down.
// Or knocked back, going too fast for his feet, and still on them: "reel".
export type HowBad = "step" | "hand" | "down" | "reel";
export type Falling = {
	// Only so far round from the way it takes him (radians, to his right): so
	// as not to go down in somebody's way (see roomFor).
	aside?: number;
	// The way his body goes over (any length; court feet), and how badly.
	toward: Pt;
	bad: HowBad;
	// Knocked back: no further than this (feet), and this much sooner on his
	// feet again (1: as it takes him).
	room?: number;
	brake?: number;
	// Sat there looking on this much longer than he need be (ms).
	rest?: number;
};

const DEG = Math.PI / 180;
// The way each goes, from the way he faces as he loses it (round to his
// right; the other way round, to his left).
const WAY: Record<TakeName, number> = {
	down: -157 * DEG,
	rock: -146 * DEG,
	hand: 90 * DEG,
	hands: 0,
	reel: Math.PI,
};
// Thrown further round than the filmed man, to go the way he is going to,
// no more than this.
const ROUND_MOST = 45 * DEG;
// The pace he has that the filmed man had not goes out of him like this
// (s): his feet sliding under him, no harder than shoes hold a floor.
const SKID_S = 0.2;
// KNOCKED BACK, STILL ON HIS FEET. His weight is out behind them: he can't
// slow till they have stepped back under it - longer, the faster he was
// knocked (s, and s a ft/s) - and then does, as hard as a man going backwards
// can (ft/s2), and stands up out of it (ms).
const UNDER_S = 0.1;
const UNDER_PACE = 0.02;
const REEL_SLOWS = 14;
const REEL_UP = 160;
// (His arms and his back are thrown till this long after they are under.)
const REEL_THROWN = 260;
export const reeling = (
	v: number,
	room = Infinity,
	brake = 1,
): { ms: number; thrown: number; far: (ms: number) => number } => {
	let under = (UNDER_S + UNDER_PACE * v) / brake;
	let slows = REEL_SLOWS * brake;
	const far = v * under + v ** 2 / (2 * slows);
	if (far > room) {
		under *= room / far;
		slows *= far / room;
	}
	return {
		ms: (under + v / slows) * 1000 + REEL_UP,
		thrown: under * 1000 + REEL_THROWN,
		far: (ms) => {
			const s = Math.max(0, ms / 1000);
			const b = Math.min(v / slows, Math.max(0, s - under));
			return v * (Math.min(s, under) + b) - (slows * b * b) / 2;
		},
	};
};
// Thrown back and right down: how far he goes, by the pace he has, and how
// much of what the filmed man went he has the room for - his feet gone from
// under him, in the air and then on his seat (till SAT_MS). Undefined: not
// enough of it.
const SAT_MS = 700;
const SHORTEST = 0.45;
export const thrownDown = (
	v: number,
	rest = 0,
	room = Infinity,
): { ms: number; short: number; far: (ms: number) => number } | undefined => {
	const fell: Fell = { take: "down", yaw: 0, rest };
	const filmed = (t: number) => {
		const g = goneAt(fell, t, false);
		return Math.hypot(g.f, g.s);
	};
	const skids = SKID_S * (v - (filmed(2 * STEP_MS) * 1000) / (2 * STEP_MS));
	const short = Math.min(
		1,
		1 + (room - skids - filmed(fellMs(fell))) / filmed(SAT_MS),
	);
	if (short < SHORTEST) {
		return undefined;
	}
	const film = (t: number) =>
		filmed(t) - (1 - short) * filmed(Math.min(t, SAT_MS));
	const more = v - (film(2 * STEP_MS) * 1000) / (2 * STEP_MS);
	return {
		ms: fellMs(fell),
		short,
		far: (ms) =>
			film(Math.max(0, ms)) +
			more * SKID_S * (1 - Math.exp(-Math.max(0, ms) / 1000 / SKID_S)),
	};
};
// His way back: no faster than he runs, getting going and turning no harder
// than he can (feet a second, and a second more of it) - and as soon as he
// can be where the play will have him by then, going as it has him going.
// (Looked for from this soon to this long after he is up, this far apart,
// ms.)
const BACK_TOP = 17;
const BACK_PUSH = 20;
const BACK_LEAST = 300;
const BACK_MOST = 9000;
const BACK_STEP = 2 * STEP_MS;
// (Laid as he went, curves and all: see stepper.ts toMoves.)
const CURVED = 0.03;

const wrap = (a: number) => {
	const r = a % (2 * Math.PI);
	return r > Math.PI ? r - 2 * Math.PI : r < -Math.PI ? r + 2 * Math.PI : r;
};
const clamp = (v: number, lo: number, hi: number) =>
	Math.min(hi, Math.max(lo, v));

// WHICH WAY HE GOES DOWN: the takes that go near enough the way it took him,
// as he was facing, one way round or the other.
const goes = (
	rel: number,
	bad: HowBad,
): { take: TakeName; left: boolean; round: number }[] => {
	const off = Math.abs(rel);
	const take: TakeName =
		off < 50 * DEG
			? "hands"
			: bad === "hand" && off < 125 * DEG
				? "hand"
				: bad === "step"
					? "rock"
					: "down";
	const ways = [false, true].map((left) => ({
		take,
		left,
		round: wrap(rel - WAY[take] * (left ? -1 : 1)),
	}));
	ways.sort((a, b) => Math.abs(a.round) - Math.abs(b.round));
	return ways
		.filter((w, i) => i === 0 || Math.abs(w.round) <= ROUND_MOST)
		.map((w) => ({ ...w, round: clamp(w.round, -ROUND_MOST, ROUND_MOST) }));
};
// (Of two ways round, the one that has him coming up nearer the way he goes
// next: this much of what he would have left to turn counts, to how far
// round he is thrown.)
const TURN_COUNTS = 0.4;
const FAR_OFF = 3;
const NEXT_MS = 600;

// His legs, of a typical man's: how far the filmed man's going takes him.
const TYPICAL_HIPS = bodyOf().hipH;
const legsOf = (tl: CourtTimeline, pid: number): number => {
	const inches = tl.gaits?.get(pid)?.inches;
	return inches === undefined ? 1 : bodyOf(inches).hipH / TYPICAL_HIPS;
};

// What he does by his pace alone.
const gait = (v: number): Move["anim"] =>
	v < 4.5 ? "walk" : v < 9 ? "jog" : v < 15 ? "run" : "sprint";

// THE SHORTEST WAY BACK from where he is up, going as he is then: every
// STEP_MS of it. He sees where the play is going and cuts across to it.
const shortestBack = (
	tr: Track,
	up: number,
	P: Pt,
	V: Pt,
): Sample[] | undefined => {
	for (let ms = BACK_LEAST; ms <= BACK_MOST; ms += BACK_STEP) {
		const A = floorSpotOf(tr, up + ms);
		const N = floorSpotOf(tr, up + ms + STEP_MS);
		if (!A || !N) {
			return undefined;
		}
		const T = ms / 1000;
		const W = {
			x: ((N.x - A.x) * 1000) / STEP_MS,
			y: ((N.y - A.y) * 1000) / STEP_MS,
		};
		// (From the one, going so, to the other, going so: a curve with the
		// least push it takes, start to end.)
		const cx = curve(P.x, V.x, A.x, W.x, T);
		const cy = curve(P.y, V.y, A.y, W.y, T);
		// (The push goes evenly from one end to the other: most at an end.)
		if (Math.max(cx.push(0, cy), cx.push(T, cy)) > BACK_PUSH) {
			continue;
		}
		let top = 0;
		for (let k = 1; k < 12; k++) {
			top = Math.max(top, cx.pace((k * T) / 12, cy));
		}
		if (top > Math.max(BACK_TOP, Math.hypot(W.x, W.y))) {
			continue;
		}
		return Array.from({ length: ms / STEP_MS + 1 }, (_, k) => {
			const t = (k * STEP_MS) / 1000;
			return { t: up + k * STEP_MS, x: cx.at(t), y: cy.at(t), vx: 0, vy: 0 };
		});
	}
	return undefined;
};
type Curve = {
	c: number;
	d: number;
	v: number;
	at: (t: number) => number;
	pace: (t: number, o: Curve) => number;
	push: (t: number, o: Curve) => number;
};
const curve = (
	p: number,
	v: number,
	q: number,
	w: number,
	T: number,
): Curve => {
	const c = (3 * (q - p)) / T ** 2 - (2 * v + w) / T;
	const d = (-2 * (q - p)) / (T * T * T) + (v + w) / (T * T);
	return {
		c,
		d,
		v,
		at: (t) => p + v * t + c * t * t + d * t * t * t,
		pace: (t, o) =>
			Math.hypot(
				v + 2 * c * t + 3 * d * t * t,
				o.v + 2 * o.c * t + 3 * o.d * t * t,
			),
		push: (t, o) => Math.hypot(2 * c + 6 * d * t, 2 * o.c + 6 * o.d * t),
	};
};

export type Lost = {
	act: Act;
	// On his feet again, and back where the play has him.
	up: number;
	back: number;
	// Every STEP_MS from when it took him.
	way: Sample[];
};

const howHeReels = (
	tr: Track,
	at: number,
	yaw: number,
	P: Pt,
	B: Pt,
	room: number | undefined,
	brake: number | undefined,
): Lost | undefined => {
	const secs = STEP_MS / 1000;
	const vx = (P.x - B.x) / secs;
	const vy = (P.y - B.y) / secs;
	const v = Math.hypot(vx, vy);
	if (v < 1) {
		return undefined;
	}
	const { ms: till, thrown, far } = reeling(v, room, brake);
	const n = Math.ceil(till / STEP_MS);
	const up = at + n * STEP_MS;
	const way: Sample[] = [];
	for (let i = 0; i < n; i++) {
		const d = far(i * STEP_MS) / v;
		way.push({
			t: at + i * STEP_MS,
			x: P.x + vx * d,
			y: P.y + vy * d,
			vx: 0,
			vy: 0,
		});
	}
	const end = far(n * STEP_MS) / v;
	const wayBack = shortestBack(
		tr,
		up,
		{ x: P.x + vx * end, y: P.y + vy * end },
		{ x: 0, y: 0 },
	);
	if (!wayBack) {
		return undefined;
	}
	way.push(...wayBack);
	const act: Act = {
		t0: at,
		t1: at + Math.min(thrown, n * STEP_MS),
		anim: "reel",
		fell: { take: "reel", yaw, ms: thrown },
		look: { x: P.x - (vx * 12) / v, y: P.y - (vy * 12) / v },
	};
	return { act, up, back: way.at(-1)!.t, way };
};

// HOW IT GOES, worked out and nothing laid: undefined if he is not on the
// floor for all of it.
export const howHeFalls = (
	tl: CourtTimeline,
	tr: Track,
	at: number,
	{ toward, bad, rest, aside = 0, room, brake }: Falling,
): Lost | undefined => {
	const P = floorSpotOf(tr, at);
	const B = floorSpotOf(tr, at - STEP_MS);
	if (!P || !B) {
		return undefined;
	}
	const { yaw } = evalPlayer(tl, tr.pid, at);
	if (bad === "reel") {
		return howHeReels(tr, at, yaw, P, B, room, brake);
	}
	const rel = wrap(Math.atan2(toward.y, toward.x) + aside - yaw);
	const k = legsOf(tl, tr.pid);
	// (Short of what the filmed man went, if there is not the room.)
	const short =
		bad === "down" && room !== undefined
			? (thrownDown(
					Math.hypot(P.x - B.x, P.y - B.y) / (STEP_MS / 1000),
					rest,
					room,
				)?.short ?? SHORTEST)
			: 1;
	const tries = goes(rel, bad).map(({ take, left, round }) => {
		const fell: Fell = {
			take,
			yaw,
			round,
			...(rest && "rest" in TAKES[take] ? { rest } : {}),
		};
		// Where the filmed man went, thrown round as he is.
		const c = Math.cos(yaw + round);
		const s = Math.sin(yaw + round);
		const filmed = (t: number): Pt => {
			const g = goneAt(fell, t, left);
			return { x: k * (g.f * c + g.s * s), y: k * (g.f * s - g.s * c) };
		};
		const film = (t: number): Pt => {
			const a = filmed(t);
			if (short === 1) {
				return a;
			}
			const b = filmed(Math.min(t, SAT_MS));
			return { x: a.x - (1 - short) * b.x, y: a.y - (1 - short) * b.y };
		};
		const ms = fellMs(fell);
		const E = film(ms);
		const N = floorSpotOf(tr, at + ms + NEXT_MS);
		const dx = N ? N.x - P.x - E.x : 0;
		const dy = N ? N.y - P.y - E.y : 0;
		const next =
			Math.hypot(dx, dy) > FAR_OFF
				? Math.atan2(dy, dx)
				: evalPlayer(tl, tr.pid, at + ms).yaw;
		const turn = wrap(next - yaw - round - goneAt(fell, ms, left).turn);
		return {
			fell,
			left,
			film,
			ms,
			cost: Math.abs(round) + TURN_COUNTS * Math.abs(turn),
		};
	});
	const { fell, left, film, ms } = tries.reduce((a, b) =>
		b.cost < a.cost ? b : a,
	);
	const up = at + ms;
	const act: Act = {
		t0: at,
		t1: up,
		anim: "offFeet",
		fell,
		...(left ? { mirror: true as const } : {}),
	};
	const secs = STEP_MS / 1000;
	const F = film(2 * STEP_MS);
	const ex = (P.x - B.x) / secs - F.x / (2 * secs);
	const ey = (P.y - B.y) / secs - F.y / (2 * secs);
	const way: Sample[] = [];
	const put = (t: number, x: number, y: number) =>
		way.push({ t, x, y, vx: 0, vy: 0 });
	const spot = (t: number): Pt => {
		const g = film(t);
		const w = SKID_S * (1 - Math.exp(-t / 1000 / SKID_S));
		return { x: P.x + g.x + ex * w, y: P.y + g.y + ey * w };
	};
	for (let t = at; t < up; t += STEP_MS) {
		const q = spot(t - at);
		put(t, q.x, q.y);
	}
	// Back to it.
	const q1 = spot(ms);
	const q0 = spot(ms - STEP_MS);
	const v1 = { x: (q1.x - q0.x) / secs, y: (q1.y - q0.y) / secs };
	const wayBack = shortestBack(tr, up, q1, v1);
	if (!wayBack) {
		return undefined;
	}
	way.push(...wayBack);
	return { act, up, back: way.at(-1)!.t, way };
};

// ROOM TO GO DOWN IN. How near anybody else comes to him - his hips, his
// hands and feet, his head - from when it takes him till he is up (feet, to
// the middle of the other man).
// (Not as it begins: he is on his feet yet, a man among others.)
const ROOM_MS = 100;
const ROOM_FROM = 200;
export const roomFor = (
	tl: CourtTimeline,
	tr: Track,
	{ act, up, way }: Lost,
): number => {
	const { yaw, round = 0 } = act.fell!;
	const left = act.mirror === true;
	const k = legsOf(tl, tr.pid);
	let least = Infinity;
	for (
		let i = ROOM_FROM / STEP_MS;
		i < way.length && way[i]!.t <= up;
		i += ROOM_MS / STEP_MS
	) {
		const q = way[i]!;
		const near = [...tl.tracks.values()].flatMap((o) => {
			const O = o === tr || o.pid < 0 ? undefined : floorSpotOf(o, q.t);
			return O && Math.hypot(O.x - q.x, O.y - q.y) < 8 ? [O] : [];
		});
		if (near.length === 0) {
			continue;
		}
		const ms = q.t - act.t0;
		const turned = yaw + round + goneAt(act.fell!, ms, left).turn;
		const c = k * Math.cos(turned);
		const s = k * Math.sin(turned);
		for (const p of [{ f: 0, r: 0 }, ...spreadAt(act.fell!, ms, left)]) {
			const x = q.x + p.f * c - p.r * s;
			const y = q.y + p.f * s + p.r * c;
			for (const O of near) {
				least = Math.min(least, Math.hypot(O.x - x, O.y - y));
			}
		}
	}
	return least;
};

// HE GOES. When he is back in the play (ms), or undefined and nothing
// changed: he is not on the floor for all of it.
export const fallsOn = (
	tl: CourtTimeline,
	tr: Track,
	at: number,
	how: Falling,
	lost = howHeFalls(tl, tr, at, how),
): number | undefined => {
	if (!lost) {
		return undefined;
	}
	const { act, way } = lost;
	// Laid from the start of the run he is on then to the end of the one he
	// comes back into - and of any ease aside he is on at either end: what
	// is left of each as it was.
	let from = at;
	let to = lost.back;
	for (let again = true; again;) {
		again = false;
		const hold = (t0: number, t1: number) => {
			if (t0 < to && t1 > from && (t0 < from || t1 > to)) {
				from = Math.min(from, t0);
				to = Math.max(to, t1);
				again = true;
			}
		};
		for (const m of tr.moves) {
			hold(m.t0, m.t1);
		}
		for (const n of tr.nudges ?? []) {
			hold(n.t0, n.t1);
		}
		for (const q of tr.sep ?? []) {
			hold(q.t0, q.t0 + (q.dx.length - 1) * SEP_MS);
		}
	}
	const was = tr.moves;
	const s: Sample[] = [];
	const asWas = (t0: number, t1: number) => {
		for (let t = t0; t < t1 - 1; t += STEP_MS) {
			const q = floorSpotOf(tr, t);
			if (q) {
				s.push({ t, ...q, vx: 0, vy: 0 });
			}
		}
	};
	asWas(from, at);
	s.push(...way);
	asWas(lost.back + STEP_MS, to);
	const end = floorSpotOf(tr, to);
	if (end && to > s.at(-1)!.t) {
		s.push({ t: to, ...end, vx: 0, vy: 0 });
	}
	for (let i = 0; i < s.length; i++) {
		const a = s[Math.max(0, i - 1)]!;
		const b = s[Math.min(s.length - 1, i + 1)]!;
		s[i]!.vx = ((b.x - a.x) / (b.t - a.t)) * 1000;
		s[i]!.vy = ((b.y - a.y) / (b.t - a.t)) * 1000;
	}
	const animAt = (t: number): Pick<Move, "anim" | "face"> | undefined => {
		if (t >= at && t < lost.back) {
			const q = s.find((p) => p.t >= t) ?? s.at(-1)!;
			if (act.anim === "reel" && t < lost.up) {
				return { anim: "back", face: act.look!.x > way[0]!.x ? 1 : -1 };
			}
			return { anim: gait(Math.hypot(q.vx, q.vy)) };
		}
		const m = was.findLast((p) => p.t0 <= t);
		return m && { anim: m.anim, ...(m.face ? { face: m.face } : {}) };
	};
	const fresh = toMoves(s, animAt, undefined, true, CURVED);
	forgetRuns([tr]);
	tr.moves = [
		...was.filter((m) => m.t1 <= from),
		...fresh,
		...was.filter((m) => m.t0 >= to),
	];
	tr.nudges = tr.nudges?.filter((n) => n.t1 <= from || n.t0 >= to);
	tr.sep = tr.sep?.filter(
		(q) => q.t0 + (q.dx.length - 1) * SEP_MS <= from || q.t0 >= to,
	);
	// Nothing else done till he is back in it, nor said with an arm.
	tr.acts = [
		...tr.acts
			.filter((a) => a.t0 < at || a.t0 >= lost.back)
			.map((a) => (a.t0 < at && a.t1 > at ? { ...a, t1: at } : a)),
		act,
	].sort((a, b) => a.t0 - b.t0);
	tr.arms = tr.arms.filter((a) => a.t1 <= at || a.t0 >= lost.back);
	forgetTurns([tr]);
	return lost.back;
};
