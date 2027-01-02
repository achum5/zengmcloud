// OFF HIS FEET. A man caught or knocked off balance goes the way it took
// him, as real men do (see moves/falls.ts, from game film): back on his
// heels and caught, a hand down to the floor, or all the way down onto his
// seat - his own pace carrying him on into it - up off the floor, and back
// at a run to where the play has him by then.
//
// This is the whole of one man's going, laid into the play: which way he
// goes, where that takes him, and his way back. What it takes to put him
// there is for whatever does it to say (a crossover: see beaten.ts).

import type { Act, BallSeg, CourtTimeline, Move, Track } from "./director.ts";
import {
	floorSpotOf,
	forgetRuns,
	forgetTurns,
	SEP_MS,
	turnedTo,
	yawTarget,
} from "./evaluate.ts";
import {
	type Fell,
	fellMs,
	type Gone,
	goneAt,
	spreadAt,
	type TakeName,
	TAKES,
} from "./moves/falls.ts";
import { hash01 } from "./hash01.ts";
import { bodyOf } from "./poses.ts";
import { type Sample, STEP_MS, toMoves } from "./stepper.ts";
import { clipTill, PUT_MS, shotSince } from "./withinShot.ts";

type Pt = { x: number; y: number };

// How badly: a step to catch himself, a hand to the floor, or right down.
// Or knocked back, going too fast for his feet, and still on them: "reel".
// Or hit in the chest and right over onto his back: "flat".
export type HowBad = "step" | "hand" | "down" | "reel" | "flat";
export type Falling = {
	// Only so far round from the way it takes him (radians, to his right): so
	// as not to go down in somebody's way (see roomFor).
	aside?: number;
	// The way his body goes over (any length; court feet), and how badly.
	toward: Pt;
	bad: HowBad;
	// Out of the air: hit as he came down.
	air?: boolean;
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
	hand: -50 * DEG,
	hands: 10 * DEG,
	belly: 9 * DEG,
	side: 17 * DEG,
	sat: -173 * DEG,
	reel: Math.PI,
	dive: 0,
	over: 0,
	flat: Math.PI,
	shoved: 98 * DEG,
	seat: -164 * DEG,
	back: 20 * DEG,
	legsUp: 176 * DEG,
	laps: 0,
	pulls: 0,
	row: 0,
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
// under him, in the air and then on his seat, or on over onto his back (till
// SLID_MS). Undefined: not enough of it. (Over onto his back, he goes as far
// as he was hit hard enough to: FLAT_PACE, all the way, ft/s.)
const SLID_MS = 700;
const slidMs = (take: TakeName): number => {
	const t = TAKES[take];
	return "slid" in t ? t.slid : SLID_MS;
};
const SHORTEST = 0.45;
const FLAT_PACE = 10;
export const thrownDown = (
	v: number,
	rest = 0,
	room = Infinity,
	take: TakeName = "down",
): { ms: number; short: number; far: (ms: number) => number } | undefined => {
	const fell: Fell = { take, yaw: 0, rest };
	const slid = slidMs(take);
	const filmed = (t: number) => {
		const g = goneAt(fell, t, false);
		return Math.hypot(g.f, g.s);
	};
	const skids = SKID_S * (v - (filmed(2 * STEP_MS) * 1000) / (2 * STEP_MS));
	const short = Math.min(
		slid > SLID_MS ? Math.max(SHORTEST, Math.min(1, v / FLAT_PACE)) : 1,
		1 + (room - skids - filmed(fellMs(fell))) / filmed(slid),
	);
	if (short < SHORTEST) {
		return undefined;
	}
	const film = (t: number) =>
		filmed(t) - (1 - short) * filmed(Math.min(t, slid));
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

// WHICH WAY HE GOES DOWN: of the men filmed going as badly as that, the one
// who went the way it takes him, from the way he was facing and at the pace he
// has - one way round or the other - and who comes up nearest the way he goes
// next. No two men go down alike: among those as near it, his own.
const GOING: Record<Exclude<HowBad, "reel">, readonly TakeName[]> = {
	step: ["rock", "hands"],
	hand: ["hand", "hands", "down"],
	down: ["down", "shoved", "back", "belly", "hands", "seat"],
	flat: ["flat", "legsUp"],
};
// (And out of the air, off men who were.)
const LANDING: Partial<typeof GOING> = {
	down: ["side", "sat", "seat", "shoved", "belly", "down"],
	flat: ["sat", "legsUp", "side"],
};
// (What each counts, to a radian further round than the filmed man he is
// thrown: a radian left to turn once he is up, a ft/s faster or slower than the
// filmed man, and what he is like.)
const TURN_COUNTS = 0.4;
const PACE_COUNTS = 0.03;
const OWN_COUNTS = 0.5;
const FAR_OFF = 3;
const NEXT_MS = 600;
// (Each filmed man's pace as he lost it, ft/s.)
const paces = new Map<TakeName, number>();
const paceOf = (take: TakeName): number => {
	let v = paces.get(take);
	if (v === undefined) {
		const g = goneAt({ take, yaw: 0 }, 2 * STEP_MS, false);
		v = (Math.hypot(g.f, g.s) * 1000) / (2 * STEP_MS);
		paces.set(take, v);
	}
	return v;
};
type Goes = { take: TakeName; left: boolean; round: number; cost: number };
const goes = (
	rel: number,
	bad: Exclude<HowBad, "reel">,
	v: number,
	own: (k: number) => number,
	air: boolean,
	only?: TakeName,
): Goes[] => {
	const going = (air ? LANDING[bad] : undefined) ?? GOING[bad];
	const ways = (only ? [only] : going).flatMap((take, k) =>
		[false, true].map((left): Goes => {
			const round = wrap(rel - WAY[take] * (left ? -1 : 1));
			return {
				take,
				left,
				round,
				cost:
					PACE_COUNTS * Math.abs(v - paceOf(take)) + OWN_COUNTS * own(k + 1),
			};
		}),
	);
	ways.sort((a, b) => Math.abs(a.round) - Math.abs(b.round));
	return ways
		.filter((w, i) => i === 0 || Math.abs(w.round) <= ROUND_MOST)
		.map((w) => ({ ...w, round: clamp(w.round, -ROUND_MOST, ROUND_MOST) }));
};

// His legs, of a typical man's: how far the filmed man's going takes him.
const TYPICAL_HIPS = bodyOf().hipH;
export const legsOf = (tl: CourtTimeline, pid: number): number => {
	const inches = tl.gaits?.get(pid)?.inches;
	return inches === undefined ? 1 : bodyOf(inches).hipH / TYPICAL_HIPS;
};

// What he does by his pace alone.
const gait = (v: number): Move["anim"] =>
	v < 4.5 ? "walk" : v < 9 ? "jog" : v < 15 ? "run" : "sprint";

// THE SHORTEST WAY BACK from where he is up, going as he is then: every
// STEP_MS of it. He sees where the play is going and cuts across to it.
export const shortestBack = (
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
	const d = (-2 * (q - p)) / (T * T * T) + (v + w) / T ** 2;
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
	// (And what has him on his feet, if his own hands don't.)
	then?: Act;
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

// (Which way he is turned at `t`, worked out once however many ways down are
// tried from there: his runs and what he does as they are.)
const turns = new WeakMap<
	Track,
	{ moves: Move[]; acts: Act[]; n: number; yaw: Map<number, number> }
>();
const turnedAt = (tl: CourtTimeline, tr: Track, t: number): number => {
	let k = turns.get(tr);
	if (k?.moves !== tr.moves || k.acts !== tr.acts || k.n !== tr.acts.length) {
		k = { moves: tr.moves, acts: tr.acts, n: tr.acts.length, yaw: new Map() };
		turns.set(tr, k);
	}
	let yaw = k.yaw.get(t);
	if (yaw === undefined) {
		yaw = turnedTo(tl, tr, t);
		k.yaw.set(t, yaw);
	}
	return yaw;
};

// HOW IT GOES, worked out and nothing laid: undefined if he is not on the
// floor for all of it.
export const howHeFalls = (
	tl: CourtTimeline,
	tr: Track,
	at: number,
	{ toward, bad, rest, aside = 0, room, brake, air = false }: Falling,
): Lost | undefined => {
	const P = floorSpotOf(tr, at);
	const B = floorSpotOf(tr, at - STEP_MS);
	if (!P || !B) {
		return undefined;
	}
	const yaw = turnedAt(tl, tr, at);
	if (bad === "reel") {
		return howHeReels(tr, at, yaw, P, B, room, brake);
	}
	const rel = wrap(Math.atan2(toward.y, toward.x) + aside - yaw);
	const k = legsOf(tl, tr.pid);
	const v = Math.hypot(P.x - B.x, P.y - B.y) / (STEP_MS / 1000);
	// (Only so much room: as whoever laid him out worked it out, see
	// thrownDown.)
	const only = bad === "down" && room !== undefined ? "down" : undefined;
	const tries = goes(
		rel,
		bad,
		v,
		(i) => hash01(tr.pid * 31 + i, Math.round(at / 37)),
		air,
		only,
	).map(({ take, left, round, cost }) => {
		// (Short of what the filmed man went, if there is not the room.)
		const short =
			only || bad === "flat"
				? (thrownDown(v, rest, room, take)?.short ?? SHORTEST)
				: 1;
		const slid = slidMs(take);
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
			const b = filmed(Math.min(t, slid));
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
				: yawTarget(tl, tr, at + ms);
		const turn = wrap(next - yaw - round - goneAt(fell, ms, left).turn);
		return {
			fell,
			left,
			film,
			ms,
			cost: cost + Math.abs(round) + TURN_COUNTS * Math.abs(turn),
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

// OFF HIS FEET ON PURPOSE. From where he was going at `from`, at a run to
// where he leaves them at `off`, low and out along the way he dives, down and
// along the floor - and back up, and back to it. The dive is so that his
// leading hand is at `reach` at `touch`; `carry`: how fast he goes into it, to
// the filmed man. (Undefined: no man could get there so.)
//
// Or into the seats round it, by "laps" and "row": it is his hips that are at
// `reach` then - down among the people there, or over them on his feet.
export type Dive = {
	take: "dive" | "over" | "laps" | "row";
	from: number;
	touch: number;
	reach: Pt;
	// The way he goes (radians, across the court).
	way: number;
	carry: number;
	left: boolean;
	rest?: number;
};
// (How long after he leaves his feet - or starts to stop - he is there: ms.
// In the seats on his feet, half way through the time he is stood in among
// them: he is still on his way in before that, the way he came.)
export const REACHED_MS: Record<Dive["take"], number> = {
	dive: 755,
	over: 755,
	laps: 1100,
	row: 1200,
};
// Pushing off, turning and stopping no harder than this going after a ball
// (ft/s2), nor faster than this (ft/s).
const AFTER_PUSH = 24;
const AFTER_TOP = 21;
// (A typical man's, straight ahead along the x: where he is, his leading
// hand by REACHED_MS - or his hips, if it is they that get there - and how he
// is going as he starts, and at his fastest.)
const divings = new Map<
	string,
	{ turn: number; hips: number; hand: number; pace: number; top: number }
>();
const divingOf = (take: Dive["take"]) => {
	let d = divings.get(take);
	if (!d) {
		const fell: Fell = { take, yaw: 0 };
		const g = goneAt(fell, REACHED_MS[take], false);
		const hips = Math.hypot(g.f, g.s);
		const c = Math.cos(g.turn);
		const s = Math.sin(g.turn);
		// (Which way he goes, from the way he faces: to his right.)
		const turn = Math.atan2(-g.s, g.f);
		const along = (f: number, r: number) =>
			f * Math.cos(turn) + r * Math.sin(turn);
		const hand =
			take === "laps" || take === "row"
				? hips
				: Math.max(
						...spreadAt(fell, REACHED_MS[take], false)
							.slice(0, 2)
							.map((p) =>
								along(g.f + p.f * c - p.r * s, -g.s + p.f * s + p.r * c),
							),
					);
		const e = goneAt(fell, 2 * STEP_MS, false);
		d = {
			turn,
			hips,
			hand,
			pace: (Math.hypot(e.f, e.s) * 1000) / (2 * STEP_MS),
			top: 0,
		};
		for (let t = 2 * STEP_MS; t <= REACHED_MS[take]; t += STEP_MS) {
			const a = goneAt(fell, t - 2 * STEP_MS, false);
			const b = goneAt(fell, t, false);
			d.top = Math.max(
				d.top,
				(Math.hypot(b.f - a.f, b.s - a.s) * 1000) / (2 * STEP_MS),
			);
		}
		divings.set(take, d);
	}
	return d;
};
// (Going after it from `from`: how he is going then looked at once, for
// however many ways to it are tried from there.)
export const divesFrom = (
	tl: CourtTimeline,
	tr: Track,
	{ take, from, left, rest }: Pick<Dive, "take" | "from" | "left" | "rest">,
) => {
	const P = floorSpotOf(tr, from);
	const B = floorSpotOf(tr, from - STEP_MS);
	const k = legsOf(tl, tr.pid);
	const fell0: Fell = { take, yaw: 0, ...(rest ? { rest } : {}) };
	const ms = fellMs(fell0);
	const gone = Array.from({ length: Math.ceil(ms / STEP_MS) + 1 }, (_, i) =>
		goneAt(fell0, Math.min(ms, i * STEP_MS), left),
	);
	return (
		how: Pick<Dive, "touch" | "reach" | "way" | "carry">,
		fits?: (down: Lost) => boolean,
	): Lost | undefined =>
		P && B
			? howHeDives(
					tr,
					{ ...how, from, take, left, fell0, ms },
					P,
					B,
					k,
					gone,
					fits,
				)
			: undefined;
};
const howHeDives = (
	tr: Track,
	{
		take,
		from,
		touch,
		reach,
		way,
		carry,
		left,
		fell0,
		ms,
	}: Omit<Dive, "rest"> & { fell0: Fell; ms: number },
	P: Pt,
	B: Pt,
	k: number,
	gone: Gone[],
	// (Whether there is the room for it, once it is known where it takes him:
	// asked before his way back is looked for.)
	fits: (down: Lost) => boolean = () => true,
): Lost | undefined => {
	const at = touch - REACHED_MS[take];
	const n = Math.round((at - from) / STEP_MS);
	if (n < 2) {
		return undefined;
	}
	const secs = STEP_MS / 1000;
	const d = divingOf(take);
	const ux = Math.cos(way);
	const uy = Math.sin(way);
	// (His arm goes no further for his going faster: his hips do.)
	const far = k * (d.hips * carry + d.hand - d.hips);
	const Q = { x: reach.x - ux * far, y: reach.y - uy * far };
	const v = d.pace * k * carry;
	const T = n * secs;
	const cx = curve(P.x, (P.x - B.x) / secs, Q.x, ux * v, T);
	const cy = curve(P.y, (P.y - B.y) / secs, Q.y, uy * v, T);
	if (
		Math.max(cx.push(0, cy), cx.push(T, cy)) > AFTER_PUSH ||
		d.top * k * carry > AFTER_TOP
	) {
		return undefined;
	}
	for (let i = 1; i < 8; i++) {
		if (cx.pace((i * T) / 8, cy) > AFTER_TOP) {
			return undefined;
		}
	}
	const t0 = from + n * STEP_MS;
	const yaw = way - d.turn * (left ? -1 : 1);
	const fell: Fell = { ...fell0, yaw };
	const c = Math.cos(yaw) * k * carry;
	const s = Math.sin(yaw) * k * carry;
	const spot = (i: number): Pt => {
		const g = gone[i]!;
		return { x: Q.x + g.f * c + g.s * s, y: Q.y + g.f * s - g.s * c };
	};
	const steps: Sample[] = [];
	const put = (t: number, p: Pt) => steps.push({ t, ...p, vx: 0, vy: 0 });
	for (let i = 0; i < n; i++) {
		put(from + i * STEP_MS, { x: cx.at(i * secs), y: cy.at(i * secs) });
	}
	const last = gone.length - 1;
	const up = t0 + last * STEP_MS;
	for (let i = 0; i < last; i++) {
		put(t0 + i * STEP_MS, spot(i));
	}
	const down: Lost = {
		act: {
			t0,
			t1: up,
			anim: "offFeet",
			fell,
			...(left ? { mirror: true as const } : {}),
		},
		up,
		back: up,
		way: steps,
	};
	if (!fits(down)) {
		return undefined;
	}
	const q1 = spot(last);
	const q0 = spot(last - 1);
	const wayBack = shortestBack(tr, up, q1, {
		x: (q1.x - q0.x) / secs,
		y: (q1.y - q0.y) / secs,
	});
	if (!wayBack) {
		return undefined;
	}
	steps.push(...wayBack);
	down.back = steps.at(-1)!.t;
	return down;
};

// (Each moment of each going worked out once: they are asked for over and
// over while the room for one is looked for.)
type Spread = { turn: number; at: { f: number; r: number }[] };
const spreads = new Map<string, Spread>();
const spreadNow = (fell: Fell, ms: number, left: boolean): Spread => {
	const key = `${fell.take} ${fell.rest ?? 0} ${ms} ${left ? 1 : 0}`;
	let at = spreads.get(key);
	if (!at) {
		if (spreads.size > 500) {
			spreads.clear();
		}
		at = {
			turn: goneAt(fell, ms, left).turn,
			at: [{ f: 0, r: 0 }, ...spreadAt(fell, ms, left)],
		};
		spreads.set(key, at);
	}
	return at;
};
// WHERE ALL OF HIM IS through it, from when he leaves his feet: his hips,
// hands, feet and head, every so often - the last three of `at` (court feet).
export const laysOut = (
	tl: CourtTimeline,
	tr: Track,
	{ act, up, way }: Lost,
	every = ROOM_MS,
): { t: number; at: Pt[] }[] => {
	const { yaw, round = 0 } = act.fell!;
	const left = act.mirror === true;
	const k = legsOf(tl, tr.pid);
	const out: { t: number; at: Pt[] }[] = [];
	for (let i = 0; i < way.length && way[i]!.t <= up; i++) {
		const q = way[i]!;
		const ms = q.t - act.t0;
		if (ms < 0 || Math.round(ms) % every !== 0) {
			continue;
		}
		const spread = spreadNow(act.fell!, ms, left);
		const turned = yaw + round + spread.turn;
		const c = k * Math.cos(turned);
		const s = k * Math.sin(turned);
		out.push({
			t: q.t,
			at: spread.at.map((p) => ({
				x: q.x + p.f * c - p.r * s,
				y: q.y + p.f * s + p.r * c,
			})),
		});
	}
	return out;
};

// The teammate helping him up stands at his feet, this far out in front of
// him (feet), and gives him both hands: leaning in to him, hands gripped,
// and pulling him up (ms, the grip HELP_UP_GRIP of the way in) - the two of
// them made for each other there, hand in hand all the way (see helpUp and
// pulledUp in poses.ts).
export const HELP_UP_FRONT = 3.9;
export const HELP_UP_MS = 1300;
// UP OFF THE FLOOR BY A TEAMMATE'S HANDS, sat there out of a dive ("over"):
// the mate goes to him at a run and gets hold of him, and pulls him up onto
// his feet; both back to where the play has them. (Undefined: he isn't there
// in time, or either is wanted for something else.)
// (The mate sees him go down, and is off, this long after he leaves his
// feet; has had this long at his feet before he reaches down; and he waits
// no longer sat there than this: ms.)
const MATE_SEES = 500;
const MATE_SET = 200;
const SAT_MOST = 2400;
const MATE_PUSH = 13;
const MATE_TOP = 13;
export type HelpedUp = { him: Lost; mate: Track; from: number; his: Lost };
export const helpedUp = (
	tl: CourtTimeline,
	tr: Track,
	lost: Lost,
	mate: Track,
): HelpedUp | undefined => {
	const fell = lost.act.fell!;
	const take = TAKES[fell.take];
	if (!("rest" in take)) {
		return undefined;
	}
	const { t0 } = lost.act;
	const left = lost.act.mirror === true;
	const sat = t0 + take.rest;
	const S = lost.way.find((q) => q.t >= sat);
	const from = t0 + MATE_SEES;
	const P = floorSpotOf(mate, from);
	const B = floorSpotOf(mate, from - STEP_MS);
	if (!S || !P || !B) {
		return undefined;
	}
	const faces = fell.yaw + goneAt(fell, take.rest, left).turn;
	const F = { x: S.x, y: S.y };
	const spot = {
		x: F.x + Math.cos(faces) * HELP_UP_FRONT,
		y: F.y + Math.sin(faces) * HELP_UP_FRONT,
	};
	const secs = STEP_MS / 1000;
	for (let there = sat; there <= sat + SAT_MOST; there += 2 * STEP_MS) {
		const T = (there - from) / 1000;
		const cx = curve(P.x, (P.x - B.x) / secs, spot.x, 0, T);
		const cy = curve(P.y, (P.y - B.y) / secs, spot.y, 0, T);
		if (
			Math.max(cx.push(0, cy), cx.push(T, cy)) > MATE_PUSH ||
			[1, 2, 3, 4, 5, 6, 7].some((k) => cx.pace((k * T) / 8, cy) > MATE_TOP)
		) {
			continue;
		}
		const pull = there + MATE_SET;
		const up = pull + HELP_UP_MS;
		const still = (way: Sample[], a: number, p: Pt) => {
			for (let t = a; t < up; t += STEP_MS) {
				way.push({ t, x: p.x, y: p.y, vx: 0, vy: 0 });
			}
		};
		const mates: Sample[] = [];
		for (let t = from; t < there; t += STEP_MS) {
			const u = (t - from) / 1000;
			mates.push({ t, x: cx.at(u), y: cy.at(u), vx: 0, vy: 0 });
		}
		still(mates, there, spot);
		const his = lost.way.filter((q) => q.t < sat);
		still(his, sat, F);
		const none = { x: 0, y: 0 };
		const mateBack = shortestBack(mate, up, spot, none);
		const hisBack = shortestBack(tr, up, F, none);
		if (!mateBack || !hisBack) {
			return undefined;
		}
		mates.push(...mateBack);
		his.push(...hisBack);
		return {
			mate,
			from,
			his: {
				act: { t0: pull, t1: up, anim: "helpUp", look: F },
				up,
				back: mates.at(-1)!.t,
				way: mates,
			},
			him: {
				act: {
					...lost.act,
					t1: pull,
					fell: { ...fell, rest: pull - sat, till: pull - t0 },
				},
				then: { t0: pull, t1: up, anim: "pulledUp", look: spot },
				up,
				back: his.at(-1)!.t,
				way: his,
			},
		};
	}
	return undefined;
};

// AND OUT OF THE SEATS, by the hand: he is down in their laps ("laps"), and a
// teammate gets to him and pulls him up onto his feet, stepping back round
// as he comes - the two of them recorded together, hand in hand. As it begins
// the teammate is so far out in front of him and to his right, and faces so
// far round to his right from the way he does (feet, a typical man's, and
// radians).
const PULLS = { f: 3.68, r: -0.76, faces: 118 * DEG };
export const pulledOut = (
	tl: CourtTimeline,
	tr: Track,
	lost: Lost,
	mate: Track,
): HelpedUp | undefined => {
	const fell = lost.act.fell!;
	const { rest } = TAKES.laps;
	const { t0 } = lost.act;
	const left = lost.act.mirror === true;
	const flip = left ? -1 : 1;
	const sat = t0 + Math.ceil(rest / STEP_MS) * STEP_MS;
	const S = lost.way.find((q) => q.t >= sat);
	const from = t0 + MATE_SEES;
	const P = floorSpotOf(mate, from);
	const B = floorSpotOf(mate, from - STEP_MS);
	if (!S || !P || !B) {
		return undefined;
	}
	const faces = fell.yaw + goneAt(fell, rest, left).turn;
	const km = legsOf(tl, mate.pid);
	const k = (legsOf(tl, tr.pid) + km) / 2;
	const [c, s] = [Math.cos(faces) * k, Math.sin(faces) * k];
	const spot = {
		x: S.x + PULLS.f * c - PULLS.r * flip * s,
		y: S.y + PULLS.f * s + PULLS.r * flip * c,
	};
	const yaw = faces + PULLS.faces * flip;
	const secs = STEP_MS / 1000;
	const his0: Fell = { take: "pulls", yaw };
	const ms = Math.ceil(fellMs(his0) / STEP_MS) * STEP_MS;
	for (let there = sat; there <= sat + SAT_MOST; there += 2 * STEP_MS) {
		const T = (there - from) / 1000;
		const cx = curve(P.x, (P.x - B.x) / secs, spot.x, 0, T);
		const cy = curve(P.y, (P.y - B.y) / secs, spot.y, 0, T);
		if (
			Math.max(cx.push(0, cy), cx.push(T, cy)) > MATE_PUSH ||
			[1, 2, 3, 4, 5, 6, 7].some((i) => cx.pace((i * T) / 8, cy) > MATE_TOP)
		) {
			continue;
		}
		const pull = there + MATE_SET;
		const mates: Sample[] = [];
		for (let t = from; t < there; t += STEP_MS) {
			const u = (t - from) / 1000;
			mates.push({ t, x: cx.at(u), y: cy.at(u), vx: 0, vy: 0 });
		}
		for (let t = there; t < pull; t += STEP_MS) {
			mates.push({ t, ...spot, vx: 0, vy: 0 });
		}
		// (Where each goes as he pulls: as the two of them did.)
		const goes = (at: Pt, fell: Fell, ms0: number, k: number) => {
			const a = goneAt(fell, ms0, left);
			const [f0, s0] = [a.f, a.s];
			return (into: number): Pt => {
				const g = goneAt(fell, ms0 + into, left);
				const f = (g.f - f0) * k;
				const r = -(g.s - s0) * k;
				return {
					x: at.x + f * Math.cos(fell.yaw) - r * Math.sin(fell.yaw),
					y: at.y + f * Math.sin(fell.yaw) + r * Math.cos(fell.yaw),
				};
			};
		};
		const his = lost.way.filter((q) => q.t < sat);
		for (let t = sat; t < pull; t += STEP_MS) {
			his.push({ t, x: S.x, y: S.y, vx: 0, vy: 0 });
		}
		const mateGoes = goes(spot, his0, 0, km);
		const heGoes = goes(S, { take: "laps", yaw: fell.yaw }, rest, km);
		for (let into = 0; into < ms; into += STEP_MS) {
			mates.push({ t: pull + into, ...mateGoes(into), vx: 0, vy: 0 });
			his.push({ t: pull + into, ...heGoes(into), vx: 0, vy: 0 });
		}
		const up = pull + ms;
		const back = (tr: Track, goes: (into: number) => Pt) => {
			const q1 = goes(ms);
			const q0 = goes(ms - STEP_MS);
			return shortestBack(tr, up, q1, {
				x: (q1.x - q0.x) / secs,
				y: (q1.y - q0.y) / secs,
			});
		};
		const mateBack = back(mate, mateGoes);
		const hisBack = back(tr, heGoes);
		if (!mateBack || !hisBack) {
			return undefined;
		}
		mates.push(...mateBack);
		his.push(...hisBack);
		return {
			mate,
			from,
			his: {
				act: {
					t0: pull,
					t1: up,
					anim: "offFeet",
					fell: his0,
					...(left ? { mirror: true as const } : {}),
				},
				up,
				back: mates.at(-1)!.t,
				way: mates,
			},
			him: {
				act: { ...lost.act, t1: up, fell: { ...fell, rest: pull - t0 - rest } },
				up,
				back: his.at(-1)!.t,
				way: his,
			},
		};
	}
	return undefined;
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
	// (But not from him, till then: the man he is down under, or over.)
	but?: Track,
	till = Infinity,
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
			const O =
				o === tr || (o === but && q.t < till) || o.pid < 0
					? undefined
					: floorSpotOf(o, q.t);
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

// WHERE HE LIES `ms` into it: his head and each foot, from his hips, across
// the floor (feet) - nothing much either way of them while he is up on them.
export const liesOut = (
	{ fell, mirror }: Act,
	ms: number,
	k: number,
): { head: Pt; feet: [Pt, Pt] } => {
	const { yaw, round = 0 } = fell!;
	const left = mirror === true;
	const turned = yaw + round + goneAt(fell!, ms, left).turn;
	const c = k * Math.cos(turned);
	const s = k * Math.sin(turned);
	const [, , right, other, head] = spreadAt(fell!, ms, left).map((p) => ({
		x: p.f * c - p.r * s,
		y: p.f * s + p.r * c,
	}));
	return { head: head!, feet: [right!, other!] };
};

// HE GOES. When he is back in the play (ms), or undefined and nothing
// changed: he is not on the floor for all of it.
export const fallsOn = (
	tl: CourtTimeline,
	tr: Track,
	at: number,
	how: Falling,
	lost = howHeFalls(tl, tr, at, how),
): number | undefined => (lost ? goesOff(tl, tr, at, lost) : undefined);
// (However he goes: laid into his play from `at`.)
export const goesOff = (
	tl: CourtTimeline,
	tr: Track,
	at: number,
	lost: Lost,
): number => {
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
	// (In the shot of the picture it is in: whatever has him aside past either
	// end of that is the next one's to say.)
	from = Math.max(from, shotSince(tl.cuts, at));
	// (Still on his way back as that ends, he is left on it there: where the
	// next one has him is nothing he gets to.)
	const ends = clipTill(tl.cuts, at) - PUT_MS;
	to = Math.min(to, ends);
	const back = Math.min(lost.back, ends);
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
	// (Up to it, off the runs he is on till then alone: thrown there off a
	// dunk, those after it still have him where he was going to be, and a
	// moment short of it he was read part of the way over to them: 2 ft off,
	// there and back in a frame.)
	tr.moves = was.filter((m) => m.t0 < at);
	forgetRuns([tr]);
	asWas(from, at);
	tr.moves = was;
	forgetRuns([tr]);
	s.push(...way.filter((q) => q.t <= ends));
	asWas(back + STEP_MS, to);
	const end = lost.back > ends ? s.at(-1) : floorSpotOf(tr, to);
	if (end && to > s.at(-1)!.t) {
		s.push({ ...end, t: to, vx: 0, vy: 0 });
	}
	for (let i = 0; i < s.length; i++) {
		const a = s[Math.max(0, i - 1)]!;
		const b = s[Math.min(s.length - 1, i + 1)]!;
		s[i]!.vx = ((b.x - a.x) / (b.t - a.t)) * 1000;
		s[i]!.vy = ((b.y - a.y) / (b.t - a.t)) * 1000;
	}
	const animAt = (t: number): Pick<Move, "anim" | "face"> | undefined => {
		if (t >= at && t < back) {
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
			.filter((a) => a.t0 < at || a.t0 >= back)
			.map((a) => (a.t0 < at && a.t1 > at ? { ...a, t1: at } : a)),
		...[act, ...(lost.then ? [lost.then] : [])]
			.filter((a) => a.t0 < ends)
			.map((a) => (a.t1 > ends ? { ...a, t1: ends } : a)),
	].sort((a, b) => a.t0 - b.t0);
	tr.arms = tr.arms.filter((a) => a.t1 <= at || a.t0 >= back);
	forgetTurns([tr]);
	return back;
};

// What he can be up to around it and still lose his feet: a hand up at the
// shot he never gets to (it went in: nobody blocked it), stood about after
// it. Anything else - a foul,
// a board, his hands on the ball - the game has him do, and he is on
// his feet for it.
export const NO_MATTER = new Set<string>([
	"contest",
	"contestTwo",
	"contestFace",
	"block",
	"blockTwo",
	"chaseDown",
	"blockSwat",
	"closeout",
	"hips",
	"boxOut",
	"boxOutHigh",
	"boxOutWide",
	"bump",
	"getOver",
	"headHands",
	"headHip",
	"headDown",
]);

// Nothing else for him to do till he is back in it (ms): no hand on the
// ball, none of the game's.
export const nothingElse = (
	tl: CourtTimeline,
	tr: Track,
	t0: number,
	t1: number,
): boolean =>
	!tr.acts.some(
		(a) => a.t1 > t0 - 200 && a.t0 < t1 && !NO_MATTER.has(a.anim),
	) &&
	!tl.ball.some((s, i) => {
		const until = "t1" in s ? s.t1 : (tl.ball[i + 1]?.t0 ?? tl.end);
		return (
			hisToTouch(s, tr.pid, t0, t1) ||
			(until > t0 &&
				s.t0 < t1 &&
				(s.kind === "hold"
					? s.pid === tr.pid
					: s.kind === "fly" &&
						(("pid" in s.to && s.to.pid === tr.pid) ||
							("pid" in s.from && s.from.pid === tr.pid))))
		);
	}) &&
	!tr.shown.some(([t]) => t > t0 && t < t1) &&
	!tl.cuts.some((t) => t > t0 && t < t1) &&
	!tl.clips?.some((t) => t > t0 && t < t1);

// (Off a hand of his it goes, still to come: whose it is, is settled - see
// lastTouch.ts.)
const hisToTouch = (s: BallSeg, pid: number, t0: number, t1: number) =>
	s.kind === "fly" && s.by === pid && s.t1 > t0 && s.t1 < t1;

// (The same of a man going down out of something: what he is at as it takes him
// is done with - the ball gone from his hands, his jump come down - and nothing
// starts for him after it till he is back.)
export const onHisOwn = (
	tl: CourtTimeline,
	tr: Track,
	t0: number,
	t1: number,
): boolean =>
	!tr.acts.some(
		(a) => a.t0 > t0 - 40 && a.t0 < t1 && !a.quiet && !NO_MATTER.has(a.anim),
	) &&
	!tl.ball.some(
		(s, i) =>
			hisToTouch(s, tr.pid, t0, t1) ||
			(s.kind === "hold" &&
				s.pid === tr.pid &&
				s.t0 < t1 &&
				(tl.ball[i + 1]?.t0 ?? tl.end) > t0) ||
			(s.kind === "fly" &&
				"pid" in s.to &&
				s.to.pid === tr.pid &&
				s.t1 > t0 &&
				s.t0 < t1),
	) &&
	!tr.shown.some(([t]) => t > t0 && t < t1) &&
	!tl.cuts.some((t) => t > t0 && t < t1) &&
	!tl.clips?.some((t) => t > t0 && t < t1);

// Clear of everybody by this much (ft), that far round for it at the most
// (radians), the nearest first.
export const ROOM = 1.15;
export const ASIDE = [0, 0.35, -0.35, 0.7, -0.7];
