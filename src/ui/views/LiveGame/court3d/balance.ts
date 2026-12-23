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
export type HowBad = "step" | "hand" | "down";
export type Falling = {
	// Only so far round from the way it takes him (radians, to his right): so
	// as not to go down in somebody's way (see roomFor).
	aside?: number;
	// The way his body goes over (any length; court feet), and how badly.
	toward: Pt;
	bad: HowBad;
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
};
// Thrown further round than the filmed man, to go the way he is going to,
// no more than this.
const ROUND_MOST = 45 * DEG;
// The pace he has that the filmed man had not goes out of him like this
// (s): his feet sliding under him, no harder than shoes hold a floor.
const SKID_S = 0.2;
// His way back: how fast he runs, how hard he gets going and turns (feet a
// second, and a second more of it), the time ahead he runs at (s), and as
// good as back in it: this near and this near the pace of it.
const BACK_TOP = 17;
const BACK_PUSH = 15;
const BACK_AHEAD = 0.55;
const BACK_NEAR = 0.35;
const BACK_WITH = 2;
// Eased onto the play's own way over the last of it (ms), and no longer
// than this at it all told.
const BACK_EASE = 250;
const BACK_MOST = 9000;
// (Laid as he went, curves and all: see stepper.ts toMoves.)
const CURVED = 0.03;

const wrap = (a: number) => {
	const r = a % (2 * Math.PI);
	return r > Math.PI ? r - 2 * Math.PI : r < -Math.PI ? r + 2 * Math.PI : r;
};
const clamp = (v: number, lo: number, hi: number) =>
	Math.min(hi, Math.max(lo, v));
const smooth = (u: number) => {
	const c = clamp(u, 0, 1);
	return c * c * (3 - 2 * c);
};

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

// His legs, of a typical man's: how far the filmed man's going takes him.
const TYPICAL_HIPS = bodyOf().hipH;
const legsOf = (tl: CourtTimeline, pid: number): number => {
	const inches = tl.gaits?.get(pid)?.inches;
	return inches === undefined ? 1 : bodyOf(inches).hipH / TYPICAL_HIPS;
};

// What he does by his pace alone.
const gait = (v: number): Move["anim"] =>
	v < 4.5 ? "walk" : v < 9 ? "jog" : v < 15 ? "run" : "sprint";

export type Lost = {
	act: Act;
	// On his feet again, and back where the play has him.
	up: number;
	back: number;
	// Every STEP_MS from when it took him.
	way: Sample[];
};

// HOW IT GOES, worked out and nothing laid: undefined if he is not on the
// floor for all of it.
export const howHeFalls = (
	tl: CourtTimeline,
	tr: Track,
	at: number,
	{ toward, bad, rest, aside = 0 }: Falling,
): Lost | undefined => {
	const P = floorSpotOf(tr, at);
	const B = floorSpotOf(tr, at - STEP_MS);
	if (!P || !B) {
		return undefined;
	}
	const { yaw } = evalPlayer(tl, tr.pid, at);
	const rel = wrap(Math.atan2(toward.y, toward.x) + aside - yaw);
	const k = legsOf(tl, tr.pid);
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
		const film = (t: number): Pt => {
			const g = goneAt(fell, t, left);
			return { x: k * (g.f * c + g.s * s), y: k * (g.f * s - g.s * c) };
		};
		const ms = fellMs(fell);
		const E = film(ms);
		const N = floorSpotOf(tr, at + ms + BACK_AHEAD * 1000);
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
	// Back to it: after where the play has him a little on from now, with
	// the pace it has him at.
	let { x, y } = spot(ms);
	const q0 = spot(ms - STEP_MS);
	let vx = (x - q0.x) / secs;
	let vy = (y - q0.y) / secs;
	put(up, x, y);
	let back = -1;
	for (let t = up; t - up < BACK_MOST; t += STEP_MS) {
		const A = floorSpotOf(tr, t);
		const N = floorSpotOf(tr, t + STEP_MS);
		if (!A || !N) {
			return undefined;
		}
		const px = (N.x - A.x) / secs;
		const py = (N.y - A.y) / secs;
		if (
			Math.hypot(A.x - x, A.y - y) < BACK_NEAR &&
			Math.hypot(px - vx, py - vy) < BACK_WITH
		) {
			back = t;
			break;
		}
		let wx = px + (A.x - x) / BACK_AHEAD;
		let wy = py + (A.y - y) / BACK_AHEAD;
		const w = Math.hypot(wx, wy);
		if (w > BACK_TOP) {
			wx *= BACK_TOP / w;
			wy *= BACK_TOP / w;
		}
		const dx = wx - vx;
		const dy = wy - vy;
		const d = Math.hypot(dx, dy);
		const by = d > 0 ? Math.min(1, (BACK_PUSH * secs) / d) : 0;
		vx += dx * by;
		vy += dy * by;
		x += vx * secs;
		y += vy * secs;
		put(t + STEP_MS, x, y);
	}
	if (back < 0) {
		return undefined;
	}
	const A = floorSpotOf(tr, back)!;
	const off = { x: x - A.x, y: y - A.y };
	for (let t = back + STEP_MS; t <= back + BACK_EASE; t += STEP_MS) {
		const Q = floorSpotOf(tr, t);
		if (!Q) {
			return undefined;
		}
		const w = 1 - smooth((t - back) / BACK_EASE);
		put(t, Q.x + off.x * w, Q.y + off.y * w);
	}
	return { act, up, back: way.at(-1)!.t, way };
};

// ROOM TO GO DOWN IN. How near anybody else comes to him - his hips, his
// hands and feet, his head - from when it takes him till he is up (feet, to
// the middle of the other man).
const ROOM_MS = 100;
export const roomFor = (
	tl: CourtTimeline,
	tr: Track,
	{ act, up, way }: Lost,
): number => {
	const { yaw, round = 0 } = act.fell!;
	const left = act.mirror === true;
	const k = legsOf(tl, tr.pid);
	let least = Infinity;
	for (let i = 0; i < way.length && way[i]!.t <= up; i += ROOM_MS / STEP_MS) {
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
