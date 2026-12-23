import { GRAVITY } from "./bounce.ts";
import type { Act, CourtTimeline, Fx, Move, Track } from "./director.ts";
import { floorSpotOf, runSpotOf } from "./evaluate.ts";
import { COURT_H, COURT_W, type Pt } from "./geometry.ts";
import type { AnimName } from "./poses.ts";
import type { RatingKey } from "./ratings.ts";
import { hash01 } from "./stepper.ts";

// DUNKED ON. A man going up for a dunk with one of theirs in his way goes up
// into him: they meet in the air, chest to hip, and the one coming in at a run
// takes the other with him - back out of the way with his arms thrown up,
// down on his heels a few steps off, or on the floor. (Dunks on a man, off
// game film: Griffin on Mozgov and Perkins, Wade on Varejao, James on
// Garnett, Edwards on Collins, Jordan on Knight. In NBA tracking a dunker
// comes within a foot and a half of a man who was in front of him as he went
// up some 0.8 times a game: 102 dunks, 21 games.)
//
// Nobody is told to be dunked on. Who meets him is whoever really is there,
// once everybody is where he ends up (see rimWall.ts, just before): in front
// of the dunker as he goes up, and his own way taking him to within a step of
// the dunker's. He takes that step - he is going up at the ball, and that is
// where it is - and the rest is what the two of them bring to it: how fast
// they come together, how heavy each is. Most dunks have nobody there, and
// most men there are only brushed by.

type Level = (pid: number, keys: RatingKey[]) => number | undefined;

// How far apart their middles are, touching (feet): his hip in the other's
// chest.
const TOUCH = 1.32;
// No nearer the front of a dunk than this long after he leaves the floor (ms),
// nor later than this before it goes down.
const UP_LEAST = 200;
const SLAM_LEAST = 20;
// A step off the dunker's way, at the most, to be up at him (feet). Square
// to him within so much.
const STEP_MOST = 1.6;
const ASIDE = 0.5;
// (Met sooner than this before the slam, ms, worth so many feet of step for
// each tenth of a second: he would be carried a long way.)
const MEET_AT = 170;
const MEET_COST = 0.4;
// In front of him by this much as he goes up (feet).
const AHEAD = 1;
// Coming in at least this fast, and the two coming together (ft/s): slower,
// he lays it over him, and nobody goes anywhere.
const PACE_LEAST = 6;
const CLOSE_LEAST = 6;
// The step taken over this long (ms), so much more for each foot of it.
const STEP_MS: [number, number] = [380, 240];
// Up as high as this (feet, a poor and a great leaper), his arms on the way
// up this long before (ms), and this share of the way to the top as they meet.
const UP_FT: [number, number] = [1.1, 0.9];
const ARMS_BEFORE = 230;
const RISEN = 0.8;
// How much of the dunker's pace the man he hits is left with, the two as
// heavy as each other; and pushed down by it (ft/s for each of push).
const TAKEN = 0.86;
const PUSHED_DOWN = 0.28;
// Turned back over by it (degrees a second for each ft/s), no faster than.
const TURNED = 9;
const TURNED_MOST = 95;

// Sliding on the floor, and catching himself on his feet going backwards
// (ft/s a second); no further past the end line than this (feet).
const SLIDES = 10;
const STEPS = 12;
const PAST_LINE = 3.4;
const BRAKE_MOST = 1.7;
const DOWN_MS = 2400;
const STEP_FREE = 120;
// Shoved off to the side at this much at the most (ft/s), to be this clear of
// where the dunker comes down (feet).
const OUT_MOST = 6;
const CLEAR = { step: 2.4, down: 3.4 };
// Thrown back by this much (ft/s), it is one to see: the bench up, and shown
// again once it is over - no longer after it than this (ms).
const THROUGH = 7.5;
const SEEN_MOST = 2100;

const len = (p: Pt): number => Math.sqrt(p.x * p.x + p.y * p.y);
const smooth = (u: number): number =>
	u <= 0 ? 0 : u >= 1 ? 1 : u * u * u * (u * (u * 6 - 15) + 10);
const goingAt = (tr: Track, t: number): Pt => {
	const a = runSpotOf(tr, t - 40);
	const b = runSpotOf(tr, t + 40);
	return { x: (b.x - a.x) / 0.08, y: (b.y - a.y) / 0.08 };
};

type Dunk = {
	by: Track;
	act: Act;
	fx: Fx;
	up: number;
	slam: number;
	down: number;
};
const dunksIn = (tl: CourtTimeline, from: number): Dunk[] => {
	const out: Dunk[] = [];
	for (const f of tl.fx) {
		if (f.kind !== "dunk" || f.t < from) {
			continue;
		}
		const slam = tl.ball.findLast(
			(s) => s.kind === "fly" && "pid" in s.from && s.t0 <= f.t,
		);
		if (slam?.kind !== "fly" || !("pid" in slam.from) || f.t - slam.t0 > 300) {
			continue;
		}
		const by = tl.tracks.get(slam.from.pid);
		const act = by?.acts.find(
			(a) => a.rim && a.zKeys && !a.quiet && a.t0 < f.t && a.t1 > f.t,
		);
		const keys = act?.zKeys;
		const i = keys?.findIndex(([, z]) => z > 0) ?? -1;
		if (!by || !act || !keys || i < 1) {
			continue;
		}
		const at = (u: number) => act.t0 + u * (act.t1 - act.t0);
		const last = keys.findLastIndex(([, z]) => z > 0);
		out.push({
			by,
			act,
			fx: f,
			up: at(keys[i - 1]![0]),
			slam: slam.t0,
			down: at(keys[last + 1]?.[0] ?? 1),
		});
	}
	return out;
};

// Where and when the two of them meet, if they do: the man's step to it, the
// way the dunker is going and how fast, the pace they come together at.
type Meet = {
	t: number;
	step: Pt;
	far: number;
	n: Pt;
	pace: number;
	close: number;
};
const stepMs = (m: Meet): number => STEP_MS[0] + STEP_MS[1] * m.far;
const meetOf = (d: Dunk, tr: Track, most: number): Meet | undefined => {
	const S0 = floorSpotOf(d.by, d.up);
	const P0 = floorSpotOf(tr, d.up);
	if (!S0 || !P0 || Math.hypot(P0.x - S0.x, P0.y - S0.y) > 14) {
		return undefined;
	}
	let best: Meet | undefined;
	let least = Infinity;
	for (let t = d.up + UP_LEAST; t <= d.slam - SLAM_LEAST; t += 20) {
		const S = runSpotOf(d.by, t);
		const v = goingAt(d.by, t);
		const pace = len(v);
		if (pace < PACE_LEAST) {
			continue;
		}
		const f = { x: v.x / pace, y: v.y / pace };
		if ((P0.x - S0.x) * f.x + (P0.y - S0.y) * f.y < AHEAD) {
			continue;
		}
		const P = runSpotOf(tr, t);
		const off = (P.y - S.y) * f.x - (P.x - S.x) * f.y;
		const a = Math.max(-ASIDE, Math.min(ASIDE, off));
		const k = Math.sqrt(TOUCH * TOUCH - a * a);
		const n = {
			x: (f.x * k - f.y * a) / TOUCH,
			y: (f.y * k + f.x * a) / TOUCH,
		};
		const step = {
			x: S.x + n.x * TOUCH - P.x,
			y: S.y + n.y * TOUCH - P.y,
		};
		const far = len(step);
		const w = goingAt(tr, t);
		const close = (v.x - w.x) * n.x + (v.y - w.y) * n.y;
		const cost = far + (Math.max(0, d.slam - MEET_AT - t) / 100) * MEET_COST;
		if (far <= most && close >= CLOSE_LEAST && cost < least) {
			least = cost;
			best = { t, step, far, n, pace, close };
		}
	}
	return best;
};

// HIS RUNS FROM a TO b, laid again as `at` has him. (`off`: left there off
// his way at b, for what is laid next to bring him back onto it - from then on
// his runs still have him where he was going to be.)
const LAID = 80;
const layRuns = (
	tr: Track,
	a: number,
	b: number,
	at: (t: number) => Pt,
	animOf: (pace: number, t: number) => Move["anim"],
	off = false,
): void => {
	const kept: Move[] = [];
	const after: Move[] = [];
	for (const m of tr.moves) {
		if (m.t1 <= a) {
			kept.push(m);
		} else if (m.t0 < a) {
			const P = runSpotOf(tr, a);
			kept.push({ ...m, t1: a, to: P, v1: len(goingAt(tr, a)) });
		}
		if (m.t0 >= b) {
			after.push(m);
		} else if (m.t1 > b) {
			after.push({
				...m,
				t0: b + (off ? 1 : 0),
				from: off ? runSpotOf(tr, b) : at(b),
				v0: len(goingAt(tr, b)),
			});
		}
	}
	if (off && !(after[0] && after[0].t0 <= b + 1)) {
		const P = runSpotOf(tr, b);
		after.unshift({ t0: b + 1, t1: b + 2, from: P, to: P, anim: "walk" });
	}
	const n = Math.max(1, Math.round((b - a) / LAID));
	const T = (k: number) => a + ((b - a) * k) / n;
	const spots = Array.from({ length: n + 1 }, (_, k) => at(T(k)));
	const laid: Move[] = [];
	const pace = (k: number): number => {
		const i = Math.max(0, k - 1);
		const j = Math.min(n, k + 1);
		const p = spots[i]!;
		const q = spots[j]!;
		return (Math.hypot(q.x - p.x, q.y - p.y) * 1000) / (T(j) - T(i));
	};
	for (let k = 0; k < n; k++) {
		const v = (pace(k) + pace(k + 1)) / 2;
		if (v < 0.35) {
			continue;
		}
		laid.push({
			t0: T(k),
			t1: T(k + 1),
			from: spots[k]!,
			to: spots[k + 1]!,
			anim: animOf(v, T(k)),
			v0: pace(k),
			v1: pace(k + 1),
			steady: true,
		});
	}
	tr.moves = [...kept, ...laid, ...after];
};

// BACK ONTO HIS WAY, from Q at t: a run at where he should be by then, as
// quick as a man runs, till he is there. (Where he is every tick of it.)
const CATCH_UP = 9;
const BACK_LEAST = 1.5;
const TOP = 21;
const GAIN = 14;
const TICK = 40;
const rejoin = (tr: Track, t: number, Q: Pt): { till: number; at: Pt[] } => {
	const at = [Q];
	let P = Q;
	let v = 0;
	let s = t;
	for (let k = 0; k < 400; k++) {
		s += TICK;
		const W = runSpotOf(tr, s);
		const W0 = runSpotOf(tr, s - TICK);
		const w = Math.hypot(W.x - W0.x, W.y - W0.y) / (TICK / 1000);
		const far = Math.hypot(W.x - P.x, W.y - P.y);
		const want = Math.min(
			TOP,
			w + Math.max(BACK_LEAST, Math.min(CATCH_UP, far * 2.2)),
		);
		v = Math.min(want, v + GAIN * (TICK / 1000));
		const go = (v * TICK) / 1000;
		if (far <= go + 0.02) {
			at.push(W);
			break;
		}
		P = {
			x: P.x + ((W.x - P.x) * go) / far,
			y: P.y + ((W.y - P.y) * go) / far,
		};
		at.push(P);
	}
	return { till: t + (at.length - 1) * TICK, at };
};
const along = (list: readonly Pt[], t0: number, t: number): Pt => {
	const f = Math.max(0, Math.min(list.length - 1, (t - t0) / TICK));
	const i = Math.min(list.length - 2, Math.floor(f));
	if (i < 0) {
		return list[0]!;
	}
	const a = list[i]!;
	const b = list[i + 1]!;
	return { x: a.x + (b.x - a.x) * (f - i), y: a.y + (b.y - a.y) * (f - i) };
};
const gait = (v: number): Move["anim"] => (v < 6 ? "walk" : "run");

// (When the ball next has to do with him.)
const ballTo = (tl: CourtTimeline, pid: number, t: number): number => {
	for (const s of tl.ball) {
		if (s.t0 < t) {
			continue;
		}
		if (
			(s.kind === "hold" && s.pid === pid) ||
			(s.kind === "fly" && "pid" in s.to && s.to.pid === pid)
		) {
			return s.t0;
		}
	}
	return Infinity;
};

const FALL_CLOCK: [number, number][] = [
	[0, 0.06],
	[0.05, 0.12],
	[0.15, 0.2],
	[0.24, 0.27],
	[1, 1],
];
// STAND-IN for balance.ts fallsOn (see "Add ankle breakers").
const fallsOn = (
	tl: CourtTimeline,
	tr: Track,
	at: number,
	push: Pt,
	how: "step" | "down",
	slow: number,
): number => {
	const P = runSpotOf(tr, at);
	const v = len(push);
	const u = { x: push.x / v, y: push.y / v };
	const stop = v / slow;
	const spot = (t: number): Pt => {
		const s = Math.min(stop, Math.max(0, t - at) / 1000);
		const d = v * s - (slow * s * s) / 2;
		return { x: P.x + u.x * d, y: P.y + u.y * d };
	};
	const free = at + (how === "down" ? DOWN_MS : stop * 1000 + STEP_FREE);
	const back = rejoin(tr, free, spot(free));
	const face = (u.x > 0 ? -1 : 1) as 1 | -1;
	const look = { x: P.x - u.x * 4, y: P.y - u.y * 4 };
	const was = tr.acts;
	layRuns(
		tr,
		at,
		back.till,
		(t) => (t <= free ? spot(t) : along(back.at, free, t)),
		(pace, t) => (t < free ? "back" : gait(pace)),
	);
	for (const m of tr.moves) {
		if (m.t0 >= at && m.t1 <= free + 1) {
			m.face = face;
		}
	}
	tr.acts = was.filter((a) => a.t1 <= at + 1 || a.t0 >= free);
	if (how === "down") {
		tr.acts.push({
			t0: at - 20,
			t1: free,
			anim: "takeCharge",
			look,
			clock: FALL_CLOCK,
		});
	}
	tr.acts.sort((a, b) => a.t0 - b.t0);
	return free;
};

// (Who dunked on whom, when they met, how hard he was thrown back (ft/s) and
// whether it put him on the floor.)
export type Poster = {
	by: number;
	on: number;
	t: number;
	push: number;
	how: "step" | "down";
};
export const dunkedOn = (
	tl: CourtTimeline,
	level: Level,
	from = -Infinity,
	upTo = Infinity,
): Poster[] => {
	const out: Poster[] = [];
	for (const d of dunksIn(tl, from)) {
		let on: { tr: Track; m: Meet } | undefined;
		for (const tr of tl.tracks.values()) {
			if (tr.team === d.by.team || tr.pid < 0) {
				continue;
			}
			const m = meetOf(d, tr, STEP_MOST);
			// (Not begun in what has been handed on already.)
			if (m && m.t - stepMs(m) >= from && (!on || m.far < on.m.far)) {
				on = { tr, m };
			}
		}
		if (on) {
			const met = meets(tl, d, on.tr, on.m, level, upTo);
			if (met) {
				out.push(met);
			}
		}
	}
	return out;
};

const TYPICAL_IN = 79;
const heft = (tl: CourtTimeline, pid: number, level: Level): number => {
	const inches = tl.gaits?.get(pid)?.inches ?? TYPICAL_IN;
	const r = inches / TYPICAL_IN;
	return r * r * (0.86 + 0.3 * (level(pid, ["stre"]) ?? 0.45));
};

const meets = (
	tl: CourtTimeline,
	d: Dunk,
	tr: Track,
	m: Meet,
	level: Level,
	upTo: number,
): Poster | undefined => {
	const { t: hit, n } = m;
	const beat = Math.round(d.slam / 11);
	// What it leaves him with: the dunker's pace, by how heavy each is, and
	// what is left of his own across it.
	const a = heft(tl, d.by.pid, level);
	const b = heft(tl, tr.pid, level);
	const V = goingAt(d.by, hit);
	const into = V.x * n.x + V.y * n.y;
	const share = Math.min(1, (TAKEN * 2 * a) / (a + b));
	const push = into * share;
	const W = goingAt(tr, hit);
	const wn = W.x * n.x + W.y * n.y;
	const own = { x: (W.x - n.x * wn) * 0.4, y: (W.y - n.y * wn) * 0.4 };
	// Up at him, and his jump cut short.
	const jmp = level(tr.pid, ["jmp"]) ?? 0.5;
	const high = UP_FT[0] + UP_FT[1] * jmp;
	const top = Math.sqrt((2 * high) / GRAVITY);
	const off = hit - top * RISEN * 1000;
	const z0 = high * (1 - (1 - RISEN) ** 2);
	const vz = GRAVITY * top * (1 - RISEN) - push * PUSHED_DOWN;
	const V0 = Math.sqrt(vz * vz + 2 * GRAVITY * z0);
	const land = hit + ((vz + V0) / GRAVITY) * 1000;
	const began = hit - ((V0 - vz) / GRAVITY) * 1000;
	// His way to it, and off it: no nearer the dunker than touching him till
	// it is down.
	const before = stepMs(m);
	const s0 = hit - before;
	const H = runSpotOf(tr, hit);
	const at0 = { x: H.x + m.step.x, y: H.y + m.step.y };
	const was: Track = { ...tr, moves: tr.moves };
	// On his feet, or down: by how hard, and how strong he is - and only
	// with the time to get up again before the ball next needs him.
	const hold =
		7 +
		3.2 * (level(tr.pid, ["stre"]) ?? 0.45) +
		2.4 * hash01(tr.pid * 7 + 9, beat);
	const needed = ballTo(tl, tr.pid, land);
	const how = push > hold && needed > land + 3600 ? "down" : "step";
	// Out from under him: shoved off to the side he was on already as he goes
	// back, as much as keeps him clear of the man in the air, and of where he
	// comes down.
	const F = { x: V.x / m.pace, y: V.y / m.pace };
	const aside = n.y * F.x - n.x * F.y;
	const hand =
		Math.abs(aside) > 0.08
			? Math.sign(aside)
			: F.x * (at0.y - COURT_H / 2) > 0
				? 1
				: -1;
	const out = { x: -F.y * hand, y: F.x * hand };
	const D = runSpotOf(d.by, d.down);
	let brake = 1;
	const slowed = (v: Pt): number => {
		const L = len(v);
		const slow = (how === "down" ? SLIDES : STEPS) * brake;
		// (Not into the front row.)
		const x = at0.x + (v.x * (land - hit)) / 1000;
		const room = v.x < 0 ? x + PAST_LINE : COURT_W + PAST_LINE - x;
		return Math.max(slow, (Math.abs(v.x) * L) / (2 * Math.max(0.6, room)));
	};
	const freely = (v: Pt, t: number): Pt => {
		const L = len(v);
		const slow = slowed(v);
		const s1 = Math.min(L / slow, Math.max(0, t - land) / 1000);
		const s =
			Math.min(t - hit, land - hit) / 1000 + s1 - (slow * s1 * s1) / (2 * L);
		return { x: at0.x + v.x * s, y: at0.y + v.y * s };
	};
	let v = { x: 0, y: 0 };
	let least = Infinity;
	for (let l = 0; l <= OUT_MOST; l += 0.5) {
		for (const k of [1, 1.12]) {
			const w = {
				x: n.x * push * k + own.x + out.x * l,
				y: n.y * push * k + own.y + out.y * l,
			};
			let bad = l * 0.03 + (k - 1) * 0.6;
			for (let t = hit + 40; t < d.down; t += 40) {
				const S = runSpotOf(d.by, t);
				const P = freely(w, t);
				bad +=
					Math.max(0, TOUCH - 0.12 - Math.hypot(P.x - S.x, P.y - S.y)) * 0.5;
			}
			const P = freely(w, d.down);
			bad += Math.max(0, CLEAR[how] - Math.hypot(P.x - D.x, P.y - D.y)) * 1.5;
			if (bad < least) {
				least = bad;
				v = w;
			}
		}
	}
	// (Back where he has to be by the time the ball needs him, catching
	// himself sooner for it - or he never goes up at him.)
	const freeAt = (): number =>
		land + (how === "down" ? DOWN_MS : (len(v) / slowed(v)) * 1000 + STEP_FREE);
	const late = (): boolean => {
		const f = freeAt();
		return rejoin(tr, f, freely(v, f)).till > Math.min(needed - 60, upTo);
	};
	while (late()) {
		brake += 0.3;
		if (brake > BRAKE_MOST) {
			return undefined;
		}
	}
	const way = (t: number): Pt => {
		if (t <= hit) {
			const P = runSpotOf(was, t);
			const k = smooth((t - s0) / before);
			return { x: P.x + m.step.x * k, y: P.y + m.step.y * k };
		}
		return freely(v, t);
	};
	const face = (n.x > 0 ? -1 : 1) as 1 | -1;
	layRuns(tr, s0, land, way, gait, true);
	for (const mv of tr.moves) {
		if (mv.t0 >= hit - 300 && mv.t1 <= land + 1) {
			mv.face = face;
		}
	}
	const look = runSpotOf(d.by, hit);
	const t0 = off - ARMS_BEFORE;
	tr.acts = tr.acts.flatMap((x) =>
		x.t1 <= t0 || x.t0 >= land
			? [x]
			: x.t0 < t0 - 200
				? [{ ...x, t1: t0 }]
				: [],
	);
	const D1 = hit - t0;
	const D2 = land - hit;
	const two = hash01(tr.pid * 7 + 5, beat) < 0.5;
	tr.acts.push(
		{
			t0,
			t1: hit,
			anim: two ? "contestTwo" : "contest",
			look,
			clock: [
				[0, 0],
				[ARMS_BEFORE / D1, 0.2],
				[1, 0.6],
			],
			jump: [(off - t0) / D1, (off + 2000 * top - t0) / D1, high],
		},
		{
			t0: hit,
			t1: land,
			anim: "dunkedOn",
			look,
			jump: [(began - hit) / D2, 1, (V0 * V0) / (2 * GRAVITY)],
			knock: {
				x: v.x / len(v),
				y: v.y / len(v),
				w: Math.min(TURNED_MOST, TURNED * push),
				ms: how === "down" ? 360 : Math.max(420, freeAt() - land),
			},
		},
	);
	tr.acts.sort((x, y) => x.t0 - y.t0);
	const free = fallsOn(tl, tr, land, v, how, slowed(v));
	tr.arms = tr.arms.filter((g) => g.t1 <= t0 || g.t0 >= free);
	const seen = stare(tl, d, runSpotOf(tr, land + 700), how, push);
	if (push > THROUGH || how === "down") {
		d.fx.big = true;
		d.fx.on = tr.pid;
		d.fx.seen = Math.min(SEEN_MOST, seen - d.fx.t);
	}
	return { by: d.by.pid, on: tr.pid, t: hit, push, how };
};

// STARES HIM DOWN (stand-in: see "Add emotion"): down off the rim, he pulls
// up over the man and lets him have a look at him - whatever he does about it
// done at that man - by how good he got him, and his own way. (Till when.)
const STARE_FROM = 0.45;
const LETS_OUT = new Set<AnimName>([
	"roar",
	"flex",
	"fistPump",
	"armsWide",
	"chestPound",
	"jerseyTug",
	"tooSmall",
]);
const stare = (
	tl: CourtTimeline,
	d: Dunk,
	at: Pt,
	how: "step" | "down",
	push: number,
): number => {
	const tr = d.by;
	const from = Math.max(d.down + 120, d.act.t1 - 60);
	const own = hash01(tr.pid, 811);
	const much = (how === "down" ? 0.6 : 0.15) + own * 0.4 + (push - 8) * 0.03;
	const next = tr.acts.find((a) => a !== d.act && a.t1 > from + 50);
	if (
		much >= STARE_FROM &&
		next &&
		LETS_OUT.has(next.anim) &&
		next.t0 < from + 500
	) {
		next.look = at;
		return next.t1;
	}
	// (As long as there is before what he does next.)
	const ms = Math.min(
		600 + 900 * Math.min(1, much),
		(next?.t0 ?? Infinity) - from - 150,
		ballTo(tl, tr.pid, d.slam + 300) - from - 1500,
	);
	if (much < STARE_FROM || ms < 500) {
		return d.fx.t;
	}
	const P = runSpotOf(tr, from);
	const v = goingAt(tr, from);
	const pace = len(v);
	const slow = 16;
	const stop = pace / slow;
	const spot = (t: number): Pt => {
		const s = Math.min(stop, Math.max(0, t - from) / 1000);
		const g = pace > 0.1 ? s - (slow * s * s) / (2 * pace) : 0;
		return { x: P.x + v.x * g, y: P.y + v.y * g };
	};
	const till = from + ms;
	const back = rejoin(tr, till, spot(till));
	layRuns(
		tr,
		from,
		back.till,
		(t) => (t <= till ? spot(t) : along(back.at, till, t)),
		gait,
	);
	tr.arms = tr.arms.filter((g) => g.t1 <= from || g.t0 >= till);
	tr.acts.push({ t0: from + 60, t1: till, anim: "stareDown", look: at });
	tr.acts.sort((a, b) => a.t0 - b.t0);
	return till;
};
