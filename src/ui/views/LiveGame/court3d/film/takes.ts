// ONE MAN'S WHOLE ACTION. A catch or a handoff that turns into a jump shot, played
// as one real man played one: the run into it, his hands coming up for the ball, his
// steps, the dribble, up, the follow-through, the first steps after - never bits of
// it from here and there (see choose.ts, that finds film to fit a way already laid).
//
// So it goes the other way round. The game says who shoots it, from where, when the
// ball gets to him and when he lets it go. The take of a real man that comes nearest
// to that is picked, and he goes HIS way for as long as it lasts: his path, set down
// so that he lets go where the game has it go from, his turning, his timing, and the
// ball on the floor when it was on his. Bent a little for it: round about the spot
// he shoots from, so that he comes from where the game has him come from, and
// quicker or slower to have the ball just when it gets to him. The men round him go
// over with him by as much, the nearer the more, so that who is on him, and how
// close, is still what the game made it.
//
// Laid as the piece is staged, before all that goes by where they are (who goes up at
// the shot, whose hands the ball is in, nobody inside anybody). Which take each is on
// is kept with him (Track.takes): how he is turned, and which film he is on, is read
// off that (see evaluate.ts).

import { DOWN, GRAVITY } from "../bounce.ts";
import type { Act, BallSeg, CourtTimeline, Move, Track } from "../director.ts";
import {
	floorSpotOf,
	forgetRuns,
	forgetTurns,
	legsSize,
	runSpotOf,
} from "../evaluate.ts";
import { COURT_H, COURT_W, type Pt } from "../geometry.ts";
import { isLefty } from "../lefty.ts";
import type { Hand } from "../poses.ts";
import { hash01 } from "../hash01.ts";
import type { Joins } from "../stepper.ts";
import type { FilmChain } from "./chain.ts";
import { FILM_HZ, type FilmLib } from "./library.ts";
import { filmFor } from "./load.ts";

const EACH = 1000 / FILM_HZ;
const RAD = Math.PI / 180;

// As the library's file has it: frames of it, and parts of one.
export type FilmTake = {
	// The first of his frames to go by, and the last.
	a: number;
	b: number;
	// The ball in his hands; on the floor, each time, off which hand; him off the
	// floor; the ball out of his hand; him down again. (No `has`: the ball his as the
	// film begins.)
	has?: number;
	floor: [at: number, hand: Hand][];
	held?: number;
	off: number;
	go: number;
	land: number;
	// The hand he shoots with.
	hand: Hand;
	// Which way the ball came to him from, off the way to the hoop, + to his left
	// (degrees). None: not to be told.
	from?: number;
	// Where he is at each frame, off where he lets it go, the hoop straight ahead: on
	// to it, and to his left (a typical man's feet) - and how far round to his left he
	// faces (radians).
	x: number[];
	y: number[];
	yaw: number[];
};

// Him on one: from t0 till t1 (ms), the ball in his hands at `has`, out of them at
// `go`.
export type Taken = {
	t0: number;
	t1: number;
	// (Which of the library's.)
	k: number;
	has: number;
	go: number;
	// (How many frames ahead of the time he lets it go by the film is till he has the
	// ball: no more by the time he shoots it.)
	by: number;
	// (Where he lets it go, and the way to the hoop from there.)
	x: number;
	y: number;
	way: number;
	// (How far round he comes to it from another way than the real man, radians, till
	// he is about to shoot it.)
	turn: number;
	size: number;
	// (His mirror image: a left-hander.)
	left?: true;
};

const smooth01 = (u: number) => (u <= 0 ? 0 : u >= 1 ? 1 : u * u * (3 - 2 * u));
const wrap = (a: number) => a - 2 * Math.PI * Math.round(a / (2 * Math.PI));

// Which frame of it he is at.
export const takeFrame = (T: Taken, K: FilmTake, t: number): number =>
	K.go +
	(t - T.go) / EACH +
	T.by * (1 - smooth01((t - T.has) / (T.go - T.has)));
// (Come round from another way over these frames before he lets it go.)
const ROUND_FROM = 17;
const ROUND_TILL = 4;
// (On the curve through the frames.)
const along = (v: readonly number[], q: number): number => {
	const n = v.length;
	const i = Math.max(0, Math.min(n - 2, Math.floor(q)));
	const u = Math.max(0, Math.min(1, q - i));
	const b = v[i]!;
	const c = v[i + 1]!;
	const a = v[i - 1] ?? 2 * b - c;
	const d = v[i + 2] ?? 2 * c - b;
	return (
		b +
		0.5 *
			u *
			(c - a + u * (2 * a - 5 * b + 4 * c - d + u * (3 * (b - c) + d - a)))
	);
};
// Where he is on it at t, and which way he faces.
export type OnTake = { x: number; y: number; yaw: number };
export const takeAt = (T: Taken, K: FilmTake, t: number, out: OnTake): void => {
	const j = takeFrame(T, K, t);
	const q = Math.max(0, Math.min(K.b - K.a, j - K.a));
	const side = T.left ? -1 : 1;
	const way =
		T.way +
		T.turn *
			(1 - smooth01((j - (K.go - ROUND_FROM)) / (ROUND_FROM - ROUND_TILL)));
	const on = along(K.x, q) * T.size;
	// (The film's left is to the left.)
	const by = -along(K.y, q) * T.size * side;
	const c = Math.cos(way);
	const s = Math.sin(way);
	out.x = T.x + on * c - by * s;
	out.y = T.y + on * s + by * c;
	out.yaw = way - along(K.yaw, q) * side;
};

// WHICH WAY HE FACES on a take, come round to it over so long before, and out of it
// after (ms).
const TURN_IN = 350;
const TURN_OUT = 400;
const YAW: OnTake = { x: 0, y: 0, yaw: 0 };
export const takenYaw = (
	lib: FilmLib | undefined,
	list: readonly Taken[] | undefined,
	t: number,
	yaw: number,
): number => {
	const T = takenAt(list, t, TURN_IN, TURN_OUT);
	const K = T && lib?.head.takes?.[T.k];
	if (!K) {
		return yaw;
	}
	const w =
		smooth01((t - T.t0 + TURN_IN) / TURN_IN) *
		smooth01((T.t1 + TURN_OUT - t) / TURN_OUT);
	takeAt(T, K, Math.max(T.t0, Math.min(T.t1, t)), YAW);
	return yaw + wrap(YAW.yaw - yaw) * w;
};
// (The one he is on at t - or as good as, so long before it or after.)
export const takenAt = (
	list: readonly Taken[] | undefined,
	t: number,
	before = 0,
	after = 0,
): Taken | undefined => {
	if (list) {
		for (let i = list.length - 1; i >= 0; i--) {
			const T = list[i]!;
			if (t >= T.t0 - before && t <= T.t1 + after) {
				return T;
			}
		}
	}
	return undefined;
};

// HIS FILM WHILE HE IS ON ONE: laid over whatever was found for him for the while,
// from the one frame to the other.
export const onTakes = (
	lib: FilmLib,
	list: readonly Taken[] | undefined,
	ch: FilmChain,
): void => {
	for (const { T, i0, i1, first } of onChain(lib, list, ch)) {
		const at: number[] = [];
		const film: number[] = [];
		let on = 0;
		for (const [s, x] of ch.at.entries()) {
			if (x < i0) {
				at.push(x);
				film.push(ch.film[s]!);
			}
			if (x <= i1) {
				on = s;
			}
		}
		at.push(i0);
		film.push(first + (T.left ? lib.n : 0));
		if (i1 + 1 < ch.n) {
			at.push(i1);
			film.push(ch.film[on]! + i1 - ch.at[on]!);
		}
		for (let s = on + 1; s < ch.at.length; s++) {
			at.push(ch.at[s]!);
			film.push(ch.film[s]!);
		}
		ch.at = at;
		ch.film = film;
	}
};
// (Which of a chain's frames he is on each of them, and the film's at the first.)
type OnChain = {
	T: Taken;
	K: FilmTake;
	i0: number;
	i1: number;
	first: number;
};
const onChain = (
	lib: FilmLib,
	list: readonly Taken[] | undefined,
	ch: FilmChain,
): OnChain[] => {
	const out: OnChain[] = [];
	for (const T of list ?? []) {
		const K = lib.head.takes?.[T.k];
		const i0 = Math.max(0, Math.ceil((T.t0 - ch.t0) / EACH));
		const i1 = Math.min(ch.n - 1, Math.floor((T.t1 - ch.t0) / EACH));
		if (K && i1 - i0 >= 2) {
			const first = Math.max(
				K.a,
				Math.floor(takeFrame(T, K, ch.t0 + i0 * EACH)),
			);
			out.push({ T, K, i0, i1, first });
		}
	}
	return out;
};
// (And a little ahead of that or behind, as he is on it - see chain.ts bend.)
const BEND_BY = 6;
export const takesBend = (
	lib: FilmLib,
	list: readonly Taken[] | undefined,
	ch: FilmChain,
): [number, number][] => {
	const bend: [number, number][] = [];
	for (const { T, K, i0, i1, first } of onChain(lib, list, ch)) {
		const by = (x: number): [number, number] => [
			x,
			takeFrame(T, K, ch.t0 + x * EACH) - (first + x - i0),
		];
		const has = (T.has - ch.t0) / EACH;
		const go = (T.go - ch.t0) / EACH;
		if (i0 > 0) {
			bend.push([i0 - BEND_BY, 0]);
		}
		bend.push(by(i0));
		if (has > i0) {
			bend.push(by(has));
		}
		if (go > i0 && go < i1) {
			bend.push(by(go));
		}
		bend.push(by(i1), [i1 + BEND_BY, 0]);
	}
	return bend;
};

// ---------------------------------------------------------------- LAYING THEM

// A TOUCH: his from `has` till he lets it go at `go`, the ball's pieces between
// (from `a` up to `b`), the shot he takes, off a pass from `mate` or not.
type Touch = {
	tr: Track;
	act: Act;
	has: number;
	go: number;
	a: number;
	b: number;
	mate: number | undefined;
	// (How much sooner the pass to him may be thrown, and how much later, ms.)
	room: [number, number];
};
// HIS TIMING: a real man has it in his hands as long as he does for the way he comes
// into it. So he gets it that much sooner, or later, up to so much, thrown to him
// that much sooner or later - the shot goes up when it did. (The man who throws it
// has it in both hands for so long first; and not one handing it to him, right by
// him, feet.)
const SOONER = 300;
const LATER = 300;
const HAD_FIRST = 380;
const HANDED = 6;
const roomOf = (
	tl: CourtTimeline,
	a: number,
	mate: number | undefined,
	tr: Track,
): [number, number] => {
	const thrower = mate === undefined ? undefined : tl.tracks.get(mate);
	const first = thrownAt(tl, a);
	const held = tl.ball[first - 1];
	const seg = tl.ball[first]!;
	if (
		!thrower ||
		held?.kind !== "hold" ||
		held.pid !== mate ||
		held.style !== "hold"
	) {
		return [0, 0];
	}
	const P = floorSpotOf(thrower, seg.t0);
	const Q = floorSpotOf(tr, tl.ball[a]!.t0);
	const act = passOf(thrower, seg.t0);
	if (!P || !Q || !act || Math.hypot(P.x - Q.x, P.y - Q.y) < HANDED) {
		return [0, 0];
	}
	// (Nothing else of his in the way of it.)
	const i = thrower.acts.indexOf(act);
	const before = thrower.acts[i - 1]?.t1 ?? -Infinity;
	const after = thrower.acts[i + 1]?.t0 ?? Infinity;
	return [
		Math.max(
			0,
			Math.min(SOONER, seg.t0 - held.t0 - HAD_FIRST, act.t0 - before),
		),
		Math.max(0, Math.min(LATER, after - act.t1)),
	];
};
// (The first of the ball's pieces of the pass that ends with it his at the piece `a`.)
const thrownAt = (tl: CourtTimeline, a: number): number => {
	let f = a - 1;
	while (f > 0 && tl.ball[f - 1]!.kind === "fly") {
		f--;
	}
	return f;
};
const passOf = (tr: Track, t: number): Act | undefined =>
	tr.acts.find((x) => x.t0 <= t && x.t1 > t && x.anim.startsWith("pass"));
// (Any longer with it, and he is working his man: not one move.)
const TOUCH_MOST = 3200;
// (Every one of them that begins and ends from `from` on, by a man who goes by
// film.)
export const touchesOf = (tl: CourtTimeline, from = -Infinity): Touch[] => {
	const out: Touch[] = [];
	const { ball } = tl;
	for (let b = 1; b < ball.length; b++) {
		const s = ball[b]!;
		if (s.kind !== "fly" || s.t0 < from || !("pid" in s.from)) {
			continue;
		}
		const { pid } = s.from;
		const tr = tl.tracks.get(pid);
		const act = tr?.acts.find((x) => x.t0 < s.t0 && x.t1 > s.t0);
		if (
			!tr ||
			!tl.gaits?.has(pid) ||
			act?.anim !== "shoot" ||
			!act.look ||
			act.form === undefined ||
			act.lean ||
			act.flash ||
			act.quiet
		) {
			continue;
		}
		let a = b;
		while (a > 0) {
			const h = ball[a - 1]!;
			if (h.kind !== "hold" || h.pid !== pid || h.dead) {
				break;
			}
			a--;
		}
		const came = ball[a - 1];
		const first = ball[a]!;
		if (
			a === b ||
			came?.kind !== "fly" ||
			came.dead ||
			!("pid" in came.to) ||
			came.to.pid !== pid ||
			first.t0 < from ||
			s.t0 - first.t0 > TOUCH_MOST
		) {
			continue;
		}
		const thrown = ball[thrownAt(tl, a)]!;
		const mate =
			thrown.kind === "fly" && "pid" in thrown.from && thrown.from.pid !== pid
				? thrown.from.pid
				: undefined;
		out.push({
			tr,
			act,
			has: first.t0,
			go: s.t0,
			a,
			b,
			mate,
			room: roomOf(tl, a, mate, tr),
		});
	}
	return out;
};

// WHAT ONE COSTS, squared, over what is as good as nothing: the ball in his hands
// sooner or later; come round from another way, and the pass from another side; how
// far from where the game had him he is with it; and, more than any of those, how
// hard he has to go to be on it and back on his own way after - how much he speeds
// up, stops and turns for it more than he did, and how fast.
export const FITS = {
	turn: 14 * RAD,
	by: 1,
	sooner: 400,
	from: 55 * RAD,
	off: 4.5,
	// (A foot a second, a second, all of a second of it; and a foot a second over
	// what men run at.)
	hard: 13,
	fast: 2.5,
	top: 15,
	// (As far off his way as this, feet.)
	over: 7.5,
	// (Each man his own way, and not the same one over and over.)
	liking: 0.6,
	// (The less of his run in, and the sooner out of it after, a second of it.)
	late: 1,
	short: 1.5,
	// (Onto it from a run another way than he faces on it.)
	faces: 55 * RAD,
	most: 8.5,
};
const TURNS = [0, -8, 8, -16, 16, -24, 24].map((d) => d * RAD);
const BY_MOST = 1.8;
// (Into it from as much of his run as the film has, no more than so long before the
// ball gets there, or from later on - at the latest so long before.)
const IN_MOST = 1200;
const IN_LEAST = 200;
// (Already on his dribble: so long before he lets it go.)
const ON_LEAST = 1000;
const IN_STEP = 250;
// (Out of it so long after he is down - or sooner, with something else to do.)
const ON_AFTER = [850, 500, 150] as const;
// (Off his way and onto it over so long, or back.)
const EASES = [500, 800, 1200, 1700, 2400];

// How far off his way at u (0 to 1) of an ease of `ms`: from nothing to `d`, going
// `v` there (feet a second).
const eased = (u: number, d: number, v: number, ms: number): number =>
	u * u * (d * (3 - 2 * u) + ((v * ms) / 1000) * (u - 1));

// HIS WAY AS THE GAME HAS IT round a touch, every GRID ms from t0: looked at over
// and over for every take.
const GRID = 50;
type Way = { t0: number; n: number; x: Float64Array; y: Float64Array };
const wayOf = (tr: Track, from: number, to: number): Way | undefined => {
	const n = Math.ceil((to - from) / GRID) + 1;
	const w = { t0: from, n, x: new Float64Array(n), y: new Float64Array(n) };
	for (let i = 0; i < n; i++) {
		const p = floorSpotOf(tr, from + i * GRID);
		if (!p) {
			return undefined;
		}
		w.x[i] = p.x;
		w.y[i] = p.y;
	}
	return w;
};
const onWay = (w: Way, t: number, out: Pt): void => {
	const q = Math.max(0, Math.min(w.n - 1.001, (t - w.t0) / GRID));
	const i = Math.floor(q);
	const u = q - i;
	out.x = w.x[i]! + (w.x[i + 1]! - w.x[i]!) * u;
	out.y = w.y[i]! + (w.y[i + 1]! - w.y[i]!) * u;
};
const HIM: OnTake = { x: 0, y: 0, yaw: 0 };
const NEXT: OnTake = { x: 0, y: 0, yaw: 0 };
const WAS: Pt = { x: 0, y: 0 };
// (How far over from it the take has him at t, and how much faster that way.)
const GOING = 60;
type Off = { x: number; y: number; vx: number; vy: number };
const offAt = (T: Taken, K: FilmTake, w: Way, t: number): Off => {
	takeAt(T, K, t, HIM);
	takeAt(T, K, t + GOING, NEXT);
	onWay(w, t, WAS);
	const x = HIM.x - WAS.x;
	const y = HIM.y - WAS.y;
	onWay(w, t + GOING, WAS);
	return {
		x,
		y,
		vx: ((NEXT.x - WAS.x - x) * 1000) / GOING,
		vy: ((NEXT.y - WAS.y - y) * 1000) / GOING,
	};
};
// A TAKE LAID IN HIS WAY: onto it over `ease[0]` ms, off it over `ease[1]`. How far
// over from where the game had him he is at t, into `out`.
type Fit = {
	T: Taken;
	cost: number;
	ease: [number, number];
	into: Off;
	out: Off;
};
const overAt = (f: Fit, K: FilmTake, w: Way, t: number, out: Pt): void => {
	const { T, ease, into, out: off } = f;
	if (t < T.t0) {
		const u = Math.max(0, 1 - (T.t0 - t) / ease[0]);
		out.x = eased(u, into.x, into.vx, ease[0]);
		out.y = eased(u, into.y, into.vy, ease[0]);
	} else if (t <= T.t1) {
		takeAt(T, K, t, HIM);
		onWay(w, t, WAS);
		out.x = HIM.x - WAS.x;
		out.y = HIM.y - WAS.y;
	} else {
		const u = Math.max(0, 1 - (t - T.t1) / ease[1]);
		out.x = eased(u, off.x, -off.vx, ease[1]);
		out.y = eased(u, off.y, -off.vy, ease[1]);
	}
};
// (How hard he goes from a to b of it, next to how he went.)
const OVER = 200;
const HARD_STEP = 100;
const O: Pt = { x: 0, y: 0 };
const hardOf = (f: Fit, K: FilmTake, w: Way, a: number, b: number): number => {
	let hard = 0;
	let most = 0;
	const s = 1 / (OVER / 1000) ** 2;
	const n = Math.max(2, Math.round((b - a) / HARD_STEP));
	for (let k = 0; k <= n; k++) {
		const t = a + ((b - a) * k) / n;
		let ax = 0;
		let ay = 0;
		let wx = 0;
		let wy = 0;
		let vx = 0;
		let vy = 0;
		for (let q = -1; q <= 1; q++) {
			overAt(f, K, w, t + q * OVER, O);
			onWay(w, t + q * OVER, WAS);
			const m = q === 0 ? -2 : 1;
			wx += m * WAS.x;
			wy += m * WAS.y;
			ax += m * (WAS.x + O.x);
			ay += m * (WAS.y + O.y);
			vx += q * (WAS.x + O.x);
			vy += q * (WAS.y + O.y);
			if (q === 0) {
				most = Math.max(most, Math.hypot(O.x, O.y));
			}
		}
		const v = (Math.hypot(vx, vy) * 500) / OVER;
		hard +=
			((ax * ax + ay * ay - wx * wx - wy * wy) * s * s) / FITS.hard ** 2 +
			(Math.max(0, v - FITS.top) / FITS.fast) ** 2;
	}
	return (
		Math.max(0, (hard * (b - a)) / 1000 / (n + 1)) + (most / FITS.over) ** 2
	);
};
// (On to it, or off it, over as long as is easiest on him.)
const easiest = (
	f: Fit,
	K: FilmTake,
	w: Way,
	side: 0 | 1,
	room: number,
): number => {
	let best = Infinity;
	let ms = EASES[0]!;
	for (const e of EASES) {
		if (e > room) {
			break;
		}
		f.ease[side] = e;
		const c =
			side === 0
				? hardOf(f, K, w, f.T.t0 - e, f.T.t0 + 100)
				: hardOf(f, K, w, f.T.t1 - 100, f.T.t1 + e);
		if (c < best) {
			best = c;
			ms = e;
		}
	}
	f.ease[side] = ms;
	return best;
};

// (How far round he has to come to face as he does on it: going somewhere he faces
// that way.)
const RUNS = [3, 9] as const;
const turnsOnto = (f: Fit, K: FilmTake, w: Way): number => {
	const { t0 } = f.T;
	overAt(f, K, w, t0 - OVER, O);
	onWay(w, t0 - OVER, WAS);
	const x = O.x + WAS.x;
	const y = O.y + WAS.y;
	overAt(f, K, w, t0, O);
	onWay(w, t0, WAS);
	const vx = ((O.x + WAS.x - x) * 1000) / OVER;
	const vy = ((O.y + WAS.y - y) * 1000) / OVER;
	const goes = smooth01((Math.hypot(vx, vy) - RUNS[0]) / (RUNS[1] - RUNS[0]));
	if (goes === 0) {
		return 0;
	}
	takeAt(f.T, K, t0, HIM);
	return goes * (wrap(HIM.yaw - Math.atan2(vy, vx)) / FITS.faces) ** 2;
};

const fitsOf = (
	tl: CourtTimeline,
	lib: FilmLib,
	touch: Touch,
	w: Way,
	free: [number, number],
): Fit | undefined => {
	const { tr, act, go, a, b, mate, room } = touch;
	const at = { x: 0, y: 0 };
	const caught = { x: 0, y: 0 };
	onWay(w, go, at);
	onWay(w, touch.has, caught);
	const lefty = isLefty(tr.pid);
	const way = Math.atan2(act.look!.y - at.y, act.look!.x - at.x);
	const size = legsSize(tl, tr.pid);
	const first = tl.ball
		.slice(a, b)
		.find((s) => s.kind === "hold" && s.style !== "hold");
	const thrower = mate === undefined ? undefined : tl.tracks.get(mate);
	const thrown = thrower && floorSpotOf(thrower, touch.has - 300);
	const passed =
		thrown && wrap(Math.atan2(thrown.y - caught.y, thrown.x - caught.x) - way);
	const all: Fit[] = [];
	for (const [k, K] of lib.head.takes!.entries()) {
		if (K.floor.length > 0 !== (first !== undefined)) {
			continue;
		}
		const left = (K.hand === "L") !== lefty;
		// (When he has it - as near when the real man did as it can be thrown to him -
		// and how far off that the film is then. Already on his dribble as the film
		// begins: on it since he had it.)
		let has = go - (K.go - K.a) * EACH + 1;
		let by = 0;
		let sooner = 0;
		if (K.has === undefined) {
			const into = dribbleInto(
				touch.has,
				first!.t0,
				go - (K.go - K.floor[0]![0]) * EACH,
			);
			if (!into) {
				continue;
			}
			has = Math.max(has, into.t0);
			sooner = into.t0 - first!.t0;
		} else {
			has = Math.max(
				touch.has - room[0],
				Math.min(touch.has + room[1], go - (K.go - K.has) * EACH),
			);
			by = K.has - K.go - (has - go) / EACH;
			sooner = has - touch.has;
			if (Math.abs(by) > BY_MOST) {
				continue;
			}
		}
		const starts = K.has === undefined ? has : has - (K.has - K.a) * EACH + 1;
		const till = Math.min(
			go + (K.b - K.go) * EACH - 1,
			go + (K.land - K.go) * EACH + ON_AFTER[0],
		);
		const from =
			K.from === undefined || passed === undefined
				? undefined
				: -K.from * RAD * (left ? -1 : 1);
		const liking =
			FITS.liking *
			(hash01(tr.pid + 31, k + 7) + hash01(Math.round(go / 100), k + 211));
		for (const turn of TURNS) {
			const T: Taken = {
				t0: starts,
				t1: till,
				k,
				has,
				go,
				by,
				x: at.x,
				y: at.y,
				way,
				turn,
				size,
				...(left ? { left } : {}),
			};
			let cost =
				(turn / FITS.turn) ** 2 +
				(by / FITS.by) ** 2 +
				(sooner / FITS.sooner) ** 2 +
				liking +
				(from === undefined
					? 0.4
					: (wrap(passed! - from - turn) / FITS.from) ** 2);
			// (How far off his way, from when he has it till he lets it go.)
			for (let i = 0; i < 5; i++) {
				const o = offAt(T, K, w, has + ((go - has) * i) / 5);
				cost += (o.x * o.x + o.y * o.y) / 5 / FITS.off ** 2;
			}
			all.push({
				T,
				cost,
				ease: [EASES[0]!, EASES[0]!],
				into: offAt(T, K, w, starts),
				out: offAt(T, K, w, till),
			});
		}
	}
	// (The likeliest first: none that costs more already than the best there is.)
	all.sort((p, q) => p.cost - q.cost);
	let best: Fit | undefined;
	for (const f of all) {
		if (f.cost >= Math.min(best?.cost ?? Infinity, 2 * FITS.most)) {
			break;
		}
		const K = lib.head.takes![f.T.k]!;
		const { has } = f.T;
		// (Out of it when it is easiest on him.)
		let out = Infinity;
		const lands = go + (K.land - K.go) * EACH;
		const till = f.T.t1;
		for (const after of ON_AFTER) {
			const t1 = lands + after;
			if (after !== ON_AFTER[0] && t1 >= till) {
				continue;
			}
			const T = { ...f.T, t1: Math.min(t1, till) };
			const g: Fit = {
				...f,
				T,
				ease: [EASES[0]!, EASES[0]!],
				out: offAt(T, K, w, T.t1),
			};
			const c =
				(FITS.short * (lands + ON_AFTER[0] - T.t1)) / 1000 +
				easiest(g, K, w, 1, free[1] - T.t1);
			if (c < out) {
				out = c;
				f.T = T;
				f.ease = g.ease;
				f.out = g.out;
			}
		}
		if (out === Infinity) {
			continue;
		}
		const base = f.cost + out;
		const from = Math.max(f.T.t0, has - IN_MOST);
		const last = K.has === undefined ? go - ON_LEAST : has - IN_LEAST;
		for (let t0 = from; t0 <= last; t0 += IN_STEP) {
			const late = base + (FITS.late * (t0 - from)) / 1000;
			if (best && late >= best.cost) {
				break;
			}
			const T = { ...f.T, t0 };
			const g: Fit = {
				...f,
				T,
				ease: [EASES[0]!, f.ease[1]],
				into: offAt(T, K, w, t0),
			};
			g.cost = late + easiest(g, K, w, 0, t0 - free[0]) + turnsOnto(g, K, w);
			if (!best || g.cost < best.cost) {
				best = g;
			}
		}
	}
	return best;
};

// HIS WAY FROM a TO b LAID AGAIN, as `at` has him: all of it, eased aside off
// others or not (what of that begins or ends in it, whole).
const LAID = 1000 / FILM_HZ;
const layAgain = (
	tr: Track,
	a: number,
	b: number,
	at: (t: number, was: Pt) => Pt,
	his: boolean,
): void => {
	let from = a;
	let to = b;
	const ends = (q: { t0: number; dx: number[] }) =>
		q.t0 + (q.dx.length - 1) * SEP_EACH;
	for (let again = true; again;) {
		again = false;
		const hold = (t0: number, t1: number) => {
			if (t0 < to && t1 > from && (t0 < from || t1 > to)) {
				from = Math.min(from, t0);
				to = Math.max(to, t1);
				again = true;
			}
		};
		for (const n of tr.nudges ?? []) {
			hold(n.t0, n.t1);
		}
		for (const q of tr.sep ?? []) {
			hold(q.t0, ends(q));
		}
		// (Nor a move cut short, how he goes over it another way then.)
		for (const m of tr.moves) {
			if (m.t1 - m.t0 < CUT_NO) {
				hold(m.t0, m.t1);
			}
		}
	}
	const n = Math.max(1, Math.round((to - from) / (his ? LAID : 2 * LAID)));
	const T = (k: number) => (k === n ? to : from + ((to - from) * k) / n);
	const spots: Pt[] = [];
	for (let k = 0; k <= n; k++) {
		const was = floorSpotOf(tr, T(k)) ?? runSpotOf(tr, T(k));
		spots.push(at(T(k), was));
	}
	const pace = (k: number): number => {
		const i = Math.max(0, k - 1);
		const j = Math.min(n, k + 1);
		return (
			(Math.hypot(spots[j]!.x - spots[i]!.x, spots[j]!.y - spots[i]!.y) *
				1000) /
			(T(j) - T(i))
		);
	};
	const kept: Move[] = [];
	const after: Move[] = [];
	for (const m of tr.moves) {
		if (m.t1 <= from) {
			kept.push(m);
		} else if (m.t0 < from) {
			kept.push({ ...m, t1: from, to: spots[0]!, v1: pace(0) });
		}
		if (m.t0 >= to) {
			after.push(m);
		} else if (m.t1 > to) {
			after.push({ ...m, t0: to, from: spots[n]!, v0: pace(n) });
		}
	}
	const laid: Move[] = [];
	let i = 0;
	let stood = spots[0]!;
	for (let k = 0; k < n; k++) {
		const v = (pace(k) + pace(k + 1)) / 2;
		const p = spots[k + 1]!;
		if (v < STOOD[0] && Math.hypot(p.x - stood.x, p.y - stood.y) < STOOD[1]) {
			continue;
		}
		while (i + 1 < tr.moves.length && tr.moves[i + 1]!.t0 <= T(k)) {
			i++;
		}
		const m = tr.moves[i];
		laid.push({
			t0: T(k),
			t1: T(k + 1),
			from: stood,
			to: p,
			anim: !his && m && m.t0 <= T(k) ? m.anim : v < WALKS ? "walk" : "run",
			...(!his && m?.face && m.t0 <= T(k) ? { face: m.face } : {}),
			v0: pace(k),
			v1: pace(k + 1),
			steady: true,
		});
		stood = p;
	}
	tr.moves = [...kept, ...laid, ...after];
	tr.nudges = tr.nudges?.filter((q) => q.t1 <= from || q.t0 >= to);
	tr.sep = tr.sep?.filter((q) => ends(q) <= from || q.t0 >= to);
	forgetRuns([tr]);
	forgetTurns([tr]);
};
const SEP_EACH = 50;
const CUT_NO = 1500;
const STOOD = [0.35, 0.04] as const;
const WALKS = 6;

// (When he is at this frame of it.)
const whenAt = (T: Taken, K: FilmTake, j: number): number => {
	let a = T.t0 - 1000;
	let b = T.t1 + 1000;
	for (let i = 0; i < 24; i++) {
		const m = (a + b) / 2;
		if (takeFrame(T, K, m) < j) {
			a = m;
		} else {
			b = m;
		}
	}
	return Math.round((a + b) / 2);
};
// (His dribble so that the ball is on the floor at `down`, in as many bounces as men
// bounce it: how long each, ms, and since when - as near as can be to when the game
// had him start on it, `then`, and not till he has had it a moment. None: not to be
// done.)
const BOUNCE = [380, 660] as const;
const BOUNCES_MOST = 5;
const HAD_BEFORE = 150;
const dribbleInto = (
	has: number,
	then: number,
	down: number,
): { long: number; t0: number } | undefined => {
	let best: { long: number; t0: number } | undefined;
	for (let n = 0; n < BOUNCES_MOST; n++) {
		const first = Math.max(has + HAD_BEFORE, down - BOUNCE[1] * (n + DOWN));
		const last = down - BOUNCE[0] * (n + DOWN);
		if (first > last) {
			break;
		}
		const t0 = Math.max(first, Math.min(last, then));
		if (!best || Math.abs(t0 - then) < Math.abs(best.t0 - then)) {
			best = { long: (down - t0) / (n + DOWN), t0 };
		}
	}
	return best;
};
// THE BALL AS HE HAD IT: held, on the floor when it was on his, held again and up.
// (`was`: its pieces till then.)
const ballAsHis = (
	T: Taken,
	K: FilmTake,
	pid: number,
	was: readonly BallSeg[],
): BallSeg[] => {
	const hold = (t0: number): BallSeg => ({
		kind: "hold",
		t0,
		pid,
		style: "hold",
	});
	const dribble = (t0: number, long: number, hand: Hand): BallSeg => ({
		kind: "hold",
		t0,
		pid,
		style: "dribble",
		hand: T.left ? (hand === "R" ? "L" : "R") : hand,
		rate: 1000 / long,
	});
	const downs = K.floor.map(([j]) => whenAt(T, K, j));
	const out: BallSeg[] = [];
	if (downs.length === 0) {
		return [hold(T.has)];
	}
	const held = whenAt(T, K, K.held ?? K.floor.at(-1)![0] + 3);
	// (A bounce goes DOWN of the way on to the floor, the rest back up.)
	const last = (held - downs.at(-1)!) / (1 - DOWN);
	const longs = downs.map((down, i) =>
		i + 1 < downs.length ? downs[i + 1]! - down : last,
	);
	if (K.has === undefined) {
		const then = was.find((s) => s.kind === "hold" && s.style !== "hold")!.t0;
		const { t0, long } = dribbleInto(was[0]!.t0, then, downs[0]!)!;
		out.push(hold(was[0]!.t0), dribble(Math.round(t0), long, K.floor[0]![1]));
	} else {
		const t0 = Math.max(T.has + 1, Math.round(downs[0]! - DOWN * longs[0]!));
		out.push(hold(T.has), dribble(t0, longs[0]!, K.floor[0]![1]));
	}
	// (Each bounce after as long as his, from the floor on.)
	for (const [i, down] of downs.entries()) {
		if (i + 1 < downs.length || K.has === undefined) {
			const next = dribble(down - 40, longs[i]!, K.floor[i]![1]);
			if (next.kind === "hold" && next.t0 > out.at(-1)!.t0) {
				next.floor = true;
				out.push(next);
			}
		}
	}
	out.push(hold(held));
	return out;
};
// (The pass to him thrown so much later, or sooner: the ball, the man who throws it
// and him taking it.)
const thrownLater = (tl: CourtTimeline, touch: Touch, by: number): void => {
	const { tr, a, mate, has } = touch;
	if (by === 0) {
		return;
	}
	const first = thrownAt(tl, a);
	const act = passOf(tl.tracks.get(mate!)!, tl.ball[first]!.t0);
	const takes = tr.acts.find(
		(x) => x.t0 <= has && x.t1 > has && x.anim.startsWith("catch"),
	);
	for (const x of [act, takes]) {
		if (x) {
			x.t0 += by;
			x.t1 += by;
		}
	}
	for (let i = first; i < a; i++) {
		const s = tl.ball[i]!;
		if (s.kind === "fly") {
			s.t0 += by;
			s.t1 += by;
		}
	}
};

// THE MEN ROUND HIM GO OVER WITH HIM: all of it this near him, none this far (feet).
const WITH_HIM = [3.5, 14] as const;
const HARDLY = 0.12;
const IN_BOUNDS = 0.4;
// (Over by `by` - toward a line, less the nearer it he is: never over it.)
const overBy = (x: number, by: number, court: number): number => {
	const room = Math.max(0.01, (by < 0 ? x : court - x) - IN_BOUNDS);
	return x + Math.sign(by) * room * (1 - Math.exp(-Math.abs(by) / room));
};

// (Each as those round about it are, EVEN steps either side.)
const EVEN = 5;
const evened = (v: Float64Array): Float64Array => {
	const out = new Float64Array(v.length);
	for (let i = 0; i < v.length; i++) {
		let sum = 0;
		for (let j = -EVEN; j <= EVEN; j++) {
			sum += v[Math.max(0, Math.min(v.length - 1, i + j))]!;
		}
		out[i] = sum / (2 * EVEN + 1);
	}
	return out;
};

const layTake = (
	tl: CourtTimeline,
	touch: Touch,
	K: FilmTake,
	fit: Fit,
	w: Way,
): void => {
	const { tr, act, a, b } = touch;
	const { T, ease } = fit;
	const from = T.t0 - ease[0];
	const to = T.t1 + ease[1];
	// (How far over from his way he goes, and where that was: every step of it.)
	const n = Math.ceil((to - from) / LAID);
	const was: Pt[] = [];
	const over: Pt[] = [];
	for (let k = 0; k <= n; k++) {
		const t = from + k * LAID;
		const p = { x: 0, y: 0 };
		const o = { x: 0, y: 0 };
		overAt(fit, K, w, t, o);
		onWay(w, t, p);
		was.push(p);
		over.push(o);
	}
	const read = (v: Pt[], t: number): Pt => {
		const q = Math.max(0, Math.min(n, (t - from) / LAID));
		const i = Math.min(n - 1, Math.floor(q));
		const p = v[i]!;
		const r = v[i + 1]!;
		return { x: p.x + (r.x - p.x) * (q - i), y: p.y + (r.y - p.y) * (q - i) };
	};
	// (Theirs goes on evenly: not each sharp step of his.)
	const overX = evened(evened(Float64Array.from(over, (p) => p.x)));
	const overY = evened(evened(Float64Array.from(over, (p) => p.y)));
	for (const other of tl.tracks.values()) {
		if (other === tr || other.pid < 0) {
			continue;
		}
		// (By how far from him he was, round about then.)
		const near = new Float64Array(n + 1);
		for (let k = 0; k <= n; k++) {
			const him = was[k]!;
			const p = floorSpotOf(other, from + k * LAID);
			near[k] = p
				? 1 -
					smooth01(
						(Math.hypot(p.x - him.x, p.y - him.y) - WITH_HIM[0]) /
							(WITH_HIM[1] - WITH_HIM[0]),
					)
				: 0;
		}
		const share = evened(evened(near)).map(
			(w, k) => w * smooth01(k / EVEN) * smooth01((n - k) / EVEN),
		);
		const by = (t: number): Pt => {
			const q = Math.max(0, Math.min(n, (t - from) / LAID));
			const i = Math.min(n - 1, Math.floor(q));
			const u = q - i;
			const w = share[i]! + (share[i + 1]! - share[i]!) * u;
			return {
				x: (overX[i]! + (overX[i + 1]! - overX[i]!) * u) * w,
				y: (overY[i]! + (overY[i + 1]! - overY[i]!) * u) * w,
			};
		};
		let most = 0;
		for (let k = 0; k <= n; k++) {
			most = Math.max(most, Math.hypot(overX[k]!, overY[k]!) * share[k]!);
		}
		if (most > HARDLY) {
			layAgain(
				other,
				from,
				to,
				(t, p) => {
					if (t <= from || t >= to) {
						return p;
					}
					const o = by(t);
					return {
						x: overBy(p.x, o.x, COURT_W),
						y: overBy(p.y, o.y, COURT_H),
					};
				},
				false,
			);
		}
	}
	layAgain(
		tr,
		from,
		to,
		(t, p) => {
			if (t >= T.t0 && t <= T.t1) {
				takeAt(T, K, t, HIM);
				return { x: HIM.x, y: HIM.y };
			}
			if (t <= from || t >= to) {
				return p;
			}
			const o = read(over, t);
			return { x: p.x + o.x, y: p.y + o.y };
		},
		true,
	);
	if (K.has !== undefined) {
		thrownLater(tl, touch, T.has - touch.has);
	}
	tl.ball = [
		...tl.ball.slice(0, a),
		...ballAsHis(T, K, tr.pid, tl.ball.slice(a, b)),
		...tl.ball.slice(b),
	];
	// (Up off the floor as long as he was, and so as high.)
	const D = act.t1 - act.t0;
	const off = T.go - (K.go - K.off) * EACH;
	const land = T.go + (K.land - K.go) * EACH;
	const up = (land - off) / 1000;
	act.jump = [(off - act.t0) / D, (land - act.t0) / D, (GRAVITY * up * up) / 8];
	(tr.takes ??= []).push(T);
};

// (Looked at from so long before he has it till so long after he lets it go.)
const AROUND = [4000, 4500] as const;
// EVERY ONE OF THEM IN A PIECE, from `from` on. How many.
export const wholeTakes = (
	tl: CourtTimeline & { joins?: Joins },
	from = -Infinity,
): number => {
	const lib = filmFor(tl);
	if (!lib?.head.takes?.length) {
		return 0;
	}
	const joins = [tl.joins?.from?.t, tl.joins?.to?.t].filter(
		(t) => t !== undefined,
	);
	let n = 0;
	for (let i = 0; ; i++) {
		// (Read again each time: the last one laid the ball anew.)
		const touch = touchesOf(tl, from)[i];
		if (!touch) {
			return n;
		}
		const { tr, act, has, go } = touch;
		// (What he is at before it and after, left as it is.)
		let before = Math.max(from, has - AROUND[0]);
		let after = Math.min(tl.end, go + AROUND[1]);
		for (const x of tr.acts) {
			if (x === act || !(x.jump || x.zKeys || x.tap || x.rim)) {
				continue;
			}
			if (x.t0 < has) {
				before = Math.max(before, x.t1);
			} else if (x.t0 > go) {
				after = Math.min(after, x.t0);
			}
		}
		// (Nor with it in his hands before that, or after.)
		for (const [k, s] of tl.ball.entries()) {
			if (s.kind === "hold" && s.pid === tr.pid) {
				if (k < touch.a) {
					before = Math.max(before, tl.ball[k + 1]!.t0);
				} else if (k >= touch.b) {
					after = Math.min(after, s.t0);
					break;
				}
			}
		}
		for (const T of tr.takes ?? []) {
			before = Math.max(before, T.t1 + 300);
		}
		const w = wayOf(tr, has - AROUND[0] - 2 * OVER, go + AROUND[1] + 2 * OVER);
		const fit = w && fitsOf(tl, lib, touch, w, [before, after]);
		if (!w || !fit || fit.cost > FITS.most) {
			continue;
		}
		const a = fit.T.t0 - fit.ease[0] - 200;
		const b = fit.T.t1 + fit.ease[1] + 200;
		if (joins.some((t) => t > a && t < b) || b > tl.end) {
			continue;
		}
		layTake(tl, touch, lib.head.takes[fit.T.k]!, fit, w);
		n++;
	}
};
