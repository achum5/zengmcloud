import { pathAt, type Pt } from "./geometry.ts";
import { ANIMS, poseAt, stepLength } from "./poses.ts";

// A MAN WALKING SOMEWHERE ON HIS OWN, off the floor: off from a standstill and
// up to his pace, round each corner on a curve - slower the tighter it is - and
// pulled up where he is going, his body coming round with him all along. Worked
// out once for the whole way, a place every WAY_STEP ms: staging asks it where
// he is as the picture does (see the director's checkIn), so that what is
// planned round him is what is seen.
const WAY_STEP = 50;
// (Feet and seconds: how fast he walks, how hard he gets going and pulls up,
// how fast he comes round, radians; how much of a corner he cuts.)
const PACE = 4.9;
const PUSH = 6.5;
const RUN_PUSH = 20;
const ROUND = 2.7;
const CUT = 1.2;
// (Seconds: how soon out of it he is round from how he stood, how late into it
// he is turning to how he will stand - and over how long each turn is spread,
// either side.)
const TURN_IN = 0.3;
const TURN_OUT = 0.5;
const SPREAD = 0.2;
// (So short a way he does not turn to it at all; and all the way from so much more.)
const SIDEWAYS = 0.8;
const SIDEWAYS_TO = 1;
const strideOf = (anim: "walk" | "run") => {
	const a = ANIMS[anim];
	return a.kind === "cycle" ? a.stride : 4.6;
};
// (Somebody else's own pace, feet a second; or at a run.)
export type Gait = { pace?: number; anim?: "walk" | "run" };
// How long it takes him to go so far straight there, ms: as wayAlong has it.
export const wayMs = (
	far: number,
	{ pace = PACE, anim = "walk" }: Gait = {},
): number => {
	const push = anim === "run" ? RUN_PUSH : PUSH;
	return (
		1000 *
		(far * push > pace * pace
			? far / pace + pace / push
			: 2 * Math.sqrt(far / push))
	);
};

// x, y, which way he faces, how far through his stride, how long a stride.
const ROW = 5;
export type Way = { ms: number; n: number; at: Float32Array };
export type OnWay = Pt & { yaw: number; phase: number; len: number };

// Each corner cut on a curve, and the whole of it in short pieces.
const PIECE = 0.15;
const curved = (path: Pt[]): Pt[] => {
	const ps = path.filter(
		(p, n) =>
			n === 0 || Math.hypot(p.x - path[n - 1]!.x, p.y - path[n - 1]!.y) > 0.05,
	);
	const out: Pt[] = [ps[0]!];
	const to = (p: Pt) => {
		const a = out.at(-1)!;
		// (However short the whole of it is, in two: off from standing, and up again.)
		const n = Math.max(
			ps.length === 2 ? 2 : 0,
			Math.ceil(Math.hypot(p.x - a.x, p.y - a.y) / PIECE),
		);
		for (let i = 1; i <= n; i++) {
			out.push({
				x: a.x + ((p.x - a.x) * i) / n,
				y: a.y + ((p.y - a.y) * i) / n,
			});
		}
	};
	for (let n = 1; n < ps.length; n++) {
		const b = ps[n]!;
		const c = ps[n + 1];
		if (!c) {
			to(b);
			break;
		}
		const a = ps[n - 1]!;
		const la = Math.hypot(a.x - b.x, a.y - b.y);
		const lc = Math.hypot(c.x - b.x, c.y - b.y);
		const r = Math.min(CUT, la / 2, lc / 2);
		const A = {
			x: b.x + ((a.x - b.x) * r) / la,
			y: b.y + ((a.y - b.y) * r) / la,
		};
		const C = {
			x: b.x + ((c.x - b.x) * r) / lc,
			y: b.y + ((c.y - b.y) * r) / lc,
		};
		to(A);
		for (let i = 1; i <= 8; i++) {
			const u = i / 8;
			const v = 1 - u;
			to({
				x: v * v * A.x + 2 * u * v * b.x + u * u * C.x,
				y: v * v * A.y + 2 * u * v * b.y + u * u * C.y,
			});
		}
	}
	return out;
};
const wrapped = (a: number) => a - Math.round(a / (Math.PI * 2)) * Math.PI * 2;

// The way along a path, from facing `yaw0` to facing `yaw1`.
export const wayAlong = (
	path: Pt[],
	yaw0: number,
	yaw1: number,
	{ pace: most = PACE, anim = "walk" }: Gait = {},
): Way => {
	const push = anim === "run" ? RUN_PUSH : PUSH;
	const stride = strideOf(anim);
	const ps = curved(path);
	const m = ps.length;
	// How fast he can go at each: no faster than he comes round there, than he
	// can have got going by then, or than he can pull up from.
	const dir: number[] = [];
	const len: number[] = [];
	for (let i = 0; i + 1 < m; i++) {
		const d = Math.atan2(ps[i + 1]!.y - ps[i]!.y, ps[i + 1]!.x - ps[i]!.x);
		dir.push(i === 0 ? d : dir[i - 1]! + wrapped(d - dir[i - 1]!));
		len.push(Math.hypot(ps[i + 1]!.x - ps[i]!.x, ps[i + 1]!.y - ps[i]!.y));
	}
	const v: number[] = ps.map((_, i) => {
		const a = Math.max(0, i - 4);
		const b = Math.min(m - 2, i + 3);
		let over = 0;
		for (let k = a; k <= b; k++) {
			over += len[k] ?? 0;
		}
		const turn = b > a ? Math.abs(dir[b]! - dir[a]!) / over : 0;
		return Math.min(most, turn > 0 ? ROUND / turn : most);
	});
	v[0] = 0;
	v[m - 1] = 0;
	for (let i = 1; i < m; i++) {
		v[i] = Math.min(v[i]!, Math.sqrt(v[i - 1]! ** 2 + 2 * push * len[i - 1]!));
	}
	for (let i = m - 2; i >= 0; i--) {
		v[i] = Math.min(v[i]!, Math.sqrt(v[i + 1]! ** 2 + 2 * push * len[i]!));
	}
	const when = [0];
	for (let i = 1; i < m; i++) {
		when.push(
			when[i - 1]! + (2 * len[i - 1]!) / Math.max(0.1, v[i - 1]! + v[i]!),
		);
	}
	const secs = when[m - 1]!;
	// Where he is at each step of it, and which way his way goes there.
	const n = Math.max(1, Math.ceil((secs * 1000) / WAY_STEP));
	const dt = secs / n;
	const at = new Float32Array((n + 1) * ROW);
	const aims: number[] = [];
	const ways: number[] = [];
	// (Only a step or two of it, he goes sideways or back, not all the way round
	// to it and round again.)
	const roundTo = Math.max(0, Math.min(1, (secs - SIDEWAYS) / SIDEWAYS_TO));
	const turnIn = Math.min(TURN_IN, secs * 0.4);
	const turnOut = Math.min(TURN_OUT, secs * 0.6);
	const first = yaw0 + wrapped((dir[0] ?? yaw0) - yaw0) - (dir[0] ?? yaw0);
	let i = 0;
	for (let k = 0; k <= n; k++) {
		const t = k * dt;
		while (i < m - 2 && when[i + 1]! < t) {
			i++;
		}
		const a = ps[i]!;
		const b = ps[i + 1] ?? a;
		const T = (when[i + 1] ?? t) - when[i]!;
		const s = Math.min(1, Math.max(0, t - when[i]!) / (T || 1)) * T;
		// (Picking up or losing pace evenly over the piece.)
		const gone = v[i]! * s + (((v[i + 1] ?? 0) - v[i]!) * s * s) / (2 * T || 1);
		const u = len[i] ? Math.min(1, gone / len[i]!) : 0;
		at[k * ROW] = a.x + (b.x - a.x) * u;
		at[k * ROW + 1] = a.y + (b.y - a.y) * u;
		const way = (dir[i] ?? yaw0) + first;
		ways.push(way);
		aims.push(
			t < turnIn
				? yaw0
				: roundTo < 1
					? yaw0 + wrapped(way - yaw0) * roundTo
					: way,
		);
	}
	const last = aims[n]!;
	for (let k = 0; k <= n; k++) {
		if (secs - k * dt < turnOut) {
			aims[k] = last + wrapped(yaw1 - last);
		}
	}
	// (Each turn spread over the time it takes him, not made in a step.)
	let yaws = aims;
	for (let pass = 0; pass < 2; pass++) {
		const was = yaws;
		yaws = was.map((_, k) => {
			const h = Math.min(Math.round(SPREAD / dt), k, n - k);
			let sum = 0;
			for (let j = k - h; j <= k + h; j++) {
				sum += was[j]!;
			}
			return sum / (2 * h + 1);
		});
	}
	// His steps: as far through a stride as he has gone the way he faces - and
	// short ones on the spot, coming round with hardly any way on him.
	let phase = 0;
	for (let k = 0; k <= n; k++) {
		const o = k * ROW;
		const gone =
			k === 0
				? 0
				: Math.hypot(at[o]! - at[o - ROW]!, at[o + 1]! - at[o + 1 - ROW]!);
		const pace = gone / (dt || 1);
		const long = Math.max(0.3, stepLength(anim, pace));
		const turned = k === 0 ? 0 : Math.abs(yaws[k]! - yaws[k - 1]!);
		phase +=
			(gone * Math.cos(ways[k]! - yaws[k]!)) / (stride * long) +
			(turned / Math.PI) * 0.9 * Math.max(0, 1 - pace / 2.5);
		at[o + 2] = yaws[k]!;
		at[o + 3] = phase;
		at[o + 4] = long;
	}
	return { ms: secs * 1000, n, at };
};
// How he is `ms` into it.
export const onWay = (w: Way, ms: number): OnWay => {
	const k = Math.min(w.n, Math.max(0, (ms / (w.ms || 1)) * w.n));
	const a = Math.min(w.n - 1, Math.floor(k));
	const u = k - a;
	const get = (j: number) => {
		const p = w.at[a * ROW + j]!;
		return p + (w.at[(a + 1) * ROW + j]! - p) * u;
	};
	return { x: get(0), y: get(1), yaw: get(2), phase: get(3), len: get(4) };
};

// CHECKING IN (see the director's checkIn): the walk to the table, as far as
// out in front of his place there; a foot back and down onto that knee; and up
// off it again over his front foot, where he was stood.
export type CheckingIn = {
	path: Pt[];
	t0: number;
	kneel: number;
	strip: number;
	t1: number;
};
// (Ms. And no getting down for less than this long there: he stands.)
export const KNEEL_DOWN = 950;
export const KNEEL_UP = 800;
const KNEEL_FOR = 500;
// (Less than this between getting there and his top coming off: stood.)
export const KNEEL_LEAST = KNEEL_DOWN + KNEEL_FOR + KNEEL_UP;
// (His top off already, he is up this long before he goes on.)
const UP_BEFORE = 350;

export const readyFrom = (ci: CheckingIn): number => ci.t1 - UP_BEFORE;

const ways = new WeakMap<Pt[], Way>();
export const checkInWay = (path: Pt[]): Way => {
	let w = ways.get(path);
	if (!w) {
		w = wayAlong(path.slice(0, -1), Math.PI / 2, Math.PI / 2);
		ways.set(path, w);
	}
	return w;
};
// Where he goes on from.
export const checkInFrom = (path: Pt[]): Pt => path.at(-2) ?? path[0]!;

// How far down on his knee he is (0 to 1), `top`: with a top to pull off.
export const kneltAt = (ci: CheckingIn, t: number, top: boolean): number => {
	const up = top ? ci.strip : readyFrom(ci);
	return ci.path.length < 2 || up - ci.kneel < KNEEL_LEAST
		? 0
		: Math.max(
				0,
				Math.min(1, (t - ci.kneel) / KNEEL_DOWN, (up - t) / KNEEL_UP),
			);
};
// How far back over it that has his hips (0 to 1): his front foot stays where
// it is, all the way down and up.
const frontFoot = (knelt: number) => {
	const p = poseAt("kneelDown", knelt);
	const deg = Math.PI / 180;
	return Math.sin(p.hipF * deg) + Math.sin((p.hipF - p.kneeF) * deg);
};
const BACK_STEPS = 32;
let back: number[] | undefined;
const backBy = (knelt: number): number => {
	if (knelt <= 0 || knelt >= 1) {
		return knelt;
	}
	if (!back) {
		const at = Array.from({ length: BACK_STEPS + 1 }, (_, k) =>
			frontFoot(k / BACK_STEPS),
		);
		back = at.map((x) => (x - at[0]!) / (at[BACK_STEPS]! - at[0]!));
	}
	const k = Math.floor(knelt * BACK_STEPS);
	return back[k]! + (back[k + 1]! - back[k]!) * (knelt * BACK_STEPS - k);
};
// And where he is: on his way over, or there.
export const checkingInAt = (ci: CheckingIn, t: number, top: boolean): Pt => {
	if (ci.path.length < 2) {
		return ci.path[0]!;
	}
	if (t < ci.kneel) {
		const w = checkInWay(ci.path);
		const { x, y } = onWay(w, ((t - ci.t0) / (ci.kneel - ci.t0)) * w.ms);
		return { x, y };
	}
	return pathAt(ci.path.slice(-2), backBy(kneltAt(ci, t, top)));
};
// Near enough to touch another of them, on his way or there? (From t0 to t1,
// both of them at it: a man down on his knee has it out in front of his hips.)
const KNEE_OUT = 0.7;
export const tooNear = (
	a: CheckingIn,
	b: CheckingIn,
	near: number,
): boolean => {
	if (a.path.length < 2 || b.path.length < 2) {
		return false;
	}
	const midst = (ci: CheckingIn, t: number): Pt => {
		const P = checkingInAt(ci, t, true);
		return { x: P.x, y: P.y + KNEE_OUT * kneltAt(ci, t, true) };
	};
	// (Both there already, they are as near as their places are.)
	const till = Math.min(a.t1, b.t1);
	for (let t = Math.max(a.t0, b.t0); t < till; t += 100) {
		const P = midst(a, t);
		const Q = midst(b, t);
		if (Math.hypot(P.x - Q.x, P.y - Q.y) < near) {
			return true;
		}
	}
	return false;
};
