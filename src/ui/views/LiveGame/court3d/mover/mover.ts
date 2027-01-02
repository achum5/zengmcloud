import { apart } from "../apart.ts";
import {
	armsQuick,
	armsRound,
	facingOf,
	feetHeld,
	goesRound,
	legTo,
	type Lands,
	N3,
	ownSide,
	pivotHeld,
	POINTS,
	comesDown,
	quickSteps,
	toLength,
	turnsRound,
} from "./body.ts";
import { footfalls } from "./footfalls.ts";
import {
	carried,
	type Carriage,
	easedIn,
	FOREARM,
	newCarriage,
	UPPER_ARM,
} from "./carriage.ts";
import { ARMS_TOLD } from "./arms.ts";
import { behindLine, type FromBehind, STILL_ON } from "./behindLine.ts";
import { FRAMES, NC, NC_ARMS, NC_LOW, NC_MEETS, type Net, NX } from "./net.ts";

// A MAN WHO MOVES BY HIMSELF. The game decides where he goes and when; his body
// gets him there the way real men's do: a network taught on them (net.ts) makes
// it, three seconds at a time, each out of the one before. It is told where the
// game has him every so often, the way he faces there, the ball, the basket, and
// the last half second of himself - never what to do with his feet. No clip is
// played, and no two of them are the same.

export const HZ = 15;
export const FRAME_MS = 1000 / HZ;
// How much of himself he goes on from (frames), how often he is told where he
// is (frames).
export const PAST = 8;
export const TOLD_EACH = 9;
const TOLD_CLOSE = 2;
const NEW = FRAMES - PAST;
// Feet, hips over it, where nothing is said of it: see tools/court3d-mover.
const OFF = 0.5;
const HIPS = 2.95;
// (And what a hand up is told from, feet; and so many frames past the end of a
// window one is still told of; the moment itself, so many frames wide.)
const REACH_UP = 7;
const REACH_ON = 8;
const REACH_WIDE = 2.5;
const REACH_OFF = 1.5;
// (With the ball in both hands, what is next is all he is told of it from so many
// frames before it.)
const SOON = 10;
// A LEAP: how high he is by gravity at each frame, how high at the top of it and how
// long till then (s) - told him from so long before he leaves the floor till so long
// after he is back on it, ms: he gets down into it, off it, and gives as he lands.
// (Told where a man on a field is told who blocks him: nobody blocks him here.)
const FALL = 32.2;
const LEAP_SOON = 950;
const LEAP_AFTER = 350;
const LEAP_TIME = [-0.9, 1.3] as const;
// (How long he is up, half of it, ms.)
export const halfUp = (high: number): number =>
	Math.sqrt((2 * high) / FALL) * 1000;
// (Another man he has hold of, off him, feet.)
const HOLD_OFF = 3;
// (His hands told where to be: so long before the moment of it and after, ms, all of it
// for the nearer half.)
const TOLD_IN = 650;
const TOLD_OUT = 420;
// (And free again, so many frames either side of a ball in them.)
const ARMS_EASE = 5;
// (How low he is and how wide he stands, in legs; how far over he leans, degrees; his
// left foot ahead of his right, legs; how far he leans to his left, degrees: from here,
// and what one of each is told in.)
const LOW_FROM = [0.88, 0.5, 12, 0, 0] as const;
const LOW_ONE = [0.08, 0.25, 12, 0.25, 8] as const;

// What the game says of him: feet of his own body's size from the middle of the
// floor (see body.ts), at a moment (ms).
export type Reach = {
	t: number;
	at: readonly [number, number, number];
	left: boolean;
	// Both hands to it, and there is how his wrists are, the middle of them.
	both?: true;
	// A ball up in the air, no higher or lower than it is: how high his wrists (or the
	// one) have to be at it, whatever is told him above.
	gets?: number;
	// The ball goes out of them there, and this way: they go on after it a little.
	way?: readonly [number, number];
	// The ball goes up out of it from wherever it is, laid in: there with his arm no more
	// bent than he has it himself.
	laid?: true;
};
// Up off both his feet and down again: at the top of it when, and how high he is
// then, feet of a typical man's body. In between it is gravity alone.
export type Leap = { t: number; high: number };
// HOLD OF EACH OTHER, AND DOWN (a field's: see field3d/nflFalls.ts). Whether he
// has hold of a man (1), is held by one (-1) or neither, and where that one is
// then; how far down he is, on his feet (0) to on the ground (1); on his front (1)
// or on his back (-1) there; and whether he is on his way up again.
export type Floor = {
	hold: 1 | 0 | -1;
	x: number;
	y: number;
	down: number;
	front: 1 | -1;
	rises: boolean;
};
// Up against another man, neither of them shooting (see upAgainst.ts): from when to when,
// where the other man is, when they are nearest. Set for him to run into (stands 1) or on
// his way through (-1); his back into him (back 1), or behind him who has it so (-1). And
// how he has himself then, off his own hips: as the real man he does it `like` has it.
export type Contact = {
	from: number;
	till: number;
	t: number;
	at: (t: number) => readonly [number, number];
	stands: number;
	back: number;
	like: { at: readonly number[] };
};
// Told from so long before it, eased, till so long after, ms; how far off him the other man
// is in so many feet; and what each of how he has himself is told in.
const MET_BEFORE = 500;
const MET_AFTER = 300;
const MET_OFF = 3;
const MET_HAND = 1.5;
const MET_FEET = 2;
const MET_HIPS = [3, 0.4] as const;
export type Steps = { down: readonly [boolean, boolean]; w: number };
export type Says = {
	spot: (t: number) => readonly [number, number];
	facing: (t: number) => number;
	ball: (t: number) => readonly [number, number, number] | undefined;
	// How far from the middle the basket on that side is (1 or -1): none, on a
	// field.
	hoop?: (side: 1 | -1) => number;
	// What he has in his hands then (see men.ts Game). The ball on his dribble or in
	// both: where it is (see ball) is all the more to him, at his hand, on the floor.
	hands?: (t: number) => number;
	// Whether he is on the man with the ball then.
	guards?: (t: number) => boolean;
	// Where a hand of his (his wrist) is to be, and when: the next of those from
	// `t0` on, before `t1`.
	reach?: (t0: number, t1: number) => Reach | undefined;
	// Whether where he is, and which way he faces, is told him closer together
	// then (TOLD_CLOSE): he is round, or off another way, before the next time he
	// would be told.
	close?: (t: number) => boolean;
	// (Coming round to the hoop for his jump shot then: told of it as closely.)
	turns?: (t: number) => boolean;
	// (See Floor. A man with a basket is told of that there.)
	floor?: (t: number) => Floor | undefined;
	// With the ball: where a hand of his has it, the nearest of those moments to
	// `t`, before it or after - told as a reach is, at every frame its own.
	holds?: (t: number) => Reach | undefined;
	// Taught to catch and to throw (Net passes): all of those from `t0` on, before
	// `t1`, in order - a hand up at a shot, the ball into his hands, the ball out of
	// them. Told, at every frame, what is next of them, or the last there was; where
	// he has the ball (holds) only on his dribble, or with none of them soon.
	plays?: (t0: number, t1: number) => readonly Reach[];
	// OFF THE FLOOR: every leap of his from `t0` on, before `t1`, in order.
	leaps?: (t0: number, t1: number) => readonly Leap[];
	// UP AGAINST ANOTHER MAN: each time he is from `t0` on, before `t1`.
	meets?: (t0: number, t1: number) => readonly Contact[];
	// Where another man is, as near him as anybody (nobody by him: none).
	beside?: (t: number) => readonly [number, number] | undefined;
	// Whom he is against, or about to be, by how much (0 to 1), how much of that one is the
	// game's own man then, and where he is.
	touches?: (t: number) =>
		| {
				much: number;
				own: number;
				spot: (t: number) => readonly [number, number];
		  }
		| undefined
		| false;
	// NOTHING IN HIS HANDS: whose arms he has then, and how they are; how low that man is
	// and how wide he stands (see arms.ts).
	arms?: (t: number) => ArrayLike<number>;
	// AT THE RIM WITH IT: how the real man whose finish this is had himself then, arms, legs
	// and trunk - told as those are - and how much he is told of it (0 to 1): see men.ts.
	does?: (t: number) => { w: number; is: ArrayLike<number> } | undefined;
	// Whether he has it in both hands then, and may not walk with it: going no quicker
	// than STOOD he turns on the one foot.
	stands?: (t: number) => boolean;
	// THE STEPS HE HAS WITH IT: with the ball in both hands and going somewhere, how his
	// feet are to fall then (right, left: down or not), and how much he is to go by that
	// (0 to 1) - on his way into it less and less his own. Else: his own, none.
	steps?: (t: number) => Steps | undefined;
	// EVERY THREE OF HIS he leaves the floor for from `t0` on, before `t1`.
	threes?: (t0: number, t1: number) => readonly FromBehind[];
	// How much he has to keep to his very place then, somebody else being as near
	// as that to him (0 to 1).
	near?: (t: number) => number;
	seed: number;
};

// A stretch of his: from `t0` (the first of the PAST frames he begins with, as
// the game has him), `n` frames made so far, of `most` - the last PAST of those
// as the game has him again, so that he goes out of it as he came into it.
export type Stretch = {
	t0: number;
	most: number;
	n: number;
	X: Float32Array;
	// How he carries himself put right in those (see carriage.ts), what he goes on from
	// is the last PAST of them as they were. (Not a field's men.)
	carriage?: Carriage;
	raw?: Float32Array;
	down: Uint8Array;
	// The foot he turns on as the frames made so far end, if he does (see pivotHeld).
	pivot?: number;
	// How long each foot has been down as he is the game's again (see body.ts Lands).
	lands?: Lands;
};
// (The least of him there is to make between the two.)
export const LEAST = 10;
// (An even number of them: see net.ts.)
export const framesIn = (ms: number): number =>
	Math.floor((ms / FRAME_MS + 1) / 2) * 2;
export const newStretch = (
	t0: number,
	most: number,
	asIs = false,
): Stretch => ({
	t0,
	most,
	n: 0,
	X: new Float32Array(most * N3),
	...(asIs
		? {}
		: { carriage: newCarriage(), raw: new Float32Array(PAST * N3) }),
	down: new Uint8Array(most * 2),
});
// Longer than it was: of `most` frames, the first `less` of them let go of.
export const longer = (st: Stretch, most: number, less: number): void => {
	const X = new Float32Array((most - less) * N3);
	X.set(st.X.subarray(less * N3, st.n * N3));
	const down = new Uint8Array((most - less) * 2);
	down.set(st.down.subarray(less * 2, st.n * 2));
	st.X = X;
	st.down = down;
	st.t0 += less * FRAME_MS;
	st.n -= less;
	st.most = most - less;
};
// How the game has him at frame `t` - one of the first or the last so many: `x`
// his points, and which feet are down (right, left).
export const putFrame = (
	st: Stretch,
	t: number,
	x: Float64Array,
	r: boolean,
	l: boolean,
): void => {
	st.X.set(x, t * N3);
	st.down[t * 2] = r ? 1 : 0;
	st.down[t * 2 + 1] = l ? 1 : 0;
	if (t < PAST) {
		st.n = Math.max(st.n, t + 1);
	}
};
// How long the next window is: a whole one, or what is left - and never so that
// what is left after it is next to nothing.
const longOf = (st: Stretch): number => {
	const left = st.most - (st.n - PAST);
	return left <= FRAMES
		? left
		: left - NEW < PAST + LEAST + PAST
			? Math.ceil((left + PAST) / 4) * 2
			: FRAMES;
};

// (Numbers nobody could guess, the same every time: other ones every frame on.)
export const SEED_EACH = 7919;
const bell = (seed: number) => {
	let a = seed | 0;
	const next = () => {
		a = (a + 0x6d2b79f5) | 0;
		let t = Math.imul(a ^ (a >>> 15), 1 | a);
		t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
	let kept: number | undefined;
	return () => {
		if (kept !== undefined) {
			const k = kept;
			kept = undefined;
			return k;
		}
		const r = Math.sqrt(-2 * Math.log(1 - next()));
		const w = 2 * Math.PI * next();
		kept = r * Math.sin(w);
		return r * Math.cos(w);
	};
};

// A smooth way through the places he is told of (frames `at`), into `P`.
const wayThrough = (at: number[], xy: Float64Array, P: Float64Array) => {
	const n = at.length;
	const h: number[] = [];
	for (let i = 0; i + 1 < n; i++) {
		h.push(at[i + 1]! - at[i]!);
	}
	for (let c = 0; c < 2; c++) {
		const y = (i: number) => xy[i * 2 + c]!;
		// (A cubic between each two, bending on from one into the next, straight
		// at either end.)
		const m = new Float64Array(n);
		const b = new Float64Array(n);
		const d = new Float64Array(n);
		for (let i = 1; i + 1 < n; i++) {
			const r = 6 * ((y(i + 1) - y(i)) / h[i]! - (y(i) - y(i - 1)) / h[i - 1]!);
			const w = i > 1 ? h[i - 1]! / b[i - 1]! : 0;
			b[i] = 2 * (h[i - 1]! + h[i]!) - w * (i > 1 ? h[i - 1]! : 0);
			d[i] = r - w * (i > 1 ? d[i - 1]! : 0);
		}
		for (let i = n - 2; i > 0; i--) {
			m[i] = (d[i]! - h[i]! * m[i + 1]!) / b[i]!;
		}
		let k = 0;
		for (let t = at[0]!; t <= at[n - 1]!; t++) {
			while (k + 2 < n && t > at[k + 1]!) {
				k++;
			}
			const u = at[k + 1]! - t;
			const v = t - at[k]!;
			const l = h[k]!;
			P[t * 2 + c] =
				(m[k]! * u * u * u + m[k + 1]! * v * v * v) / (6 * l) +
				(y(k) / l - (m[k]! * l) / 6) * u +
				(y(k + 1) / l - (m[k + 1]! * l) / 6) * v;
		}
	}
};

const P = new Float64Array(FRAMES * 2);
// (All there is to be told, whatever a network is told of it.)
const WIDE = NC + NC_MEETS + NC_ARMS + NC_LOW;
const ARMS_AT = NC + NC_MEETS;
const LOW_AT = ARMS_AT + NC_ARMS;
const C = new Float32Array(FRAMES * WIDE);
const Z = new Float32Array(FRAMES * NX);
const X = new Float64Array(FRAMES * N3);
const DOWN = new Uint8Array(FRAMES * 2);
const SEEN = new Float64Array(FRAMES * N3);
const SEEN_DOWN = new Uint8Array(FRAMES * 2);
const smooth = (u: number) => u * u * (3 - 2 * u);

// Whether the next window is his last: the game's own frames at the end of him
// are wanted by then. And how many are left.
export const lastNext = (st: Stretch): boolean =>
	st.n - PAST + longOf(st) >= st.most;
// (When the next one ends.)
export const windowEnd = (st: Stretch): number =>
	st.t0 + (st.n - PAST + longOf(st)) * FRAME_MS;
export const windowsLeft = (st: Stretch): number =>
	Math.max(0, Math.ceil((st.most - Math.max(st.n, PAST)) / NEW));

// One window more of a stretch, a step at a time: how many steps, and each. One
// at a time is being made: the network is one.
export const stepsOf = (net: Net) => 2 * net.steps + 2;
type Doing = {
	st: Stretch;
	at: number[];
	// (Frames of it, and from which of them on he is the game's again.)
	n: number;
	last: number;
	r0: readonly [number, number];
	cos: number;
	sin: number;
	says: Says;
};
let doing: Doing | undefined;

// HIS WEIGHT ON HIS WAY. The game's way has a man speed up harder than 9 ft/s/s
// 7% of the time where NBA men do 4% (tracking, all ten men), brake so 7% where
// they do 3.5%: nobody's weight is told a new pace at once. Where he is told to
// be is a mean of the game's places round it, about as long as a man takes:
// a couple of inches off for most, and then as often as they do.
const WEIGHT_MS = 280;
const WEIGHT = [0.28, 0.44, 0.28] as const;
export const weighed = (
	says: Pick<Says, "spot">,
	t: number,
	// (All of it, or less: the game's own man, whom he comes out of and goes back
	// into, has his place from the game.)
	much = 1,
): readonly [number, number] => {
	let [x, y] = [0, 0];
	for (const [i, w] of WEIGHT.entries()) {
		const [ax, ay] = says.spot(t + (i - 1) * WEIGHT_MS);
		const share = i === 1 ? 1 - (1 - w) * much : w * much;
		x += share * ax;
		y += share * ay;
	}
	return [x, y];
};
// (How far he is in between the game's own men at either end of his stretch.)
const between = (st: Stretch, t: number): number =>
	easedIn(t - PAST + 1) * easedIn(st.most - PAST - t);
// HOW NEAR TWO MEN COME IS THE GAME'S. Each of them a mean of where he is before and after,
// a man was in the one he came round, and one who ran into another and came back off him was
// never there to be hit, a foot short of it: what one body does to another happens at once.
// So the nearer they are, the more the way from the one to the other is the game's then, each
// of them half of what that takes - and the two of them together as easy on their way as ever.
// (The other the game's own man then, he is where he is sent already: all of it is this one's.)
// (All but at once: no man is stopped or turned in less.)
const SOON_MS = 110;
const soon = (
	says: Pick<Says, "spot">,
	t: number,
): readonly [number, number] => {
	const [ax, ay] = says.spot(t - SOON_MS);
	const [bx, by] = says.spot(t);
	const [cx, cy] = says.spot(t + SOON_MS);
	return [(ax + 2 * bx + cx) / 4, (ay + 2 * by + cy) / 4];
};
const pressed = (
	says: Says,
	t: number,
	much: number,
	[x, y]: readonly [number, number],
): readonly [number, number] => {
	const him = much > 0 ? says.touches?.(t) : undefined;
	if (!him) {
		return [x, y];
	}
	const [ax, ay] = soon(says, t);
	const [bx, by] = soon(him, t);
	const [hx, hy] = weighed(him, t, much);
	const all = him.much * him.own;
	const half = (him.much - all) / 2;
	return [
		x + (ax - x) * all + (ax - bx - x + hx) * half,
		y + (ay - y) * all + (ay - by - y + hy) * half,
	];
};
const placeOf = (
	says: Says,
	st: Stretch,
	t: number,
): readonly [number, number] => {
	const ms = st.t0 + t * FRAME_MS;
	const much = between(st, t);
	return pressed(says, ms, much, weighed(says, ms, much));
};

const begin = (net: Net, st: Stretch, says: Says): void => {
	const a = st.n - PAST;
	const n = longOf(st);
	const last = a + n === st.most ? n - PAST : n;
	const known = (t: number) => t < PAST || t >= last;
	for (let t = 0; t < n; t++) {
		if (known(t)) {
			for (let i = 0; i < N3; i++) {
				X[t * N3 + i] =
					st.raw && a > 0 && t < PAST
						? st.raw[t * N3 + i]!
						: st.X[(a + t) * N3 + i]!;
			}
		}
	}
	const y0 = facingOf(X, 0);
	const cos = Math.cos(y0);
	const sin = Math.sin(y0);
	const r0 = [(X[18]! + X[21]!) / 2, (X[19]! + X[22]!) / 2] as const;
	// (Into the window's own frame: from where he starts, the way he faces.)
	const inX = (x: number, y: number) => (x - r0[0]) * cos + (y - r0[1]) * sin;
	const inY = (x: number, y: number) => (y - r0[1]) * cos - (x - r0[0]) * sin;
	const at = [0, PAST / 2, PAST - 1];
	const end = Math.min(last, n - 1);
	const ms = (t: number) => st.t0 + (a + t) * FRAME_MS;
	// (What he has in his hands, each frame and a few either side.)
	const held: number[] = [];
	for (let t = -ARMS_EASE; t < n + ARMS_EASE; t++) {
		held.push(says.hands?.(ms(t)) ?? 0);
	}
	for (let t = PAST + 1; t < end - 1; t++) {
		if (
			((a + t) % TOLD_EACH === 0 && t >= PAST + 3 && t < end - 3) ||
			// (Right up to either end of the window: half round already, he has to be
			// told which way on.)
			((a + t) % TOLD_CLOSE === 0 &&
				(says.close?.(ms(t)) || says.turns?.(ms(t))))
		) {
			at.push(t);
		}
	}
	at.push(...(last < n ? [last, n - 1 - PAST / 2, n - 1] : [n - 1]));
	const xy = new Float64Array(at.length * 2);
	let side = 0;
	for (const [i, t] of at.entries()) {
		const [x, y] = known(t)
			? [
					(X[t * N3 + 18]! + X[t * N3 + 21]!) / 2,
					(X[t * N3 + 19]! + X[t * N3 + 22]!) / 2,
				]
			: placeOf(says, st, a + t);
		xy[i * 2] = inX(x, y);
		xy[i * 2 + 1] = inY(x, y);
		side += x;
	}
	apart(() => {
		wayThrough(at, xy, P);
		const { mu, sd } = net;
		C.fill(0);
		for (let t = 0; t < n; t++) {
			if (!known(t)) {
				continue;
			}
			const c = t * WIDE;
			const o = t * N3;
			const y = facingOf(X, o) - y0;
			const [cy, sy] = [Math.cos(y), Math.sin(y)];
			const hx = (X[o + 18]! + X[o + 21]!) / 2;
			const hy = (X[o + 19]! + X[o + 22]!) / 2;
			C[c] = 1;
			C[c + 1] = (inX(hx, hy) - P[t * 2]!) / OFF;
			C[c + 2] = (inY(hx, hy) - P[t * 2 + 1]!) / OFF;
			C[c + 3] = ((X[o + 20]! + X[o + 23]!) / 2 - HIPS) * 3;
			C[c + 4] = cy;
			C[c + 5] = sy;
			for (let p = 0; p < POINTS; p++) {
				const dx = inX(X[o + p * 3]!, X[o + p * 3 + 1]!) - inX(hx, hy);
				const dy = inY(X[o + p * 3]!, X[o + p * 3 + 1]!) - inY(hx, hy);
				C[c + 6 + p * 3] = dx * cy + dy * sy;
				C[c + 7 + p * 3] = dy * cy - dx * sy;
				C[c + 8 + p * 3] = X[o + p * 3 + 2]!;
			}
			C[c + 1 + NX - 2] = st.down[(a + t) * 2]! * 2 - 1;
			C[c + 1 + NX - 1] = st.down[(a + t) * 2 + 1]! * 2 - 1;
			for (let i = 0; i < NX; i++) {
				C[c + 1 + i] = (C[c + 1 + i]! - mu[i]!) / sd[i]!;
			}
		}
		// (How fast the way goes, how that changes.)
		const slope = (F: (t: number) => number, t: number) =>
			(t === 0
				? F(1) - F(0)
				: t === n - 1
					? F(t) - F(t - 1)
					: (F(t + 1) - F(t - 1)) / 2) * HZ;
		const hoop = side > 0 ? 1 : -1;
		const hoopAt = says.hoop?.(hoop);
		for (let t = 0; t < n; t++) {
			const c = t * WIDE + 1 + NX;
			for (let q = 0; q < 2; q++) {
				const v = (k: number) => slope((i) => P[i * 2 + q]!, k);
				C[c + q] = (P[t * 2 + q]! - P[q]!) / 20;
				C[c + 2 + q] = v(t) / 10;
				C[c + 4 + q] = Math.max(-3, Math.min(3, slope(v, t) / 20));
			}
			const b = says.ball(ms(t));
			if (b) {
				C[c + 10] = 1;
				C[c + 11] = Math.max(
					-3,
					Math.min(3, (inX(b[0], b[1]) - P[t * 2]!) / 15),
				);
				C[c + 12] = Math.max(
					-3,
					Math.min(3, (inY(b[0], b[1]) - P[t * 2 + 1]!) / 15),
				);
				C[c + 13] = b[2] / 8;
			}
			if (hoopAt !== undefined) {
				C[c + 14] = 1;
				C[c + 15] = (inX(hoopAt, 0) - P[t * 2]!) / 20;
				C[c + 16] = (inY(hoopAt, 0) - P[t * 2 + 1]!) / 20;
			}
			// (What he has in his hands.)
			C[c + 17 + held[t + ARMS_EASE]!] = 1;
			C[c + 23] = says.guards?.(ms(t)) ? 1 : 0;
			const floor = says.floor?.(ms(t));
			if (floor) {
				if (floor.hold !== 0) {
					const off = (v: number) => Math.max(-3, Math.min(3, v / HOLD_OFF));
					C[c + 14] = floor.hold;
					C[c + 15] = off(inX(floor.x, floor.y) - P[t * 2]!);
					C[c + 16] = off(inY(floor.x, floor.y) - P[t * 2 + 1]!);
				}
				C[c + 18] = floor.down;
				C[c + 19] = floor.down > 0 ? floor.front : 0;
				C[c + 20] = floor.rises ? 1 : 0;
			}
		}
		const told = (reach: Reach, first: number, end: number) => {
			// (Where it is off him there, as his way has him then.)
			const [rx, ry, rz] = reach.at;
			const w = Math.max(0, Math.min(n - 1, (reach.t - ms(0)) / FRAME_MS));
			const k = Math.min(Math.floor(w), n - 2);
			const far = (v: number, q: number) => {
				const p = P[k * 2 + q]! * (1 - w + k) + P[k * 2 + 2 + q]! * (w - k);
				return Math.max(-3, Math.min(3, (v - p) / REACH_OFF));
			};
			const dx = far(inX(rx, ry), 0);
			const dy = far(inY(rx, ry), 1);
			for (let t = first; t < end; t++) {
				const c = t * WIDE + 1 + NX + 24;
				C[c] = 1;
				C[c + 1] = dx;
				C[c + 2] = dy;
				C[c + 3] = rz - REACH_UP;
				C[c + 4] = Math.max(-2, Math.min(2, (reach.t - ms(t)) / 1000));
				C[c + 5] = reach.both ? 0 : reach.left ? -1 : 1;
				C[c + 6] = Math.max(
					0,
					1 - Math.abs(reach.t - ms(t)) / FRAME_MS / REACH_WIDE,
				);
			}
		};
		const plays = net.passes
			? says.plays?.(ms(PAST - 1), ms(n + REACH_ON))
			: undefined;
		const reach = plays
			? undefined
			: says.reach?.(ms(PAST - 1), ms(n + REACH_ON));
		if (plays) {
			let k = 0;
			for (let t = 0; t < n; t++) {
				const now = ms(t);
				while (k < plays.length && plays[k]!.t < now - FRAME_MS / 2) {
					k++;
				}
				const next = plays[k];
				const has = held[t + ARMS_EASE]!;
				const at =
					has === 1
						? says.holds?.(now)
						: ((has === 2 && !(next && next.t - now < SOON * FRAME_MS)
								? says.holds?.(now)
								: undefined) ??
							next ??
							plays.at(-1));
				if (at) {
					told(at, t, t + 1);
				}
			}
		} else if (reach) {
			told(reach, 0, n);
		} else if (says.holds) {
			for (let t = 0; t < n; t++) {
				const at = says.holds(ms(t));
				if (at) {
					told(at, t, t + 1);
				}
			}
		}
		for (const { t: top, high } of says.leaps?.(
			ms(0) - LEAP_AFTER - halfUp(LEAP_MOST),
			ms(n) + LEAP_SOON + halfUp(LEAP_MOST),
		) ?? []) {
			const half = halfUp(high);
			for (let t = 0; t < n; t++) {
				const c = t * WIDE + 1 + NX + 20;
				const till = top - ms(t);
				// (Two of them close together: the one he is nearer the top of.)
				if (
					till > half + LEAP_SOON ||
					till < -half - LEAP_AFTER ||
					(C[c + 1]! > 0 && Math.abs(C[c + 2]! * 1000) < Math.abs(till))
				) {
					continue;
				}
				const s = till / 1000;
				C[c] = Math.max(0, high - (FALL / 2) * s * s);
				C[c + 1] = high;
				C[c + 2] = Math.max(LEAP_TIME[0], Math.min(LEAP_TIME[1], s));
			}
		}
		if (net.meets) {
			for (const m of says.meets?.(ms(0) - MET_AFTER, ms(n) + MET_BEFORE) ??
				[]) {
				for (let t = 0; t < n; t++) {
					const now = ms(t);
					const c = t * WIDE + NC;
					const on = smooth(
						Math.max(
							0,
							Math.min(
								1,
								1 - (m.from - now) / MET_BEFORE,
								1 - (now - m.till) / MET_AFTER,
							),
						),
					);
					if (on <= C[c]!) {
						continue;
					}
					const [x, y] = m.at(now);
					const off = (v: number) => Math.max(-3, Math.min(3, v / MET_OFF));
					C[c] = on;
					C[c + 1] = off(inX(x, y) - P[t * 2]!);
					C[c + 2] = off(inY(x, y) - P[t * 2 + 1]!);
					C[c + 3] = m.stands;
					C[c + 4] = m.back;
					C[c + 5] = Math.max(-1.5, Math.min(1.5, (m.t - now) / 1000));
					const b = m.like.at;
					const way = (k: number, j: number, one: number) => {
						C[c + j] = (b[k]! * cos + b[k + 1]! * sin) / one;
						C[c + j + 1] = (b[k + 1]! * cos - b[k]! * sin) / one;
					};
					way(0, 6, MET_HAND);
					C[c + 8] = b[2]! / MET_HAND;
					way(3, 9, MET_HAND);
					C[c + 11] = b[5]! / MET_HAND;
					way(6, 12, MET_FEET);
					C[c + 14] = (b[8]! - MET_HIPS[0]) / MET_HIPS[1];
					way(9, 15, 1);
				}
			}
		}
		if (net.arms && says.arms) {
			// (His hands free: nothing in them, none of them told where to be soon or just
			// now, nobody up against him, on his feet - eased into and out of.)
			const next =
				plays ??
				[says.reach?.(ms(0) - TOLD_OUT, ms(n) + TOLD_IN)].filter(
					(r) => r !== undefined,
				);
			const past = net.passes
				? (says.plays?.(ms(0) - TOLD_OUT, ms(n) + TOLD_IN) ?? next)
				: next;
			const round = 2 * LEAP_AFTER + halfUp(LEAP_MOST);
			const leaps = says.leaps?.(ms(0) - round, ms(n) + round) ?? [];
			for (let t = 0; t < n; t++) {
				const now = ms(t);
				let free = 1;
				for (let k = -ARMS_EASE; k <= ARMS_EASE; k++) {
					if (held[t + k + ARMS_EASE] !== 0) {
						free = Math.min(free, Math.abs(k) / (ARMS_EASE + 1));
					}
				}
				const c = t * WIDE;
				const does = says.does?.(now);
				if (does && does.w > 0.01) {
					C[c + ARMS_AT] = does.w;
					for (let k = 0; k < ARMS_TOLD; k++) {
						C[c + ARMS_AT + 1 + k] = does.is[k]!;
					}
					if (net.arms.head.lows) {
						C[c + LOW_AT] = does.w;
						for (const k of LOW_FROM.keys()) {
							C[c + LOW_AT + 1 + k] =
								(does.is[ARMS_TOLD + k]! - LOW_FROM[k]!) / LOW_ONE[k]!;
						}
					}
					continue;
				}
				// (Of a leap longer than he is told of it: up off nothing as he was told no
				// more of it, his hands were down in a frame.)
				for (const { t: top, high } of leaps) {
					const till = Math.abs(top - now) - halfUp(high);
					free = Math.min(free, Math.max(0, till / LEAP_AFTER - 1));
				}
				const alone = 1 - C[c + NC]!;
				// (How low he is a ball on its way to him has no say in.)
				const low = net.arms.head.lows ? smooth(Math.max(0, free)) * alone : 0;
				for (const r of past) {
					const off = r.t - now;
					free = Math.min(
						free,
						Math.max(0, 2 * (off > 0 ? off / TOLD_IN : -off / TOLD_OUT) - 1),
					);
				}
				const on = smooth(Math.max(0, free)) * alone;
				if (Math.max(on, low) <= 0.01) {
					continue;
				}
				const arms = says.arms(now);
				if (on > 0.01) {
					C[c + ARMS_AT] = on;
					for (let k = 0; k < ARMS_TOLD; k++) {
						C[c + ARMS_AT + 1 + k] = arms[k]!;
					}
				}
				if (low > 0.01) {
					C[c + LOW_AT] = low;
					for (const k of LOW_FROM.keys()) {
						C[c + LOW_AT + 1 + k] =
							(arms[ARMS_TOLD + k]! - LOW_FROM[k]!) / LOW_ONE[k]!;
					}
				}
			}
		}
		for (const t of at) {
			const c = t * WIDE + 1 + NX;
			C[c + 6] = 1;
			if (!known(t)) {
				const f = says.facing(ms(t));
				if (Number.isFinite(f)) {
					C[c + 7] = 1;
					C[c + 8] = Math.cos(f - y0);
					C[c + 9] = Math.sin(f - y0);
				}
			}
		}
		const any = bell(says.seed + a * SEED_EACH);
		for (let i = 0; i < Z.length; i++) {
			Z[i] = any();
		}
		doing = { st, at, n, last, r0, cos, sin, says };
	});
};

// (Two frames a token: his numbers so far, then what he is told, of each.)
const putIn = (net: Net, n: number) => {
	const { told } = net;
	const W = 2 * (NX + told);
	for (let t = 0; t < n; t++) {
		const o = (t >> 1) * W + (t & 1) * (NX + told);
		for (let i = 0; i < NX; i++) {
			net.into[o + i] = Z[t * NX + i]!;
		}
		for (let i = 0; i < told; i++) {
			net.into[o + NX + i] = C[t * WIDE + i]!;
		}
	}
};
// What a look has come to: on the spot where he was told he is, as he was up to
// now - into `out`, frame by frame.
const O = new Float32Array(FRAMES * NX);
const looked = (net: Net, { at, n, last }: Doing) => {
	const known = (t: number) => t < PAST || t >= last;
	for (let t = 0; t < n; t++) {
		const o = (t >> 1) * net.outWide + (t & 1) * NX;
		for (let i = 0; i < NX; i++) {
			O[t * NX + i] = net.out[o + i]!;
		}
	}
	for (let c = 0; c < 2; c++) {
		const left = at.map(
			(t) => (known(t) ? C[t * WIDE + 1 + c]! : 0) - O[t * NX + c]!,
		);
		let k = 0;
		for (let t = 0; t < n; t++) {
			while (k + 2 < at.length && t > at[k + 1]!) {
				k++;
			}
			const u = smooth((t - at[k]!) / (at[k + 1]! - at[k]!));
			O[t * NX + c] = O[t * NX + c]! + left[k]! * (1 - u) + left[k + 1]! * u;
		}
	}
	for (let t = 0; t < n; t++) {
		if (known(t)) {
			for (let i = 0; i < NX; i++) {
				O[t * NX + i] = C[t * WIDE + 1 + i]!;
			}
		}
	}
};
// (How far in from the outside of him each of his points is, feet.)
const THICK = [
	0.33, 0.33, 0.16, 0.16, 0.12, 0.12, 0.36, 0.36, 0.21, 0.21, 0.14, 0.14, 0.07,
	0.07, 0.07, 0.07, 0.36, 0.42, 0.07, 0.07, 0.36,
] as const;
// (How near anybody is, looked at every so many frames: on the way between two.)
const NEAR_EACH = 3;
// (Feet a second.)
const STOOD = 2.5;
// UP TO IT. A ball higher than his arm gets to, all the way up, he jumps that much higher
// for: all of him as he is, off the floor and down again on gravity alone, his hand at it
// at the top. (Nobody more than so, feet, nor more than any man gets up in all. Begun as a
// window is, no quicker into it than over so many frames.) In a leap of his own (Says.leaps)
// that much higher a leap, or lower, his feet no lower than the floor: up and down as he
// is, his hand at it when he is to be. What his arm has left in it is his arm's to do
// (see offIt): lifted for a hand he had down by his chest, he hung over the rim with it
// there, or went up a second time out of the air.
const LEAP_LEAST = 0.08;
const LEAP_MOST = 2.2;
const LEAP_IN_ALL = 3.2;
const ARM_UP = 0.97 * (UPPER_ARM + FOREARM);
const LEAP_IN = 3;
// (Both hands up at a ball: not off the floor for the last of it, ft - it comes down
// to them.)
const BOTH_SHORT = 0.25;
// (His hand is at it well inside the time he is up.)
const LEAP_IT = 0.8;
const WRISTS = [4, 5] as const;
const SOLES = [12, 13, 14, 15] as const;
const ON_FLOOR = 0.05;
const leapt = (
	reach: Reach,
	w: number,
	n: number,
	last: number,
	own?: { top: number; half: number; high: number },
): void => {
	const i = Math.max(0, Math.min(n - 2, Math.floor(w)));
	const high = (p: number) => {
		const z = X[i * N3 + p * 3 + 2]!;
		return z + (X[(i + 1) * N3 + p * 3 + 2]! - z) * (w - i);
	};
	const [l, r] = WRISTS;
	const is = reach.both ? (high(l) + high(r)) / 2 : high(reach.left ? l : r);
	const top = own?.top ?? w;
	const by = own ? 1 - ((w - own.top) / own.half) ** 2 : 1;
	// (His shoulder then, or the middle of both, and how high his wrist is over where it
	// is to be with his arm all the way up.)
	const at = (p: number, c: number) => {
		const a = X[i * N3 + p * 3 + c]!;
		return a + (X[(i + 1) * N3 + p * 3 + c]! - a) * (w - i);
	};
	const sho = (c: number) =>
		reach.both ? (at(0, c) + at(1, c)) / 2 : at(reach.left ? 0 : 1, c);
	const out = Math.hypot(reach.at[0] - sho(0), reach.at[1] - sho(1));
	const arm = sho(2) + Math.sqrt(Math.max(0, ARM_UP * ARM_UP - out * out));
	const gets = reach.gets!;
	const more = Math.max(
		own ? -LEAP_MOST : 0,
		Math.min(
			LEAP_MOST,
			LEAP_IN_ALL - (own?.high ?? 0),
			(gets > is
				? Math.max(0, gets - Math.max(is, arm) - (reach.both ? BOTH_SHORT : 0))
				: gets - is) / by,
		),
	);
	if (Math.abs(more) < LEAP_LEAST) {
		return;
	}
	const half = own?.half ?? Math.sqrt((2 * more) / FALL) * HZ;
	for (
		let t = Math.max(PAST, Math.ceil(top - half));
		t < last && t < top + half;
		t++
	) {
		const u = (t - top) / half;
		let foot = Infinity;
		for (const p of SOLES) {
			foot = Math.min(foot, X[t * N3 + p * 3 + 2]!);
		}
		const up = Math.max(
			more * (1 - u * u) * Math.min(1, (t - PAST + 1) / LEAP_IN),
			Math.min(0, ON_FLOOR - foot),
		);
		for (let p = 0; p < POINTS; p++) {
			X[t * N3 + p * 3 + 2] = X[t * N3 + p * 3 + 2]! + up;
		}
		if (up > LEAP_LEAST) {
			DOWN[t * 2] = 0;
			DOWN[t * 2 + 1] = 0;
		}
	}
};
// (How free the other hand is, one on his dribble.)
const OTHER = 0.6;
// (The last of the way there his hands go too, if they are not farther off it than
// that: out to it, and back to where he has them after, ms. Feet.)
const GOES_OUT = 300;
const GOES_BACK = 260;
const GOES_MOST = 1.2;
// (Up for a ball in the air: all his arm has in it.)
const GOES_UP = 3.6;
// (After a ball he throws: on out after it so far, feet, till then, and back to where
// he has them by then, ms.)
const AFTER = 0.3;
const AFTER_TILL = 130;
const AFTER_BACK = 430;
const OFFS = new Float64Array(6);
// (How far he has his hands off `r` at frame `w`, him gone on `x`, `y` since: all into
// `off`.)
const offIt = (
	r: Reach,
	w: number,
	x: number,
	y: number,
	off: Float64Array,
): void => {
	const k = Math.min(FRAMES - 2, Math.floor(w));
	const is = (i: number) =>
		SEEN[k * N3 + i]! * (1 - w + k) + SEEN[(k + 1) * N3 + i]! * (w - k);
	const hands = r.both ? [12, 15] : [r.left ? 12 : 15];
	const mid = (c: number) =>
		hands.reduce((sum, h) => sum + is(h + c), 0) / hands.length;
	const to = [r.at[0] + x, r.at[1] + y, r.gets ?? r.at[2]] as const;
	let [dx, dy, dz] = [to[0] - mid(0), to[1] - mid(1), to[2] - mid(2)];
	if (r.laid && !r.both) {
		const from = hands[0]! - 12;
		const [sx, sy, sz] = [is(from), is(from + 1), is(from + 2)];
		const long = Math.hypot(mid(0) - sx, mid(1) - sy, mid(2) - sz);
		const far = Math.hypot(to[0] - sx, to[1] - sy, to[2] - sz);
		const more = Math.max(0, long / Math.max(1e-6, far) - 1);
		dx += (to[0] - sx) * more;
		dy += (to[1] - sy) * more;
		dz += (to[2] - sz) * more;
	}
	const most = r.gets === undefined ? GOES_MOST : GOES_UP;
	const k1 = Math.min(1, most / Math.max(1e-6, Math.hypot(dx, dy, dz)));
	off.fill(0);
	for (const h of hands) {
		off[h - 12] = dx * k1;
		off[h - 11] = dy * k1;
		off[h - 10] = dz * k1;
	}
};
// The window's frames as he is seen.
const seen = (
	st: Stretch,
	carriage: Carriage,
	a: number,
	n: number,
	last: number,
	says: Says,
	asMen: boolean,
): void => {
	const ms = (t: number) => st.t0 + (a + t) * FRAME_MS;
	for (let t = 0; t < n; t++) {
		for (let i = 0; i < N3; i++) {
			SEEN[t * N3 + i] =
				t < PAST || t >= last ? st.X[(a + t) * N3 + i]! : X[t * N3 + i]!;
		}
	}
	SEEN_DOWN.set(DOWN);
	const plays =
		says.plays?.(ms(PAST) - TOLD_OUT, ms(last) + TOLD_IN) ??
		[says.reach?.(ms(PAST) - TOLD_OUT, ms(last) + TOLD_IN)].filter(
			(r) => r !== undefined,
		);
	const offs = plays.map((r) => {
		const w = (r.t - ms(0)) / FRAME_MS;
		const off = new Float64Array(6);
		if (w >= PAST && w < n - 1) {
			offIt(r, w, 0, 0, off);
		}
		return off;
	});
	const { cos, sin } = doing!;
	for (let t = PAST; t < last; t++) {
		const [i, j] = [Math.max(0, t - 2), Math.min(n - 1, t + 2)];
		const x = ((P[j * 2]! - P[i * 2]!) / (j - i)) * HZ;
		const y = ((P[j * 2 + 1]! - P[i * 2 + 1]!) / (j - i)) * HZ;
		const now = ms(t);
		let kept = 0;
		let most = 0;
		OFFS.fill(0);
		for (const [i, r] of plays.entries()) {
			const off = r.t - now;
			const goes = smooth(
				Math.max(
					0,
					off > 0
						? 1 - off / GOES_OUT
						: r.way
							? Math.min(1, (off + AFTER_BACK) / (AFTER_BACK - AFTER_TILL))
							: 1 + off / GOES_BACK,
				),
			);
			if (goes > most) {
				most = goes;
				if (r.way && off < 0) {
					// (Out after it, he going on his own way.)
					const w = PAST + Math.max(0, (r.t - ms(PAST)) / FRAME_MS);
					const k = Math.min(n - 2, Math.floor(w));
					const on = AFTER * Math.min(1, -off / AFTER_TILL);
					const went = (c: number) =>
						P[t * 2 + c]! -
						P[k * 2 + c]! * (1 - w + k) -
						P[k * 2 + 2 + c]! * (w - k);
					const [px, py] = [went(0), went(1)];
					offIt(
						r,
						t,
						px * cos - py * sin + r.way[0] * on,
						px * sin + py * cos + r.way[1] * on,
						offs[i]!,
					);
				}
				for (let c = 0; c < 6; c++) {
					OFFS[c] = offs[i]![c]! * goes;
				}
			}
			const u = off > 0 ? off / TOLD_IN : -off / TOLD_OUT;
			kept = Math.max(kept, Math.min(1, 2 - 2 * u));
		}
		const has = says.hands?.(now) ?? 0;
		const left = has === 1 && says.holds?.(now)?.left === true;
		const swings = 1 - kept;
		const all = between(st, a + t);
		carried(
			SEEN,
			t * N3,
			{
				vx: x * cos - y * sin,
				vy: x * sin + y * cos,
				guards: says.guards?.(now) === true,
				free:
					has === 0
						? [swings, swings]
						: has === 1
							? left
								? [0, OTHER * swings]
								: [OTHER * swings, 0]
							: [0, 0],
				kept: has === 2 ? 1 : kept,
				off: OFFS,
				all,
				read: asMen ? 0 : all,
			},
			[SEEN_DOWN[t * 2 + 1] === 1, SEEN_DOWN[t * 2] === 1],
			carriage,
		);
	}
	feetHeld(SEEN, SEEN_DOWN, n, PAST, last);
};
// WHERE THE GAME'S OWN MAN TAKES OVER HE IS AS THAT ONE IS. Told where that is, he is on
// his way there and not all of it there: his hips up to a foot and a half off it with him
// in the air at the rim, his hands half a foot most times and up to two - all of it made up
// in the one frame between the two. So what he has left of it then, past what he is going
// anyway, he makes up on the way, over his last JOINS frames. His legs go on with their own
// stride under him: one is out in front of him where the other's is behind. A foot goes with
// his hips, as much of the way as it is off the floor; one that is down stays where it is.
const JOINS = 6;
// (His hands at a ball: so long either side of it, ms.)
const AT_IT = 150;
const JOIN = new Float64Array(N3);
const FEET_AT = [
	[11, 13, 15],
	[10, 12, 14],
] as const;
const KNEES = [9, 8] as const;
const LEG_WAS = new Float64Array(24);
const joins = (
	F: Float64Array,
	down: Uint8Array,
	from: number,
	last: number,
): void => {
	const o = last * N3;
	for (let i = 0; i < N3; i++) {
		const was = F[o - N3 + i]!;
		const goes = (was - F[o - 2 * N3 + i]! + F[o + N3 + i]! - F[o + i]!) / 2;
		JOIN[i] = F[o + i]! - was - goes;
	}
	const a = Math.max(from, last - JOINS);
	const hips = [0, 1, 2].map((c) => (JOIN[18 + c]! + JOIN[21 + c]!) / 2);
	const went = [0, 0];
	for (let t = a; t < last; t++) {
		const at = t * N3;
		const u = (t - a + 1) / (last - a);
		const w = smooth(u);
		const more = w - smooth((t - a) / (last - a));
		for (const s of [0, 1] as const) {
			if (!down[t * 2 + s]) {
				went[s] = went[s]! + more;
			}
			for (const [k, p] of [KNEES[s], ...FEET_AT[s]].entries()) {
				for (let c = 0; c < 3; c++) {
					LEG_WAS[s * 12 + k * 3 + c] =
						F[at + p * 3 + c]! +
						(c < 2 || !down[t * 2 + s] ? hips[c]! * (k ? went[s]! : w) : 0);
				}
			}
		}
		for (let i = 0; i < N3; i++) {
			F[at + i] = F[at + i]! + JOIN[i]! * w;
		}
		toLength(F, at);
		for (const s of [0, 1] as const) {
			for (const [k, p] of [KNEES[s], ...FEET_AT[s]].entries()) {
				for (let c = 0; c < 3; c++) {
					F[at + p * 3 + c] = LEG_WAS[s * 12 + k * 3 + c]!;
				}
			}
			legTo(F, at, s);
		}
	}
};
// AND WHERE ONE WINDOW OF HIM GOES ON FROM THE LAST he goes on as he went. The first frame
// the network makes of each is a tenth of a foot or two short of where he was on his way
// to, his hips most of all: every man on the floor checked in his stride for a fifteenth
// of a second, and was off again, each time a window of his began. So what there is of it
// past what he was going anyway, he lets go of on the way, over his first JOINS frames of
// it. His feet go where they go: his legs are between the two.
const onFrom = (
	F: Float64Array,
	down: Uint8Array,
	from: number,
	last: number,
): void => {
	const o = from * N3;
	for (let i = 0; i < N3; i++) {
		const was = F[o - N3 + i]!;
		const goes = (was - F[o - 2 * N3 + i]! + F[o + N3 + i]! - F[o + i]!) / 2;
		JOIN[i] = was + goes - F[o + i]!;
	}
	for (let t = from; t < Math.min(last, from + JOINS); t++) {
		const at = t * N3;
		const w = 1 - smooth((t - from) / JOINS);
		for (const s of [0, 1] as const) {
			for (const [k, p] of [KNEES[s], ...FEET_AT[s]].entries()) {
				for (let c = 0; c < 3; c++) {
					LEG_WAS[s * 12 + k * 3 + c] = F[at + p * 3 + c]!;
				}
			}
		}
		for (let i = 0; i < N3; i++) {
			F[at + i] = F[at + i]! + JOIN[i]! * w;
		}
		toLength(F, at);
		for (const s of [0, 1] as const) {
			for (const [k, p] of [KNEES[s], ...FEET_AT[s]].entries()) {
				for (let c = 0; c < 3; c++) {
					F[at + p * 3 + c] = LEG_WAS[s * 12 + k * 3 + c]!;
				}
			}
			legTo(F, at, s);
		}
	}
};
// (How fast he goes at frame `t`, ft/s.)
const paceAt = (t: number, n: number): number => {
	const [i, j] = [Math.max(0, t - 2), Math.min(n - 1, t + 2)];
	const x = P[j * 2]! - P[i * 2]!;
	const y = P[j * 2 + 1]! - P[i * 2 + 1]!;
	return (Math.sqrt(x * x + y * y) / (j - i)) * HZ;
};
// HE MAKES HIS MIND UP, between the two looks, which foot is next (see footfalls.ts), and
// the second moves the rest of him to go with it. What the first says of a foot is what it
// calls it and how it has it go: one that is still is down, one that goes twice as fast
// over the floor as he does himself is on its way to his next step.
const FEET = new Uint8Array(FRAMES * 2);
const SPOTS = new Float64Array(FRAMES * 4);
const SURE = new Float64Array(FRAMES * 2);
const GOES = new Float64Array(FRAMES);
const GO = new Float64Array(FRAMES);
const ANKLES = [11, 10] as const;
const RUNS = [3, 7] as const;
const SLOW = 2;
// (Which of them he is told outright, with the ball in his hands - see Says steps; and how
// much is said, on his way into that, of how they are to be: as much as the network says
// of its own, at its surest.)
const TOLD_FEET = new Uint8Array(FRAMES);
const STEPS_SAY = 3;
const decides = (net: Net, { st, n, last, says }: Doing): void => {
	TOLD_FEET.fill(0);
	if (!net.feet || says.floor) {
		return;
	}
	const { mu, sd } = net;
	const a = st.n - PAST;
	const ms = (t: number) => st.t0 + (a + t) * FRAME_MS;
	const v = (t: number, i: number) => O[t * NX + i]! * sd[i]! + mu[i]!;
	for (let t = 0; t < n; t++) {
		const y = Math.atan2(v(t, 4), v(t, 3));
		const [cy, sy] = [Math.cos(y), Math.sin(y)];
		for (const s of [0, 1] as const) {
			const jx = v(t, 5 + ANKLES[s] * 3);
			const jy = v(t, 6 + ANKLES[s] * 3);
			const i = t * 4 + s * 2;
			SPOTS[i] = jx * cy - jy * sy + v(t, 0) * OFF + P[t * 2]!;
			SPOTS[i + 1] = jx * sy + jy * cy + v(t, 1) * OFF + P[t * 2 + 1]!;
		}
	}
	const most = halfUp(LEAP_MOST);
	const leaps = says.leaps?.(ms(0) - most, ms(n) + most) ?? [];
	for (let t = 0; t < n; t++) {
		const pace = paceAt(t, n);
		GOES[t] = pace / HZ;
		const up = leaps.some(
			(l) => Math.abs(l.t - ms(t)) < halfUp(l.high) + FRAME_MS,
		);
		GO[t] = up
			? 0
			: Math.max(0, Math.min(1, (pace - RUNS[0]) / (RUNS[1] - RUNS[0])));
		const is = t < PAST || t >= last ? undefined : says.steps?.(ms(t));
		TOLD_FEET[t] = is && is.w >= 1 ? 1 : 0;
		for (let s = 0; s < 2; s++) {
			if (t < PAST || t >= last) {
				FEET[t * 2 + s] = st.down[(a + t) * 2 + s]!;
				continue;
			}
			if (TOLD_FEET[t]) {
				FEET[t * 2 + s] = is!.down[s] ? 1 : 0;
				continue;
			}
			const i = (t - 1) * 4 + s * 2;
			const j = Math.min(n - 1, t + 1) * 4 + s * 2;
			const x = SPOTS[j]! - SPOTS[i]!;
			const y = SPOTS[j + 1]! - SPOTS[i + 1]!;
			const far = (Math.sqrt(x * x + y * y) / ((j - i) / 4)) * HZ;
			SURE[t * 2 + s] =
				v(t, NX - 2 + s) + 1 - Math.min(2, far / Math.max(SLOW, pace));
			if (is) {
				SURE[t * 2 + s] =
					SURE[t * 2 + s]! * (1 - is.w) +
					(is.down[s] ? 1 : -1) * STEPS_SAY * is.w;
			}
		}
	}
	footfalls(FEET, n, PAST, last, SURE, GOES, GO, TOLD_FEET);
	// (Told the second look with no doubt of it, as it was taught.)
	for (let t = PAST; t < last; t++) {
		for (const s of [0, 1]) {
			const i = NX - 2 + s;
			Z[t * NX + i] =
				(1 - net.TM) * ((FEET[t * 2 + s]! * 2 - 1 - mu[i]!) / sd[i]!);
		}
	}
};
const finish = (net: Net): void => {
	const { st, n, last, r0, cos, sin, says } = doing!;
	const { mu, sd } = net;
	const a = st.n - PAST;
	const v = (t: number, i: number) => O[t * NX + i]! * sd[i]! + mu[i]!;
	const ms = (t: number) => st.t0 + (a + t) * FRAME_MS;
	const nearAt = (t: number) => says.near?.(ms(t)) ?? 0;
	let near = nearAt(PAST);
	let next = near;
	for (let t = PAST; t < last; t++) {
		let rx = v(t, 0) * OFF + P[t * 2]!;
		let ry = v(t, 1) * OFF + P[t * 2 + 1]!;
		const k = (t - PAST) % NEAR_EACH;
		if (k === 0) {
			near = next;
			next = nearAt(t + NEAR_EACH);
		}
		// (Nobody walks through anybody: with a man that near, he is where the game
		// has him and no further off. His feet come to it after: see feetHeld.)
		const kept = near + ((next - near) * k) / NEAR_EACH;
		if (kept > 0) {
			const [x, y] = placeOf(says, st, a + t);
			const u = Math.min(1, (t - PAST) / NEAR_EACH) * kept;
			rx += ((x - r0[0]) * cos + (y - r0[1]) * sin - rx) * u;
			ry += ((y - r0[1]) * cos - (x - r0[0]) * sin - ry) * u;
		}
		const y = Math.atan2(v(t, 4), v(t, 3));
		const [cy, sy] = [Math.cos(y), Math.sin(y)];
		for (let p = 0; p < POINTS; p++) {
			const jx = v(t, 5 + p * 3);
			const jy = v(t, 6 + p * 3);
			const x = jx * cy - jy * sy + rx;
			const w = jx * sy + jy * cy + ry;
			X[t * N3 + p * 3] = x * cos - w * sin + r0[0];
			X[t * N3 + p * 3 + 1] = x * sin + w * cos + r0[1];
			X[t * N3 + p * 3 + 2] = v(t, 7 + p * 3);
		}
	}
	for (let t = 0; t < n; t++) {
		for (const s of [0, 1]) {
			DOWN[t * 2 + s] =
				t < PAST || t >= last
					? st.down[(a + t) * 2 + s]!
					: TOLD_FEET[t]
						? FEET[t * 2 + s]!
						: v(t, NX - 2 + s) > 0
							? 1
							: 0;
		}
	}
	const pace = (t: number) => paceAt(t, n);
	if (!says.floor) {
		turnsRound(X, n, PAST, last, HZ);
		const most = halfUp(LEAP_MOST);
		const leaps = says.leaps?.(ms(0) - most, ms(n) + most) ?? [];
		// (Steps he is told are as they are, like those of a leap.)
		const up = (t: number) =>
			TOLD_FEET[t] === 1 ||
			leaps.some((l) => Math.abs(l.t - ms(t)) < halfUp(l.high) + FRAME_MS);
		const sure = (t: number, s: number) => v(t, NX - 2 + s);
		const lands = last < n ? st.lands : undefined;
		comesDown(X, DOWN, n, PAST, last, HZ, pace, up, sure, lands);
		quickSteps(X, DOWN, n, PAST, last, HZ, pace, up, lands);
		ownSide(X, DOWN, n, PAST, last);
		goesRound(X, DOWN, n, PAST, last);
	}
	if (says.floor) {
		// (Nobody in it: it is under a man lying on it.)
		for (let t = PAST; t < last; t++) {
			for (let p = 0; p < POINTS; p++) {
				const z = t * N3 + p * 3 + 2;
				X[z] = Math.max(X[z]!, THICK[p]!);
			}
		}
	}
	if (says.stands) {
		st.pivot = pivotHeld(
			X,
			DOWN,
			n,
			PAST,
			last,
			(t) => pace(t) < STOOD && says.stands!(ms(t)),
			st.pivot ?? -1,
		);
	}
	// (The foot he turns on, and is still on as he goes up, as well.)
	for (const three of says.threes?.(ms(PAST), ms(n + STILL_ON)) ?? []) {
		const up = (three.up - ms(0)) / FRAME_MS;
		behindLine(X, DOWN, n, PAST, last, up, three.short);
	}
	if (net.passes) {
		const most = halfUp(LEAP_MOST);
		const leaps = says.leaps?.(ms(PAST) - most, ms(last) + most) ?? [];
		for (const reach of says.plays?.(ms(PAST), ms(last)) ?? []) {
			if (reach.gets !== undefined) {
				const own = leaps.find(
					(l) => Math.abs(l.t - reach.t) < halfUp(l.high) * LEAP_IT,
				);
				leapt(
					reach,
					(reach.t - ms(0)) / FRAME_MS,
					n,
					last,
					own && {
						top: (own.t - ms(0)) / FRAME_MS,
						half: halfUp(own.high) / FRAME_MS,
						high: own.high,
					},
				);
			}
		}
	}
	const { carriage, raw } = st;
	if (carriage) {
		seen(st, carriage, a, n, last, says, net.asMen);
	}
	feetHeld(X, DOWN, n, PAST, last);
	const shown = carriage ? SEEN : X;
	for (let i = 0; raw && i < PAST * N3; i++) {
		raw[i] = X[(n - PAST) * N3 + i]!;
	}
	if (a > 0) {
		onFrom(shown, DOWN, PAST, last);
	}
	if (last < n) {
		joins(shown, DOWN, PAST, last);
	}
	const at = says.plays?.(ms(PAST) - AT_IT, ms(last) + AT_IT) ?? [];
	armsQuick(shown, PAST, last, (t) =>
		at.some((r) => Math.abs(r.t - ms(t)) < AT_IT),
	);
	armsRound(shown, PAST, last);
	for (let t = PAST; t < last; t++) {
		for (let i = 0; i < N3; i++) {
			st.X[(a + t) * N3 + i] = shown[t * N3 + i]!;
		}
		st.down[(a + t) * 2] = DOWN[t * 2]!;
		st.down[(a + t) * 2 + 1] = DOWN[t * 2 + 1]!;
	}
	st.n = a + n;
	doing = undefined;
};
export const windowStep = (
	net: Net,
	st: Stretch,
	says: Says,
	k: number,
): void => {
	if (k === 0) {
		begin(net, st, says);
		putIn(net, doing!.n);
		return;
	}
	const d = doing!;
	const s = k - 1;
	if (s < net.steps) {
		net.step(0, s, d.n / 2);
	} else if (s < 2 * net.steps) {
		if (s === net.steps) {
			looked(net, d);
			for (let i = 0; i < Z.length; i++) {
				Z[i] = net.TM * Z[i]! + (1 - net.TM) * O[i]!;
			}
			decides(net, d);
			putIn(net, d.n);
		}
		net.step(1, s - net.steps, d.n / 2);
	} else {
		looked(net, d);
		finish(net);
	}
};
export const windowMade = (net: Net, st: Stretch, says: Says): void => {
	for (let k = 0; k < stepsOf(net); k++) {
		windowStep(net, st, says, k);
	}
};
