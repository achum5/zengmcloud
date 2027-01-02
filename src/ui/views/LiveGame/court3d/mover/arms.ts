import { hash01 } from "../hash01.ts";
import { facingOf } from "./body.ts";
import { sameEverywhere } from "../sameMath.ts";
import type { Says } from "./mover.ts";

// WHOSE ARMS HE HAS. A man with nothing in his hands points, lets them hang, spreads
// them to be thrown to or to be in the way, has them up by his chest at a jog: no two
// alike, nor one of them for long. Left to the network that is the mean of them all, a
// man with his arms bent a little by his sides whatever he does. So he is told of one real
// man at a time, doing what he does - going that way at that pace, the ball over there, on
// the man who has it or not - and how that man had his arms, moment by moment; and after a
// few seconds of another, going on from how he has them. What goes with his own steps is
// not in it, only how much of that there is: the network has his legs, and swings them in
// time. (Off NBA film, 39 minutes of it, only numbers: the project files,
// threads/body-physics/arms and low.)
//
// Each stretch of a real man: how he has his arms every fifth of a second, and every
// second one of those what he was doing. An arm is two ways it points, from the shoulder
// and from the elbow, as he faces: ahead, out to its own side, up.
//
// AND HOW LOW HE IS: that same man's hips over his feet, and how wide he stands. One goes
// by on straight legs, the next down in his knees with his feet spread, more of them the
// harder they go and turn; the mean of them all is a man who never gets down. And how far
// he leans over them, and which foot he has ahead: on the man with the ball he sits back
// and is well over his feet, one of them up, as few others are, and no two of those
// alike. How he gets there - his knees, where his hips go - is the network's.
//
// AND WHO IS BY HIM. A man with another at his side has himself otherwise than one
// alone: an arm across him, down on that side, his weight into him or away. So the real
// man he is told of is one who had somebody there too, that near and that way round
// from him, and how far that man leaned to a side is told him with the rest.
export type ArmsHead = {
	// How many poses each stretch is.
	long: number[];
	// How much each arm goes with his steps, hundredths of what men in a laboratory have.
	swings: number[];
	// (Told how low, how wide, how far over, with which foot ahead and how far to a side
	// they are too: five bytes more each time.)
	lows?: 1;
};
export type Book = {
	is: Int8Array;
	head: ArmsHead;
	at: number[];
	// How many bytes what he was doing is, and how low he was with it (and the rest).
	doing: number;
	// (How they have them on average, one arm's, and how low they are and the rest: men
	// differ from that. Of those who aren't on the man with the ball, and of those who are:
	// they are down and over their feet, the mean of all of them is neither.)
	mids: readonly [Float64Array, Float64Array];
	// (Each stretch's ways, all within: slowest and quickest ahead, most to a side; and
	// whether he is on the man with the ball at any of it, or not at any of it. By him,
	// and nobody could say whose side he was on, he is neither: 2.)
	within: Float64Array;
};
// (A way in two bytes: a ball pressed flat onto the square its lower half is the
// outside of.)
const POSE = 8;
// (His way, ahead and left; the ball, round from him and how far; whether he is on the
// man with it; whoever is by him, round from him and how far.)
const DOING = 7;
// (His hips over a foot he stands on, his feet apart, in legs of his; how far ahead he
// leans, degrees; his left foot ahead of his right, legs; how far he leans to his left,
// degrees: all but for what his way asks of him, see `asked`. One of each, and from
// where.)
const LOWS = 5;
const LOW_ONE = [1 / 400, 1 / 100, 1, 1 / 100, 1 / 4] as const;
const LOW_FROM = [0.85, 0, 0, 0, 0] as const;
const doings = (long: number) => Math.ceil(long / 2);
export const readBook = (head: ArmsHead, bytes: Uint8Array): Book => {
	const at: number[] = [];
	const doing = DOING + (head.lows ? LOWS : 0);
	let k = 0;
	for (const long of head.long) {
		at.push(k);
		k += long * POSE + doings(long) * doing;
	}
	if (bytes.length < k) {
		throw new Error(`mover: ${bytes.length} of arms, not ${k}`);
	}
	const is = new Int8Array(bytes.buffer, bytes.byteOffset, k);
	const mids = [
		new Float64Array(6 + LOWS),
		new Float64Array(6 + LOWS),
	] as const;
	const way = new Float64Array(Math.max(3, LOWS));
	const lots = [0, 0];
	for (const [i, long] of head.long.entries()) {
		for (let p = 0; p < long; p++) {
			const o = at[i]! + long * POSE + (p >> 1) * doing;
			const on = is[o + 4] === 1 ? 1 : 0;
			const mid = mids[on];
			lots[on] = lots[on]! + 1;
			for (let q = 0; q < 4; q++) {
				wayOf(is, at[i]! + (p * 4 + q) * 2, way, 0);
				for (let c = 0; c < 3; c++) {
					mid[(q & 1) * 3 + c] = mid[(q & 1) * 3 + c]! + way[c]! / 2;
				}
			}
			if (head.lows) {
				lowIn({ is, head, at, doing }, i, p, false, way);
				for (let c = 0; c < LOWS; c++) {
					mid[6 + c] = mid[6 + c]! + way[c]!;
				}
			}
		}
	}
	for (const on of [0, 1] as const) {
		const mid = mids[on];
		for (const c of mid.keys()) {
			mid[c] = mid[c]! / Math.max(1, lots[on]!);
		}
		// (As often the other foot, the other side: each of them is as likely picked the
		// other way round.)
		mid[9] = mid[10] = 0;
	}
	const within = new Float64Array(at.length * 5);
	for (const [i, long] of head.long.entries()) {
		const w = within.subarray(i * 5, i * 5 + 5);
		w.set([127, -127, 0, 1, 0]);
		for (let d = 0; d < doings(long); d++) {
			const o = at[i]! + long * POSE + d * doing;
			w[0] = Math.min(w[0]!, is[o]!);
			w[1] = Math.max(w[1]!, is[o]!);
			w[2] = Math.max(w[2]!, Math.abs(is[o + 1]!));
			w[3] = Math.min(w[3]!, is[o + 4]!);
			w[4] = Math.max(w[4]!, is[o + 4]!);
		}
	}
	return { is, head, at, doing, mids, within };
};

// Told of him: four ways (his left arm's two, his right one's), how much each arm
// swings; then how low he is, how wide he stands, how far he leans, which foot is ahead,
// how far he leans to a side.
export const ARMS_TOLD = 14;
export const LOW_TOLD = LOWS;
const POSE_MS = 200;
const DOES_MS = 2 * POSE_MS;
// A stretch is looked at so many of what he does ahead, and gone on with as long as it
// is as he does, no longer than so many of them.
const LOOKS = 4;
const MOST = 10;
// How far off counts one: his way (feet a second, more of it the quicker he is), the ball
// round from him (as a part of a circle's half), how far it is (of itself).
const OFF_PACE = [1.1, 0.14] as const;
const OFF_ROUND = 0.3;
const OFF_FAR = 0.6;
// (Whoever is by him: that many feet nearer or further, so far round from him - that
// there is one matters most, real men have their hands up and are down for him wherever
// he is; all of it to the nearer of these, feet, none from the further.)
const OFF_BY = 0.9;
const OFF_BY_ROUND = 0.6;
const DICE_BY = 0.7;
const BY = [2.5, 4.5] as const;
const COUNTS = {
	way: 1,
	ball: 0.35,
	guards: 6,
	arms: 0.9,
	own: 1.6,
	by: 0.6,
	// (Nobody seen by that man; somebody right by him, and nobody by this one.)
	unseen: 4,
	alone: 0.7,
} as const;
// (So much of a leg lower or higher than he is, wider or narrower, so many degrees
// further over, a foot so much further ahead, is as much as an arm the other way.)
const OFF_LOW = [4, 1.5, 0.035, 0.8, 0.05] as const;
// (Whoever is nearest to how he has them is likelier near the mean of them all, and men
// would drift to it one after the other: so much of how far off that a man is, is
// taken off again.)
const MEAN = 0.7;
// (Off by so much, he does something else.)
const ELSE = 5;
// (From one into the next, ms: his arms, and slower how low he is and how far over.)
const OVER = 520;
// (Stood still nobody has his arms all another way every second and a half. What the next
// man does with his he does, from how he has his own, and comes to have them as that one
// does only slowly: this long, the less the quicker he goes or is about to, ft/s.)
const OVER_STOOD = 2000;
const OVER_PACE = [1.5, 5] as const;
const OVER_LOW = 1000;
// (An arm that has further to go than this, radians, takes that much longer.)
const OVER_FAR = 1.4;

type Piece = {
	from: number;
	till: number;
	// Which stretch, the pose of it at `from`, his left arm that man's right.
	k: number;
	at: number;
	mirror: boolean;
	// On the man with the ball in it.
	on: boolean;
	// How his arms were turned from that man's as it began (see turnFrom), none before it:
	// none. And how long till they are that one's, ms.
	had?: Float64Array;
	over: number;
};
export type Arms = {
	says: Says;
	pid: number;
	t0: number;
	pieces: Piece[];
	// How he has them as he begins: his points, and where the last of those frames is.
	X: ArrayLike<number>;
	at: number;
};
export const newArms = (
	says: Says,
	pid: number,
	t0: number,
	X: ArrayLike<number>,
	at: number,
): Arms => ({ says, pid, t0, pieces: [], X, at });
// (His two arms as a man's here are told, off his points.)
export const waysOf = (
	X: ArrayLike<number>,
	at: number,
	out: Float64Array,
): void => {
	const f = facingOf(X, at);
	const [c, s] = [Math.cos(f), Math.sin(f)];
	for (let q = 0; q < 4; q++) {
		const side = q >> 1;
		const a = at + (side + (q & 1) * 2) * 3;
		const d = [0, 1, 2].map((k) => X[a + 6 + k]! - X[a + k]!) as [
			number,
			number,
			number,
		];
		const n = Math.max(1e-6, Math.hypot(...d));
		out[q * 3] = (d[0] * c + d[1] * s) / n;
		out[q * 3 + 1] = ((d[1] * c - d[0] * s) * (side === 0 ? 1 : -1)) / n;
		out[q * 3 + 2] = d[2] / n;
	}
};

// (How low he is and the rest of it, off them too.)
const FOOT = 0.32;
// (`lifted`: that high off the floor, the foot nearest to it.)
export const lowOf = (
	X: ArrayLike<number>,
	at: number,
	out: Float64Array,
	lifted = 0,
): void => {
	const p = (k: number, c: number) => X[at + k * 3 + c]!;
	const f = facingOf(X, at);
	let leg = 0;
	for (const [a, b] of [
		[6, 8],
		[7, 9],
		[8, 10],
		[9, 11],
	] as const) {
		leg += Math.hypot(...[0, 1, 2].map((c) => p(a, c) - p(b, c))) / 2;
	}
	leg = Math.max(1e-6, leg);
	out[0] = ((p(6, 2) + p(7, 2)) / 2 - FOOT - lifted) / leg;
	const [c, s] = [Math.cos(f), Math.sin(f)];
	const [fx, fy] = [p(10, 0) - p(11, 0), p(10, 1) - p(11, 1)];
	out[1] = Math.abs(fy * c - fx * s) / leg;
	const up = (c: number) => (p(0, c) + p(1, c) - p(6, c) - p(7, c)) / 2;
	out[2] = (Math.atan2(up(0) * c + up(1) * s, up(2)) * 180) / Math.PI;
	out[3] = (fx * c + fy * s) / leg;
	out[4] = (Math.atan2(up(1) * c - up(0) * s, up(2)) * 180) / Math.PI;
};

// OVER WHERE HE IS GOING: a man speeding up leans ahead, one stopping leans back, one
// going round leans in: so much of what would have his weight over his feet in it, by how
// fast he goes (ft/s; ahead, then to a side; off men with markers on them and NBA film).
// A real man leans ahead and back for little else, so it is his own way that says it and
// not that of whoever he is told of: that one's is out of the book.
const PULL = [
	[1, 0.42, 0],
	[3, 0.42, 0.3],
	[7, 0.48, 0.45],
	[12, 0.53, 0.35],
] as const;
const PULL_MOST = 20;
const PULL_MS = 400;
// HOW TALL HE RUNS: straight and steady a man is nearly straight up over the leg he is
// on; speeding up he is down for it, stopping and bending his way too, by so much of a
// leg a degree of that same lean (his hips over his foot by how fast he goes; ahead,
// back, to a side; off film and men with markers, who agree). Down for the one he is down
// for the other as well: they go together as the two sides of a square do, not one on top
// of the other. Out of the book as well: what is left in there is how much lower or taller
// than others that man is.
const TALL = [
	[2, 0.96, 0.0065, 0.005, 0.0038],
	[6.5, 0.973, 0.0098, 0.0044, 0.005],
	[10, 0.97, 0.0104, 0.0038, 0.005],
	[14, 0.965, 0.0098, 0.0034, 0.005],
	[18, 0.952, 0.0095, 0.0032, 0.005],
] as const;
const TALL_BOOK = 0.9;
// (None of it stood or walking, from the one pace to the other, ft/s; nor going back or
// to a side: so much of his way ahead of him.)
const TALL_FROM = [2, 4.5] as const;
const TALL_AHEAD = [0.55, 0.9] as const;
const smooth = (x: number): number => x * x * (3 - 2 * x);
const into01 = (x: number, [a, b]: readonly [number, number]): number =>
	smooth(Math.max(0, Math.min(1, (x - a) / (b - a))));
const onto = <T extends readonly number[]>(all: readonly T[], v: number) => {
	let k = 0;
	while (k < all.length - 2 && v > all[k + 1]![0]!) {
		k++;
	}
	const [p, q] = [all[k]!, all[k + 1]!];
	const u = Math.max(0, Math.min(1, (v - p[0]!) / (q[0]! - p[0]!)));
	return (i: number) => p[i]! + (q[i]! - p[i]!) * u;
};
// How far ahead his own way has him lean, how far to his left, and how much taller than
// the book has him it has him run.
const asked = (says: Says, t: number): readonly [number, number, number] => {
	const a = says.spot(t - PULL_MS);
	const b = says.spot(t);
	const d = says.spot(t + PULL_MS);
	const s = PULL_MS / 1000;
	const vx = (d[0] - a[0]) / (2 * s);
	const vy = (d[1] - a[1]) / (2 * s);
	const v = Math.hypot(vx, vy);
	const f = says.facing(t);
	const [cos, sin] = [Math.cos(f), Math.sin(f)];
	const ax = (d[0] - 2 * b[0] + a[0]) / (s * s);
	const ay = (d[1] - 2 * b[1] + a[1]) / (s * s);
	const lean = (pull: number) =>
		Math.max(
			-PULL_MOST,
			Math.min(PULL_MOST, (Math.atan2(pull, 32.2) * 180) / Math.PI),
		);
	const ahead = lean(ax * cos + ay * sin);
	const left = lean(ay * cos - ax * sin);
	const pull = onto(PULL, v);
	const tall = onto(TALL, v);
	const down = Math.hypot(tall(ahead > 0 ? 2 : 3) * ahead, tall(4) * left);
	const runs =
		into01(v, TALL_FROM) *
		into01((vx * cos + vy * sin) / Math.max(v, 0.5), TALL_AHEAD);
	return [pull(1) * ahead, pull(2) * left, runs * (tall(1) - down - TALL_BOOK)];
};

const wayOf = (is: Int8Array, o: number, out: Float64Array, k: number) => {
	let x = is[o]! / 127;
	let y = is[o + 1]! / 127;
	const z = 1 - Math.abs(x) - Math.abs(y);
	if (z < 0) {
		const was = x;
		x = (1 - Math.abs(y)) * (was < 0 ? -1 : 1);
		y = (1 - Math.abs(was)) * (y < 0 ? -1 : 1);
	}
	const n = Math.sqrt(x * x + y * y + z * z);
	// (Straight down is the middle of it.)
	out[k] = x / n;
	out[k + 1] = y / n;
	out[k + 2] = -z / n;
};
const A = new Float64Array(12);
const B = new Float64Array(12);
// (How far round it is from a way in `a` to the one in `b`, radians.)
const between = (a: ArrayLike<number>, b: ArrayLike<number>, q: number) => {
	const n =
		Math.hypot(a[q]!, a[q + 1]!, a[q + 2]!) *
		Math.hypot(b[q]!, b[q + 1]!, b[q + 2]!);
	const dot = a[q]! * b[q]! + a[q + 1]! * b[q + 1]! + a[q + 2]! * b[q + 2]!;
	return Math.acos(Math.max(-1, Math.min(1, dot / Math.max(1e-6, n))));
};
// How each way in `b` is turned from the one in `a`: the line it is about, and how far.
// ROUND, as an arm goes, about the one line all the way. Straight across from an arm up to
// one that hangs is through nothing, and it was over in one frame.
const turnFrom = (a: ArrayLike<number>, b: ArrayLike<number>): Float64Array => {
	const turn = new Float64Array(16);
	for (let q = 0, o = 0; q < 12; q += 3, o += 4) {
		const x = a[q + 1]! * b[q + 2]! - a[q + 2]! * b[q + 1]!;
		const y = a[q + 2]! * b[q]! - a[q]! * b[q + 2]!;
		const z = a[q]! * b[q + 1]! - a[q + 1]! * b[q]!;
		const n = Math.sqrt(x * x + y * y + z * z);
		// (The same way, or right the other: ahead of him, then.)
		const none = n < 1e-3;
		turn[o] = none ? 0 : x / n;
		turn[o + 1] = none ? 1 : y / n;
		turn[o + 2] = none ? 0 : z / n;
		turn[o + 3] = between(a, b, q);
	}
	return turn;
};
// (Each way in `out` turned so, `u` of it.)
const turnedBy = (out: Float64Array, turn: Float64Array, u: number): void => {
	for (let q = 0, o = 0; q < 12; q += 3, o += 4) {
		const x = turn[o]!;
		const y = turn[o + 1]!;
		const z = turn[o + 2]!;
		const way = turn[o + 3]! * u;
		const c = Math.cos(way);
		const s = Math.sin(way);
		const px = out[q]!;
		const py = out[q + 1]!;
		const pz = out[q + 2]!;
		const d = (x * px + y * py + z * pz) * (1 - c);
		out[q] = px * c + (y * pz - z * py) * s + x * d;
		out[q + 1] = py * c + (z * px - x * pz) * s + y * d;
		out[q + 2] = pz * c + (x * py - y * px) * s + z * d;
	}
};
// (How low he is, and the rest, at a pose of it.)
const lowIn = (
	{ is, head, at, doing }: Pick<Book, "is" | "head" | "at" | "doing">,
	k: number,
	pose: number,
	mirror: boolean,
	out: Float64Array,
	c = 0,
): void => {
	const long = head.long[k]!;
	const last = doings(long) - 1;
	const p = Math.max(0, Math.min(last, pose / 2));
	const i = Math.min(Math.floor(p), last - 1);
	const o = at[k]! + long * POSE + i * doing + DOING;
	const u = p - i;
	for (let q = 0; q < LOWS; q++) {
		out[c + q] =
			LOW_FROM[q]! +
			LOW_ONE[q]! * (is[o + q]! * (1 - u) + is[o + q + doing]! * u);
	}
	if (mirror) {
		out[c + 3] = -out[c + 3]!;
		out[c + 4] = -out[c + 4]!;
	}
};
export const poseIn = (
	{ is, head, at }: Book,
	k: number,
	pose: number,
	mirror: boolean,
	out: Float64Array,
): void => {
	const p = Math.max(0, Math.min(head.long[k]! - 1, pose));
	const i = Math.min(Math.floor(p), head.long[k]! - 2);
	const u = p - i;
	for (let q = 0; q < 4; q++) {
		const o = at[k]! + i * POSE + (mirror ? (q + 2) % 4 : q) * 2;
		wayOf(is, o, A, 0);
		wayOf(is, o + POSE, A, 3);
		for (let c = 0; c < 3; c++) {
			out[q * 3 + c] = A[c]! * (1 - u) + A[c + 3]! * u;
		}
	}
};

// What he does then, as he faces: his way, ahead and to his left; the ball from him; on
// the man with it; whoever is by him.
const doesAt = (says: Says, t: number): number[] => {
	const [ax, ay] = says.spot(t - 100);
	const [bx, by] = says.spot(t + 100);
	const f = says.facing(t);
	const [c, s] = [Math.cos(f), Math.sin(f)];
	const vx = (bx - ax) * 5;
	const vy = (by - ay) * 5;
	const ball = says.ball(t);
	const dx = ball ? ball[0] - (ax + bx) / 2 : 0;
	const dy = ball ? ball[1] - (ay + by) / 2 : 0;
	const who = says.beside?.(t);
	const wx = who ? who[0] - (ax + bx) / 2 : 0;
	const wy = who ? who[1] - (ay + by) / 2 : 0;
	return [
		vx * c + vy * s,
		vy * c - vx * s,
		Math.atan2(dy * c - dx * s, dx * c + dy * s) / Math.PI,
		ball ? Math.hypot(dx, dy) : -1,
		says.guards?.(t) ? 1 : 0,
		Math.atan2(wy * c - wx * s, wx * c + wy * s) / Math.PI,
		who ? Math.hypot(wx, wy) : Infinity,
	];
};
// How unlike that what the real man did is, over so many of what he does: worked out
// from `L`, so many numbers for each (his way and what a foot a second off it counts; the
// ball's way round and how far it is; on the man with it; how much whoever is by him
// counts, his way round and how far he is), as the book has them.
const LN = 9;
const L = new Float64Array(MOST * LN);
const FAR = sameEverywhere(() =>
	Float64Array.from({ length: 128 }, (_, k) => Math.log(k / 2 + 3) / OFF_FAR),
);
const lookedAt = (says: Says, from: number, i: number): void => {
	const d = doesAt(says, from + i * DOES_MS);
	const off = OFF_PACE[0] + OFF_PACE[1] * Math.hypot(d[0]!, d[1]!);
	L[i * LN] = d[0]! * 4;
	L[i * LN + 1] = d[1]! * 4;
	L[i * LN + 2] = COUNTS.way / (16 * off * off);
	L[i * LN + 3] = d[2]!;
	L[i * LN + 4] = d[3]! < 0 ? -1 : Math.log(d[3]! + 3) / OFF_FAR;
	L[i * LN + 5] = d[4]!;
	const by = Math.max(0, Math.min(1, (BY[1] - d[6]!) / (BY[1] - BY[0])));
	// (On the man with the ball it is him, and that is told already.)
	L[i * LN + 6] = d[4] === 1 ? 0 : by * by * (3 - 2 * by);
	L[i * LN + 7] = d[5]!;
	L[i * LN + 8] = d[6]!;
};
// (Feet from him to whoever is by him, so many to one: under nothing, nobody seen.)
const BY_ONE = 20;
const unlike = (is: Int8Array, o: number, m: number, i: number): number => {
	const l = i * LN;
	const x = is[o]! - L[l]!;
	const y = m * is[o + 1]! - L[l + 1]!;
	let cost = (x * x + y * y) * L[l + 2]!;
	if (is[o + 4]! !== L[l + 5]!) {
		cost += COUNTS.guards;
	}
	const far = is[o + 3]!;
	if (far >= 0 && L[l + 4]! >= 0) {
		const r = (m * is[o + 2]!) / 127 - L[l + 3]!;
		const round = (r - 2 * Math.round(r / 2)) / OFF_ROUND;
		const f = FAR[far]! - L[l + 4]!;
		cost += COUNTS.ball * (round * round + f * f);
	}
	const by = is[o + 6]!;
	const near = L[l + 6]!;
	if (near > 0) {
		if (by < 0) {
			cost += near * COUNTS.unseen;
		} else {
			const r = (m * is[o + 5]!) / 127 - L[l + 7]!;
			const round = (r - 2 * Math.round(r / 2)) / OFF_BY_ROUND;
			const f = (by / BY_ONE - L[l + 8]!) / OFF_BY;
			cost += near * COUNTS.by * (round * round + f * f);
		}
	}
	if (by >= 0 && by < BY[0] * BY_ONE && L[l + 5] !== 1) {
		cost += (1 - near) * COUNTS.alone;
	}
	return cost;
};
// (No less than so unlike is any of that stretch, over so many looks.)
const atLeast = (within: Float64Array, k: number, looks: number): number => {
	const w = k * 5;
	let cost = 0;
	for (let i = 0; i < looks; i++) {
		const l = i * LN;
		const x = Math.max(0, within[w]! - L[l]!, L[l]! - within[w + 1]!);
		const y = Math.max(0, Math.abs(L[l + 1]!) - within[w + 2]!);
		cost += (x * x + y * y) * L[l + 2]!;
		if (within[w + 3]! > L[l + 5]! || within[w + 4]! < L[l + 5]!) {
			cost += COUNTS.guards;
		}
	}
	return cost / looks;
};
// (Those his dice are kindest to first: most of the rest are out of it at once.)
const KIND = 0.35;
const poseAt = (p: Piece, t: number): number => p.at + (t - p.from) / POSE_MS;
const P = new Float64Array(12);
// (Which way his arms go at `t` of it, into `out`: as that man's do, turned from that
// one's round to his own as it began, less and less. And how far he is over to them.)
const waysAt = (book: Book, p: Piece, t: number, out: Float64Array): number => {
	poseIn(book, p.k, poseAt(p, t), p.mirror, out);
	if (!p.had || t - p.from >= p.over) {
		return 1;
	}
	const u = smooth(Math.max(0, (t - p.from) / p.over));
	turnedBy(out, p.had, 1 - u);
	return u;
};
const LP = new Float64Array(LOWS);
const LB = new Float64Array(LOWS);
const next = (
	book: Book,
	{ says, pid, t0, pieces, X, at: X0 }: Arms,
): Piece => {
	const last = pieces.at(-1);
	const from = last?.till ?? t0;
	let pace = 0;
	for (let i = 0; i < LOOKS; i++) {
		lookedAt(says, from, i);
		pace = Math.max(pace, Math.hypot(L[i * LN]!, L[i * LN + 1]!) / 4);
	}
	const over = OVER + (OVER_STOOD - OVER) * (1 - into01(pace, OVER_PACE));
	// (He comes to be on the man with the ball, or lets him go: the one real man till
	// then, another from then on. Hardly any was on film doing the one and then the
	// other, and he was given one who did neither.)
	L[5] = L[LN + 5]!;
	let looks = 2;
	while (looks < LOOKS && L[looks * LN + 5] === L[5]) {
		looks++;
	}
	if (last) {
		waysAt(book, last, from, B);
	} else {
		waysOf(X, X0, B);
	}
	// (Coming onto the man with the ball he gets down for it, however he stood till then,
	// and up again as he lets him go: how he has his arms he goes on from all the same.)
	const on = L[5] === 1;
	const keeps = last && last.on !== on ? 0 : 1;
	const { is, head, at, doing, mids, within } = book;
	const mid = mids[on ? 1 : 0];
	let far = 0;
	for (let c = 0; c < 12; c++) {
		far += (B[c]! - mid[c % 6]!) ** 2;
	}
	if (head.lows) {
		if (last) {
			lowIn(book, last.k, poseAt(last, from), last.mirror, LB);
		} else {
			lowOf(X, X0, LB);
			// (As the book has it: but for what his way asks.)
			LB[0] = LB[0]! - asked(says, from)[2];
		}
		for (let c = 0; c < LOWS; c++) {
			far += keeps * ((LB[c]! - mid[6 + c]!) * OFF_LOW[c]!) ** 2;
		}
	}
	const seed = pid * 131 + Math.round(from / 50);
	// (Fewer real men were seen with one by them: his dice say more then, or everybody
	// has the same one's.)
	const dice = COUNTS.own * (1 + DICE_BY * L[6]!);
	let best = Infinity;
	const found = { k: 0, d: 0, mirror: false };
	const all = head.long.length;
	for (let j = 0; j < all * 2; j++) {
		const k = j % all;
		const own = hash01(seed, k);
		if (
			own < KIND !== j < all ||
			own * dice >= best ||
			own * dice + atLeast(within, k, looks) >= best
		) {
			continue;
		}
		const n = doings(head.long[k]!);
		const o0 = at[k]! + head.long[k]! * POSE;
		for (let d = 0; d + LOOKS <= n; d += 2) {
			for (let m = 1; m >= -1; m -= 2) {
				let cost = own * dice;
				for (let i = 0; i < looks && cost < best; i++) {
					cost += unlike(is, o0 + (d + i) * doing, m, i) / looks;
				}
				if (cost < best) {
					poseIn(book, k, d * 2, m < 0, P);
					// (Never under nothing: see MEAN.)
					let off = (far * MEAN) / (1 - MEAN);
					for (let c = 0; c < 12; c++) {
						off += (P[c]! - B[c]!) ** 2 - MEAN * (P[c]! - mid[c % 6]!) ** 2;
					}
					if (head.lows) {
						lowIn(book, k, d * 2, m < 0, LP);
						for (let c = 0; c < LOWS; c++) {
							off +=
								keeps *
								((LP[c]! - LB[c]!) ** 2 - MEAN * (LP[c]! - mid[6 + c]!) ** 2) *
								OFF_LOW[c]! ** 2;
						}
					}
					cost += COUNTS.arms * off;
				}
				if (cost < best) {
					best = cost;
					found.k = k;
					found.d = d;
					found.mirror = m < 0;
				}
			}
		}
	}
	const { k, d, mirror } = found;
	const n = doings(head.long[k]!);
	const o0 = at[k]! + head.long[k]! * POSE;
	let long = looks - 1;
	while (looks === LOOKS && long + 1 < MOST && d + long + 1 < n) {
		lookedAt(says, from, long + 1);
		const o = o0 + (d + long + 1) * doing;
		if (unlike(is, o, mirror ? -1 : 1, long + 1) >= ELSE) {
			break;
		}
		long++;
	}
	// (The further they have to go, the longer.)
	let had: Float64Array | undefined;
	let most = OVER_FAR;
	if (last) {
		poseIn(book, k, d * 2, mirror, P);
		had = turnFrom(P, B);
		for (let o = 3; o < 16; o += 4) {
			most = Math.max(most, had[o]!);
		}
	}
	return {
		from,
		till: from + long * DOES_MS,
		k,
		at: d * 2,
		mirror,
		on,
		had,
		over: (over * most) / OVER_FAR,
	};
};

const TOLD = new Float64Array(ARMS_TOLD + LOW_TOLD);
export const armsAt = (
	book: Book,
	arms: Arms,
	t: number,
): ArrayLike<number> => {
	const { pieces } = arms;
	while (pieces.length === 0 || pieces.at(-1)!.till < t) {
		pieces.push(next(book, arms));
	}
	let i = pieces.length - 1;
	while (i > 0 && pieces[i]!.from > t) {
		i--;
	}
	const p = pieces[i]!;
	const was = pieces[i - 1];
	const swings = (p: Piece, s: 0 | 1) =>
		book.head.swings[p.k * 2 + (p.mirror ? 1 - s : s)]! / 100;
	const u = waysAt(book, p, t, TOLD);
	const into = (ms: number) => {
		const x = (t - p.from) / Math.min(ms, p.till - p.from);
		return was && x < 1 ? smooth(Math.max(0, x)) : 1;
	};
	for (let q = 0; q < 12; q += 3) {
		const x = TOLD[q]!;
		const y = TOLD[q + 1]!;
		const z = TOLD[q + 2]!;
		const n = Math.max(1e-3, Math.sqrt(x * x + y * y + z * z));
		for (let c = 0; c < 3; c++) {
			TOLD[q + c] = TOLD[q + c]! / n;
		}
	}
	for (const s of [0, 1] as const) {
		TOLD[12 + s] =
			swings(p, s) * u + (was && u < 1 ? swings(was, s) * (1 - u) : 0);
	}
	if (book.head.lows) {
		lowIn(book, p.k, poseAt(p, t), p.mirror, TOLD, ARMS_TOLD);
		const w = into(was?.on === p.on ? OVER_LOW : OVER);
		if (was && w < 1) {
			lowIn(book, was.k, poseAt(was, t), was.mirror, LB);
			for (let c = 0; c < LOWS; c++) {
				TOLD[ARMS_TOLD + c] = TOLD[ARMS_TOLD + c]! * w + LB[c]! * (1 - w);
			}
		}
		const [ahead, left, taller] = asked(arms.says, t);
		// (No taller than straight up over his foot.)
		TOLD[ARMS_TOLD] = Math.min(TOLD[ARMS_TOLD]! + taller, 1);
		TOLD[ARMS_TOLD + 2] = TOLD[ARMS_TOLD + 2]! + ahead;
		TOLD[ARMS_TOLD + 4] = TOLD[ARMS_TOLD + 4]! + left;
	}
	return TOLD;
};
