import { hash01 } from "../stepper.ts";
import { facingOf } from "./body.ts";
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
export type ArmsHead = {
	// How many poses each stretch is.
	long: number[];
	// How much each arm goes with his steps, hundredths of what men in a laboratory have.
	swings: number[];
	// (Told how low, how wide, how far over and with which foot ahead they are too: four
	// bytes more each time.)
	lows?: 1;
};
export type Book = {
	is: Int8Array;
	head: ArmsHead;
	at: number[];
	// How many bytes what he was doing is, and how low he was with it (and the rest).
	doing: number;
	// (How they have them on average, one arm's, and how low they are and the rest: men
	// differ from that.)
	mid: Float64Array;
	// (Each stretch's ways, all within: slowest and quickest ahead, most to a side; and
	// whether he is on the man with the ball at any of it, or not at any of it. By him,
	// and nobody could say whose side he was on, he is neither: 2.)
	within: Float64Array;
};
// (A way in two bytes: a ball pressed flat onto the square its lower half is the
// outside of.)
const POSE = 8;
const DOING = 5;
// (His hips over a foot he stands on, his feet apart, in legs of his; how far ahead he
// leans, degrees; his left foot ahead of his right, legs. One of each, and from where.)
const LOWS = 4;
const LOW_ONE = [1 / 400, 1 / 100, 1, 1 / 100] as const;
const LOW_FROM = [0.85, 0, 0, 0] as const;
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
	const mid = new Float64Array(6 + LOWS);
	const way = new Float64Array(Math.max(3, LOWS));
	let n = 0;
	for (const [i, long] of head.long.entries()) {
		for (let q = 0; q < long * 4; q++) {
			wayOf(is, at[i]! + q * 2, way, 0);
			for (let c = 0; c < 3; c++) {
				mid[(q & 1) * 3 + c]! += way[c]!;
			}
		}
		n += long * 2;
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
	const book = { is, head, at, doing, mid: mid.map((v) => v / n), within };
	if (head.lows) {
		n = 0;
		for (const [i, long] of head.long.entries()) {
			for (let q = 0; q < long; q += 2) {
				lowIn(book, i, q, false, way);
				for (let c = 0; c < LOWS; c++) {
					mid[6 + c]! += way[c]!;
				}
				n++;
			}
		}
		for (let c = 0; c < LOWS; c++) {
			book.mid[6 + c] = mid[6 + c]! / n;
		}
		// (As often the other foot: each of them is as likely picked the other way round.)
		book.mid[9] = 0;
	}
	return book;
};

// Told of him: four ways (his left arm's two, his right one's), how much each arm
// swings; then how low he is, how wide he stands, how far he leans, which foot is ahead.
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
const COUNTS = { way: 1, ball: 0.35, guards: 6, arms: 0.9, own: 1.6 } as const;
// (So much of a leg lower or higher than he is, wider or narrower, so many degrees
// further over, a foot so much further ahead, is as much as an arm the other way.)
const OFF_LOW = [8, 1.5, 0.025, 0.8] as const;
// (Whoever is nearest to how he has them is likelier near the mean of them all, and men
// would drift to it one after the other: so much of how far off that a man is, is
// taken off again.)
const MEAN = 0.7;
// (Off by so much, he does something else.)
const ELSE = 5;
// (From one into the next, ms.)
const OVER = 520;

type Piece = {
	from: number;
	till: number;
	// Which stretch, the pose of it at `from`, his left arm that man's right.
	k: number;
	at: number;
	mirror: boolean;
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
const waysOf = (X: ArrayLike<number>, at: number, out: Float64Array): void => {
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
const lowOf = (X: ArrayLike<number>, at: number, out: Float64Array): void => {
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
	out[0] = ((p(6, 2) + p(7, 2)) / 2 - FOOT) / leg;
	const [c, s] = [Math.cos(f), Math.sin(f)];
	const [fx, fy] = [p(10, 0) - p(11, 0), p(10, 1) - p(11, 1)];
	out[1] = Math.abs(fy * c - fx * s) / leg;
	const up = (c: number) => (p(0, c) + p(1, c) - p(6, c) - p(7, c)) / 2;
	out[2] = (Math.atan2(up(0) * c + up(1) * s, up(2)) * 180) / Math.PI;
	out[3] = (fx * c + fy * s) / leg;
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
// the man with it.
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
	return [
		vx * c + vy * s,
		vy * c - vx * s,
		Math.atan2(dy * c - dx * s, dx * c + dy * s) / Math.PI,
		ball ? Math.hypot(dx, dy) : -1,
		says.guards?.(t) ? 1 : 0,
	];
};
// How unlike that what the real man did is, over so many of what he does: worked out
// from `L`, six numbers for each (his way and what a foot a second off it counts; the
// ball's way round and how far it is; on the man with it), as the book has them.
const L = new Float64Array(MOST * 6);
const FAR = Float64Array.from(
	{ length: 128 },
	(_, k) => Math.log(k / 2 + 3) / OFF_FAR,
);
const lookedAt = (says: Says, from: number, i: number): void => {
	const d = doesAt(says, from + i * DOES_MS);
	const off = OFF_PACE[0] + OFF_PACE[1] * Math.hypot(d[0]!, d[1]!);
	L[i * 6] = d[0]! * 4;
	L[i * 6 + 1] = d[1]! * 4;
	L[i * 6 + 2] = COUNTS.way / (16 * off * off);
	L[i * 6 + 3] = d[2]!;
	L[i * 6 + 4] = d[3]! < 0 ? -1 : Math.log(d[3]! + 3) / OFF_FAR;
	L[i * 6 + 5] = d[4]!;
};
const unlike = (is: Int8Array, o: number, m: number, i: number): number => {
	const l = i * 6;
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
	return cost;
};
// (No less than so unlike is any of that stretch, over so many looks.)
const atLeast = (within: Float64Array, k: number, looks: number): number => {
	const w = k * 5;
	let cost = 0;
	for (let i = 0; i < looks; i++) {
		const l = i * 6;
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
const P = new Float64Array(12);
const LP = new Float64Array(LOWS);
const LB = new Float64Array(LOWS);
const next = (
	book: Book,
	{ says, pid, t0, pieces, X, at: X0 }: Arms,
): Piece => {
	const last = pieces.at(-1);
	const from = last?.till ?? t0;
	for (let i = 0; i < LOOKS; i++) {
		lookedAt(says, from, i);
	}
	// (He comes to be on the man with the ball, or lets him go: the one real man till
	// then, another from then on. Hardly any was on film doing the one and then the
	// other, and he was given one who did neither.)
	L[5] = L[11]!;
	let looks = 2;
	while (looks < LOOKS && L[looks * 6 + 5] === L[5]) {
		looks++;
	}
	if (last) {
		poseIn(book, last.k, poseAt(last, from), last.mirror, B);
	} else {
		waysOf(X, X0, B);
	}
	const { is, head, at, doing, mid, within } = book;
	let far = 0;
	for (let c = 0; c < 12; c++) {
		far += (B[c]! - mid[c % 6]!) ** 2;
	}
	if (head.lows) {
		if (last) {
			lowIn(book, last.k, poseAt(last, from), last.mirror, LB);
		} else {
			lowOf(X, X0, LB);
		}
		for (let c = 0; c < LOWS; c++) {
			far += ((LB[c]! - mid[6 + c]!) * OFF_LOW[c]!) ** 2;
		}
	}
	const seed = pid * 131 + Math.round(from / 50);
	let best = Infinity;
	const found = { k: 0, d: 0, mirror: false };
	const all = head.long.length;
	for (let j = 0; j < all * 2; j++) {
		const k = j % all;
		const own = hash01(seed, k);
		if (
			own < KIND !== j < all ||
			own * COUNTS.own >= best ||
			own * COUNTS.own + atLeast(within, k, looks) >= best
		) {
			continue;
		}
		const n = doings(head.long[k]!);
		const o0 = at[k]! + head.long[k]! * POSE;
		for (let d = 0; d + LOOKS <= n; d += 2) {
			for (let m = 1; m >= -1; m -= 2) {
				let cost = own * COUNTS.own;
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
	return { from, till: from + long * DOES_MS, k, at: d * 2, mirror };
};
const poseAt = (p: Piece, t: number): number => p.at + (t - p.from) / POSE_MS;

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
	poseIn(book, p.k, poseAt(p, t), p.mirror, TOLD);
	const over = Math.min(OVER, p.till - p.from);
	const x = Math.max(0, Math.min(1, (t - p.from) / over));
	const u = was ? x * x * (3 - 2 * x) : 1;
	if (was && u < 1) {
		poseIn(book, was.k, poseAt(was, t), was.mirror, B);
		for (let c = 0; c < 12; c++) {
			TOLD[c] = TOLD[c]! * u + B[c]! * (1 - u);
		}
	}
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
		if (was && u < 1) {
			lowIn(book, was.k, poseAt(was, t), was.mirror, LB);
			for (let c = 0; c < LOWS; c++) {
				TOLD[ARMS_TOLD + c] = TOLD[ARMS_TOLD + c]! * u + LB[c]! * (1 - u);
			}
		}
	}
	return TOLD;
};
