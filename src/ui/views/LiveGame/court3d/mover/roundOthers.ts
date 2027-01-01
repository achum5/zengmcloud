import { LEG, legTo, N3 } from "./body.ts";

// HIS FEET COME DOWN WHERE ANOTHER MAN'S LEGS LEAVE THEM ROOM. Two men up against each
// other stand with a foot outside the other's, or between his two, and a leg swings
// round the one that is in its way: real men's legs touch, and never go through each
// other. Each of ours is made by himself, knowing where the next man is and nothing of
// how he stands, so each put his feet as if nobody stood there.
//
// So the steps just made are looked at beside whoever is near him and made already: he
// is the one who sees the other, and goes round him - as he will be seen to when it is
// his turn. A step of his through a leg of the other's comes down at the nearest spot
// that leaves room for all of it (nearest to where he had it, his leg as long as it is,
// his feet on their own sides), and stands there; still through one on its way, it goes
// round it by as much more. Where he goes, and when his feet fall, stay as they are.

// A point of the other man as he is seen here: in this one's own feet (see body.ts),
// `h` half frames on from the one before the first. None: false.
export type Other = (h: number, out: Float64Array) => boolean;

// Half as thick as a leg is at the hip, the knee, the ankle and the toes (see
// legsApart.ts ROUND), on a body of LEG.
const THICK = [0.292, 0.197, 0.126, 0.117] as const;
// (Each of his hips is so much further out than the network's: men.ts says as whom.)
const HIP_OUT = 0.07;
// A hip, a knee, an ankle, toes: a leg; his right and his left.
const LEGS = [
	[7, 9, 11, 13],
	[6, 8, 10, 12],
] as const;
const ONE = 12;
const MAN = 2 * ONE;
// (So many near him, and frames at a time.)
const MEN = 4;
const MOST = 48;
const HALVES = 2 * MOST + 1;
const THEM = new Float64Array(MEN * HALVES * MAN);
const THERE = new Uint8Array(MEN * HALVES);
const HIM = new Float64Array(HALVES * MAN);
// (How far each of his feet has gone from where he had it, a frame: x, y, his right
// and his left.)
const GONE = new Float64Array((MOST + 1) * 4);
// (Hips further apart than this, and no leg of the one reaches the other's.)
const NEAR = 4.2;

const lerp = (a: number, b: number, u: number) => a + (b - a) * u;
// His legs as he is drawn, `u` of the way from the frame at `a` to the one at `b`.
export const legsOf = (
	X: ArrayLike<number>,
	a: number,
	b: number,
	u: number,
	out: Float64Array,
	at: number,
	size = 1,
): void => {
	const v = (p: number) => lerp(X[a + p]!, X[b + p]!, u);
	const ax = v(18) - v(21);
	const ay = v(19) - v(22);
	const k = HIP_OUT / Math.max(1e-3, Math.sqrt(ax * ax + ay * ay));
	for (let s = 0; s < 2; s++) {
		const by = s === 0 ? -k : k;
		for (let i = 0; i < 4; i++) {
			const p = LEGS[s]![i]! * 3;
			const o = at + s * ONE + i * 3;
			out[o] = (v(p) + ax * by) * size;
			out[o + 1] = (v(p + 1) + ay * by) * size;
			out[o + 2] = v(p + 2) * size;
		}
	}
};

// (How near two bones come, each from the three numbers at its place to the next three.)
let alongA = 0;
let alongB = 0;
const apart = (
	a: Float64Array,
	p: number,
	b: Float64Array,
	q: number,
): number => {
	const ux = a[p + 3]! - a[p]!;
	const uy = a[p + 4]! - a[p + 1]!;
	const uz = a[p + 5]! - a[p + 2]!;
	const vx = b[q + 3]! - b[q]!;
	const vy = b[q + 4]! - b[q + 1]!;
	const vz = b[q + 5]! - b[q + 2]!;
	const wx = a[p]! - b[q]!;
	const wy = a[p + 1]! - b[q + 1]!;
	const wz = a[p + 2]! - b[q + 2]!;
	const uu = Math.max(1e-9, ux * ux + uy * uy + uz * uz);
	const vv = Math.max(1e-9, vx * vx + vy * vy + vz * vz);
	const uv = ux * vx + uy * vy + uz * vz;
	const uw = ux * wx + uy * wy + uz * wz;
	const vw = vx * wx + vy * wy + vz * wz;
	const den = uu * vv - uv * uv;
	const in1 = (k: number) => (k < 0 ? 0 : k > 1 ? 1 : k);
	let s = den > 1e-9 ? in1((uv * vw - uw * vv) / den) : 0;
	const t = in1((uv * s + vw) / vv);
	s = in1((uv * t - uw) / uu);
	alongA = s;
	alongB = t;
	const x = wx + ux * s - vx * t;
	const y = wy + uy * s - vy * t;
	const z = wz + uz * s - vz * t;
	return Math.sqrt(x * x + y * y + z * z);
};
// How deep the leg at `p` of `a` is in any of theirs at half frame `h` (feet).
const deepAt = (a: Float64Array, p: number, men: number, h: number): number => {
	let most = 0;
	for (let m = 0; m < men; m++) {
		if (!THERE[m * HALVES + h]) {
			continue;
		}
		const o = (m * HALVES + h) * MAN;
		for (let l = 0; l < 2; l++) {
			const q = o + l * ONE;
			const kx = a[p + 3]! - THEM[q + 3]!;
			const ky = a[p + 4]! - THEM[q + 4]!;
			if (kx * kx + ky * ky > 6) {
				continue;
			}
			for (let i = 0; i < 3; i++) {
				for (let j = 0; j < 3; j++) {
					const d = apart(a, p + i * 3, THEM, q + j * 3);
					const r =
						lerp(THICK[i]!, THICK[i + 1]!, alongA) +
						lerp(THICK[j]!, THICK[j + 1]!, alongB);
					if (r - d > most) {
						most = r - d;
					}
				}
			}
		}
	}
	return most;
};

// (How far down from his hip his knee is, of the way to his ankle: his foot gone
// somewhere, it goes so much of it along, and is out from there the way it was. Left
// where it was, a leg near straight would bend away from where its foot went.)
const kneeOf = (
	t: ArrayLike<number>,
	h: number,
	k: number,
	a: number,
): number => {
	let on = 0;
	let all = 0;
	for (let c = 0; c < 3; c++) {
		const d = t[a + c]! - t[h + c]!;
		on += (t[k + c]! - t[h + c]!) * d;
		all += d * d;
	}
	return Math.max(0, Math.min(1, on / Math.max(1e-6, all)));
};
// (His leg with its foot gone (x, y): his knee out the way it was, his bones as long as
// they are. Said back: how much further it is than his leg goes.)
const TRY = new Float64Array(ONE);
const REACH = 0.985 * LEG;
const bent = (p: number, x: number, y: number): number => {
	const t = TRY;
	for (let i = 0; i < ONE; i++) {
		t[i] = HIM[p + i]!;
	}
	const long = (a: number, b: number) =>
		Math.sqrt(
			(t[a]! - t[b]!) ** 2 +
				(t[a + 1]! - t[b + 1]!) ** 2 +
				(t[a + 2]! - t[b + 2]!) ** 2,
		);
	const thigh = long(0, 3);
	const shin = long(3, 6);
	const was = long(0, 6);
	const knee = kneeOf(t, 0, 3, 6);
	t[3] = t[3]! + x * knee;
	t[4] = t[4]! + y * knee;
	t[6] = t[6]! + x;
	t[7] = t[7]! + y;
	t[9] = t[9]! + x;
	t[10] = t[10]! + y;
	const far = long(0, 6);
	const go = Math.min(far, (thigh + shin) * 0.999);
	const ux = (t[6]! - t[0]!) / far;
	const uy = (t[7]! - t[1]!) / far;
	const uz = (t[8]! - t[2]!) / far;
	let kx = t[3]! - t[0]!;
	let ky = t[4]! - t[1]!;
	let kz = t[5]! - t[2]!;
	const on = kx * ux + ky * uy + kz * uz;
	kx -= on * ux;
	ky -= on * uy;
	kz -= on * uz;
	const along = (thigh * thigh - shin * shin + go * go) / (2 * go);
	const out =
		Math.sqrt(Math.max(0, thigh * thigh - along * along)) /
		Math.max(1e-4, Math.sqrt(kx * kx + ky * ky + kz * kz));
	t[3] = t[0]! + ux * along + kx * out;
	t[4] = t[1]! + uy * along + ky * out;
	t[5] = t[2]! + uz * along + kz * out;
	return Math.max(0, far - Math.max(was, REACH));
};

// WHAT A STEP SOMEWHERE ELSE COSTS HIM: how deep his leg still is in theirs, a half frame
// of it, squared; how far off his own spot it is, squared; further than his leg goes; his
// foot by his other one (his own shins: see body.ts shinsClear), or over on its side.
const DEEP = 300;
const OFF = 1;
const LONG = 30;
const OWN = 12;
const OWN_ROOM = 0.36;
// No further than this, and no quicker there than so much a frame (feet).
const OFF_MOST = 1.1;
const OFF_QUICK = 0.25;
const LOOKS = [0.72, 0.36, 0.18, 0.09, 0.045] as const;
const D = Math.SQRT1_2;
const WAYS = [
	[1, 0],
	[D, D],
	[0, 1],
	[-D, D],
	[-1, 0],
	[-D, -D],
	[0, -1],
	[D, -D],
] as const;
const AT = { x: 0, y: 0 };
// (The nearest to nought that costs the least, `AT`, looked for out from there, finer each
// time; no further than `most`.)
const least = (
	cost: (x: number, y: number, most: number) => number,
	most: number,
): number => {
	AT.x = 0;
	AT.y = 0;
	let best = cost(0, 0, Infinity);
	for (const by of LOOKS) {
		for (let go = 0; go < 2; go++) {
			const { x, y } = AT;
			for (const [ux, uy] of WAYS) {
				const nx = x + ux * by;
				const ny = y + uy * by;
				if (nx * nx + ny * ny > most * most) {
					continue;
				}
				const c = cost(nx, ny, best);
				if (c < best) {
					best = c;
					AT.x = nx;
					AT.y = ny;
				}
			}
			if (x === AT.x && y === AT.y) {
				break;
			}
		}
	}
	return best;
};
const smooth = (u: number) => u * u * (3 - 2 * u);
// (Deep enough to go anywhere for.)
const WORTH = 0.01;

const FRAME = new Float64Array(N3);
// The frames `from` to `to` of him (`X`, N3 numbers each; the one before them is as it is,
// and from `end` on they are the game's own): which feet are down (`down`: right, left, a
// frame), the men near him. `same`: those frames as he goes on from them, moved as they
// are. Said back: whether any of it was.
export const roundOthers = (
	X: Float32Array,
	down: Uint8Array,
	from: number,
	to: number,
	end: number,
	others: readonly Other[],
	same?: (f: number) => { X: Float32Array; at: number } | undefined,
): boolean => {
	const n = Math.min(MOST, to - from);
	if (n < 2 || others.length === 0) {
		return false;
	}
	const halves = 2 * n + 1;
	const last = from + n;
	for (let h = 0; h < halves; h++) {
		const f = from - 1 + (h >> 1);
		const on = h & 1 ? Math.min(f + 1, last - 1) : f;
		legsOf(X, f * N3, on * N3, 0.5, HIM, h * MAN);
	}
	// (Who comes near him, and when.)
	let men = 0;
	for (const other of others) {
		if (men === MEN) {
			break;
		}
		let any = false;
		for (let h = 0; h < halves; h++) {
			const at = men * HALVES + h;
			const o = at * MAN;
			THERE[at] = 0;
			if (!other(h, SPOT)) {
				continue;
			}
			const p = h * MAN;
			const x = HIM[p]! + HIM[p + ONE]! - SPOT[0]! - SPOT[ONE]!;
			const y = HIM[p + 1]! + HIM[p + ONE + 1]! - SPOT[1]! - SPOT[ONE + 1]!;
			if (x * x + y * y > 4 * NEAR * NEAR) {
				// (Far off: not there for the next few either.)
				if (x * x + y * y > 4 * (NEAR + 3) ** 2) {
					for (let k = 1; k < 6 && h + 1 < halves; k++) {
						THERE[men * HALVES + ++h] = 0;
					}
				}
				continue;
			}
			THEM.set(SPOT, o);
			THERE[at] = 1;
			any = true;
		}
		men += any ? 1 : 0;
	}
	if (men === 0) {
		return false;
	}
	GONE.fill(0, 0, (n + 1) * 4);
	let moved = false;
	// (His steps, both feet's, as they come down: each his last one's place known.)
	const next = [from, from];
	const had = [0, 0, 0, 0];
	for (;;) {
		// (Each foot's next step: in the air from a, down from b to before c, in the air
		// again till before d.)
		let s = -1;
		let a = 0;
		let b = Infinity;
		for (let k = 0; k < 2; k++) {
			let f = next[k]!;
			while (f < last && down[f * 2 + k]) {
				f++;
			}
			next[k] = f;
			if (f >= last) {
				continue;
			}
			let g = f;
			while (g < last && !down[g * 2 + k]) {
				g++;
			}
			if (g < b) {
				s = k;
				a = f;
				b = g;
			}
		}
		if (s < 0) {
			break;
		}
		let c = b;
		while (c < last && down[c * 2 + s]) {
			c++;
		}
		let d = c;
		while (d < last && !down[d * 2 + s]) {
			d++;
		}
		next[s] = b < last ? c : last;
		const wasX = had[s * 2]!;
		const wasY = had[s * 2 + 1]!;
		// (The game's again while it is down: its spot is the game's.)
		const given = last >= end && c >= last;
		const lands = b < last && !given;
		const up = b - a + 1;
		const leg = s * ONE;
		// (How far gone at half frame `h`, its spot (x, y) off his own and (rx, ry) round.)
		let gx = 0;
		let gy = 0;
		const goneAt = (
			h: number,
			x: number,
			y: number,
			rx: number,
			ry: number,
		) => {
			const f = from - 1 + h / 2;
			if (f <= b) {
				const u = Math.max(0, Math.min(1, (f - a + 1) / up));
				const w = smooth(u);
				const r = 4 * u * (1 - u);
				gx = wasX + (x - wasX) * w + rx * r * r;
				gy = wasY + (y - wasY) * w + ry * r * r;
			} else if (f <= c - 1) {
				gx = x;
				gy = y;
			} else {
				const w = 1 - smooth(Math.min(1, (f - c + 1) / (d - c + 1)));
				gx = x * w;
				gy = y * w;
			}
		};
		const costs = (
			h0: number,
			h1: number,
			x: number,
			y: number,
			rx: number,
			ry: number,
			most: number,
		): number => {
			let sum = 0;
			for (let h = h0; h <= h1 && sum < most; h++) {
				goneAt(h, x, y, rx, ry);
				const p = h * MAN + leg;
				const over = bent(p, gx, gy);
				const deep = deepAt(TRY, 0, men, h);
				sum += DEEP * deep * deep + LONG * over * over;
				// (By his own other leg, as he had it and no nearer.)
				const q = h * MAN + ONE - leg;
				const o = (h >> 1) * 4 + 2 - s * 2;
				const ox = HIM[q + 6]! + GONE[o]!;
				const oy = HIM[q + 7]! + GONE[o + 1]!;
				const hx = HIM[h * MAN + leg]! - HIM[q]!;
				const hy = HIM[h * MAN + leg + 1]! - HIM[q + 1]!;
				const wide = Math.max(0.1, Math.sqrt(hx * hx + hy * hy));
				const side = (fx: number, fy: number) =>
					((fx - ox) * hx + (fy - oy) * hy) / wide;
				const near = (fx: number, fy: number) =>
					Math.sqrt((fx - ox) ** 2 + (fy - oy) ** 2);
				const sideWas = side(HIM[p + 6]!, HIM[p + 7]!);
				const less =
					Math.max(
						0,
						Math.min(OWN_ROOM, near(HIM[p + 6]!, HIM[p + 7]!)) -
							near(TRY[6]!, TRY[7]!),
					) + Math.max(0, Math.min(0, sideWas) - side(TRY[6]!, TRY[7]!));
				sum += OWN * less * less;
			}
			return sum;
		};
		const half = (f: number) =>
			Math.max(0, Math.min(halves - 1, 2 * (f - from + 1)));
		const h0 = half(a - 1);
		const h1 = half(c);
		const deepest = (
			x: number,
			y: number,
			rx: number,
			ry: number,
			e: number,
		) => {
			let most = 0;
			for (let h = h0; h <= e; h++) {
				goneAt(h, x, y, rx, ry);
				bent(h * MAN + leg, gx, gy);
				most = Math.max(most, deepAt(TRY, 0, men, h));
			}
			return most;
		};
		let x = 0;
		let y = 0;
		let rx = 0;
		let ry = 0;
		if (lands && deepest(0, 0, 0, 0, h1) > WORTH) {
			least(
				(x, y, most) => {
					const off = OFF * (x * x + y * y);
					return off + costs(h0, h1, x, y, 0, 0, most - off);
				},
				Math.min(OFF_MOST, OFF_QUICK * up),
			);
			({ x, y } = AT);
		}
		const h2 = half(Math.min(b, last - 1));
		if (b - a > 1 && deepest(x, y, 0, 0, h2) > WORTH) {
			least(
				(rx, ry, most) => {
					const off = OFF * (rx * rx + ry * ry);
					return off + costs(h0, h2, x, y, rx, ry, most - off);
				},
				Math.min(OFF_MOST, (OFF_QUICK * up) / 2),
			);
			rx = AT.x;
			ry = AT.y;
		}
		had[s * 2] = x;
		had[s * 2 + 1] = y;
		for (let f = a; f < Math.min(last, Math.max(b, c)); f++) {
			goneAt(2 * (f - from + 1), x, y, rx, ry);
			if (Math.abs(gx) + Math.abs(gy) < 1e-4) {
				continue;
			}
			moved = true;
			const o = (f - from + 1) * 4 + s * 2;
			GONE[o] = gx;
			GONE[o + 1] = gy;
		}
	}
	if (!moved) {
		return false;
	}
	const put = (Y: Float32Array, at: number, o: number) => {
		for (let i = 0; i < N3; i++) {
			FRAME[i] = Y[at + i]!;
		}
		for (let s = 0; s < 2; s++) {
			const x = GONE[o + s * 2]!;
			const y = GONE[o + s * 2 + 1]!;
			if (x === 0 && y === 0) {
				continue;
			}
			const [h, k, a] = [(7 - s) * 3, (9 - s) * 3, (11 - s) * 3] as const;
			const on = kneeOf(FRAME, h, k, a);
			FRAME[k] = FRAME[k]! + x * on;
			FRAME[k + 1] = FRAME[k + 1]! + y * on;
			for (const p of [11 - s, 13 - s, 15 - s]) {
				FRAME[p * 3] = FRAME[p * 3]! + x;
				FRAME[p * 3 + 1] = FRAME[p * 3 + 1]! + y;
			}
			legTo(FRAME, 0, s as 0 | 1);
		}
		for (let p = 8 * 3; p < 16 * 3; p++) {
			Y[at + p] = FRAME[p]!;
		}
	};
	for (let f = from; f < last; f++) {
		const o = (f - from + 1) * 4;
		if (!GONE[o] && !GONE[o + 1] && !GONE[o + 2] && !GONE[o + 3]) {
			continue;
		}
		put(X, f * N3, o);
		const on = same?.(f);
		if (on) {
			put(on.X, on.at, o);
		}
	}
	return true;
};
const SPOT = new Float64Array(MAN);
