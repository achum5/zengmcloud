import {
	BALL,
	BALL_MIRROR,
	BALLS,
	BEATS,
	FACE,
	FILM_HZ,
	isShot,
	type FilmLib,
} from "./library.ts";

// WHICH FILM CARRIES HIM. His whole way over a stretch is known before any of
// it is shown: so the frames of film that carry him along all of it for the
// least are looked for - how well each goes the way he goes, half a second and a
// second either side of it, and how well one runs into the next where the film
// changes. Looked at BEAT frames at a time, the best few ways of getting this
// far kept (BEAM) and carried on, each either further into the film it is on or
// over to other film that goes his way.
export const BEAT = 2;
// (The film's own frames either side his path is told at.)
export const LOOKS = [-15, -10, -6, -3, 3, 6, 10, 15];
export const PAD = 15;
export type FilmPath = {
	// Frames from first to last, 15 a second - and PAD more at either end of
	// each: where he is (a typical man's feet, his left to the left) and the
	// way he faces.
	n: number;
	x: Float64Array;
	y: Float64Array;
	yaw: Float64Array;
	// WITH THE BALL THE FILM SAYS WHICH WAY HE FACES: his path is told off the
	// way to the hoop he goes at instead (`goal`), and he faces so far round from
	// that as the man on it does. (How much he has to face as he is told all the
	// same - about to shoot it, just having caught it: 0 to 1.)
	goal: Float64Array;
	told: Float64Array;
	// (The way a pass goes from him, or comes from - see BALL.goes.)
	line: Float64Array;
	// The way he faces off the hoop he is nearer, both ways, near enough to it.
	hoopF: Float64Array;
	hoopS: Float64Array;
	// How low he is told to be (feet), and how much that counts.
	low: Float64Array;
	lowBy: Float64Array;
	// Whether he has the ball - on his dribble, in which hand, or held (see
	// BALL) - and how far on it is from the floor to the floor again (0 to 1).
	ball: Uint8Array;
	beat: Float64Array;
	// How far over his chest can be, degrees, for the man in front of him: facing
	// as he is told, and FACINGS ways round from it, each to the right of the last
	// (only the first of them, for a man without the ball).
	lean: Float64Array;
};
export const FACINGS = 24;
// (A pass, on film: facing as he is told, his path told off that.)
const PASSED = BALL.comes * BEATS;
export const PARAM = {
	beam: 16,
	from: 4,
	// (Of the library's groups of like frames, the film's own and its mirror
	// image's together.)
	groups: 4,
	most: 32,
	each: 2,
	fine: 3,
	jc: 1,
	jp: 0.4,
	per: (4 / 8) * (BEAT / FILM_HZ),
	// (For a man with the ball: film of a man without it; with it in his other
	// hand; holding it, for one on his dribble, and the other way round; with it
	// on the floor as he has it up in his hand. And, for one without it, of a man
	// with it: never.)
	noBall: 3,
	hand: 3,
	held: 3,
	beat: 0.3,
	// (In his jump shot: each frame further on in it, or less, than he is,
	// squared.)
	shot: 0.05,
	// (A pass coming to him, or going from him: film of another man just stood
	// with it, or without it. And each frame nearer that, or further, squared.)
	pass: 3,
	passes: 0.03,
	never: 1e4,
	// (Each degree his chest is over further than there is room for, squared.)
	lean: 0.01,
	// (He faces another way as the film changes: a radian of it, squared. And
	// another way than he is told to, where he is.)
	turn: 2,
	told: 2,
	// (A pass thrown another way off his chest than his goes, or come from
	// another: a radian of it, squared.)
	line: 1,
};
// (Film of a man with the ball as `film` for one with it as `his`: see BALL.)
const ballCost = (his: number, film: number): number =>
	his === film
		? 0
		: his === BALL.none || isShot(his) || isShot(film)
			? PARAM.never
			: his >= BALL.comes || film >= BALL.comes
				? film === BALL.none || film === BALL.held || his === BALL.held
					? PARAM.pass
					: PARAM.pass + PARAM.noBall
				: film === BALL.none
					? PARAM.noBall
					: his === BALL.held || film === BALL.held
						? PARAM.held
						: PARAM.hand;
const NONE = 1e9;
const TWO_PI = 2 * Math.PI;
const wrap = (a: number) => a - TWO_PI * Math.round(a / TWO_PI);
export const pathSays = (
	lib: FilmLib,
	p: FilmPath,
	i: number,
	out: Float64Array,
	off: Float64Array = p.yaw,
): void => {
	const { kf } = lib.head;
	const W = lib.W;
	const at = i + PAD;
	const x = p.x[at]!;
	const y = p.y[at]!;
	const th = off[at]!;
	const c = Math.cos(th);
	const s = Math.sin(th);
	out.fill(0, 0, kf);
	const wide = LOOKS.length * 3 + 2;
	let col = 0;
	const add = (v: number) => {
		for (let k = 0; k < kf; k++) {
			out[k] = out[k]! + W[k * wide + col]! * v;
		}
		col++;
	};
	for (const l of LOOKS) {
		const by = Math.abs(l) / FILM_HZ;
		const far = by > 0.7;
		const dx = (p.x[at + l]! - x) / by;
		const dy = (p.y[at + l]! - y) / by;
		const w = far ? 0.7 : 1;
		add((dx * c + dy * s) * w);
		add((dy * c - dx * s) * w);
		add((off[at + l]! - th) * 6 * (far ? 0.4 : 0.6));
	}
	if (off === p.yaw) {
		add(p.hoopF[at]!);
		add(p.hoopS[at]!);
	}
};

// The frames of film chosen, one a frame of the path: n more for its mirror
// image. (A little at a time: each `yield`, SOME more beats of it.)
const SOME = 32;
export function* choosing(
	lib: FilmLib,
	p: FilmPath,
): Generator<undefined, { at: Int32Array; cost: number }> {
	const { kf, kq, qf, qq, qlow, sgF, sgQ, kc } = lib.head;
	const N = lib.n;
	const F = lib.f;
	const Q = lib.q;
	const P = PARAM;
	const beats = Math.max(1, Math.ceil(p.n / BEAT));
	// (The ways of getting this far: the frame each is on, what it has cost,
	// and the last change of film on it.)
	let idx = new Int32Array(P.beam * 2 + 64);
	let cost = new Float64Array(P.beam * 2 + 64);
	let seg = new Int32Array(P.beam * 2 + 64);
	let nIdx = new Int32Array(P.beam * 2 + 64);
	let nCost = new Float64Array(P.beam * 2 + 64);
	let nSeg = new Int32Array(P.beam * 2 + 64);
	let count = 0;
	const segAt: number[] = [];
	const segIdx: number[] = [];
	const segFrom: number[] = [];
	const says = new Float64Array(kf);
	const mSays = new Float64Array(kf);
	const onBall = new Float64Array(kf);
	const mOnBall = new Float64Array(kf);
	const cIdx = new Int32Array(P.most);
	const cU = new Float64Array(P.most);
	const { order, place, start, centers, dear, ball, kind, face } = lib;
	const asIs = new Float64Array(BALLS * BEATS);
	const mirrored = new Float64Array(BALLS * BEATS);
	// (How each of the best few is, a beat on - and seen in a mirror.)
	const qa = [new Float64Array(P.from * kq), new Float64Array(P.from * kq)];
	const qFacing = new Float64Array(P.from);
	const jp = P.jp * qq * qq;
	// (His path's numbers as the library's are: whole ones, so many to one.)
	const unit = qf * qf * P.per;
	const lowUnit = qlow / qf;
	const leanUnit = P.lean / unit;
	const never = P.never / unit;
	// (Room for him to lean so far. The way to the hoop from the way he is told
	// to face, and how much that counts, as it is.)
	let rooms = 0;
	let turn = 0;
	let goal = 0;
	let told = 0;
	let line = 0;
	let passes = 0;
	// (How far round from the way he is told to face the film `w` has him.)
	const facing = (w: number): number => {
		const mir = w >= N;
		const own = mir ? w - N : w;
		const has = ball[place[own]!]!;
		return has < BEATS || has >= PASSED
			? 0
			: goal + (mir ? -FACE : FACE) * face[own]!;
	};
	// How far the `j`th film frame (as they are grouped) goes from the way he
	// goes - or, further than `till`, that far at the least.
	const fits = (
		j: number,
		mir: boolean,
		low: number,
		by: number,
		till: number,
	): number => {
		const o = j * kf;
		const has = ball[j]!;
		let d = dear[j]! + (mir ? mirrored : asIs)[has]!;
		let way = 0;
		if (has >= PASSED) {
			// (He faces as he is told: only how far round it goes from that.)
			if (passes > 0) {
				const off = wrap(line + (mir ? -FACE : FACE) * face[order[j]!]!);
				d += off * off * passes;
			}
		} else if (has >= BEATS) {
			const off = wrap(goal + (mir ? -FACE : FACE) * face[order[j]!]!);
			d += off * off * told;
			way = Math.round((-off / TWO_PI) * FACINGS);
			way = way < 0 ? way + FACINGS : way % FACINGS;
		}
		const q =
			has < BEATS || has >= PASSED
				? mir
					? mSays
					: says
				: mir
					? mOnBall
					: onBall;
		if (by > 0) {
			const e = (low - lib.low[j]!) * by;
			d += e * e;
		}
		const over = lib.lean[j]! - p.lean[rooms + way]!;
		if (over > 0) {
			d += over * over * leanUnit;
		}
		let k = 0;
		while (k < kf) {
			const a = q[k]! - F[o + k]!;
			const b = q[k + 1]! - F[o + k + 1]!;
			d += a * a + b * b;
			k += 2;
			if (d >= till) {
				return d;
			}
		}
		return d;
	};
	// THE FILM THAT GOES HIS WAY BEST: the P.most nearest of the groups he is
	// among - the furthest of them on top (a heap), out as a nearer one comes.
	const sink = (m: number, j: number, d: number) => {
		let i = 0;
		for (;;) {
			let c = 2 * i + 1;
			if (c >= m) {
				break;
			}
			if (c + 1 < m && cU[c + 1]! > cU[c]!) {
				c++;
			}
			if (cU[c]! <= d) {
				break;
			}
			cU[i] = cU[c]!;
			cIdx[i] = cIdx[c]!;
			i = c;
		}
		cU[i] = d;
		cIdx[i] = j;
	};
	const rise = (m: number, j: number, d: number) => {
		let i = m;
		while (i > 0) {
			const u = (i - 1) >> 1;
			if (cU[u]! >= d) {
				break;
			}
			cU[i] = cU[u]!;
			cIdx[i] = cIdx[u]!;
			i = u;
		}
		cU[i] = d;
		cIdx[i] = j;
	};
	// (The nearest groups of like frames, as they come: which, and how far. And
	// how far the ones of each kind are for the ball alone, as filmed and seen
	// in a mirror.)
	const nearG = new Int32Array(P.groups);
	const nearD = new Float64Array(P.groups);
	const kinds = new Float64Array(2 * BALLS);
	// (Those only that cost less than `most`, the way he goes.)
	const look = (low: number, by: number, most: number): number => {
		let m = 0;
		const under = most / unit;
		nearD.fill(Infinity);
		const last = P.groups - 1;
		for (let x = 0; x < 2; x++) {
			for (let g = 0; g < kc; g++) {
				// (Those with the ball in no hand of his, or the other one, further.)
				let d = kinds[x * BALLS + kind[g]!]!;
				if (d >= never) {
					continue;
				}
				const till = nearD[last]!;
				const by = kind[g]!;
				const q =
					by === BALL.none || by >= BALL.comes
						? x
							? mSays
							: says
						: x
							? mOnBall
							: onBall;
				const o = g * kf;
				for (let k = 0; k < kf && d < till; k += 2) {
					const e = q[k]! - centers[o + k]!;
					const f = q[k + 1]! - centers[o + k + 1]!;
					d += e * e + f * f;
				}
				if (d >= till) {
					continue;
				}
				let r = last;
				while (r > 0 && nearD[r - 1]! > d) {
					nearD[r] = nearD[r - 1]!;
					nearG[r] = nearG[r - 1]!;
					r--;
				}
				nearD[r] = d;
				nearG[r] = x * kc + g;
			}
		}
		for (let r = 0; r < P.groups && nearD[r]! < Infinity; r++) {
			const g = nearG[r]!;
			const mir = g >= kc;
			const from = mir ? g - kc : g;
			const to = start[from + 1]!;
			for (let i = start[from]!; i < to; i++) {
				if (m < P.most) {
					const d = fits(i, mir, low, by, under);
					if (d < under) {
						const j = order[i]!;
						rise(m, mir ? j + N : j, d);
						m++;
					}
				} else {
					const d = fits(i, mir, low, by, cU[0]!);
					if (d < cU[0]!) {
						const j = order[i]!;
						sink(m, mir ? j + N : j, d);
					}
				}
			}
		}
		for (let i = 0; i < m; i++) {
			cU[i] = cU[i]! * unit;
		}
		return m;
	};
	const least = (
		n: number,
		c: Float64Array,
		keep: number,
		i: Int32Array,
		s: Int32Array,
	): number => {
		// (The best `keep` first, in order.)
		const k = Math.min(n, keep);
		for (let a = 0; a < k; a++) {
			let b = a;
			for (let x = a + 1; x < n; x++) {
				if (c[x]! < c[b]!) {
					b = x;
				}
			}
			if (b !== a) {
				const t = c[a]!;
				c[a] = c[b]!;
				c[b] = t;
				const u = i[a]!;
				i[a] = i[b]!;
				i[b] = u;
				const v = s[a]!;
				s[a] = s[b]!;
				s[b] = v;
			}
		}
		return k;
	};
	let ballWas = -1;
	for (let b = 0; b < beats; b++) {
		const at = Math.min(p.n - 1, b * BEAT);
		pathSays(lib, p, at, says);
		for (let k = 0; k < kf; k++) {
			says[k] = says[k]! / qf;
			mSays[k] = says[k]! * sgF[k]!;
		}
		const low = p.low[at + PAD]! / qlow;
		const by = p.lowBy[at + PAD]! * lowUnit;
		rooms = (at + PAD) * FACINGS;
		const has = p.ball[at + PAD]!;
		if (has > 0) {
			pathSays(lib, p, at, onBall, p.goal);
			for (let k = 0; k < kf; k++) {
				onBall[k] = onBall[k]! / qf;
				mOnBall[k] = onBall[k]! * sgF[k]!;
			}
			goal = p.goal[at + PAD]! - p.yaw[at + PAD]!;
			told = (P.told * p.told[at + PAD]!) / unit;
			line = p.line[at + PAD]! - p.yaw[at + PAD]!;
			passes = has >= BALL.comes ? P.line / unit : 0;
			turn = P.turn * (1 - p.told[at + PAD]!);
		}
		const beat = p.beat[at + PAD]!;
		// (The same every frame, for a man without it.)
		if (has !== BALL.none || ballWas !== BALL.none) {
			ballWas = has;
			for (let k = 0; k < BALLS; k++) {
				const other = ballCost(has, k);
				// (Only on the dribble, both of them, is there a beat to be on - or both
				// in their shot, or on the same pass.)
				const beats =
					k >= BALL.shot || has >= BALL.shot
						? other === 0
						: has !== BALL.held && has * k > 0 && k !== BALL.held;
				const each = isShot(k) ? P.shot : P.passes;
				let nearest = Infinity;
				for (let u = 0; u < BEATS; u++) {
					const off = Math.abs((u + 0.5) / BEATS - beat);
					const by =
						k >= BALL.shot
							? each * (off * BEATS) ** 2
							: P.beat * 2 * Math.min(off, 1 - off);
					const costs = (other + (beats ? by : 0)) / unit;
					asIs[k * BEATS + u] = costs;
					mirrored[BALL_MIRROR[k]! * BEATS + u] = costs;
					nearest = Math.min(nearest, costs);
				}
				kinds[k] = nearest;
				kinds[BALLS + BALL_MIRROR[k]!] = nearest;
			}
		}
		if (b === 0) {
			const m = look(low, by, Infinity);
			for (let c = 0; c < m; c++) {
				nIdx[c] = cIdx[c]!;
				nCost[c] = cU[c]!;
				segAt.push(0);
				segIdx.push(cIdx[c]!);
				segFrom.push(-1);
				nSeg[c] = segAt.length - 1;
			}
			count = m;
		} else {
			// (On in the film each is on.)
			let alive = 0;
			let best = NONE;
			let worst = 0;
			let well = 0;
			for (let i = 0; i < count; i++) {
				const j = idx[i]! + BEAT;
				const own = j >= N ? j - N : j;
				const was = idx[i]! >= N ? idx[i]! - N : idx[i]!;
				if (own + BEAT - 1 > lib.end[was]!) {
					continue;
				}
				nIdx[alive] = j;
				const u = fits(place[own]!, j >= N, low, by, Infinity) * unit;
				nCost[alive] = cost[i]! + u;
				worst = Math.max(worst, nCost[alive]!);
				if (nCost[alive]! < best) {
					best = nCost[alive]!;
					well = u;
				}
				nSeg[alive] = seg[i]!;
				alive++;
			}
			if (
				alive === 0 ||
				well >= P.never ||
				(b % P.each === 0 && (well > P.fine || b % (2 * P.each) === 0))
			) {
				// (Or over to other film, from the best few.)
				const from = Math.min(P.from, count);
				for (let i = 0; i < from; i++) {
					const w = idx[i]!;
					const mir = w >= N;
					const own = mir ? w - N : w;
					const j = Math.min(own + BEAT, lib.end[own]!);
					for (let k = 0; k < kq; k++) {
						const v = Q[j * kq + k]!;
						qa[mir ? 1 : 0]![i * kq + k] = v;
						qa[mir ? 0 : 1]![i * kq + k] = v * sgQ[k]!;
					}
					qFacing[i] = has > 0 ? facing(mir ? j + N : j) : 0;
				}
				// (Enough of them on already: only film that could still be among the
				// best few, come to from the best of them.)
				const m = look(
					low,
					by,
					alive < P.beam ? Infinity : worst - cost[0]! - P.jc,
				);
				let made = alive;
				for (let c = 0; c < m; c++) {
					const w = cIdx[c]!;
					const mir = w >= N;
					const o = (mir ? w - N : w) * kq;
					const his = qa[mir ? 1 : 0]!;
					const faces = has > 0 ? facing(w) : 0;
					let best = NONE;
					let which = 0;
					for (let i = 0; i < from; i++) {
						const round = has > 0 ? wrap(faces - qFacing[i]!) : 0;
						const so = cost[i]! + P.jc + turn * round * round;
						const most = (best - so) / jp;
						let d = 0;
						for (let k = 0, q = i * kq; k < kq && d < most; k += 3) {
							const a = his[q + k]! - Q[o + k]!;
							const b = his[q + k + 1]! - Q[o + k + 1]!;
							const c = his[q + k + 2]! - Q[o + k + 2]!;
							d += a * a + b * b + c * c;
						}
						if (d < most) {
							best = so + d * jp;
							which = i;
						}
					}
					nIdx[made] = w;
					nCost[made] = best + cU[c]!;
					nSeg[made] = -1 - which;
					made++;
				}
				count = least(made, nCost, P.beam, nIdx, nSeg);
				for (let i = 0; i < count; i++) {
					if (nSeg[i]! < 0) {
						segAt.push(at);
						segIdx.push(nIdx[i]!);
						segFrom.push(seg[-1 - nSeg[i]!]!);
						nSeg[i] = segAt.length - 1;
					}
				}
			} else {
				count = least(alive, nCost, P.beam, nIdx, nSeg);
			}
		}
		if (b === 0) {
			count = least(count, nCost, P.beam, nIdx, nSeg);
		}
		[idx, nIdx] = [nIdx, idx];
		[cost, nCost] = [nCost, cost];
		[seg, nSeg] = [nSeg, seg];
		if (b % SOME === SOME - 1) {
			yield;
		}
	}
	const out = new Int32Array(p.n);
	let to = p.n;
	let s = seg[0]!;
	while (s >= 0) {
		const a = segAt[s]!;
		for (let i = a; i < to; i++) {
			out[i] = segIdx[s]! + i - a;
		}
		to = a;
		s = segFrom[s]!;
	}
	return { at: out, cost: cost[0]! / p.n };
}
export const allOf = <T>(g: Generator<undefined, T>): T => {
	for (;;) {
		const x = g.next();
		if (x.done) {
			return x.value;
		}
	}
};
