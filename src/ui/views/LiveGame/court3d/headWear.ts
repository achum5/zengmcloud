import { skullAt, skullRadii } from "./hair3d.ts";
import { scalpAt } from "./hairCards.ts";
import { HEAD_POINT, type HeadDeep } from "./headGeo.ts";
import { PRESSED, SKULL_MID, strapAt, type Strap } from "./headStrap.ts";

// WHAT HE WEARS ON HIS HEAD, things of their own on it, not drawn on his
// face: a headband, goggles, a mask over a broken nose, a pair of glasses.
// Each is made to fit him - from the head it goes on (see headGeo.ts), once
// that is made: a band round his skull as round as he is, a mask laid on his
// own face, goggles as far off it as they clear his brows. All of them two
// kinds of thing: a strap round his head (`Strap`), and a sheet cut to a
// shape in front of his face (`sheet`), as thick as it is, its edges
// rounded. And his hair goes under a strap, pressed down to his head and up
// again either side of it: see hairCards.ts.
//
// (faces.js units, as his head: across, down, forward of the middle of his
// face; 400 of them his head crown to chin, 1.72 a millimeter.)

type RGB = readonly [number, number, number];
export type HeadWorn = {
	band?: { high: boolean; color: RGB };
	// Over his eyes: goggles on a strap, as a player's are; or a pair of
	// glasses, their rims all round or only over his eyes.
	eyes?: { kind: "goggles" | "full" | "half"; frame: RGB };
	// Clear, or black (carbon fiber).
	mask?: { clear: boolean };
};

// ---- round his head ---------------------------------------------------------------

// (A headband two inches wide, as today's are, its lower edge where faces.js
// draws it: just over his brows, or at his hairline.)
const BAND = {
	low: { at: [-104, -52, -14], half: [36, 32] },
	high: { at: [-134, -56, -14], half: [35, 32] },
} as const satisfies Record<string, Strap>;
// (Goggles' and a mask's: an inch of elastic, over his ears.)
const EYES_AT = { x: 58, y: 12 } as const;
const ELASTIC: Strap = { at: [26, -32, 4], half: [13, 13], from: 0.86 };
const MASK_STRAP: Strap = { at: [19, -36, 0], half: [15, 15], from: 0.9 };
// (The arms of a pair of glasses, back to over his ears.)
const ARMS: Strap = {
	at: [1, -14, -14],
	half: [3.4, 3.4],
	from: 0.8,
	to: 1.75,
};

export const strapsOf = (worn: HeadWorn | undefined): Strap[] => [
	...(worn?.band ? [worn.band.high ? BAND.high : BAND.low] : []),
	...(worn?.mask ? [MASK_STRAP] : []),
	...(worn?.eyes?.kind === "goggles" ? [ELASTIC] : []),
];
// ---- a mesh of it --------------------------------------------------------------------

// What each part of it is made of, for its light.
export const WEAR_OF = { terry: 0, elastic: 1, hard: 2, clear: 3 } as const;
// A point of it, in bytes: where it is (three floats), which way it faces
// (three signed bytes, and how far out of the shade of its own edge it is),
// its color and what it is made of (four bytes), where on its cloth it is
// (two floats: round him, across it).
export const WEAR_POINT = 28;
export type WearMesh = {
	points: Uint8Array<ArrayBuffer>;
	idx: Uint16Array<ArrayBuffer>;
	// (So many of them what is seen through nowhere, first; the rest clear.)
	solid: number;
};
export type HeadWear = {
	lods: WearMesh[];
	// His headband, if he has one: how far round it is, and from its middle to
	// its edge (as its points tell where on it they are: along it from the
	// middle of his forehead) - for the marks on it (see gearMarks.ts).
	band?: { round: number; half: number };
};

type Ink = { rgb: RGB; of: number };
class Building {
	pos: number[] = [];
	nor: number[] = [];
	ink: number[] = [];
	uv: number[] = [];
	solid: number[] = [];
	clear: number[] = [];
	get n() {
		return this.pos.length / 3;
	}
	point(
		p: readonly [number, number, number],
		n: readonly [number, number, number],
		out: number,
		{ rgb, of }: Ink,
		u = 0,
		v = 0,
	) {
		this.pos.push(...p);
		this.nor.push(...n, out);
		this.ink.push(...rgb, of);
		this.uv.push(u, v);
		return this.n - 1;
	}
	faces(ink: Ink, ...i: number[]) {
		(ink.of === WEAR_OF.clear ? this.clear : this.solid).push(...i);
	}
	done(): WearMesh {
		const points = new Uint8Array(this.n * WEAR_POINT);
		const F = new Float32Array(points.buffer);
		const I = new Int8Array(points.buffer);
		for (let i = 0; i < this.n; i++) {
			const w = i * (WEAR_POINT / 4);
			const b = i * WEAR_POINT;
			for (let k = 0; k < 3; k++) {
				F[w + k] = this.pos[i * 3 + k]!;
			}
			for (let k = 0; k < 4; k++) {
				I[b + 12 + k] = Math.round(
					Math.max(-1, Math.min(1, this.nor[i * 4 + k]!)) * 127,
				);
				points[b + 16 + k] = Math.round(this.ink[i * 4 + k]!);
			}
			F[w + 5] = this.uv[i * 2]!;
			F[w + 6] = this.uv[i * 2 + 1]!;
		}
		return {
			points,
			idx: Uint16Array.from([...this.solid, ...this.clear]),
			solid: this.solid.length,
		};
	}
}

// (The middle of his skull, as his hair is laid round it - see hair3d.ts.)
type Fit = {
	skull: Float32Array;
	mid: readonly [number, number, number];
	// How much of his hair is under it, any way out.
	hair: (dx: number, dy: number, dz: number) => number;
};

// A STRAP ON HIM: rows across it (how far across, of half its width; how far
// out, of its thickness), so many points round.
const ROWS = {
	fine: [
		[-1, 0],
		[-0.985, 0.5],
		[-0.93, 0.85],
		[-0.8, 1],
		[0, 1.04],
		[0.8, 1],
		[0.93, 0.85],
		[0.985, 0.5],
		[1, 0],
	],
	coarse: [
		[-1, 0],
		[-0.9, 0.9],
		[0, 1.04],
		[0.9, 0.9],
		[1, 0],
	],
} as const;
const strapOn = (
	b: Building,
	s: Strap,
	fit: Fit,
	ink: Ink,
	thick: number,
	round: number,
	fine: boolean,
	// (How far out it is held at its ends, by what it is fastened to.)
	ends?: number,
) => {
	const rows = fine ? ROWS.fine : ROWS.coarse;
	const { skull, mid: M } = fit;
	const lay = (from: number, to: number) => {
		const K = Math.max(3, Math.round((round * (to - from)) / (2 * Math.PI)));
		const nr = rows.length;
		const at = (k: number, j: number): [number, number, number] => {
			const th = from + ((to - from) * k) / K;
			const { mid, half } = strapAt(s, th);
			const [a, out] = rows[j]!;
			const hx = Math.sin(th);
			const hz = Math.cos(th);
			// (The way out from the middle of his skull that meets it as far
			// down as this row: found as near as need be in a few goes.)
			const want = mid + a * half - M[1];
			let up = want / 150;
			for (let it = 0; it < 4; it++) {
				const q = Math.max(
					-0.95,
					Math.min(0.95, want / skullAt(skull, hx, up, hz)),
				);
				up = q / Math.sqrt(1 - q * q);
			}
			const l = Math.hypot(1, up);
			let r = skullAt(skull, hx, up, hz);
			r += 0.8 + PRESSED * Math.min(1, 1.4 * fit.hair(hx / l, up / l, hz / l));
			if (ends !== undefined) {
				const t = Math.max(
					0,
					1 - (Math.abs(Math.atan2(hx, hz)) - (s.from ?? 0)) / 0.45,
				);
				r = Math.max(r, r + (ends - r) * t * t);
			}
			r += out * thick;
			return [M[0] + (hx / l) * r, M[1] + (up / l) * r, M[2] + (hz / l) * r];
		};
		const P: [number, number, number][] = [];
		for (let k = -1; k <= K + 1; k++) {
			for (let j = 0; j < nr; j++) {
				P.push(at(k, j));
			}
		}
		const first = b.n;
		let along = 0;
		for (let k = 0; k <= K; k++) {
			const o = (k + 1) * nr;
			const m = P[o + (nr >> 1)]!;
			const was = P[o - nr + (nr >> 1)]!;
			along += k === 0 ? 0 : Math.hypot(m[0] - was[0], m[2] - was[2]);
			const { half } = strapAt(s, from + ((to - from) * k) / K);
			for (let j = 0; j < nr; j++) {
				const p = P[o + j]!;
				const u = sub(P[o + nr + j]!, P[o - nr + j]!);
				const v = sub(
					P[o + Math.min(nr - 1, j + 1)]!,
					P[o + Math.max(0, j - 1)]!,
				);
				const n = unit(cross(u, v));
				b.point(p, n, rows[j]![1], ink, along, rows[j]![0] * half);
			}
		}
		for (let k = 0; k < K; k++) {
			for (let j = 0; j < nr - 1; j++) {
				const a = first + k * nr + j;
				b.faces(ink, a, a + nr, a + 1, a + 1, a + nr, a + nr + 1);
			}
		}
		return along;
	};
	const from = s.from ?? 0;
	if (s.to === undefined) {
		return lay(from, 2 * Math.PI - from);
	} else {
		lay(from, s.to);
		lay(-s.to, -from);
	}
};

type V3 = [number, number, number];
const sub = (a: V3, b: V3): V3 => [a[0] - b[0], a[1] - b[1], a[2] - b[2]];
const cross = (a: V3, b: V3): V3 => [
	a[1] * b[2] - a[2] * b[1],
	a[2] * b[0] - a[0] * b[2],
	a[0] * b[1] - a[1] * b[0],
];
const unit = (a: V3): V3 => {
	const l = Math.hypot(...a) || 1;
	return [a[0] / l, a[1] / l, a[2] / l];
};

// ---- in front of his face --------------------------------------------------------

// How far forward his face is, any place on it, as a drawing of it (a cell a
// STEP): what is on his face is laid on it, or clear of it.
const STEP = 4;
const FACE = { x0: -160, y0: -200, w: 81, h: 101 } as const;
type Front = Float32Array;
const frontOf = (P: Float32Array, idx: ArrayLike<number>): Front => {
	const Z = new Float32Array(FACE.w * FACE.h).fill(-1e3);
	for (let t = 0; t + 2 < idx.length; t += 3) {
		const [a, b, c] = [0, 1, 2].map((k) => {
			const o = idx[t + k]! * HEAD_POINT;
			return [
				(P[o]! - FACE.x0) / STEP,
				(P[o + 1]! - FACE.y0) / STEP,
				P[o + 2]!,
			] as V3;
		}) as [V3, V3, V3];
		const det = (b[0] - a[0]) * (c[1] - a[1]) - (c[0] - a[0]) * (b[1] - a[1]);
		if (Math.max(a[2], b[2], c[2]) < 0 || Math.abs(det) < 1e-9) {
			continue;
		}
		const x1 = Math.min(FACE.w - 1, Math.floor(Math.max(a[0], b[0], c[0])));
		const y1 = Math.min(FACE.h - 1, Math.floor(Math.max(a[1], b[1], c[1])));
		for (
			let y = Math.max(0, Math.ceil(Math.min(a[1], b[1], c[1])));
			y <= y1;
			y++
		) {
			for (
				let x = Math.max(0, Math.ceil(Math.min(a[0], b[0], c[0])));
				x <= x1;
				x++
			) {
				const s =
					((x - a[0]) * (c[1] - a[1]) - (c[0] - a[0]) * (y - a[1])) / det;
				const u =
					((b[0] - a[0]) * (y - a[1]) - (x - a[0]) * (b[1] - a[1])) / det;
				if (s < -1e-3 || u < -1e-3 || s + u > 1.001) {
					continue;
				}
				const o = y * FACE.w + x;
				Z[o] = Math.max(Z[o]!, a[2] + s * (b[2] - a[2]) + u * (c[2] - a[2]));
			}
		}
	}
	return Z;
};
// (Smoothed: a mask bridges what is small on his face.)
const smoothed = (Z: Front, times: number): Front => {
	let was = Z;
	for (let i = 0; i < times; i++) {
		const now = was.slice();
		for (let y = 1; y < FACE.h - 1; y++) {
			for (let x = 1; x < FACE.w - 1; x++) {
				const o = y * FACE.w + x;
				if (was[o]! < 0) {
					continue;
				}
				let s = 0;
				let n = 0;
				for (const q of [o, o - 1, o + 1, o - FACE.w, o + FACE.w]) {
					if (was[q]! > 0) {
						s += was[q]!;
						n += 1;
					}
				}
				now[o] = s / n;
			}
		}
		was = now;
	}
	return was;
};
const frontAt = (Z: Front, x: number, y: number) => {
	const fx = Math.max(0, Math.min(FACE.w - 1.001, (x - FACE.x0) / STEP));
	const fy = Math.max(0, Math.min(FACE.h - 1.001, (y - FACE.y0) / STEP));
	const i = Math.floor(fx);
	const j = Math.floor(fy);
	const o = j * FACE.w + i;
	const a = fx - i;
	const b = fy - j;
	return (
		(Z[o]! * (1 - a) + Z[o + 1]! * a) * (1 - b) +
		(Z[o + FACE.w]! * (1 - a) + Z[o + FACE.w + 1]! * a) * b
	);
};

// A SHAPE, as how far in from its edge a place is (less than none: out of
// it): a box with its corners round, and shapes put together.
type Shape = (x: number, y: number) => number;
const box =
	(cx: number, cy: number, w: number, h: number, round: number): Shape =>
	(x, y) => {
		const qx = Math.abs(x - cx) - w + round;
		const qy = Math.abs(y - cy) - h + round;
		return (
			round -
			Math.hypot(Math.max(qx, 0), Math.max(qy, 0)) -
			Math.min(Math.max(qx, qy), 0)
		);
	};
// (Both sides of him; joined, one running into the other over so much.)
const twice =
	(s: Shape): Shape =>
	(x, y) =>
		s(Math.abs(x), y);
const joined =
	(over: number, ...of: Shape[]): Shape =>
	(x, y) => {
		let d = -Infinity;
		for (const s of of) {
			const e = s(x, y);
			const h = Math.max(over - Math.abs(d - e), 0) / over;
			d = Math.max(d, e) + (d === -Infinity ? 0 : (h * h * over) / 4);
		}
		return d;
	};
const cutOut =
	(s: Shape, hole: Shape): Shape =>
	(x, y) =>
		Math.min(s(x, y), -hole(x, y));

// A SHEET CUT TO A SHAPE, laid where `on` says (its place there, and which
// way out of him that is): `thick`, its front edge rounded off over so much,
// and `deep` back from it all round its edge.
const sheet = (
	b: Building,
	shape: Shape,
	on: (x: number, y: number) => V3,
	ink: Ink,
	{ thick, round, deep }: { thick: number; round: number; deep: number },
	step: number,
	[x0, y0, x1, y1]: readonly [number, number, number, number],
) => {
	const E = 0.5;
	const wayOut = (x: number, y: number): V3 =>
		unit(
			cross(sub(on(x + E, y), on(x - E, y)), sub(on(x, y + E), on(x, y - E))),
		);
	const edgeWay = (x: number, y: number) => {
		const gx = shape(x + E, y) - shape(x - E, y);
		const gy = shape(x, y + E) - shape(x, y - E);
		const l = Math.hypot(gx, gy) || 1;
		return [-gx / l, -gy / l] as const;
	};
	const put = (x: number, y: number, d: number) => {
		const p = on(x, y);
		const n = wayOut(x, y);
		const t = Math.min(1, Math.max(0, d) / round);
		const h = thick * Math.sqrt(1 - (1 - t) ** 2);
		const [ex, ey] = edgeWay(x, y);
		const k = (1 - t) ** 1.5 * 1.6;
		return b.point(
			[p[0] + n[0] * h, p[1] + n[1] * h, p[2] + n[2] * h],
			unit([n[0] + ex * k, n[1] + ey * k, n[2]]),
			thick > 0 ? 0.6 + 0.4 * t : 1,
			ink,
			x,
			y,
		);
	};
	const nx = Math.ceil((x1 - x0) / step);
	const ny = Math.ceil((y1 - y0) / step);
	const D = new Float32Array((nx + 1) * (ny + 1));
	for (let j = 0; j <= ny; j++) {
		for (let i = 0; i <= nx; i++) {
			D[j * (nx + 1) + i] = shape(x0 + i * step, y0 + j * step);
		}
	}
	const made = new Map<number, number>();
	const at = (o: number) => {
		let k = made.get(o);
		if (k === undefined) {
			const i = o % (nx + 1);
			k = put(x0 + i * step, y0 + ((o - i) / (nx + 1)) * step, D[o]!);
			made.set(o, k);
		}
		return k;
	};
	// (Where its edge crosses from one of the grid's places to another - and
	// the same, back at its foot.)
	const N = D.length;
	const crossed = new Map<number, readonly [number, number, number]>();
	const edge = (p: number, q: number) => {
		const [lo, hi] = p < q ? [p, q] : [q, p];
		const key = lo * N + hi;
		let k = crossed.get(key);
		if (!k) {
			const t = D[lo]! / (D[lo]! - D[hi]!);
			const xy = (o: number) => {
				const i = o % (nx + 1);
				return [x0 + i * step, y0 + ((o - i) / (nx + 1)) * step] as const;
			};
			const [ax, ay] = xy(lo);
			const [bx, by] = xy(hi);
			const x = ax + (bx - ax) * t;
			const y = ay + (by - ay) * t;
			const top = put(x, y, 0);
			let side = -1;
			let foot = -1;
			if (deep > 0) {
				const p0 = on(x, y);
				const n = wayOut(x, y);
				const [ex, ey] = edgeWay(x, y);
				const w = unit([ex, ey, n[2] * 0.15]);
				side = b.point(p0, w, 0.6, ink, x, y);
				foot = b.point(
					[p0[0] - n[0] * deep, p0[1] - n[1] * deep, p0[2] - n[2] * deep],
					w,
					0,
					ink,
					x,
					y,
				);
			}
			k = [top, side, foot];
			crossed.set(key, k);
		}
		return k;
	};
	const cut = (tri: readonly [number, number, number]) => {
		const poly: number[] = [];
		const rim: (readonly [number, number, number])[] = [];
		for (let i = 0; i < 3; i++) {
			const p = tri[i]!;
			const q = tri[(i + 1) % 3]!;
			if (D[p]! > 0) {
				poly.push(at(p));
			}
			if (D[p]! > 0 !== D[q]! > 0) {
				const e = edge(p, q);
				poly.push(e[0]);
				rim.push(e);
			}
		}
		for (let i = 2; i < poly.length; i++) {
			b.faces(ink, poly[0]!, poly[i - 1]!, poly[i]!);
		}
		if (deep > 0 && rim.length === 2) {
			const [p, q] = rim as [(typeof rim)[0], (typeof rim)[0]];
			b.faces(ink, p[1], q[1], p[2], p[2], q[1], q[2]);
		}
	};
	for (let j = 0; j < ny; j++) {
		for (let i = 0; i < nx; i++) {
			const o = j * (nx + 1) + i;
			const c = [o, o + 1, o + nx + 2, o + nx + 1] as const;
			if (c.every((q) => D[q]! <= 0)) {
				continue;
			}
			cut([c[0], c[1], c[2]]);
			cut([c[0], c[2], c[3]]);
		}
	}
};

// ---- each of them ------------------------------------------------------------------

const DARK: RGB = [26, 26, 29];
const LENS: RGB = [226, 236, 242];
// (A lens: half as wide, as high, its corners; its rim round it, so wide,
// so thick, so deep; how far off his face they are at their nearest.)
const GOGGLES = { w: 45, h: 31, round: 21, rim: 8, thick: 6, deep: 9, off: 3 };
const GLASSES = {
	w: 41,
	h: 28,
	round: 15,
	rim: 3.6,
	thick: 2,
	deep: 4,
	off: 7,
};
// (How round they go: back so much for each across, squared.)
const WRAP = { goggles: 0.0043, glasses: 0.0028 };

export const headWear = (
	deep: HeadDeep,
	worn: HeadWorn,
): HeadWear | undefined => {
	const m = deep.meshes[0];
	if (!m || (!worn.band && !worn.eyes && !worn.mask)) {
		return;
	}
	const { points: P, idx } = m;
	const scalp = deep.cards?.src?.scalp;
	const fit: Fit = {
		skull: skullRadii(P, idx, HEAD_POINT),
		mid: SKULL_MID,
		hair: scalp ? (x, y, z) => scalpAt(scalp, x, y, z)[1] : () => 0,
	};
	const front = worn.eyes || worn.mask ? frontOf(P, idx) : undefined;
	const eye = deep.eyes?.[1] ?? deep.eyes?.[0];
	const ex = eye ? Math.abs(eye.x) : EYES_AT.x;
	const ey = eye ? eye.y : EYES_AT.y;
	let band: HeadWear["band"];
	const lod = (fine: boolean): WearMesh => {
		const b = new Building();
		const round = fine ? 72 : 30;
		if (worn.band) {
			const on = worn.band.high ? BAND.high : BAND.low;
			const along = strapOn(
				b,
				on,
				fit,
				{ rgb: worn.band.color, of: WEAR_OF.terry },
				7,
				round,
				fine,
			);
			band ??= { round: along ?? 0, half: on.half[0] };
		}
		if (worn.eyes && front) {
			const { kind, frame } = worn.eyes;
			const goggles = kind === "goggles";
			const G = goggles ? GOGGLES : GLASSES;
			const wrap = goggles ? WRAP.goggles : WRAP.glasses;
			const y0 = ey - 2;
			const lens = twice(box(ex, y0, G.w, G.h, G.round));
			const rims = twice(
				box(ex, y0, G.w + G.rim, G.h + G.rim, G.round + G.rim),
			);
			const whole = joined(
				goggles ? 10 : 3,
				rims,
				box(0, y0 - (goggles ? 8 : 10), ex - G.w, goggles ? 7 : 3, 2.5),
				// (Out to its strap, or its arms.)
				twice(
					box(
						ex + G.w + (goggles ? 13 : 5),
						y0 - (goggles ? 4 : 14),
						goggles ? 14 : 5,
						goggles ? 14 : 3.4,
						goggles ? 6 : 2,
					),
				),
			);
			const frameOf = cutOut(whole, lens);
			const cut: Shape =
				kind === "half"
					? (x, y) => Math.min(frameOf(x, y), y0 - 6 - y)
					: frameOf;
			// (As far back as clears his face - not his nose, between them.)
			let z0 = -Infinity;
			for (let y = y0 - G.h - G.rim; y <= y0 + G.h; y += STEP) {
				for (let x = 16; x <= ex + G.w; x += STEP) {
					for (const side of [-1, 1]) {
						if (whole(x, y) > 0) {
							z0 = Math.max(z0, frontAt(front, side * x, y) + wrap * x * x);
						}
					}
				}
			}
			z0 += G.off + G.deep * 0.5;
			const on = (x: number, y: number): V3 => [
				x,
				y,
				z0 - wrap * x * x - (y - y0) * 0.08,
			];
			const span = [
				-(ex + G.w + 34),
				y0 - G.h - 16,
				ex + G.w + 34,
				y0 + G.h + 16,
			] as const;
			sheet(
				b,
				cut,
				on,
				{ rgb: frame, of: WEAR_OF.hard },
				{ thick: G.thick, round: G.rim / 2, deep: G.deep },
				fine ? 3.2 : 7,
				span,
			);
			sheet(
				b,
				lens,
				on,
				{ rgb: LENS, of: WEAR_OF.clear },
				{ thick: 0, round: 1, deep: 0 },
				fine ? 10 : 16,
				span,
			);
			// (How far out its strap starts: at its ends.)
			const w = ex + G.w + (goggles ? 20 : 8);
			const end = on(w, y0);
			strapOn(
				b,
				goggles ? ELASTIC : ARMS,
				fit,
				goggles
					? { rgb: DARK, of: WEAR_OF.elastic }
					: { rgb: frame, of: WEAR_OF.hard },
				goggles ? 3 : 2.4,
				round,
				fine,
				Math.hypot(
					end[0] - SKULL_MID[0],
					end[1] - SKULL_MID[1],
					end[2] - SKULL_MID[2],
				) - 3,
			);
		}
		if (worn.mask && front) {
			const { clear } = worn.mask;
			const Z = smoothed(front, 5);
			const holes = twice(box(ex, ey - 1, 39, 24, 21));
			// (Over his brow, down his nose, out over his cheeks; and out to
			// its strap at his temples.)
			const all = joined(
				16,
				box(0, ey - 54, ex + 32, 31, 27),
				box(0, ey + 22, 25, 56, 20),
				twice(box(ex + 4, ey + 38, 46, 23, 20)),
				twice(box(ex + 46, ey - 14, 15, 46, 14)),
			);
			const on = (x: number, y: number): V3 => [
				x,
				y,
				Math.max(frontAt(Z, x, y), frontAt(front, x, y)) + 5,
			];
			// (None of it out past the side of his face.)
			const inFace: Shape = (x, y) => (frontAt(Z, x, y) - 40) * 0.4;
			sheet(
				b,
				cutOut((x, y) => Math.min(all(x, y), inFace(x, y)), holes),
				on,
				{
					rgb: clear ? LENS : DARK,
					of: clear ? WEAR_OF.clear : WEAR_OF.hard,
				},
				{ thick: 4, round: 5, deep: 5 },
				fine ? 5 : 9,
				[-136, ey - 90, 136, ey + 90],
			);
			strapOn(
				b,
				MASK_STRAP,
				fit,
				{ rgb: DARK, of: WEAR_OF.elastic },
				3,
				round,
				fine,
			);
		}
		return b.done();
	};
	const lods = [lod(true), lod(false)];
	return { lods, ...(band ? { band } : {}) };
};
