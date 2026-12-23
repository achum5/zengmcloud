import {
	CUTS,
	FACE_FRONT,
	fuzzOf,
	type GrownEar,
	grownFront,
	grownSide,
	type HairCut,
	type HeadGrown,
	PIC_GROWN,
	picGrown,
} from "./hairGrown.ts";

// THE MASS OF HIS HAIR, ROUND HIS SKULL (a drawn head's - see headGeo.ts
// CARTOON), grown as hair grows: out of his scalp, as long as it is cut.
//
// His head is built bald (see headGeo.ts HeadTone `grow`) - his skull, never
// his hair's drawing pushed out of it. Round it, his hair: a closed shell of
// it, as thick at each point of his scalp as his hair is long there - its
// outer shape the cut's (a barber cuts an outer shape: an afro round, a high
// top flat on top and straight up the sides, a faux hawk a ridge down the
// middle; anything shorter, so far off his skull all over) - built from the
// drawing's outline of his hair, so that from in front he is as drawn: as
// wide, as tall. Where it grows on his scalp is his drawing in front (his
// hairline his own), round the sides and back of him as the cut goes (see
// hairGrown.ts grownSide). At its edge it comes down onto his skull round,
// as hair does - not a wall, not a slab.
//
// Over it, its hairs (see gpu/hairGrown.ts): short fur shells off its
// surface, breaking up its outline.

// (Units: faces.js's - his head 400 of them crown to chin. A point of his
// head: across, down from the middle of his face, forward.)

// THE SHAPE A CUT IS CUT TO (see HairCut `shape`): round (an afro: his
// drawing's outline turned round him, as round all over as it is from in
// front); a box (a high top: his drawing's outline from in front, straight
// back over his head as deep as his skull, its corners round); a ridge (a
// faux hawk: as a box, its top narrower front to back the higher it is).
// Drawn: his drawing's outline round his skull - as much more of it either
// side of his head as is drawn there, so much more of it all round (a bun
// on top, round). None: so far off his skull all over (`len`).
export type CutShape = "round" | "box" | "ridge" | "drawn";

// What it is built from: his head's shape as headGeo.ts works it out
// (see Field there) - the field of it, how far in from his outline, how
// far forward the front of him and back the back of him, and his picture.
export type MassSource = {
	w: number;
	h: number;
	x0: number;
	y0: number;
	scale: number;
	sdf: Float32Array;
	zf: Float32Array;
	zb: Float32Array;
	zm: Float32Array;
	sil: Float32Array;
	pic: { w: number; h: number; data: Uint8ClampedArray };
	picScale: number;
	backAt: number;
	grow: HeadGrown;
};

// A point of the mass: where it is, which way it faces, where his picture's
// color is for the root of its hair (front, back), whether the root is on
// the back of his head, the root itself, which way his scalp faces there
// (forward: its z), and how much hair grows there (0 - 1).
export const MASS_POINT = 16;
export type HairMass = {
	// The finest first (as his head's meshes).
	lods: { points: Float32Array; idx: Uint16Array }[];
	ear: GrownEar;
	reach: number;
};

// How finely it is made: a cube's faces each a grid, pushed out round him
// (no poles, no seams) - so many cells across, the finest; each coarser
// every other one of the one before.
const GRID = 32;
const LODS = 3;
// (The middle of his skull it is made round, faces.js units down from the
// middle of his face.)
const MID_Y = -50;
const MID = { x: 200, y: 300 };
// (How far its edge comes in onto his skull, round, at most; how far under
// his skull it is where none grows - out of sight; how far off it where
// it all but lies on it, its hairs few and short - his hairline, down a
// fade: on it, its hairs out of his skin.)
const EDGE = { most: 32, least: 5, of: 0.65, sink: 2, lie: 0.5 };
// (Straight hair tapered down the back of his head: so much of it at
// most, from so far over the top of his ear to so far under it, from
// facing so much back - forward of his ear, none - to so much.)
const TAPER = { least: 0.4, from: 90, to: 30, back: [0.1, -0.45] } as const;
// (Most it stands off his skull, anywhere.)
const MOST = 220;

// (Little noise, smooth: 0 - 1, about a unit across.)
const hash = (x: number, y: number, z: number) => {
	let h = (x * 374761393 + y * 668265263 + z * 2147483647) | 0;
	h = Math.imul(h ^ (h >>> 13), 1274126177);
	return ((h ^ (h >>> 16)) >>> 0) / 4294967295;
};
const noise3 = (x: number, y: number, z: number) => {
	const xi = Math.floor(x);
	const yi = Math.floor(y);
	const zi = Math.floor(z);
	const f = (t: number) => t * t * (3 - 2 * t);
	const tx = f(x - xi);
	const ty = f(y - yi);
	const tz = f(z - zi);
	let s = 0;
	for (let c = 0; c < 8; c++) {
		const dx = c & 1;
		const dy = (c >> 1) & 1;
		const dz = (c >> 2) & 1;
		s +=
			hash(xi + dx, yi + dy, zi + dz) *
			(dx ? tx : 1 - tx) *
			(dy ? ty : 1 - ty) *
			(dz ? tz : 1 - tz);
	}
	return s;
};
// (Coiled hair in clumps of its coils, so big - so much in and out, at
// most: its outline not smooth.)
const CLUMPS = { size: 8, most: 0.8, of: 0.25 };

const sm = (a: number, b: number, x: number) => {
	const t = Math.max(0, Math.min(1, (x - a) / (b - a)));
	return t * t * (3 - 2 * t);
};

// HIS EAR, as his cut goes round it (see hairGrown.ts SIDE): from his
// head's finest ears (points `stride` numbers each - see headGeo.ts
// HEAD_POINT), the higher of the two.
export const earOf = (
	P: Float32Array | undefined,
	stride: number,
	over: number,
): GrownEar => {
	let top = Infinity;
	let front = Infinity;
	let back = -Infinity;
	if (P) {
		for (let o = 0; o + stride <= P.length; o += stride) {
			if (P[o + 10]! > -0.9) {
				continue;
			}
			const a = (Math.atan2(Math.abs(P[o]!), P[o + 2]!) * 180) / Math.PI;
			top = Math.min(top, P[o + 1]!);
			front = Math.min(front, a);
			back = Math.max(back, a);
		}
	}
	return Number.isFinite(top)
		? { top, front, back, over }
		: { top: -10, front: 88, back: 110, over };
};

// HOW FAR OUT HIS MESH IS each way from a point inside it: the furthest
// of its faces met (0, none) - its faces sorted by which way they lie from
// it (so many degrees down from straight up, round), each looked through
// only where it might be met.
const BIN = 5;
const skullHits = (
	head: { points: Float32Array; idx: Uint16Array },
	stride: number,
	C: readonly [number, number, number],
) => {
	const P = head.points;
	const NT = 180 / BIN;
	const NP = 360 / BIN;
	const bins: number[][] = Array.from({ length: NT * NP }, () => []);
	const angles = (x: number, y: number, z: number) => {
		const l = Math.hypot(x, y, z) || 1;
		const t = (Math.acos(Math.max(-1, Math.min(1, -y / l))) * 180) / Math.PI;
		const f = (Math.atan2(x, z) * 180) / Math.PI + 180;
		return [t, f] as const;
	};
	const { idx } = head;
	for (let tri = 0; tri + 2 < idx.length; tri += 3) {
		let t0 = 180;
		let t1 = 0;
		const fs: number[] = [];
		for (let k = 0; k < 3; k++) {
			const o = idx[tri + k]! * stride;
			const [t, f] = angles(P[o]! - C[0], P[o + 1]! - C[1], P[o + 2]! - C[2]);
			t0 = Math.min(t0, t);
			t1 = Math.max(t1, t);
			fs.push(f);
		}
		let f0 = Math.min(...fs);
		let f1 = Math.max(...fs);
		if (f1 - f0 > 180) {
			// (Across the back of him, where round comes round again.)
			const w = fs.map((f) => (f < 180 ? f + 360 : f));
			f0 = Math.min(...w);
			f1 = Math.max(...w);
		}
		const all = t0 < BIN * 2 || t1 > 180 - BIN * 2;
		const ta = Math.max(0, Math.floor(t0 / BIN) - 1);
		const tb = Math.min(NT - 1, Math.floor(t1 / BIN) + 1);
		const fa = all ? 0 : Math.floor(f0 / BIN) - 1;
		const fb = all ? NP - 1 : Math.floor(f1 / BIN) + 1;
		for (let ti = ta; ti <= tb; ti++) {
			for (let fi = fa; fi <= fb; fi++) {
				bins[ti * NP + (((fi % NP) + NP) % NP)]!.push(tri);
			}
		}
	}
	return (dx: number, dy: number, dz: number) => {
		const [t, f] = angles(dx, dy, dz);
		const b =
			bins[
				Math.min(NT - 1, Math.floor(t / BIN)) * NP + (Math.floor(f / BIN) % NP)
			]!;
		let far = 0;
		for (const tri of b) {
			const a = idx[tri]! * stride;
			const bb = idx[tri + 1]! * stride;
			const c = idx[tri + 2]! * stride;
			const e1x = P[bb]! - P[a]!;
			const e1y = P[bb + 1]! - P[a + 1]!;
			const e1z = P[bb + 2]! - P[a + 2]!;
			const e2x = P[c]! - P[a]!;
			const e2y = P[c + 1]! - P[a + 1]!;
			const e2z = P[c + 2]! - P[a + 2]!;
			const px = dy * e2z - dz * e2y;
			const py = dz * e2x - dx * e2z;
			const pz = dx * e2y - dy * e2x;
			const det = e1x * px + e1y * py + e1z * pz;
			if (Math.abs(det) < 1e-9) {
				continue;
			}
			const inv = 1 / det;
			const sx = C[0] - P[a]!;
			const sy = C[1] - P[a + 1]!;
			const sz = C[2] - P[a + 2]!;
			const u = (sx * px + sy * py + sz * pz) * inv;
			if (u < -1e-6 || u > 1 + 1e-6) {
				continue;
			}
			const qx = sy * e1z - sz * e1y;
			const qy = sz * e1x - sx * e1z;
			const qz = sx * e1y - sy * e1x;
			const v = (dx * qx + dy * qy + dz * qz) * inv;
			if (v < -1e-6 || u + v > 1 + 1e-6) {
				continue;
			}
			const d = (e2x * qx + e2y * qy + e2z * qz) * inv;
			if (d > far) {
				far = d;
			}
		}
		return far;
	};
};

// HIS KNOT, A BALL OF HAIR (a bun, his locs tied up) on top of his head:
// from the top of it as drawn (not the wisps over it: none so narrow, of
// the widest of it), down so far into his hair - his hair under it round
// his skull as long as it is, so much more (not drawn up to it, a cone) -
// as wide as drawn over where it is tied (his hair narrowest up over his
// skull, so much wider over it), no narrower than it is high nor so much
// wider, nor narrower than so much of his skull (a bun drawn small), as
// high as so much of how wide; round, lumpy as big as his locks are (a
// bun smooth). None so small drawn. So many rings of it, so many points round each, finest to
// coarsest.
const KNOT = {
	under: 1.5,
	into: 12,
	tied: 1.15,
	least: 6,
	wisp: 0.3,
	wide: 1.4,
	size: 0.17,
	high: 0.85,
	lumps: { big: 2, most: 0.14, least: 0.03, round: 7 },
	rings: [16, 9, 5],
	round: [22, 13, 8],
} as const;
type Knot = {
	top: number;
	x: number;
	y: number;
	rx: number;
	ry: number;
};
const knotOf = (
	sideL: Float32Array,
	sideR: Float32Array,
	y0: number,
	top: number,
	len: number,
	wide: number,
): Knot | undefined => {
	const wAt = (i: number) =>
		i >= 0 && i < sideL.length ? Math.max(0, (sideL[i]! + sideR[i]!) / 2) : 0;
	const base = Math.round(top - len * KNOT.under - y0);
	let neck = base;
	let least = Infinity;
	for (let i = Math.round(top - y0); i >= 0; i--) {
		const w = wAt(i);
		if (w <= 0) {
			break;
		}
		if (w < least) {
			least = w;
			neck = i;
		} else if (w > least * KNOT.tied + 2) {
			break;
		}
	}
	neck = Math.min(neck, base);
	let most = 0;
	let first = neck;
	for (let i = neck; i >= 0 && wAt(i) > 0; i--) {
		most = Math.max(most, wAt(i));
		first = i;
	}
	while (first < neck && wAt(first) < most * KNOT.wisp) {
		first++;
	}
	if (most < KNOT.least || neck - first < KNOT.least) {
		return;
	}
	let x = 0;
	for (let i = first; i <= neck; i++) {
		x += (sideR[i]! - sideL[i]!) / 2;
	}
	const bottom = base + KNOT.into;
	const rx = Math.max(
		wide * KNOT.size,
		(bottom - first) / 2,
		Math.min(most, ((bottom - first) / 2) * KNOT.wide),
	);
	const ry = Math.max((bottom - first) / 2, rx * KNOT.high);
	return {
		top: y0 + bottom - ry * 2,
		x: x / (neck - first + 1),
		y: y0 + bottom - ry,
		rx,
		ry,
	};
};
const knotMesh = (
	knot: Knot,
	lod: number,
	zc: number,
	clump: number,
	F: MassSource,
) => {
	const NR = KNOT.rings[lod]!;
	const NS = KNOT.round[lod]!;
	const lumpy = clump >= KNOT.lumps.big ? KNOT.lumps.most : KNOT.lumps.least;
	const pos: number[] = [knot.x, knot.top, zc];
	for (let j = 1; j <= NR; j++) {
		// (From its top round it, down past the middle of it into his hair.)
		const t = (j / NR) * 0.94;
		const up = Math.cos(t * Math.PI);
		const ring = Math.sin(t * Math.PI);
		for (let i = 0; i < NS; i++) {
			const a = (i / NS) * Math.PI * 2;
			const c = Math.cos(a) * ring;
			const sn = Math.sin(a) * ring;
			const k = KNOT.lumps.round;
			const r =
				1 +
				lumpy *
					(noise3(c * k + 3, up * k + 5, sn * k + 3) * 2 - 1) *
					Math.min(1, t * 6);
			pos.push(
				knot.x + knot.rx * c * r,
				knot.y - knot.ry * up * r,
				zc + knot.rx * sn * r,
			);
		}
	}
	const at = (j: number, i: number) =>
		j === 0 ? 0 : 1 + (j - 1) * NS + (i % NS);
	const idx: number[] = [];
	const tri = (a: number, b: number, c: number) => {
		// (Facing out of it.)
		const ux = pos[b * 3]! - pos[a * 3]!;
		const uy = pos[b * 3 + 1]! - pos[a * 3 + 1]!;
		const uz = pos[b * 3 + 2]! - pos[a * 3 + 2]!;
		const vx = pos[c * 3]! - pos[a * 3]!;
		const vy = pos[c * 3 + 1]! - pos[a * 3 + 1]!;
		const vz = pos[c * 3 + 2]! - pos[a * 3 + 2]!;
		const ox = pos[a * 3]! - knot.x;
		const oy = pos[a * 3 + 1]! - knot.y;
		const oz = pos[a * 3 + 2]! - zc;
		const out =
			(uy * vz - uz * vy) * ox +
			(uz * vx - ux * vz) * oy +
			(ux * vy - uy * vx) * oz;
		if (out >= 0) {
			idx.push(a, b, c);
		} else {
			idx.push(a, c, b);
		}
	};
	for (let i = 0; i < NS; i++) {
		tri(0, at(1, i), at(1, i + 1));
	}
	for (let j = 1; j < NR; j++) {
		for (let i = 0; i < NS; i++) {
			tri(at(j, i), at(j + 1, i), at(j + 1, i + 1));
			tri(at(j, i), at(j + 1, i + 1), at(j, i + 1));
		}
	}
	const nv = pos.length / 3;
	const nor = new Float32Array(nv * 3);
	for (let q = 0; q < idx.length; q += 3) {
		const [a, b, c] = [idx[q]!, idx[q + 1]!, idx[q + 2]!];
		const ux = pos[b * 3]! - pos[a * 3]!;
		const uy = pos[b * 3 + 1]! - pos[a * 3 + 1]!;
		const uz = pos[b * 3 + 2]! - pos[a * 3 + 2]!;
		const vx = pos[c * 3]! - pos[a * 3]!;
		const vy = pos[c * 3 + 1]! - pos[a * 3 + 1]!;
		const vz = pos[c * 3 + 2]! - pos[a * 3 + 2]!;
		for (const p of [a, b, c]) {
			nor[p * 3]! += uy * vz - uz * vy;
			nor[p * 3 + 1]! += uz * vx - ux * vz;
			nor[p * 3 + 2]! += ux * vy - uy * vx;
		}
	}
	const points = new Float32Array(nv * MASS_POINT);
	const { w: pw, h: ph } = F.pic;
	for (let p = 0; p < nv; p++) {
		const o = p * MASS_POINT;
		const x = pos[p * 3]!;
		const y = pos[p * 3 + 1]!;
		const l = Math.hypot(nor[p * 3]!, nor[p * 3 + 1]!, nor[p * 3 + 2]!) || 1;
		points.set([x, y, pos[p * 3 + 2]!], o);
		points.set(
			[nor[p * 3]! / l, nor[p * 3 + 1]! / l, nor[p * 3 + 2]! / l],
			o + 3,
		);
		// (As much hair all over it as his drawing has there: all of it.)
		const X = Math.max(knot.x - 4, Math.min(knot.x + 4, x)) + MID.x;
		const Y = y + MID.y;
		points.set(
			[
				((X - F.x0) * F.picScale) / pw,
				((Y - F.y0) * F.picScale) / ph,
				(F.backAt + (X - F.x0) * F.scale) / pw,
				((Y - F.y0) * F.scale) / ph,
			],
			o + 6,
		);
		points.set([x, y, pos[p * 3 + 2]!], o + 11);
		points[o + 14] = 1;
		points[o + 15] = 1;
	}
	return { points, idx };
};

// The cube's faces: out, across, down.
export const FACES = [
	[
		[1, 0, 0],
		[0, 0, -1],
		[0, 1, 0],
	],
	[
		[-1, 0, 0],
		[0, 0, 1],
		[0, 1, 0],
	],
	[
		[0, -1, 0],
		[1, 0, 0],
		[0, 0, 1],
	],
	[
		[0, 1, 0],
		[1, 0, 0],
		[0, 0, -1],
	],
	[
		[0, 0, 1],
		[1, 0, 0],
		[0, 1, 0],
	],
	[
		[0, 0, -1],
		[-1, 0, 0],
		[0, 1, 0],
	],
] as const;

// THE POINTS OF ANY SCALP: each way out from the middle of a skull, once -
// the same for every head, so worked out for the first of them only. (Its
// grid copied for each: a head is handed from thread to thread, all of it.)
const pointsOf = () => {
	const N = GRID;
	const key = new Map<string, number>();
	const dirs: number[] = [];
	const grid = FACES.map(() => new Int32Array((N + 1) * (N + 1)));
	FACES.forEach(([o, u, v], f) => {
		for (let j = 0; j <= N; j++) {
			for (let i = 0; i <= N; i++) {
				const a = Math.tan(((i / N) * 2 - 1) * (Math.PI / 4));
				const b = Math.tan(((j / N) * 2 - 1) * (Math.PI / 4));
				let dx = o[0] + u[0] * a + v[0] * b;
				let dy = o[1] + u[1] * a + v[1] * b;
				let dz = o[2] + u[2] * a + v[2] * b;
				const l = Math.hypot(dx, dy, dz);
				dx /= l;
				dy /= l;
				dz /= l;
				const k = `${Math.round(dx * 1e5)},${Math.round(dy * 1e5)},${Math.round(dz * 1e5)}`;
				let id = key.get(k);
				if (id === undefined) {
					id = dirs.length / 3;
					key.set(k, id);
					dirs.push(dx, dy, dz);
				}
				grid[f]![j * (N + 1) + i] = id;
			}
		}
	});
	const nv = dirs.length / 3;
	// (The cells of the finest, each a pair of faces - for its neighbors and
	// which way his scalp faces.)
	const quads = (step: number) => {
		const out: number[] = [];
		for (let f = 0; f < 6; f++) {
			const G = grid[f]!;
			for (let j = 0; j < N; j += step) {
				for (let i = 0; i < N; i += step) {
					out.push(
						G[j * (N + 1) + i]!,
						G[j * (N + 1) + i + step]!,
						G[(j + step) * (N + 1) + i + step]!,
						G[(j + step) * (N + 1) + i]!,
					);
				}
			}
		}
		return out;
	};
	const Q0 = quads(1);
	const near: Set<number>[] = Array.from({ length: nv }, () => new Set());
	for (let q = 0; q < Q0.length; q += 4) {
		for (let k = 0; k < 4; k++) {
			const a = Q0[q + k]!;
			near[a]!.add(Q0[q + ((k + 1) % 4)]!);
			near[a]!.add(Q0[q + ((k + 3) % 4)]!);
		}
	}
	return { dirs, grid, nv, quads, Q0, near };
};
let ways: ReturnType<typeof pointsOf> | undefined;
const scalpWays = () => {
	ways ??= pointsOf();
	return ways;
};

// HIS SCALP, each way out from the middle of his skull (a cube's faces
// each a grid, pushed out round him): how far out his skull is that way,
// the root there, which way it faces, where on his picture, and how much
// hair grows there - what his hair, a mass of it or its cards (see
// hairCards.ts), is grown from.
export const scalpOf = (
	F: MassSource,
	// His head's finest mesh (points `stride` numbers each - see headGeo.ts
	// HEAD_POINT): his skull as it is drawn, which his hair grows out of.
	head: { points: Float32Array; idx: Uint16Array },
	ears: Float32Array | undefined,
	stride: number,
) => {
	const g = F.grow;
	const cut: HairCut | undefined = CUTS[g.id];
	if (!cut) {
		return;
	}
	const ear = earOf(ears, stride, cut.over ?? 0);
	const { w, h, scale } = F;
	// A number of the field at a point of him (bilinear), and his head's
	// outline as drawn there.
	const bil = (f: Float32Array, X: number, Y: number, out: number) => {
		const fx = (X - F.x0) * scale - 0.5;
		const fy = (Y - F.y0) * scale - 0.5;
		if (fx < 0 || fy < 0 || fx > w - 1 || fy > h - 1) {
			return out;
		}
		const x0 = Math.floor(fx);
		const y0 = Math.floor(fy);
		const x1 = Math.min(w - 1, x0 + 1);
		const y1 = Math.min(h - 1, y0 + 1);
		const tx = fx - x0;
		const ty = fy - y0;
		return (
			(f[y0 * w + x0]! * (1 - tx) + f[y0 * w + x1]! * tx) * (1 - ty) +
			(f[y1 * w + x0]! * (1 - tx) + f[y1 * w + x1]! * tx) * ty
		);
	};
	const skullIn = (x: number, y: number, z: number) => {
		const X = x + MID.x;
		const Y = y + MID.y;
		if (bil(F.sdf, X, Y, -1) <= 0) {
			return false;
		}
		return z <= bil(F.zf, X, Y, 0) && z >= bil(F.zb, X, Y, 0);
	};
	const silAt = (x: number, y: number) => bil(F.sil, x + MID.x, y + MID.y, -50);
	const headAt = (x: number, y: number) => bil(F.sdf, x + MID.x, y + MID.y, -1);

	// HIS SKULL ROW BY ROW (every unit down): how far forward and back, the
	// middle of it; and how much wider than deep it is where widest.
	const top = (() => {
		for (let y = -300; y < 300; y++) {
			for (let x = -150; x <= 150; x += 2) {
				if (bil(F.sdf, x + MID.x, y + MID.y, -1) > 0) {
					return y;
				}
			}
		}
		return -200;
	})();
	const ROWS = 420;
	const zHi = new Float32Array(ROWS);
	const zLo = new Float32Array(ROWS);
	const halfW = new Float32Array(ROWS);
	let wide = 0;
	let deepThere = 1;
	for (let r = 0; r < ROWS; r++) {
		const y = top + r;
		let hi = -Infinity;
		let lo = Infinity;
		let xl = Infinity;
		let xr = -Infinity;
		for (let x = -200; x <= 200; x += 4) {
			const X = x + MID.x;
			const Y = y + MID.y;
			if (bil(F.sdf, X, Y, -1) > 0) {
				hi = Math.max(hi, bil(F.zf, X, Y, 0));
				lo = Math.min(lo, bil(F.zb, X, Y, 0));
				xl = Math.min(xl, x);
				xr = Math.max(xr, x);
			}
		}
		if (!Number.isFinite(hi)) {
			zHi[r] = r > 0 ? zHi[r - 1]! : 0;
			zLo[r] = r > 0 ? zLo[r - 1]! : 0;
			continue;
		}
		zHi[r] = hi;
		zLo[r] = lo;
		halfW[r] = (xr - xl) / 2;
		// (Only his skull, over his ears: not his jaw.)
		if (y < 40 && xr - xl > wide) {
			wide = xr - xl;
			deepThere = hi - lo;
		}
	}
	// (Rows over the top of his skull as one a little below it.)
	const REF = 28;
	const row = (y: number) =>
		Math.max(REF, Math.min(ROWS - 1, Math.round(y - top)));
	const zMid = (y: number) => {
		const r = row(y);
		return (zHi[r]! + zLo[r]!) / 2;
	};
	const kWD = wide > 0 && deepThere > 0 ? wide / deepThere : 0.85;
	const C = [0, MID_Y, zMid(MID_Y)] as const;

	// (Every way out from the middle of it, and who is beside whom.)
	const N = GRID;
	const { dirs, nv, quads, Q0, near } = scalpWays();
	const grid = scalpWays().grid.map((g) => g.slice());

	// HIS SKULL, each way: how far out (from its middle), and the point -
	// his skull as his mesh has it, as it is drawn (the field's own,
	// between its points, is not quite it, and his hair would sink into
	// it or stand off it there); the field's, past his mesh.
	const hit = skullHits(head, stride, C);
	const rs = new Float32Array(nv);
	const root = new Float32Array(nv * 3);
	for (let p = 0; p < nv; p++) {
		const dx = dirs[p * 3]!;
		const dy = dirs[p * 3 + 1]!;
		const dz = dirs[p * 3 + 2]!;
		let a = hit(dx, dy, dz);
		if (a <= 0) {
			let r = 0;
			while (r < 400 && skullIn(C[0] + dx * r, C[1] + dy * r, C[2] + dz * r)) {
				r += 3;
			}
			a = Math.max(0, r - 3);
			let b = r;
			for (let k = 0; k < 8; k++) {
				const m = (a + b) / 2;
				if (skullIn(C[0] + dx * m, C[1] + dy * m, C[2] + dz * m)) {
					a = m;
				} else {
					b = m;
				}
			}
		}
		rs[p] = a;
		root[p * 3] = C[0] + dx * a;
		root[p * 3 + 1] = C[1] + dy * a;
		root[p * 3 + 2] = C[2] + dz * a;
	}
	// (Which way it faces: as the faces round it do.)
	const normalsOf = (P: Float32Array) => {
		const nor = new Float32Array(nv * 3);
		for (let q = 0; q < Q0.length; q += 4) {
			for (const [a, b, c] of [
				[Q0[q]!, Q0[q + 1]!, Q0[q + 2]!],
				[Q0[q]!, Q0[q + 2]!, Q0[q + 3]!],
			] as const) {
				const ux = P[b * 3]! - P[a * 3]!;
				const uy = P[b * 3 + 1]! - P[a * 3 + 1]!;
				const uz = P[b * 3 + 2]! - P[a * 3 + 2]!;
				const vx = P[c * 3]! - P[a * 3]!;
				const vy = P[c * 3 + 1]! - P[a * 3 + 1]!;
				const vz = P[c * 3 + 2]! - P[a * 3 + 2]!;
				const nx = uy * vz - uz * vy;
				const ny = uz * vx - ux * vz;
				const nz = ux * vy - uy * vx;
				for (const p of [a, b, c]) {
					nor[p * 3]! += nx;
					nor[p * 3 + 1]! += ny;
					nor[p * 3 + 2]! += nz;
				}
			}
		}
		for (let p = 0; p < nv; p++) {
			let nx = nor[p * 3]!;
			let ny = nor[p * 3 + 1]!;
			let nz = nor[p * 3 + 2]!;
			// (Out of him, whatever the cube's faces' turn.)
			if (
				nx * dirs[p * 3]! + ny * dirs[p * 3 + 1]! + nz * dirs[p * 3 + 2]! <
				0
			) {
				nx = -nx;
				ny = -ny;
				nz = -nz;
			}
			const l = Math.hypot(nx, ny, nz) || 1;
			nor[p * 3] = nx / l;
			nor[p * 3 + 1] = ny / l;
			nor[p * 3 + 2] = nz / l;
		}
		return nor;
	};
	const rootN = normalsOf(root);

	// HOW MUCH HAIR AT EACH ROOT (as gpu/hairGrown.ts grownAt has it): his
	// drawing where his scalp faces ahead, round the sides and back of him
	// the cut (grownSide); where on his picture.
	const { data } = F.pic;
	const pw = F.pic.w;
	const ph = F.pic.h;
	const picAt = (u: number, v: number, c: number) => {
		const x = Math.max(0, Math.min(pw - 1, Math.floor(u * pw)));
		const y = Math.max(0, Math.min(ph - 1, Math.floor(v * ph)));
		return data[(y * pw + x) * 4 + c]!;
	};
	// (How much grows there as drawn - see hairGrown.ts picGrown.)
	const drawnAt = (u: number, v: number) => picGrown(picAt(u, v, 3));
	const uv = new Float32Array(nv * 4);
	const back = new Uint8Array(nv);
	const dens = new Float32Array(nv);
	for (let p = 0; p < nv; p++) {
		const x = root[p * 3]!;
		const y = root[p * 3 + 1]!;
		const z = root[p * 3 + 2]!;
		const X = x + MID.x;
		const Y = y + MID.y;
		uv[p * 4] = ((X - F.x0) * F.picScale) / pw;
		uv[p * 4 + 1] = ((Y - F.y0) * F.picScale) / ph;
		uv[p * 4 + 2] = (F.backAt + (X - F.x0) * scale) / pw;
		uv[p * 4 + 3] = ((Y - F.y0) * scale) / ph;
		back[p] = z < bil(F.zm, X, Y, 0) ? 1 : 0;
		const face = rootN[p * 3 + 2]!;
		// (None through a band round his head: under it, on round the sides and
		// the back of him as in front.)
		const cloth =
			picAt(uv[p * 4 + 2]!, uv[p * 4 + 3]! + (back[p] ? 0 : 0.5), 3) <
			PIC_GROWN.cloth;
		const side = cloth ? 0 : grownSide(x, y, z, g, ear);
		dens[p] =
			!back[p] && !g.thin && face > FACE_FRONT[0]
				? grownFront(drawnAt(uv[p * 4]!, uv[p * 4 + 1]!), side, face, g.crown)
				: side;
	}

	return {
		ROWS,
		g,
		cut,
		ear,
		bil,
		skullIn,
		silAt,
		headAt,
		top,
		zHi,
		zLo,
		halfW,
		wide,
		REF,
		row,
		zMid,
		kWD,
		C,
		N,
		dirs,
		grid,
		nv,
		quads,
		Q0,
		near,
		rs,
		root,
		normalsOf,
		rootN,
		uv,
		back,
		dens,
		scale,
	};
};
export type Scalp = NonNullable<ReturnType<typeof scalpOf>>;

export const massBuild = (
	F: MassSource,
	// His head's finest mesh (points `stride` numbers each - see headGeo.ts
	// HEAD_POINT): his skull as it is drawn, which his hair grows out of.
	head: { points: Float32Array; idx: Uint16Array },
	ears: Float32Array | undefined,
	stride: number,
): HairMass | undefined => {
	const s = scalpOf(F, head, ears, stride);
	if (!s) {
		return;
	}
	const {
		ROWS,
		g,
		cut,
		ear,
		silAt,
		top,
		zHi,
		zLo,
		halfW,
		wide,
		REF,
		row,
		zMid,
		kWD,
		C,
		dirs,
		nv,
		quads,
		near,
		rs,
		root,
		normalsOf,
		rootN,
		uv,
		back,
		dens,
	} = s;
	// THE CUT'S OUTER SHAPE (see CutShape), row by row down him: as wide as
	// his hair is drawn either side of his middle there (the ragged edge
	// of it smoothed away - his hairs, not its shape, ragged), as deep as
	// his skull and the least of it, or as deep as wide (round); round each
	// row (an ellipse) or, a box or a ridge over the top of his skull,
	// square at its corners. How far inside it a point is (under 0,
	// outside it).
	const shape = cut.shape;
	const len = cut.len;
	const SY0 = top - 260;
	const SN = 720;
	const sideL = new Float32Array(SN);
	const sideR = new Float32Array(SN);
	for (let i = 0; i < SN; i++) {
		const y = SY0 + i;
		// (In from either side - by as far as the outline is, at least.)
		for (let x = -260; x < 0;) {
			const d = silAt(x, y);
			if (d > 0) {
				sideL[i] = -x;
				break;
			}
			x += Math.max(1, -d * 0.9);
		}
		for (let x = 260; x > 0;) {
			const d = silAt(x, y);
			if (d > 0) {
				sideR[i] = x;
				break;
			}
			x -= Math.max(1, -d * 0.9);
		}
	}
	const SMOOTH = shape === "round" ? 12 : 3;
	for (const side of [sideL, sideR]) {
		const was = side.slice();
		for (let i = 0; i < SN; i++) {
			if (was[i]! <= 0) {
				continue;
			}
			let s = 0;
			let k = 0;
			for (let j = -SMOOTH; j <= SMOOTH; j++) {
				const v = was[i + j];
				if (v !== undefined && v > 0) {
					const wt = SMOOTH + 1 - Math.abs(j);
					s += v * wt;
					k += wt;
				}
			}
			side[i] = s / k;
		}
	}
	const shapeIn = (x: number, y: number, z: number) => {
		const i = Math.round(y - SY0);
		if (i < 0 || i >= SN) {
			return -1;
		}
		const a = sideL[i]! + (sideR[i]! - sideL[i]!) * sm(-20, 20, x);
		if (a <= 1) {
			return -1;
		}
		// (His skull's own rows, none over the top of it.)
		const rr = Math.round(y - top);
		const on = rr >= 0 && rr < ROWS;
		const halfD = on ? (zHi[rr]! - zLo[rr]!) / 2 : 0;
		if (shape === "round") {
			const zr = Math.max(REF, Math.min(ROWS - 1, rr));
			const zc = (zHi[zr]! + zLo[zr]!) / 2;
			const b = Math.max(halfD + len, a / kWD);
			const u = Math.abs(x) / a;
			const v = Math.abs(z - zc) / b;
			return (1 - Math.hypot(u, v)) * Math.min(a, b);
		}
		if (shape === "drawn") {
			const hw = on ? halfW[rr]! : 0;
			const zr = Math.max(4, Math.min(ROWS - 1, rr));
			const zc = (zHi[zr]! + zLo[zr]!) / 2;
			const b = halfD + Math.max(len, a - hw);
			const u = Math.abs(x) / a;
			const v = Math.abs(z - zc) / b;
			return (1 - Math.hypot(u, v)) * Math.min(a, b);
		}
		const r = row(y);
		let zc = (zHi[r]! + zLo[r]!) / 2;
		let b = (zHi[r]! - zLo[r]!) / 2 + len;
		// (Square over the top of his skull, round down it.)
		const p = 2 + 3 * sm(top + REF + 25, top + REF - 15, y);
		{
			if (shape === "ridge") {
				// (A ridge: narrower front to back the higher it stands, its
				// front where his hairline is.)
				const t = Math.max(0, Math.min(1, (top + REF - y) / 110));
				zc += b * 0.42 * t;
				b *= 1 - 0.42 * t;
			}
		}
		const u = Math.abs(x) / a;
		const v = Math.abs(z - zc) / b;
		const e = (u ** p + v ** p) ** (1 / p);
		return (1 - e) * Math.min(a, b);
	};
	// HIS KNOT (see HairCut `knot`): what of his drawing's outline stands
	// up off the hair over the top of his skull - its own ball of hair, not
	// his hair's mass drawn up to a point (each way out from the middle of
	// his skull, it would come to one); the rest of it pulled tight to his
	// head, as long as it is all over.
	const knot = cut.knot ? knotOf(sideL, sideR, SY0, top, len, wide) : undefined;
	const envIn = shapeIn;

	// HOW FAR IN FROM HIS HAIR'S EDGE each root is (straight across, to the
	// nearest root with none, or little, growing).
	const HAIRY = 0.5;
	const rim: number[] = [];
	for (let p = 0; p < nv; p++) {
		if (dens[p]! < HAIRY) {
			for (const q of near[p]!) {
				if (dens[q]! >= HAIRY) {
					rim.push(p);
					break;
				}
			}
		}
	}
	const inBy = new Float32Array(nv);
	for (let p = 0; p < nv; p++) {
		if (dens[p]! < HAIRY) {
			continue;
		}
		let best = Infinity;
		const x = root[p * 3]!;
		const y = root[p * 3 + 1]!;
		const z = root[p * 3 + 2]!;
		for (const q of rim) {
			const d =
				(root[q * 3]! - x) ** 2 +
				(root[q * 3 + 1]! - y) ** 2 +
				(root[q * 3 + 2]! - z) ** 2;
			if (d < best) {
				best = d;
			}
		}
		inBy[p] = Math.sqrt(best);
	}

	// HOW LONG IT IS AT EACH ROOT: as far as its shape is off his skull
	// there (or its length), coming down round at its edge onto his skull,
	// shorter down a fade.
	const fuzz = fuzzOf(cut);
	const taper =
		g.coil < 0.5 && (!shape || shape === "drawn") && !knot && !cut.hang;
	const thick = new Float32Array(nv);
	const clumped = new Float32Array(nv);
	for (let p = 0; p < nv; p++) {
		const d = dens[p]!;
		if (d <= 0.01) {
			continue;
		}
		const dx = dirs[p * 3]!;
		const dy = dirs[p * 3 + 1]!;
		const dz = dirs[p * 3 + 2]!;
		let T = len;
		if (shape && !knot) {
			// (Out along the way from the middle of his skull to where its
			// shape ends.)
			const at = (t: number) =>
				envIn(
					C[0] + dx * (rs[p]! + t),
					C[1] + dy * (rs[p]! + t),
					C[2] + dz * (rs[p]! + t),
				);
			let t = 0;
			if (at(0) > 0) {
				while (t < MOST && at(t + 4) > 0) {
					t += 4;
				}
				let a = t;
				let b = t + 4;
				for (let k = 0; k < 7; k++) {
					const m = (a + b) / 2;
					if (at(m) > 0) {
						a = m;
					} else {
						b = m;
					}
				}
				t = a;
			}
			T = Math.max(len, t);
		}
		// (Straight hair cut shorter down the back of his head toward his
		// nape - tapered, not a helmet.)
		if (taper) {
			T *=
				1 -
				(1 - TAPER.least) *
					sm(ear.top - TAPER.from, ear.top + TAPER.to, root[p * 3 + 1]!) *
					sm(TAPER.back[0], TAPER.back[1], dz);
		}
		const R = Math.max(EDGE.least, Math.min(EDGE.most, T * EDGE.of));
		const e = Math.min(1, inBy[p]! / R);
		const edge = Math.sqrt(Math.max(0, 1 - (1 - e) * (1 - e)));
		const less = Math.min(edge, sm(0.05, 0.9, d));
		thick[p] = T * less;
		// (In clumps - its coils, or locks of it lying the way it is combed:
		// so much in and out of its shape, its outline not smooth - over
		// its shape smoothed.)
		if (T > fuzz) {
			const k = CLUMPS.size * cut.clump;
			let x = root[p * 3]!;
			let y = root[p * 3 + 1]!;
			let z = root[p * 3 + 2]!;
			if (g.coil < 0.5) {
				// (Locks: longer the way it is combed - out from its whorl.)
				const wx = x - cut.whorl[0];
				const wy = y - cut.whorl[1];
				const wz = z - cut.whorl[2];
				const wl = Math.hypot(wx, wy, wz) || 1;
				const along = (wx * x + wy * y + wz * z) / wl;
				x -= (wx / wl) * along * 0.6;
				y -= (wy / wl) * along * 0.6;
				z -= (wz / wl) * along * 0.6;
			}
			x /= k;
			y /= k;
			z /= k;
			const bump =
				noise3(x, y, z) * 0.65 +
				noise3(x * 2.1 + 7, y * 2.1, z * 2.1) * 0.35 -
				0.5;
			clumped[p] =
				bump * Math.min(CLUMPS.most * cut.clump * fuzz, T * CLUMPS.of) * less;
		}
	}
	// (Smooth along his head: no steps of his drawing's pixels in it.)
	for (let pass = 0; pass < 3; pass++) {
		const was = thick.slice();
		for (let p = 0; p < nv; p++) {
			if (was[p]! <= 0) {
				continue;
			}
			let s = was[p]! * 2;
			let k = 2;
			for (const q of near[p]!) {
				s += was[q]!;
				k++;
			}
			thick[p] = s / k;
		}
	}
	for (let p = 0; p < nv; p++) {
		thick[p] = Math.max(0, thick[p]! + clumped[p]!);
	}

	// THE MASS: each root out so far, less its hairs' fuzz over it - under
	// his skull, out of sight, where none grows.
	const pos = new Float32Array(nv * 3);
	let reach = 0;
	for (let p = 0; p < nv; p++) {
		const m = thick[p]! - fuzz;
		const r = rs[p]! + Math.max(m, dens[p]! > 0.01 ? EDGE.lie : -EDGE.sink);
		for (let c = 0; c < 3; c++) {
			pos[p * 3 + c] = C[c]! + dirs[p * 3 + c]! * r;
		}
		if (dens[p]! > 0.01) {
			reach = Math.max(
				reach,
				Math.hypot(pos[p * 3]!, pos[p * 3 + 1]!, pos[p * 3 + 2]!) + fuzz,
			);
		}
	}
	const nor = normalsOf(pos);
	// (Where any of it is seen: its mass out of his skull, or its hairs out
	// of the mass - as long as gpu/hairGrown.ts has them - past his skull.)
	const shown = new Uint8Array(nv);
	for (let p = 0; p < nv; p++) {
		shown[p] = dens[p]! > 0.01 ? 1 : 0;
	}

	// Its meshes, finest to coarsest: each cell with hair at a corner of it.
	const lods: HairMass["lods"] = [];
	for (let l = 0; l < LODS; l++) {
		const Q = quads(1 << l);
		const remap = new Int32Array(nv).fill(-1);
		const used: number[] = [];
		const idx: number[] = [];
		const id = (p: number) => {
			if (remap[p]! < 0) {
				remap[p] = used.length;
				used.push(p);
			}
			return remap[p]!;
		};
		for (let q = 0; q < Q.length; q += 4) {
			const a = Q[q]!;
			const b = Q[q + 1]!;
			const c = Q[q + 2]!;
			const d = Q[q + 3]!;
			if (!shown[a] && !shown[b] && !shown[c] && !shown[d]) {
				continue;
			}
			// (Facing out of him - the cube's faces turned either way.)
			const ux = dirs[b * 3]! - dirs[a * 3]!;
			const uy = dirs[b * 3 + 1]! - dirs[a * 3 + 1]!;
			const uz = dirs[b * 3 + 2]! - dirs[a * 3 + 2]!;
			const vx = dirs[c * 3]! - dirs[a * 3]!;
			const vy = dirs[c * 3 + 1]! - dirs[a * 3 + 1]!;
			const vz = dirs[c * 3 + 2]! - dirs[a * 3 + 2]!;
			const outward =
				(uy * vz - uz * vy) * dirs[a * 3]! +
					(uz * vx - ux * vz) * dirs[a * 3 + 1]! +
					(ux * vy - uy * vx) * dirs[a * 3 + 2]! >
				0;
			const [A, B, Cc, D] = [id(a), id(b), id(c), id(d)];
			if (outward) {
				idx.push(A, B, Cc, A, Cc, D);
			} else {
				idx.push(A, Cc, B, A, D, Cc);
			}
		}
		const points = new Float32Array(used.length * MASS_POINT);
		used.forEach((p, k) => {
			const o = k * MASS_POINT;
			points.set(pos.subarray(p * 3, p * 3 + 3), o);
			points.set(nor.subarray(p * 3, p * 3 + 3), o + 3);
			points.set(uv.subarray(p * 4, p * 4 + 4), o + 6);
			points[o + 10] = back[p]! ? 1.5 : 0;
			points.set(root.subarray(p * 3, p * 3 + 3), o + 11);
			points[o + 14] = rootN[p * 3 + 2]!;
			points[o + 15] = dens[p]!;
		});
		if (knot) {
			const more = knotMesh(knot, l, zMid(top + REF), cut.clump, F);
			const all = new Float32Array(points.length + more.points.length);
			all.set(points);
			all.set(more.points, points.length);
			for (const i of more.idx) {
				idx.push(i + used.length);
			}
			lods.push({ points: all, idx: new Uint16Array(idx) });
			continue;
		}
		lods.push({ points, idx: new Uint16Array(idx) });
	}
	return { lods, ear, reach };
};
