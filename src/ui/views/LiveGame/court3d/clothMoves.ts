// HIS JERSEY AND SHORTS AS CLOTH THAT MOVES. As baked (garments.py) each
// point of them goes with the bones it is held by, as his skin does: a
// thigh going up took his shorts up as a stiff tube round it. Here is how
// far off that each point is, really: the two of them hung on him as cloth,
// with its weight, through real plays, and what it did learned
// (tools/court3d-body/cloth: hang.py, fit.py -> clothMoves.data.ts).
//
// Kept small, for a phone: so many ways the cloth goes (`ways`: for each,
// how far every point of it goes and how its normal turns) - what is on the
// card, once, for all of them - and, for each man each frame, how much of
// each he is in (`clothOn`: a few thousand multiplies), worked out from how
// he is posed and how he has just been moving (so his shorts swing on after
// him, and lie back on his thighs as he goes).
//
// It goes ON TOP of him as baked: none of it, and he is as he was - sat on
// a bench, or in a body baked again without it learned again (see `key`).
import type { Posed } from "./meshBody.ts";

export type ClothData = {
	// Of the points of his jersey and his shorts as baked (see clothKey).
	key: string;
	// His jersey's and his shorts' points: how many of each, and how many
	// ways each goes, the first of them always all in.
	garments: readonly { garb: number; points: number; ways: number }[];
	// Each way of each: how far (heights: 127 of its steps) - and, of all a
	// garment's, how much its normals' steps are to its places'.
	reach: readonly number[];
	turn: readonly number[];
	// (Three to a point, a way at a time: where it goes, then its normal.)
	ways: string;
	normals: string;
	// What says how much of each: numbers of him in (from `mid`, by `wide`,
	// no less than `low` nor more than `high`), two layers and out - no less
	// than `least`, no more than `most`.
	mid: readonly number[];
	wide: readonly number[];
	low: readonly number[];
	high: readonly number[];
	least: readonly number[];
	most: readonly number[];
	layers: readonly (readonly [number, number])[];
	weightStep: readonly number[];
	weights: string;
};

// As it is used. His points are numbered as they come in the mesh, his
// jersey's then his shorts' (see Mesh.clothPoint): each garment's ways are
// so many texels in (`at`: see clothTexels).
export type ClothFit = {
	garments: { points: number; ways: number; at: number }[];
	// How many numbers a man has of it (see clothOn), and how many texels
	// the ways take.
	n: number;
	texels: number;
	// (Four numbers a texel, two ways of a point: each where it goes and its
	// normal, three of 10 bits - see CLOTH_GLSL. Made when asked for: see
	// clothTexels.)
	data: ClothData;
	weights: Float32Array[];
	bones: Record<ClothBone, number>;
};
const CLOTH_BONES = [
	"pelvis",
	"chest",
	"thighR",
	"thighL",
	"shinR",
	"shinL",
	"upperR",
	"upperL",
] as const;
type ClothBone = (typeof CLOTH_BONES)[number];

// How long ago he is told from now by: his places so long since, smoothed
// (seconds) - and twice over.
const SINCE = [0.07, 0.2] as const;
const TRACKED = ["pelvis", "shinR", "shinL", "chest"] as const;
// (A gap longer than this in what he was last seen doing - ms - and he is
// taken as stood there: a cut, a replay.)
const GAP_MS = 250;

// His shorts as he sits lie on his thighs another way (see meshBody.ts
// DRAPE): both thighs this near level (0 upright, 1 level), none of this.
const SITS = [0.8, 0.95] as const;

const smooth = (a: number, b: number, x: number) => {
	const t = Math.min(1, Math.max(0, (x - a) / (b - a)));
	return t * t * (3 - 2 * t);
};

// (Math.tanh to one part in 10,000, and cheaper: near a hundred of them a
// man, each frame.)
const tanh = (x: number) => {
	if (x > 4.97) {
		return 1;
	}
	if (x < -4.97) {
		return -1;
	}
	const q = x * x;
	return (
		(x * (135135 + q * (17325 + q * (378 + q)))) /
		(135135 + q * (62370 + q * (3150 + q * 28)))
	);
};

// WHAT IT WAS LEARNED ON: his jersey's and his shorts' points as baked, all
// that holds each of them, garment by garment (FNV-1a, two bytes a number).
export type HeldPoints = {
	counts: ArrayLike<number>;
	bone: ArrayLike<number>;
	weight: ArrayLike<number>;
	local: ArrayLike<number>;
};
export const clothKey = (
	held: HeldPoints,
	garments: readonly ArrayLike<number>[],
) => {
	let h = 0x811c9dc5;
	const add = (v: number) => {
		h = Math.imul(h ^ (v & 0xff), 0x01000193);
		h = Math.imul(h ^ ((v >> 8) & 0xff), 0x01000193);
	};
	const start = new Uint32Array(held.counts.length + 1);
	for (let i = 0; i < held.counts.length; i++) {
		start[i + 1] = start[i]! + held.counts[i]!;
	}
	for (const points of garments) {
		for (let p = 0; p < points.length; p++) {
			add(held.counts[points[p]!]!);
		}
		for (const [of, each] of [
			[held.bone, 1],
			[held.weight, 1],
			[held.local, 3],
		] as const) {
			for (let p = 0; p < points.length; p++) {
				const i = points[p]!;
				for (let j = start[i]! * each; j < start[i + 1]! * each; j++) {
					add(of[j]!);
				}
			}
		}
	}
	return (h >>> 0).toString(16).padStart(8, "0");
};

const bytes = (b64: string) => {
	const bin = atob(b64);
	const out = new Uint8Array(bin.length);
	for (let i = 0; i < bin.length; i++) {
		out[i] = bin.charCodeAt(i);
	}
	return out;
};

// The cloth learned, if it was for this mesh (see clothKey).
export const clothFitOf = (
	data: ClothData,
	key: string,
	boneNames: readonly string[],
): ClothFit | undefined => {
	if (data.key !== key) {
		return undefined;
	}
	const garments: ClothFit["garments"] = [];
	let at = 0;
	let n = 0;
	for (const g of data.garments) {
		garments.push({ points: g.points, ways: g.ways, at });
		at += (g.points * g.ways) / 2;
		n += g.ways;
	}
	const q = new Int16Array(bytes(data.weights).buffer);
	const weights: Float32Array[] = [];
	let o = 0;
	for (const [l, [a, b]] of data.layers.entries()) {
		// (Each number out: what it is alone, then of each number in.)
		const w = new Float32Array((a + 1) * b);
		for (let i = 0; i < w.length; i++) {
			w[i] = q[o + i]! * data.weightStep[l]!;
		}
		o += w.length;
		weights.push(w);
	}
	const bones = {} as ClothFit["bones"];
	for (const name of CLOTH_BONES) {
		bones[name] = boneNames.indexOf(name);
		if (bones[name] < 0) {
			return undefined;
		}
	}
	return { garments, n, texels: at, data, weights, bones };
};

// THE WAYS AS THE CARD HAS THEM (see CLOTH_GLSL): a row of texels CLOTH_W
// long after another.
export const CLOTH_W = 1024;
export const clothTexels = (fit: ClothFit) => {
	const { data } = fit;
	const ways = new Int8Array(bytes(data.ways).buffer);
	const normals = new Int8Array(bytes(data.normals).buffer);
	const h = Math.ceil(fit.texels / CLOTH_W);
	const out = new Uint32Array(CLOTH_W * h * 4);
	const pack = (a: Int8Array, i: number) =>
		// (Eight bits of each, at the top of its ten.)
		(((a[i]! << 2) & 1023) |
			(((a[i + 1]! << 2) & 1023) << 10) |
			(((a[i + 2]! << 2) & 1023) << 20)) >>>
		0;
	let o = 0;
	for (const g of fit.garments) {
		for (let k = 0; k < g.ways; k++) {
			for (let i = 0; i < g.points; i++) {
				const t = (g.at + (i * g.ways) / 2 + (k >> 1)) * 4 + (k & 1) * 2;
				out[t] = pack(ways, o);
				out[t + 1] = pack(normals, o);
				o += 3;
			}
		}
	}
	return { w: CLOTH_W, h, data: out };
};

// Where each point of a garment of his goes, so much of each way (see
// clothOn: heights, three to a point): the card's own work (see gpu/men.ts
// clothMoved), done here for where he is painted as he stands in it.
export const clothOff = (
	fit: ClothFit,
	garment: number,
	on: Float32Array,
): Float32Array => {
	const q = new Int8Array(bytes(fit.data.ways).buffer);
	let from = 0;
	let way = 0;
	for (const g of fit.garments.slice(0, garment)) {
		from += g.points * g.ways * 3;
		way += g.ways;
	}
	const { points, ways } = fit.garments[garment]!;
	const out = new Float32Array(points * 3);
	for (let w = 0; w < ways; w++) {
		const much = on[way + w]! / 127;
		for (let i = 0; i < out.length; i++) {
			out[i] = out[i]! + q[from + w * out.length + i]! * much;
		}
	}
	return out;
};

// HOW HE HAS JUST BEEN MOVING, kept from frame to frame (and how much of
// each way he is in, as last worked out).
export type ClothKept = {
	t: number;
	since: Float64Array;
	in: Float32Array;
	on: Float32Array;
	// (All of it, or how much less: see SITS.)
	much: number;
};
const TRACKS = TRACKED.length * SINCE.length * 6;
const layer: Float32Array[] = [];

// How much of each way his jersey and shorts are in, now (each times how
// far it reaches: heights): posed so, H feet tall, there on the floor, at
// `t` (ms, the game's; none: stood still so); his shorts so loose and
// long for the ones it was learned on (1: as they are - short, tight ones
// go with his thighs).
export const clothOn = (
	fit: ClothFit,
	posed: readonly Posed[],
	H: number,
	at: { x: number; y: number; z: number; yaw: number },
	t: number | undefined,
	loose: number,
	had?: ClothKept,
): ClothKept => {
	const { data, bones } = fit;
	const ins = data.mid.length;
	const kept = had ?? {
		t: Number.NaN,
		since: new Float64Array(TRACKS),
		in: new Float32Array(ins),
		on: new Float32Array(fit.n),
		much: 0,
	};
	const x = kept.in;
	const P = posed[bones.pelvis]!.fr;
	const C = posed[bones.chest]!.fr;
	let k = 0;
	const into = (v: Posed["fr"]["a"], w: Posed["fr"]) => {
		x[k++] = v.f * w.a.f + v.s * w.a.s + v.u * w.a.u;
		x[k++] = v.f * w.f.f + v.s * w.f.s + v.u * w.f.u;
		x[k++] = v.f * w.s.f + v.s * w.s.s + v.u * w.s.u;
	};
	// Which way is down, to his hips; his thighs and his chest, to them;
	// down to his chest, and his arms to it.
	x[k++] = P.a.u;
	x[k++] = P.f.u;
	x[k++] = P.s.u;
	const thighR = posed[bones.thighR]!.fr;
	const thighL = posed[bones.thighL]!.fr;
	into(thighR.a, P);
	into(thighR.f, P);
	into(thighL.a, P);
	into(thighL.f, P);
	into(C.a, P);
	into(C.f, P);
	x[k++] = C.a.u;
	x[k++] = C.f.u;
	x[k++] = C.s.u;
	into(posed[bones.upperR]!.fr.a, C);
	into(posed[bones.upperL]!.fr.a, C);
	// How far his hips, his knees and his chest are from where they have just
	// been, and how much faster or slower they go than they did - in his own
	// frame.
	const gone = t === undefined ? Number.NaN : t - kept.t;
	const still = !(gone >= 0 && gone <= GAP_MS);
	kept.t = t ?? Number.NaN;
	const c = Math.cos(at.yaw);
	const s = Math.sin(at.yaw);
	const f0 = still ? 1 : 1 - Math.exp(-gone / 1000 / SINCE[0]);
	const f1 = still ? 1 : 1 - Math.exp(-gone / 1000 / SINCE[1]);
	const E = kept.since;
	let e = 0;
	for (const name of TRACKED) {
		const { h } = posed[bones[name]]!.fr;
		const wx = (at.x + h.f * c + h.s * s) / H;
		const wy = (at.y + h.f * s - h.s * c) / H;
		const wz = (at.z + h.u) / H;
		for (let q = 0; q < SINCE.length; q++) {
			const f = q === 0 ? f0 : f1;
			E[e] = E[e]! + (wx - E[e]!) * f;
			E[e + 1] = E[e + 1]! + (wy - E[e + 1]!) * f;
			E[e + 2] = E[e + 2]! + (wz - E[e + 2]!) * f;
			E[e + 3] = E[e + 3]! + (E[e]! - E[e + 3]!) * f;
			E[e + 4] = E[e + 4]! + (E[e + 1]! - E[e + 4]!) * f;
			E[e + 5] = E[e + 5]! + (E[e + 2]! - E[e + 5]!) * f;
			const lx = wx - E[e]!;
			const ly = wy - E[e + 1]!;
			const lz = wz - E[e + 2]!;
			const ax = lx - E[e]! + E[e + 3]!;
			const ay = ly - E[e + 1]! + E[e + 4]!;
			const az = lz - E[e + 2]! + E[e + 5]!;
			x[k++] = (lx * c + ly * s) * 4;
			x[k++] = (lx * s - ly * c) * 4;
			x[k++] = lz * 4;
			x[k++] = (ax * c + ay * s) * 8;
			x[k++] = (ax * s - ay * c) * 8;
			x[k++] = az * 8;
			e += 6;
		}
	}
	// (Sat down: none of it.)
	const flat = Math.min(1 - Math.abs(thighR.a.u), 1 - Math.abs(thighL.a.u));
	const much = 1 - smooth(SITS[0], SITS[1], flat);
	kept.much = much;
	if (much <= 0) {
		kept.on.fill(0);
		return kept;
	}
	let from: Float32Array = x;
	for (let i = 0; i < ins; i++) {
		const v = Math.min(data.high[i]!, Math.max(data.low[i]!, x[i]!));
		x[i] = (v - data.mid[i]!) / data.wide[i]!;
	}
	const last = data.layers.length - 1;
	for (let l = 0; l <= last; l++) {
		const a = data.layers[l]![0];
		const b = data.layers[l]![1];
		const W = fit.weights[l]!;
		const out = (layer[l] ??= new Float32Array(b));
		// (Four of them out at a time, each number in read once for the four:
		// none waits on the last one's adds.)
		const wide = a + 1;
		let i = 0;
		for (; i + 3 < b; i += 4) {
			const w0 = i * wide;
			const w1 = w0 + wide;
			const w2 = w1 + wide;
			const w3 = w2 + wide;
			let v0 = W[w0]!;
			let v1 = W[w1]!;
			let v2 = W[w2]!;
			let v3 = W[w3]!;
			for (let j = 0; j < a; j++) {
				const x = from[j]!;
				v0 += W[w0 + 1 + j]! * x;
				v1 += W[w1 + 1 + j]! * x;
				v2 += W[w2 + 1 + j]! * x;
				v3 += W[w3 + 1 + j]! * x;
			}
			out[i] = v0;
			out[i + 1] = v1;
			out[i + 2] = v2;
			out[i + 3] = v3;
		}
		for (; i < b; i++) {
			let v = W[i * wide]!;
			for (let j = 0; j < a; j++) {
				v += W[i * wide + 1 + j]! * from[j]!;
			}
			out[i] = v;
		}
		if (l < last) {
			for (let i = 0; i < b; i++) {
				out[i] = tanh(out[i]!);
			}
		}
		from = out;
	}
	let i = 0;
	let o = 0;
	for (let g = 0; g < fit.garments.length; g++) {
		const { ways } = fit.garments[g]!;
		const all = g === 1 ? much * loose : much;
		for (let w = 0; w < ways; w++, o++) {
			// (The first way of each always all in.)
			const v =
				w === 0
					? 1
					: Math.min(data.most[i]!, Math.max(data.least[i]!, from[i++]!));
			kept.on[o] = v * data.reach[o]! * all;
		}
	}
	return kept;
};
