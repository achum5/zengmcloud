import type { FaceConfig } from "facesjs";
import { HEAD_POINT, type HeadMesh } from "./headGeo.ts";
import { HEADS } from "./gpu/setting.ts";

// HIS HAIR AS A SHAPE OF ITS OWN (a trial, with the heads with depth - see
// headGeo.ts, gpu/heads3d.ts): each of faces.js's haircuts sculpted in
// Blender round a bald head - curls, coils, locks combed from his crown, a
// flat top as tall as drawn - and made into game meshes, three of them from
// fine to plain, with the fine of it (each curl, each lock) baked into a
// picture (tools: /mnt/project-files/blender-hair/). His head is built bald
// under it (see faces.ts headHair) and his hair is fitted to it: as wide as
// his face (faces.js widens hair with him), turned as his drawing is, and
// sat on his own skull, however his head is shaped.

// On with the sculpted heads (gpu/look.ts `head3d`, as this device has
// them - see gpu/setting.ts HEADS; not his head built round his drawing,
// its hair as drawn), unless set on its own.
let hairOwn: boolean | undefined;
export const HAIR3D = {
	get on() {
		return hairOwn ?? (HEADS.on && !HEADS.drawn);
	},
	set on(on: boolean) {
		hairOwn = on;
	},
};

// The haircuts made so far (faces.js hair ids; what hangs behind his head,
// "bg-" and its hairBg id), each file's version (bump it when the file is
// made again: the browser keeps the old one otherwise). Every one faces.js
// has, a man's or a woman's.
export const HAIR_FILES: Readonly<Record<string, number>> = {
	afro: 2,
	afro2: 2,
	blowoutFade: 2,
	cornrows: 2,
	crop: 2,
	"crop-fade": 2,
	"crop-fade2": 2,
	curly: 2,
	curly2: 2,
	curly3: 2,
	curlyFade1: 2,
	curlyFade2: 2,
	dreads: 2,
	emo: 2,
	female1: 2,
	female2: 2,
	female3: 2,
	female4: 2,
	female5: 2,
	female6: 2,
	female7: 2,
	female8: 2,
	female9: 2,
	female10: 2,
	female11: 2,
	female12: 3,
	"faux-hawk": 4,
	"fauxhawk-fade": 3,
	hair: 2,
	high: 2,
	juice: 2,
	longHair: 3,
	messy: 2,
	"messy-short": 3,
	"middle-part": 2,
	parted: 2,
	shaggy1: 2,
	shaggy2: 2,
	short: 2,
	"short-bald": 2,
	"short-fade": 2,
	"short-fade-2": 2,
	short2: 2,
	short3: 2,
	shortBangs: 2,
	spike: 3,
	spike2: 3,
	spike3: 3,
	spike4: 3,
	"tall-fade": 2,
	"bg-female1": 2,
	"bg-female2": 2,
	"bg-female3": 2,
	"bg-female4": 2,
	"bg-female5": 2,
	"bg-longHair": 3,
	"bg-shaggy": 2,
};

// The middle of his skull, which his hair is fitted round (faces.js units
// from the middle of his face: across, down, toward whoever looks at him -
// that from his ear, as the heads' skull has it).
const MID = [0, -30, 35] as const;
export const HAIR_MID = MID;
// Positions in the file, so many to a faces.js unit.
const POS = 32;

// HOW FAR HIS SKULL IS FROM ITS MIDDLE, every way round it: a cube of
// directions round MID, `n` by `n` a side (sides +x, -x, +y, -y, +z, -z).
const SIDE_AXES = [
	[1, 2],
	[0, 2],
	[0, 1],
] as const;
export const SKULL_N = 32;

const cellOf = (dx: number, dy: number, dz: number, n: number) => {
	const ax = Math.abs(dx);
	const ay = Math.abs(dy);
	const az = Math.abs(dz);
	const d = [dx, dy, dz];
	const k = ax >= ay && ax >= az ? 0 : ay >= az ? 1 : 2;
	const m = k === 0 ? ax : k === 1 ? ay : az;
	const side = 2 * k + (d[k]! < 0 ? 1 : 0);
	const [a, b] = SIDE_AXES[k]!;
	return { side, u: d[a]! / m, v: d[b]! / m };
};

// From his head's mesh: its points, the middles of its triangles and of
// their edges, each the furthest out in its cell kept; a cell none fell in,
// the mean of its neighbours. (As skullmap.py does for the head his hair was
// made on.)
export const skullRadii = (
	points: Float32Array,
	idx: Uint16Array | Uint32Array,
	stride = HEAD_POINT,
	n = SKULL_N,
): Float32Array => {
	const R = new Float32Array(6 * n * n);
	const put = (x: number, y: number, z: number) => {
		const dx = x - MID[0];
		const dy = y - MID[1];
		const dz = z - MID[2];
		const r = Math.hypot(dx, dy, dz);
		if (r < 1e-6) {
			return;
		}
		const { side, u, v } = cellOf(dx, dy, dz, n);
		const i = Math.min(n - 1, Math.max(0, Math.floor((u + 1) * 0.5 * n)));
		const j = Math.min(n - 1, Math.max(0, Math.floor((v + 1) * 0.5 * n)));
		const c = (side * n + i) * n + j;
		if (r > R[c]!) {
			R[c] = r;
		}
	};
	const count = Math.floor(points.length / stride);
	const p = (k: number, a: number) => points[k * stride + a]!;
	for (let k = 0; k < count; k++) {
		put(p(k, 0), p(k, 1), p(k, 2));
	}
	for (let t = 0; t + 2 < idx.length; t += 3) {
		const a = idx[t]!;
		const b = idx[t + 1]!;
		const c = idx[t + 2]!;
		put(
			(p(a, 0) + p(b, 0) + p(c, 0)) / 3,
			(p(a, 1) + p(b, 1) + p(c, 1)) / 3,
			(p(a, 2) + p(b, 2) + p(c, 2)) / 3,
		);
		for (const [e, f] of [
			[a, b],
			[b, c],
			[c, a],
		] as const) {
			put(
				(p(e, 0) + p(f, 0)) / 2,
				(p(e, 1) + p(f, 1)) / 2,
				(p(e, 2) + p(f, 2)) / 2,
			);
		}
	}
	fillEmpty(R, n);
	return R;
};

const fillEmpty = (R: Float32Array, n: number) => {
	const at = (s: number, i: number, j: number) =>
		i < 0 || j < 0 || i >= n || j >= n ? 0 : R[(s * n + i) * n + j]!;
	for (let pass = 0; pass < n; pass++) {
		const next = R.slice();
		let empty = 0;
		for (let s = 0; s < 6; s++) {
			for (let i = 0; i < n; i++) {
				for (let j = 0; j < n; j++) {
					if (R[(s * n + i) * n + j]! > 0) {
						continue;
					}
					empty += 1;
					let sum = 0;
					let k = 0;
					for (const v of [
						at(s, i - 1, j),
						at(s, i + 1, j),
						at(s, i, j - 1),
						at(s, i, j + 1),
					]) {
						if (v > 0) {
							sum += v;
							k += 1;
						}
					}
					if (k > 0) {
						next[(s * n + i) * n + j] = sum / k;
					}
				}
			}
		}
		R.set(next);
		if (empty === 0) {
			return;
		}
	}
	let sum = 0;
	let k = 0;
	for (const v of R) {
		if (v > 0) {
			sum += v;
			k += 1;
		}
	}
	R.forEach((v, i) => {
		if (v === 0) {
			R[i] = k > 0 ? sum / k : 150;
		}
	});
};

// How far out his skull is, that way (any length), between the cells.
export const skullAt = (
	R: Float32Array,
	dx: number,
	dy: number,
	dz: number,
	n = SKULL_N,
) => {
	const { side, u, v } = cellOf(dx, dy, dz, n);
	const fu = Math.min(n - 1, Math.max(0, (u + 1) * 0.5 * n - 0.5));
	const fv = Math.min(n - 1, Math.max(0, (v + 1) * 0.5 * n - 0.5));
	const i0 = Math.min(Math.floor(fu), n - 2);
	const j0 = Math.min(Math.floor(fv), n - 2);
	const a = fu - i0;
	const b = fv - j0;
	const c = (i: number, j: number) => R[(side * n + i) * n + j]!;
	return (
		c(i0, j0) * (1 - a) * (1 - b) +
		c(i0 + 1, j0) * a * (1 - b) +
		c(i0, j0 + 1) * (1 - a) * b +
		c(i0 + 1, j0 + 1) * a * b
	);
};

// A HAIRCUT'S FILE (made by pack.py): "HAIR", its version and how many
// meshes; the middle of the drawing across (faces.js widens and turns hair
// about it), how much of a sheen runs along it and how bright; the skull it
// was made on (as skullRadii has it, 16 to a unit); then each mesh, finest
// first: its points (POS to a unit), their normals and how much of him is
// hair there (the rest his skin: a fade), where on the picture, which way
// the hair runs and how much of it is seen (none where it goes under his
// skin), and its triangles.
export type HairLod = {
	n: number;
	pos: Int16Array;
	norCover: Int8Array;
	uv: Uint16Array;
	flow: Int8Array;
	idx: Uint16Array;
};
export type HairData = {
	cx: number;
	aniso: number;
	shine: number;
	skull: Float32Array;
	lods: HairLod[];
};

export const parseHair = (buf: ArrayBuffer): HairData => {
	const dv = new DataView(buf);
	const magic = String.fromCharCode(
		dv.getUint8(0),
		dv.getUint8(1),
		dv.getUint8(2),
		dv.getUint8(3),
	);
	if (magic !== "HAIR" || dv.getUint16(4, true) !== 1) {
		throw new Error("not a hair file");
	}
	const nl = dv.getUint16(6, true);
	const cx = dv.getFloat32(8, true);
	const aniso = dv.getFloat32(12, true);
	const shine = dv.getFloat32(16, true);
	const n = dv.getUint16(24, true);
	let o = 28;
	const skull = new Float32Array(6 * n * n);
	for (let i = 0; i < skull.length; i++) {
		skull[i] = dv.getUint16(o, true) / 16;
		o += 2;
	}
	const pad = () => {
		o = (o + 3) & ~3;
	};
	pad();
	const lods: HairLod[] = [];
	for (let l = 0; l < nl; l++) {
		const nv = dv.getUint32(o, true);
		const ni = dv.getUint32(o + 4, true);
		o += 8;
		const pos = new Int16Array(buf.slice(o, o + nv * 6));
		o += nv * 6;
		pad();
		const norCover = new Int8Array(buf.slice(o, o + nv * 4));
		o += nv * 4;
		const uv = new Uint16Array(buf.slice(o, o + nv * 4));
		o += nv * 4;
		const flow = new Int8Array(buf.slice(o, o + nv * 4));
		o += nv * 4;
		const idx = new Uint16Array(buf.slice(o, o + ni * 2));
		o += ni * 2;
		pad();
		lods.push({ n: nv, pos, norCover, uv, flow, idx });
	}
	if (skull.length !== 6 * SKULL_N * SKULL_N) {
		throw new Error("hair file's skull is not this game's");
	}
	return { cx, aniso, shine, skull, lods };
};

// HOW HIS HAIR STANDS OFF THE SHAPE MADE OF IT (drawn in layers over it,
// see gpu/hair3d.ts): so far out (faces.js units, about half a millimeter
// each), as strands lying along the way it is combed or as coils, each so
// wide - and how much of it there is between them (0 none, 1 all).
// (And the whorl it is combed out from: the way from the middle of his
// skull, MID - as it was made, see pack.py flow_of.)
export type HairFuzz = {
	len: number;
	coil: boolean;
	size: number;
	fill: number;
	whorl: readonly [number, number, number];
};
const CROWN = [0, -0.78, -0.62] as const;
const norm3 = (v: readonly number[]) => {
	const l = Math.hypot(v[0]!, v[1]!, v[2]!);
	return [v[0]! / l, v[1]! / l, v[2]! / l] as const;
};
const FUZZ: Record<string, Partial<HairFuzz>> = {
	afro: { len: 9, coil: true, size: 2.2 },
	afro2: { len: 9, coil: true, size: 2.6 },
	curly: { len: 6, coil: true, size: 2 },
	curly2: { len: 7, coil: true, size: 2.4 },
	curly3: { len: 7, coil: true, size: 2.2 },
	curlyFade1: { len: 5, coil: true, size: 1.8 },
	curlyFade2: { len: 5, coil: true, size: 2 },
	blowoutFade: { len: 7, coil: true, size: 2.2 },
	short3: { len: 4, coil: true, size: 1.6 },
	high: { len: 5, coil: true, size: 1.6 },
	juice: { len: 5, coil: true, size: 1.6 },
	"tall-fade": { len: 5, coil: true, size: 1.6 },
	"short-fade": { len: 2.5, coil: true, size: 1.2 },
	"short-fade-2": { len: 2.5, coil: true, size: 1.2 },
	"short-bald": { len: 2.5, coil: true, size: 1.2 },
	short: { len: 3, coil: true, size: 1.4 },
	cornrows: { len: 1.5, size: 1.2 },
	emo: { whorl: norm3([-0.5, -0.84, 0.1]) },
	// (Gelled into spikes: frayed out at their tips.)
	spike: { len: 3, size: 1 },
	spike2: { len: 3, size: 1 },
	spike3: { len: 3, size: 1 },
	spike4: { len: 3, size: 1 },
	messy: { len: 3, size: 1.1 },
	"messy-short": { len: 3, size: 1.1 },
	dreads: { len: 2, coil: true, size: 1.2 },
	// (Worn long: combed out from the top of the head, as made.)
	...Object.fromEntries(
		[
			"longHair",
			"bg-longHair",
			...Array.from({ length: 12 }, (_, i) => `female${i + 1}`),
			...Array.from({ length: 5 }, (_, i) => `bg-female${i + 1}`),
		].map((id) => [id, { whorl: norm3([0, -0.95, 0.3]) }]),
	),
};
export const hairFuzz = (id: string): HairFuzz => ({
	len: 2.2,
	coil: false,
	size: 1.2,
	fill: 0.6,
	whorl: norm3(CROWN),
	...FUZZ[id],
});

// HOW faces.js DRAWS HIS HAIR: so much wider as he is fuller (see facesjs
// fatScale), turned the other way round if flipped.
export const hairWide = (fatness: number | undefined) =>
	0.8 + 0.2 * Math.max(0, Math.min(1, fatness ?? 0.5));

// A HEADBAND (faces.js's "headband", low on his brow, and "headband-high"):
// round his head over his hair, pressing it down under it - where faces.js
// draws it, in front and at his sides (the middle of it so far down his
// head, faces.js y, all the way out to his sides as faces.js's curves), and
// behind him so far down. It is so wide in front and behind (a little wider
// than faces.js's, over anything of it drawn on his head) and so thick, a
// stripe of his team's second color along the middle of it as faces.js's
// (so much of half its width); the hair under it is pressed to so far over
// his skull, and comes back up to as it was so far past its edge.
export const BAND = {
	low: { front: -95, side: -45, back: -15 },
	high: { front: -135, side: -45, back: -15 },
	wide: [52, 44],
	stripe: 0.2,
	thick: 4.5,
	pressed: 4,
	ease: 24,
} as const;
export type BandKind = "low" | "high";
export const bandOf = (face: FaceConfig | undefined): BandKind | undefined => {
	const id = face?.accessories?.id;
	return id === "headband"
		? "low"
		: id === "headband-high"
			? "high"
			: undefined;
};

// Its middle and half its width, so far round his head (th: 0 in front).
const bandRound = (kind: BandKind, th: number) => {
	const b = BAND[kind];
	const s = Math.abs(Math.sin(th));
	const front = Math.cos(th) >= 0;
	const t = (1 - Math.cos(th)) / 2;
	return {
		mid: front
			? b.front + (b.side - b.front) * s ** 2.5
			: b.side + (b.back - b.side) * (1 - s * s),
		half: (BAND.wide[0] + (BAND.wide[1] - BAND.wide[0]) * t) / 2,
	};
};

// Where a way out from the middle of his skull meets it, against his band:
// how far down from its middle (v, faces.js y on his skull; the band is
// half each way), and how far round his head (th).
const bandAt = (
	kind: BandKind,
	skull: Float32Array,
	dx: number,
	dy: number,
	dz: number,
) => {
	const r = Math.max(Math.hypot(dx, dy, dz), 1e-6);
	const th = Math.atan2(dx, dz);
	const { mid, half } = bandRound(kind, th);
	return {
		v: MID[1] + (dy / r) * skullAt(skull, dx, dy, dz) - mid,
		half,
		th,
	};
};

// HIS HAIR'S POINTS ON HIM (faces.js units, as his head's are): widened
// and turned as his drawing is, then each moved out or in from the middle
// of his skull by as much as his skull is further out or in there than the
// one it was made on (widened as he is) - and pressed down under his
// headband, if he wears one.
export const fitHair = (
	data: HairData,
	lod: HairLod,
	skull: Float32Array,
	fatness: number | undefined,
	flip: boolean,
	band?: BandKind,
): Float32Array => {
	const fs = hairWide(fatness);
	const out = new Float32Array(lod.n * 3);
	const { cx } = data;
	for (let k = 0; k < lod.n; k++) {
		let x = lod.pos[k * 3]! / POS;
		const y = lod.pos[k * 3 + 1]! / POS;
		const z = lod.pos[k * 3 + 2]! / POS;
		if (flip) {
			x = 2 * cx - x;
		}
		x = cx + (x - cx) * fs;
		const dx = x - MID[0];
		const dy = y - MID[1];
		const dz = z - MID[2];
		const r = Math.hypot(dx, dy, dz);
		let gx = x;
		let gy = y;
		let gz = z;
		if (r > 1e-6) {
			// (The skull it was made on, widened as he is: that way, how far
			// out.)
			const ux = dx / fs;
			const ul = Math.hypot(ux, dy, dz);
			const rc = skullAt(data.skull, ux, dy, dz);
			const made = rc * Math.hypot((ux / ul) * fs, dy / ul, dz / ul);
			const his = skullAt(skull, dx, dy, dz);
			const move = his - made;
			gx += (dx / r) * move;
			gy += (dy / r) * move;
			gz += (dz / r) * move;
			if (band) {
				const ex = gx - MID[0];
				const ey = gy - MID[1];
				const ez = gz - MID[2];
				const { v, half } = bandAt(band, skull, ex, ey, ez);
				const past = Math.abs(v) - half;
				if (past < BAND.ease) {
					const R = Math.hypot(ex, ey, ez);
					const sk = skullAt(skull, ex, ey, ez) + BAND.pressed;
					const t = Math.max(0, past) / BAND.ease;
					const to = sk + Math.max(0, R - sk) * t * t * (3 - 2 * t);
					if (to < R && R > 1e-6) {
						gx = MID[0] + (ex / R) * to;
						gy = MID[1] + (ey / R) * to;
						gz = MID[2] + (ez / R) * to;
					}
				}
			}
		}
		out[k * 3] = gx;
		out[k * 3 + 1] = gy;
		out[k * 3 + 2] = gz;
	}
	return out;
};

// HOW MUCH HAIR IS UNDER HIS HEADBAND, all the way round it (BAND_ROUND
// ways, 0 in front): 1 where any of it is seen there (added into had, for
// each part of his hair), so the band lies on it, or on his skin where none.
export const BAND_ROUND = 48;
export const hairUnderBand = (
	fitted: Float32Array,
	lod: HairLod,
	skull: Float32Array,
	kind: BandKind,
	had: Float32Array,
) => {
	for (let k = 0; k < lod.n; k++) {
		// (Only what is seen: not where it thins out to nothing.)
		if (lod.flow[k * 4 + 3]! < 0) {
			continue;
		}
		const ex = fitted[k * 3]! - MID[0];
		const ey = fitted[k * 3 + 1]! - MID[1];
		const ez = fitted[k * 3 + 2]! - MID[2];
		const { v, half, th } = bandAt(kind, skull, ex, ey, ez);
		if (Math.abs(v) > half + 6) {
			continue;
		}
		if (Math.hypot(ex, ey, ez) < skullAt(skull, ex, ey, ez) + 1.5) {
			continue;
		}
		const i =
			Math.round(
				((th / (2 * Math.PI)) * BAND_ROUND + BAND_ROUND) % BAND_ROUND,
			) % BAND_ROUND;
		had[i] = 1;
	}
};

// ITS MESH, as his head's (faces.js units), round his skull as it is: rows
// across it top to bottom (how far across, of half its width; how far out,
// of its thickness; its stripe or not), all the way round.
const S = BAND.stripe;
const BAND_ROWS = [
	[-1, 0, 0],
	[-0.9, 1, 0],
	[-S, 1, 0],
	[-S, 1, 1],
	[S, 1, 1],
	[S, 1, 0],
	[0.9, 1, 0],
	[1, 0, 0],
] as const;
export const bandMesh = (
	skull: Float32Array,
	kind: BandKind,
	had: Float32Array,
) => {
	const K = BAND_ROUND;
	const nr = BAND_ROWS.length;
	const pos = new Float32Array((K + 1) * nr * 3);
	const nor = new Float32Array((K + 1) * nr * 3);
	// (Its stripe or not, and out off what it lies on or not: 0 or 255.)
	const look = new Uint8Array((K + 1) * nr * 2);
	for (let k = 0; k <= K; k++) {
		const th = (k / K) * 2 * Math.PI;
		const { mid, half } = bandRound(kind, th);
		const hx = Math.sin(th);
		const hz = Math.cos(th);
		// (On his hair pressed down, or his skin: eased between, round.)
		const i = k % K;
		const on = (had[i]! * 2 + had[(i + 1) % K]! + had[(i + K - 1) % K]!) / 4;
		const lift = 0.6 + on * BAND.pressed;
		for (let j = 0; j < nr; j++) {
			const [a, out, st] = BAND_ROWS[j]!;
			// (The way out from the middle of his skull that meets it as far
			// down as this row: found as near as need be in a few goes.)
			const want = mid + a * half - MID[1];
			let up = want / 150;
			let r = 150;
			for (let it = 0; it < 4; it++) {
				r = skullAt(skull, hx, up, hz);
				const q = Math.max(-0.95, Math.min(0.95, want / r));
				up = q / Math.sqrt(1 - q * q);
			}
			const l = Math.hypot(1, up);
			r = skullAt(skull, hx, up, hz) + lift + out * BAND.thick;
			const o = (k * nr + j) * 3;
			pos[o] = MID[0] + (hx / l) * r;
			pos[o + 1] = MID[1] + (up / l) * r;
			pos[o + 2] = MID[2] + (hz / l) * r;
			look[(k * nr + j) * 2] = st * 255;
			look[(k * nr + j) * 2 + 1] = out * 255;
		}
	}
	// (Its normals from its points: round it, and across it.)
	for (let k = 0; k <= K; k++) {
		const kp = k === K ? 1 : k + 1;
		const km = k === 0 ? K - 1 : k - 1;
		for (let j = 0; j < nr; j++) {
			const at = (kk: number, jj: number, c: number) =>
				pos[(kk * nr + jj) * 3 + c]!;
			const jp = Math.min(nr - 1, j + 1);
			const jm = Math.max(0, j - 1);
			const ux = at(kp, j, 0) - at(km, j, 0);
			const uy = at(kp, j, 1) - at(km, j, 1);
			const uz = at(kp, j, 2) - at(km, j, 2);
			const vx = at(k, jp, 0) - at(k, jm, 0);
			const vy = at(k, jp, 1) - at(k, jm, 1);
			const vz = at(k, jp, 2) - at(k, jm, 2);
			let nx = uy * vz - uz * vy;
			let ny = uz * vx - ux * vz;
			let nz = ux * vy - uy * vx;
			const o = (k * nr + j) * 3;
			// (Facing out from his head.)
			const ox = pos[o]! - MID[0];
			const oy = pos[o + 1]! - MID[1];
			const oz = pos[o + 2]! - MID[2];
			const s = nx * ox + ny * oy + nz * oz < 0 ? -1 : 1;
			const l = Math.hypot(nx, ny, nz) || 1;
			nx *= s / l;
			ny *= s / l;
			nz *= s / l;
			nor[o] = nx;
			nor[o + 1] = ny;
			nor[o + 2] = nz;
		}
	}
	const idx = new Uint16Array(K * (nr - 1) * 6);
	let n = 0;
	for (let k = 0; k < K; k++) {
		for (let j = 0; j < nr - 1; j++) {
			const a = k * nr + j;
			const c = (k + 1) * nr + j;
			idx[n++] = a;
			idx[n++] = c;
			idx[n++] = a + 1;
			idx[n++] = a + 1;
			idx[n++] = c;
			idx[n++] = c + 1;
		}
	}
	return { pos, nor, look, idx };
};

// WHICH OF HIS HEAD'S MESHES his skull is read from: the finest.
export const skullOfHead = (meshes: readonly HeadMesh[]) => {
	const m = meshes[0];
	return m ? skullRadii(m.points, m.idx) : undefined;
};

// His haircut, if it is one made here.
export const hairIdOf = (face: FaceConfig | undefined) => {
	const id = face?.hair?.id;
	return id && HAIR_FILES[id] !== undefined ? id : undefined;
};

// ALL OF HIS HAIR, if all of it is made here: his haircut, and what hangs
// behind his head (faces.js's hairBg, its file "bg-" and its id) - or none,
// bald under a headband (it is drawn here). (Kept for
// each face, as it is asked every frame.)
// (Bald, under a headband: nothing of his hair here but that.)
const NO_HAIR = new Set(["bald", "none"]);
const parts = new WeakMap<object, readonly string[] | null>();
export const hairPartsOf = (face: FaceConfig | undefined) => {
	if (!face) {
		return undefined;
	}
	let got = parts.get(face);
	if (got === undefined) {
		const id = hairIdOf(face);
		const bg = face.hairBg?.id;
		const none = !face.hair?.id || NO_HAIR.has(face.hair.id);
		got =
			none && bandOf(face) && (!bg || bg === "none")
				? []
				: id === undefined
					? null
					: !bg || bg === "none"
						? [id]
						: HAIR_FILES[`bg-${bg}`] !== undefined
							? [id, `bg-${bg}`]
							: null;
		parts.set(face, got);
	}
	return got ?? undefined;
};

// FETCHED ONCE A VISIT: each haircut's file and its picture.
type Load = {
	loading?: Promise<void>;
	data?: HairData;
	pic?: HTMLImageElement;
	failed?: number;
};
const loads = new Map<string, Load>();
const RETRY_MS = 30_000;

export const hairLoaded = (id: string) => {
	let l = loads.get(id);
	if (!l) {
		l = {};
		loads.set(id, l);
	}
	if (l.data && l.pic) {
		return l as Required<Pick<Load, "data" | "pic">>;
	}
	const v = HAIR_FILES[id];
	if (
		v === undefined ||
		l.loading ||
		typeof fetch !== "function" ||
		(l.failed !== undefined && performance.now() - l.failed < RETRY_MS)
	) {
		return undefined;
	}
	const mine = l;
	l.loading = (async () => {
		try {
			const [buf, pic] = await Promise.all([
				fetch(`/img/hair/${id}.bin?v=${v}`).then((r) =>
					r.ok ? r.arrayBuffer() : Promise.reject(new Error("none")),
				),
				new Promise<HTMLImageElement>((resolve, reject) => {
					const img = new Image();
					img.onload = () => resolve(img);
					img.onerror = reject;
					img.src = `/img/hair/${id}.webp?v=${v}`;
				}),
			]);
			await pic.decode().catch(() => {});
			mine.data = parseHair(buf);
			mine.pic = pic;
		} catch {
			mine.failed = performance.now();
		}
		mine.loading = undefined;
	})();
	return undefined;
};
