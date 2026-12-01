import type { FaceConfig } from "facesjs";
import { HEAD_POINT, type HeadMesh } from "./headGeo.ts";

// HIS HAIR AS A SHAPE OF ITS OWN (a trial, with the heads with depth - see
// headGeo.ts, gpu/heads3d.ts): each of faces.js's haircuts sculpted in
// Blender round a bald head - curls, coils, locks combed from his crown, a
// flat top as tall as drawn - and made into game meshes, three of them from
// fine to plain, with the fine of it (each curl, each lock) baked into a
// picture (tools: /mnt/project-files/blender-hair/). His head is built bald
// under it (see faces.ts headHair) and his hair is fitted to it: as wide as
// his face (faces.js widens hair with him), turned as his drawing is, and
// sat on his own skull, however his head is shaped.

// On, with the heads with depth (gpu/look.ts `head3d`): not till the owner
// has seen it.
export const HAIR3D = { on: false };

// The haircuts made so far (faces.js hair ids), each file's version (bump it
// when the file is made again: the browser keeps the old one otherwise).
export const HAIR_FILES: Readonly<Record<string, number>> = {};

// The middle of his skull, which his hair is fitted round (faces.js units
// from the middle of his face: across, down, toward whoever looks at him).
const MID = [0, -30, -20] as const;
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
// the hair runs, and its triangles.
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

// HOW faces.js DRAWS HIS HAIR: so much wider as he is fuller (see facesjs
// fatScale), turned the other way round if flipped.
export const hairWide = (fatness: number | undefined) =>
	0.8 + 0.2 * Math.max(0, Math.min(1, fatness ?? 0.5));

// HIS HAIR'S POINTS ON HIM (faces.js units, as his head's are): widened
// and turned as his drawing is, then each moved out or in from the middle
// of his skull by as much as his skull is further out or in there than the
// one it was made on (widened as he is).
export const fitHair = (
	data: HairData,
	lod: HairLod,
	skull: Float32Array,
	fatness: number | undefined,
	flip: boolean,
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
		}
		out[k * 3] = gx;
		out[k * 3 + 1] = gy;
		out[k * 3 + 2] = gz;
	}
	return out;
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
