// THE BANNERS IN THE RAFTERS AS BUILT IN BLENDER (see
// tools/court3d-arena/banners.py): cloth banners of every shape a team's
// can be cut in (see BANNER_SHAPES in common/realBanners.ts), a few of each,
// each let hang its own way from a pole through its sleeve, and the pole
// with its knobs and the two cables up from it - what each says painted by
// the game (see arena.ts paintBanners) and laid on the cloth as it hangs
// (see bowlGl.ts).
//
// The file, little-endian:
//   header: "BNR\0", version (2), shapes (u32 each)
//   each shape (40 bytes): its name (12 bytes, ASCII), variants, cloth
//     points, cloth indices, hardware points, hardware indices (u32 each);
//     its width and height (f32 each, feet)
//   then each shape's, in order:
//     each variant's cloth points (20 bytes): x, y, z (f32 each, feet round
//       the pole's middle: x along it, y out of the banner's face, z up),
//       its normal (i8 x 3) and its light (u8), where it is on the
//       banner's picture (u16 x 2, of 65535: across, down)
//     the cloth's indices (u16, the same for every variant), padded to 4
//     the hardware's points (28 bytes): x, y, z and the middle of its rod
//       (f32 x 3 each), its normal (i8 x 3), whether it stretches up to the
//       steel (u8: 255 if it does)
//     the hardware's indices (u16), padded to 4

export type BannerModel = {
	shape: string;
	variants: number;
	points: number;
	// Feet: across its sleeve, down from its pole to its foot.
	w: number;
	h: number;
	cloth: Uint8Array;
	clothIndex: Uint16Array;
	hardPoints: number;
	hard: Uint8Array;
	hardIndex: Uint16Array;
};
export type Banners = {
	shapes: BannerModel[];
};

export const CLOTH_STRIDE = 20;
export const HARD_STRIDE = 28;

export const parseBanners = (buf: ArrayBuffer): Banners => {
	const v = new DataView(buf);
	const magic = String.fromCharCode(
		v.getUint8(0),
		v.getUint8(1),
		v.getUint8(2),
	);
	if (magic !== "BNR" || v.getUint32(4, true) !== 2) {
		throw new Error("not banners");
	}
	const n = v.getUint32(8, true);
	const heads = Array.from({ length: n }, (_, i) => {
		const o = 12 + i * 40;
		let shape = "";
		for (let k = 0; k < 12; k++) {
			const c = v.getUint8(o + k);
			if (c !== 0) {
				shape += String.fromCharCode(c);
			}
		}
		return {
			shape,
			variants: v.getUint32(o + 12, true),
			points: v.getUint32(o + 16, true),
			indices: v.getUint32(o + 20, true),
			hardPoints: v.getUint32(o + 24, true),
			hardIndices: v.getUint32(o + 28, true),
			w: v.getFloat32(o + 32, true),
			h: v.getFloat32(o + 36, true),
		};
	});
	let at = 12 + n * 40;
	const take = (k: number) => {
		if (at + k > buf.byteLength) {
			throw new Error("banners cut short");
		}
		const out = buf.slice(at, at + k);
		at += k;
		return out;
	};
	const pad = (k: number) => {
		at += (4 - (k % 4)) % 4;
	};
	const shapes = heads.map((h): BannerModel => {
		const cloth = new Uint8Array(take(h.variants * h.points * CLOTH_STRIDE));
		const clothIndex = new Uint16Array(take(h.indices * 2));
		pad(h.indices * 2);
		const hard = new Uint8Array(take(h.hardPoints * HARD_STRIDE));
		const hardIndex = new Uint16Array(take(h.hardIndices * 2));
		pad(h.hardIndices * 2);
		if (h.variants === 0) {
			throw new Error("banners cut short");
		}
		return {
			shape: h.shape,
			variants: h.variants,
			points: h.points,
			w: h.w,
			h: h.h,
			cloth,
			clothIndex,
			hardPoints: h.hardPoints,
			hard,
			hardIndex,
		};
	});
	if (shapes.length === 0) {
		throw new Error("no banners");
	}
	return { shapes };
};

// (Fetched once a visit: bump v when banners.py's export is run again.)
const URL = "/img/arena/banners.bin?v=4";
const RETRY_MS = 30_000;
let loaded: Banners | undefined;
let loading = false;
let failed: number | undefined;
// The banners as built, or undefined until they are in (fetched the first
// time asked for).
export const bannersModel = (): Banners | undefined => {
	if (
		!loaded &&
		!loading &&
		(failed === undefined || performance.now() - failed > RETRY_MS)
	) {
		loading = true;
		void (async () => {
			try {
				const r = await fetch(URL);
				if (!r.ok) {
					throw new Error("none");
				}
				loaded = parseBanners(await r.arrayBuffer());
			} catch {
				failed = performance.now();
			}
			loading = false;
		})();
	}
	return loaded;
};

// WHERE THEY HANG: along runs under the roof (the far side's, then the
// ends'), as many on the first as fit at near their full size, the rest on
// the next - each run's banners spaced evenly, smaller where they are
// crowded. Each banner's pole's middle (x, y, z, feet), how big it is (of
// as built), the way it faces (radians, a little off each way), and which
// of its shape's variants it is.
export type BannerHung = {
	x: number;
	y: number;
	z: number;
	scale: number;
	yaw: number;
	variant: number;
};
// A run: its middle, the way along it (a unit), how long, the way the
// banners on it face.
export type BannerRun = {
	x: number;
	y: number;
	z: number;
	dx: number;
	dy: number;
	length: number;
	yaw: number;
	// Only the titles' hang on it, none of the retired numbers'.
	titles?: boolean;
	numbersOnly?: boolean;
	// It curves, this far round (its radius): in toward what they face.
	round?: number;
};
// (The least a banner is shrunk to on a run before the rest go on to the
// next.)
const FULL_ENOUGH = 0.8;
export const hangBanners = (
	// Each banner's width (feet, as it is to hang) and its shape's variants.
	banners: { w: number; variants: number; number?: boolean; mount?: Omit<BannerHung, "scale" | "variant"> }[],
	runs: BannerRun[],
): BannerHung[] => {
	const out: BannerHung[] = [];
	// Permanent venue displays have fixed mounts. They must not consume
	// room in the runs used for honors earned in the simulation.
	let left: number[] = [];
	for (const [i, b] of banners.entries()) {
		if (b.mount) {
			out[i] = { ...b.mount, scale: 1, variant: i % b.variants };
		} else {
			left.push(i);
		}
	}
	runs.forEach((run, r) => {
		const last = r === runs.length - 1;
		const on: number[] = [];
		let width = 0;
		for (const i of left) {
			const b = banners[i]!;
			if ((run.titles && b.number) || (run.numbersOnly && !b.number)) {
				continue;
			}
			const gap = 0.42 * b.w;
			const next = width + b.w + (on.length > 0 ? gap : 0);
			if (!last && on.length > 0 && next * FULL_ENOUGH > run.length) {
				break;
			}
			on.push(i);
			width = next;
		}
		left = left.filter((i) => !on.includes(i));
		if (on.length === 0) {
			return;
		}
		const scale = Math.min(1, run.length / width);
		let along = -(width * scale) / 2;
		for (const k of on) {
			const b = banners[k]!;
			const gap = 0.42 * b.w * scale;
			const mid = along + (b.w * scale) / 2;
			const h = Math.sin((k + 1) * 12.9898) * 43758.5453;
			const f = h - Math.floor(h);
			// (On a curve: so far round it, and that much back in.)
			const turn = run.round ? mid / run.round : 0;
			const sideways = run.round ? run.round * Math.sin(turn) : mid;
			const inward = run.round ? run.round * (1 - Math.cos(turn)) : 0;
			out[k] = {
				x: run.x + run.dx * sideways - Math.sin(run.yaw) * inward,
				y: run.y + run.dy * sideways + Math.cos(run.yaw) * inward,
				z: run.z,
				scale,
				yaw: run.yaw + turn + (f - 0.5) * 0.06,
				variant: (k * 2 + Math.floor(f * 3)) % b.variants,
			};
			along += b.w * scale + gap;
		}
	});
	return out;
};
