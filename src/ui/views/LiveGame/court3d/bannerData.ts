// THE BANNERS IN THE RAFTERS AS BUILT IN BLENDER (see
// tools/court3d-arena/banners.py): a few cloth banners, each let hang its
// own way from a pole through its sleeve, and the pole with its knobs and
// the two cables up from it - what each says painted by the game (see
// arena.ts paintBanners) and laid on the cloth as it hangs (see bowlGl.ts).
//
// The file, little-endian:
//   header: "BNR\0", version, variants, cloth points, cloth indices,
//     hardware points, hardware indices (u32 each); the banner's width and
//     height (f32 each, feet)
//   each variant's cloth points (20 bytes): x, y, z (f32 each, feet round
//     the pole's middle: x along it, y out of the banner's face, z up), its
//     normal (i8 x 3) and its light (u8), where it is on the banner's
//     picture (u16 x 2, of 65535: across, down)
//   the cloth's indices (u16, the same for every variant), padded to 4
//   the hardware's points (28 bytes): x, y, z and the middle of its rod
//     (f32 x 3 each), its normal (i8 x 3), whether it stretches up to the
//     steel (u8: 255 if it does)
//   the hardware's indices (u16), padded to 4

export type Banners = {
	variants: number;
	points: number;
	// Feet: across its sleeve, down from its pole to its tail's point.
	w: number;
	h: number;
	cloth: Uint8Array;
	clothIndex: Uint16Array;
	hardPoints: number;
	hard: Uint8Array;
	hardIndex: Uint16Array;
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
	if (magic !== "BNR" || v.getUint32(4, true) !== 1) {
		throw new Error("not banners");
	}
	const variants = v.getUint32(8, true);
	const points = v.getUint32(12, true);
	const indices = v.getUint32(16, true);
	const hardPoints = v.getUint32(20, true);
	const hardIndices = v.getUint32(24, true);
	const w = v.getFloat32(28, true);
	const h = v.getFloat32(32, true);
	let at = 36;
	const take = (n: number) => {
		const out = buf.slice(at, at + n);
		at += n;
		return out;
	};
	const pad = (n: number) => n + ((4 - (n % 4)) % 4);
	const cloth = new Uint8Array(take(variants * points * CLOTH_STRIDE));
	const clothIndex = new Uint16Array(take(indices * 2));
	at += pad(indices * 2) - indices * 2;
	const hard = new Uint8Array(take(hardPoints * HARD_STRIDE));
	const hardIndex = new Uint16Array(take(hardIndices * 2));
	if (
		variants === 0 ||
		clothIndex.length !== indices ||
		hardIndex.length !== hardIndices
	) {
		throw new Error("banners cut short");
	}
	return {
		variants,
		points,
		w,
		h,
		cloth,
		clothIndex,
		hardPoints,
		hard,
		hardIndex,
	};
};

// (Fetched once a visit: bump v when banners.py's export is run again.)
const URL = "/img/arena/banners.bin?v=1";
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

// WHERE THEY HANG over the far side's upper deck, along the court: each
// banner's pole's middle (x, y, z, feet), how big it is (of as built), the
// way it is turned (radians, a little each way), and which of the variants
// it is - with the height the cables go up to.
export type BannerHung = {
	x: number;
	y: number;
	z: number;
	scale: number;
	yaw: number;
	variant: number;
};
export const hangBanners = (
	n: number,
	variants: number,
	w: number,
	at: { y: number; z: number; middle: number; across: number },
): BannerHung[] => {
	if (n === 0) {
		return [];
	}
	// As far apart as fits them all along the run, at most a banner and a
	// half's width - each smaller where they are crowded.
	const pitch = Math.min(w * 1.42, at.across / n);
	const scale = Math.min(1, (pitch * 0.86) / (w + 0.6));
	return Array.from({ length: n }, (_, i) => {
		const r = Math.sin((i + 1) * 12.9898) * 43758.5453;
		const f = r - Math.floor(r);
		return {
			x: at.middle + (i - (n - 1) / 2) * pitch,
			y: at.y,
			z: at.z,
			scale,
			yaw: (f - 0.5) * 0.06,
			variant: (i * 2 + Math.floor(f * 3)) % variants,
		};
	});
};
