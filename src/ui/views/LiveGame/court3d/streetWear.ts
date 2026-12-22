import type {
	Look,
	StreetBottom,
	StreetBottomStyle,
	StreetFit,
	StreetTop,
	StreetTopStyle,
} from "./figure.ts";
import type { STREET_DATA } from "./streetMesh.data.ts";

// A PLAYER'S STREET CLOTHES, MADE AS CLOTH: what he wears off the floor -
// out hurt on the bench, on the team's plane, in the locker room - a top
// and a bottom of the store's casual clothes (2K's, for their fit), each
// made in Blender and hung on the players' body as cloth
// (tools/court3d-body street.py), and baked for the court as his uniform is
// (streetwear.py: streetMesh.data.ts). Their points go after the officials'
// and the coaches' clothes' (see meshBody.ts loadMesh); each top with each
// bottom is drawn as what he wears of his own (see gpu/men.ts wears): the
// body's faces they do not hide, and their own - put together the first
// time a man wears them, not before.

// Which garment a point is in (see meshBody.ts GARB: the players' are
// 16 - 23, the officials' and the coaches' 24 - 31): tops from 32 (jackets
// 35 - 40, a shooting shirt worn over his uniform 41), bottoms from 48.
export const STREET_GARB = {
	tee: 32,
	crew: 33,
	hoodie: 34,
	track: 35,
	bomber: 36,
	puffer: 37,
	varsity: 38,
	denim: 39,
	vest: 40,
	shooter: 41,
	joggers: 48,
	jeans: 49,
	shorts: 50,
} as const;
// (And those made as one cloth with what is worn under them - the T-shirt a
// jean jacket hangs open over, a vest's long sleeves: where a point's paint
// number is under `at`, it is that, not the jacket - street.py inner_mark,
// how far in from the jacket's edge it is.)
export const STREET_INNER = {
	garbs: [STREET_GARB.denim, STREET_GARB.vest] as readonly number[],
	at: -0.1,
};
export const STREET_TOP_GARB = [32, 48] as const;
// (Of those, the jackets - painted as jackets are: see sculptGl.ts
// streetJacket.)
export const STREET_JACKET_GARB = [35, 41] as const;
export const STREET_BOTTOM_GARB = [48, 56] as const;
// HIS BOTTOM UNDER HIS TOP: sat down, his back rounded over his lap, the two
// meet in the crease of his hips - so his bottom is drawn as if so much
// further from the camera than it is (heights), from none so far up him to all
// of it from so far, where his top hangs over it (heights, at rest): under it,
// as his skin is under his jersey (see gpu/men.ts CLOTH_UNDER).
export const LAP_UNDER = { most: 0.012, from: 0.39, to: 0.42 } as const;
export type {
	StreetBottom,
	StreetBottomStyle,
	StreetFit,
	StreetTop,
	StreetTopStyle,
};
export const STREET_TOPS: readonly StreetTop[] = [
	"tee",
	"crew",
	"hoodie",
	"track",
	"bomber",
	"puffer",
	"varsity",
	"denim",
	"vest",
	"shooter",
];
// (Made with what they are worn over: a T-shirt, a long-sleeve - see
// street.py inner_mark.)
export const STREET_OVER: readonly StreetTop[] = ["denim", "vest"];
// (Made to be worn over his uniform - hung over its shorts, see street.py
// kit_shorts - not with street clothes: see figure.ts Outfit.over.)
export const STREET_KIT_TOPS: readonly StreetTop[] = ["shooter"];
export const STREET_BOTTOMS: readonly StreetBottom[] = [
	"joggers",
	"jeans",
	"shorts",
];
// How far their trousers stand off a thigh, over the knee, for his height
// (street.py BOTTOM against the body there): sat down, a hand on his knee,
// his arms folded or his hands clasped low rest on them so far out (see
// Court3D.tsx, poses.ts Body.over).
export const STREET_THIGH = 0.018;
// (To compare with the painted ones: localStorage court3dStreetCloth "0".)
export const STREET_ON = (() => {
	try {
		return globalThis.localStorage?.getItem("court3dStreetCloth") !== "0";
	} catch {
		return true;
	}
})();

// WHAT IS PAINTED WHERE ON THEM (heights): a bottom's waistband, so far
// down from its top (the fourth number on each of its points - see
// streetwear.py MARK); a sweatshirt's or a hoodie's ribbed collar, hem and
// cuffs, so far in from their edges (the third), and a T-shirt's stitched
// hem and sleeves' hems as the tee under his jersey has them (meshBody.ts
// TEE_HEM); a jogger's ribbed cuff; a hoodie's strings, so far either side
// of his middle, so long down him from his throat, so thick; its pocket
// (from so far over its hem, so tall, so wide at its foot and at its top,
// its openings slanting in from its sides so far).
export const STREET_PAINT = {
	band: 0.022,
	// A jacket's (tools/court3d-body street.py TOP): its collar standing up
	// from where a crew collar is cut (CREW: so high at his throat, so much
	// lower for each forward of his neck's middle) so tall; ribbed at its
	// hem and cuffs so tall; a zip down his middle so wide; a track jacket's
	// two stripes down each sleeve (each so wide, so far apart); a varsity's
	// snaps (so far apart up him, so big) and the stripes round its ribbing
	// (so far from its edge, so wide); a jean jacket's open front (so wide
	// either side of his middle at its top, so high, and at its hem, so
	// high), the seam across his chest and his back (so high), its
	// pockets' flaps (from so far from his middle, so wide, so tall, so far
	// below that seam). (Heights up him; his hips at hipU.)
	hipU: 0.4397,
	crew: [0.7275, 0.32],
	collar: {
		track: 0.03,
		bomber: 0.02,
		puffer: 0.037,
		varsity: 0.018,
		denim: 0.024,
		vest: 0.037,
	},
	ribs: {
		track: 0.014,
		bomber: 0.026,
		puffer: 0.012,
		varsity: 0.024,
		denim: 0.016,
		vest: 0.012,
	},
	zip: 0.0034,
	stripes: { wide: 0.0042, apart: 0.0072 },
	snaps: { apart: 0.05, r: 0.0036 },
	varsityStripes: [0.006, 0.0105, 0.0035],
	denim: {
		open: [0.024, 0.7116, 0.05, 0.4737],
		yoke: 0.668,
		flap: [0.045, 0.058, 0.024, 0.02],
	},
	// What else they are painted as (STREET_STYLE): a T-shirt's pocket over
	// his heart (from so far from his middle, so wide, its top so high, so
	// tall); a striped one's stripes (so far apart, so wide); a
	// quarter-zip's zip down to so high; a flannel's check (so far apart its
	// squares), the buttons down its front (so far apart, so big), its
	// chest pockets (so tall under their flaps), its cuffs (so tall); track
	// pants' two stripes down the outside of each leg (each so wide, so far
	// apart); a cargo's pocket on the outside of each thigh (from so far
	// down it to so far, of its length; so wide; its flap so tall); jeans'
	// front pockets (cut round from so far round him from his middle to so
	// far round it at their foot, so deep) and their back pockets (from so
	// far round him, so wide, so far under their band, so tall); chinos'
	// slanting in (from so far round him, so far round it at their foot,
	// so deep) and their back pockets' welts (from so far round him, so
	// wide, so far under their band). (Round him: so far for each radian of
	// the way round, hipR - and a flannel's check round his chest, chestR,
	// and round his arm, armR.)
	teePocket: [0.026, 0.054, 0.662, 0.06],
	teeStripes: [0.016, 0.006],
	quarterZip: 0.615,
	check: 0.05,
	buttons: [0.052, 0.0034],
	flannel: { pocket: 0.052, cuff: 0.028 },
	legStripes: [0.0045, 0.0085],
	cargo: [0.36, 0.72, 0.062, 0.024],
	jeans: { front: [0.06, 0.115, 0.05], back: [0.17, 0.064, 0.028, 0.07] },
	chinos: { front: [0.075, 0.118, 0.07], back: [0.178, 0.05, 0.045] },
	hipR: 0.085,
	chestR: 0.1,
	armR: 0.028,
	rib: 0.016,
	cuff: 0.024,
	strings: { apart: 0.013, from: 0.016, long: 0.085, thick: 0.0028 },
	pocket: { over: 0.02, tall: 0.085, foot: 0.088, top: 0.06, open: 0.028 },
	line: 0.0016,
} as const;

// What else each cut is painted as (see figure.ts StreetTopStyle): told to
// the paint as a number, a top's and 16 times a bottom's (0 as it is).
export const STREET_STYLE = {
	top: {
		pocket: 1,
		striped: 2,
		longSleeve: 3,
		zip: 4,
		quarterZip: 5,
		flannel: 6,
		printed: 7,
	},
	bottom: { trackPants: 1, cargo: 2, chinos: 3 },
} as const satisfies {
	top: Record<StreetTopStyle, number>;
	bottom: Record<StreetBottomStyle, number>;
};

// Told to the paint for him (uOpt: see meshGl.ts MESH_PAINT, staffWear.ts
// staffOpt): street clothes (4), a hoodie's strings' color - or what a
// jacket is worn over's (0xRRGGBB and 1 more; 0 none) - and what else his
// top and his bottom are painted as (STREET_STYLE).
export const STREET_CODE = 4;
const hexOf = (c: string | undefined) => {
	const m = c ? /^#?([\da-f]{6})$/i.exec(c.trim()) : null;
	return m ? Number.parseInt(m[1]!, 16) + 1 : 0;
};
const opts = new WeakMap<Look, number[]>();
export const streetOpt = (look: Look): number[] => {
	let o = opts.get(look);
	if (!o) {
		// (A top worn over his kit is painted as the same top would be.)
		const fit = look.outfit?.street;
		const topStyle = (fit ?? look.outfit?.over)?.topStyle;
		o = [
			0,
			STREET_CODE,
			hexOf(look.outfit?.strings ?? look.outfit?.under),
			(topStyle ? STREET_STYLE.top[topStyle] : 0) +
				16 * (fit?.bottomStyle ? STREET_STYLE.bottom[fit.bottomStyle] : 0),
		];
		opts.set(look, o);
	}
	return o;
};

// THEIR POINTS AND FACES, UNPACKED (none if the body was baked again since
// they were: they are made for its points and faces as they were - see
// staffWear.ts staffOf).
type Data = typeof STREET_DATA;
export type StreetGarment = Data["garments"][number];
export type StreetMesh = {
	n: number;
	counts: Uint8Array;
	bone: Uint8Array;
	weightQ: Uint8Array;
	localQ: Int16Array;
	face: Int16Array;
	paintQ: Int16Array;
	shade: Uint8Array;
	// Which garments hide each face of the body (a bit each, in `garments`'
	// order).
	hide: Uint32Array;
	tris: Uint16Array;
	kind: Uint8Array;
	garments: readonly StreetGarment[];
	ranges: Data["ranges"];
};
const unpack = <T>(b64: string, make: (buf: ArrayBuffer) => T): T => {
	const bin = atob(b64);
	const buf = new ArrayBuffer(bin.length);
	const u8 = new Uint8Array(buf);
	for (let i = 0; i < bin.length; i++) {
		u8[i] = bin.charCodeAt(i);
	}
	return make(buf);
};
const sumOf = (h: number, a: ArrayLike<number>, n: number) => {
	for (let i = 0; i < n; i++) {
		h = (Math.imul(h, 31) + (a[i]! & 0xffff)) >>> 0;
	}
	return h;
};
export const streetOf = (
	D: Data,
	body: { tris: Uint16Array; local: Int16Array; counts: Uint8Array },
): StreetMesh | undefined => {
	const { points, faces, sum } = D.body;
	if (body.counts.length < points || body.tris.length < faces * 3) {
		return undefined;
	}
	let entries = 0;
	for (let i = 0; i < points; i++) {
		entries += body.counts[i]!;
	}
	const h = sumOf(sumOf(0, body.tris, faces * 3), body.local, entries * 3);
	if (h !== sum) {
		return undefined;
	}
	const counts = unpack(D.counts, (b) => new Uint8Array(b));
	return {
		n: counts.length,
		counts,
		bone: unpack(D.bone, (b) => new Uint8Array(b)),
		weightQ: unpack(D.weight, (b) => new Uint8Array(b)),
		localQ: unpack(D.local, (b) => new Int16Array(b)),
		face: unpack(D.face, (b) => new Int16Array(b)),
		paintQ: unpack(D.paint, (b) => new Int16Array(b)),
		shade: unpack(D.shade, (b) => new Uint8Array(b)),
		hide: unpack(D.hide, (b) => new Uint32Array(b)),
		tris: unpack(D.tris, (b) => new Uint16Array(b)),
		kind: unpack(D.kind, (b) => new Uint8Array(b)),
		garments: D.garments,
		ranges: D.ranges,
	};
};
// The faces of him in a top and a bottom: those of the body in `bare` (each
// face of it, in all the mesh's faces) they leave showing, and their own -
// their points from `from` on. (And each face of the mesh shown in them or
// not, and the last of their points: see meshBody.ts meshPoints.)
export const streetFaces = (
	s: StreetMesh,
	worn: readonly StreetGarment[],
	all: { tris: Uint16Array; kind: Uint8Array },
	bare: (t: number) => boolean,
	from: number,
	T: number,
): { tris: Uint16Array; kind: Uint8Array; shown: Uint8Array; upTo: number } => {
	let bits = 0;
	let upTo = 0;
	for (const g of worn) {
		bits |= 1 << s.garments.indexOf(g);
		const [a, n] = s.ranges[g].points;
		upTo = Math.max(upTo, from + a + n);
	}
	bits >>>= 0;
	const seen = (t: number) =>
		t < s.hide.length && bare(t) && (s.hide[t]! & bits) === 0;
	let n = 0;
	for (let t = 0; t < T; t++) {
		n += seen(t) ? 1 : 0;
	}
	for (const g of worn) {
		n += s.ranges[g].faces[1];
	}
	const tris = new Uint16Array(n * 3);
	const kind = new Uint8Array(n);
	const shown = new Uint8Array(all.kind.length);
	let k = 0;
	for (let t = 0; t < T; t++) {
		if (seen(t)) {
			tris.set(all.tris.subarray(t * 3, t * 3 + 3), k * 3);
			kind[k] = all.kind[t]!;
			shown[t] = 1;
			k += 1;
		}
	}
	// (Their faces are the last of all the mesh's: see meshBody.ts loadMesh.)
	const at = all.kind.length - s.kind.length;
	for (const g of worn) {
		const [a, c] = s.ranges[g].faces;
		shown.fill(1, at + a, at + a + c);
		for (let t = a; t < a + c; t++) {
			for (let j = 0; j < 3; j++) {
				tris[k * 3 + j] = s.tris[t * 3 + j]! + from;
			}
			kind[k] = s.kind[t]!;
			k += 1;
		}
	}
	return { tris, kind, shown, upTo };
};
