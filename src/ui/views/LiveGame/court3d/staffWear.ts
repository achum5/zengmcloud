import type { Look, StaffCloth } from "./figure.ts";

// THE OFFICIALS' AND THE HEAD COACHES' CLOTHES, MADE AS CLOTH: an
// official's shirt and trousers, a coach's suit (its jacket, his shirt's
// collar, his trousers) or his quarter-zip - each made in Blender and hung
// on the players' body as cloth (tools/court3d-body staff.py), and baked
// for the court as his uniform is (staffwear.py: staffMesh.data.ts). Their
// points go after the body's and his uniform's (see meshBody.ts loadMesh);
// each outfit is drawn as what he wears of his own (see gpu/men.ts wears):
// the body's faces it does not hide, and its garments'.

// Which garment a point is in (see meshBody.ts GARB: the players' are
// 16 - 23).
export const STAFF_GARB = {
	trousers: 24,
	refShirt: 25,
	jacket: 26,
	quarterZip: 27,
	collar: 28,
} as const;
// What he is drawn in (see gpu/men.ts: 0 out of his uniform, 1 in it).
export const STAFF_WEAR: Record<StaffCloth, number> = {
	ref: 2,
	suit: 3,
	quarterZip: 4,
};
export const STAFF_CLOTHS = ["ref", "suit", "quarterZip"] as const;
// (To compare with the painted ones: localStorage court3dStaffCloth "0".)
export const STAFF_ON = (() => {
	try {
		return globalThis.localStorage?.getItem("court3dStaffCloth") !== "0";
	} catch {
		return true;
	}
})();

// WHAT IS PAINTED WHERE ON THEM (the fourth number on each of their points
// - see staffwear.py MARK - heights): his belt, so far down from the top
// of his trousers; an official's V-neck trimmed so far from its edge, a
// band of each of its colors; a lapel's outer edge, a crease this wide.
export const STAFF_PAINT = {
	belt: 0.016,
	trim: 0.0075,
	lapelEdge: 0.0018,
} as const;
// A SUIT'S SHIRT FRONT AND TIE (heights, from the top of his jersey's
// neckline - see staff.py collar): his collar's front comes down to the top
// of his tie's knot, so far under it - his neck bare above it; the knot so
// tall, so wide at its top and at its foot (half widths); the tie under it
// so wide where it comes out of it, wider down him so much a foot, no wider
// than so much; each of his collar's points out and down from beside the
// knot this far, its edge a line so wide.
export const STAFF_TIE = {
	knotAt: 0.006,
	knot: 0.016,
	knotTop: 0.0105,
	knotFoot: 0.0065,
	blade: 0.0072,
	widens: 0.07,
	widest: 0.0185,
	point: 0.026,
	pointLine: 0.0016,
} as const;
// How far their trousers stand off a thigh, over the knee, for his height
// (staff.py T_LEG against the body there): a hand rests on them so far out
// (see crew.ts crewBody).
export const STAFF_OVER = 0.016;

// Told to the paint for him (uOpt: see meshGl.ts MESH_PAINT): which
// outfit (1 an official's, 2 a suit, 3 a quarter-zip), and two colors
// (0xRRGGBB and 1 more; 0 none) - an official's V-neck's first two (its
// third his trim's: see crew.ts refDress), a suit's check and pinstripe.
const CODE: Record<StaffCloth, number> = { ref: 1, suit: 2, quarterZip: 3 };
const hexOf = (c: string | undefined) => {
	const m = c ? /^#?([\da-f]{6})$/i.exec(c.trim()) : null;
	return m ? Number.parseInt(m[1]!, 16) + 1 : 0;
};
const opts = new WeakMap<Look, number[]>();
export const staffOpt = (look: Look): number[] => {
	let o = opts.get(look);
	if (!o) {
		const fit = look.outfit;
		const cloth = fit?.cloth;
		o = [
			0,
			cloth ? CODE[cloth] : 0,
			hexOf(cloth === "suit" ? fit?.check : fit?.neckTrim?.[0]),
			hexOf(cloth === "suit" ? fit?.pin : fit?.neckTrim?.[1]),
		];
		opts.set(look, o);
	}
	return o;
};

// THEIR POINTS AND FACES, UNPACKED (none if the body was baked again since
// they were: they are made for its points and faces as they were).
// (The same of any set of clothes baked the same way: see ownKit.ts.)
export type ClothData = {
	body: { points: number; faces: number; sum: number };
	garments: readonly string[];
	outfits: Record<string, readonly string[]>;
	ranges: Record<
		string,
		{ points: readonly number[]; faces: readonly number[] }
	>;
	counts: string;
	bone: string;
	weight: string;
	local: string;
	tris: string;
	kind: string;
	face: string;
	paint: string;
	shade: string;
	hide: string;
};
export type StaffMesh = {
	n: number;
	counts: Uint8Array;
	bone: Uint8Array;
	// (Each point's weights as bytes, and where it is in each piece's frame
	// in the body's steps - as bodyMesh.data.ts has them.)
	weightQ: Uint8Array;
	localQ: Int16Array;
	face: Int16Array;
	paintQ: Int16Array;
	shade: Uint8Array;
	// Which garments hide each face of the body (a bit each, in `garments`'
	// order).
	hide: Uint8Array;
	tris: Uint16Array;
	kind: Uint8Array;
	garments: ClothData["garments"];
	ranges: ClothData["ranges"];
	outfits: ClothData["outfits"];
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
// (The body they were made on, its faces' corners and its points' places
// in their pieces: the same at the start of this one - see staffwear.py
// body_sum - with nothing, or more of it, after.)
const sumOf = (h: number, a: ArrayLike<number>, n: number) => {
	for (let i = 0; i < n; i++) {
		h = (Math.imul(h, 31) + (a[i]! & 0xffff)) >>> 0;
	}
	return h;
};
export const staffOf = (
	D: ClothData,
	body: { tris: Uint16Array; local: Int16Array; counts: Uint8Array },
): StaffMesh | undefined => {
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
		hide: unpack(D.hide, (b) => new Uint8Array(b)),
		tris: unpack(D.tris, (b) => new Uint16Array(b)),
		kind: unpack(D.kind, (b) => new Uint8Array(b)),
		garments: D.garments,
		ranges: D.ranges,
		outfits: D.outfits,
	};
};
// The faces of him in an outfit: those of the body in `bare` (each face of
// it, in all the mesh's faces: not his uniform's own) the outfit leaves
// showing, and its garments' own - their points from `from` on, their faces
// so many (`after`) after the body's.
export const outfitFaces = (
	s: StaffMesh,
	cloth: string,
	all: { tris: Uint16Array; kind: Uint8Array },
	bare: (t: number) => boolean,
	from: number,
	after = 0,
): { tris: Uint16Array; kind: Uint8Array; shown: Uint8Array } => {
	const worn = s.outfits[cloth]!;
	let bits = 0;
	for (const g of worn) {
		bits |= 1 << s.garments.indexOf(g);
	}
	// (A body baked with more after it than these were made on: none of
	// that.)
	const T = all.kind.length;
	const seen = (t: number) =>
		t < s.hide.length && bare(t) && (s.hide[t]! & bits) === 0;
	let n = 0;
	for (let t = 0; t < T; t++) {
		n += seen(t) ? 1 : 0;
	}
	for (const g of worn) {
		n += s.ranges[g]!.faces[1]!;
	}
	const tris = new Uint16Array(n * 3);
	const kind = new Uint8Array(n);
	// (And each face of the mesh - the body's, then theirs - shown in it or
	// not: see meshBody.ts meshPoints.)
	const shown = new Uint8Array(T + after + s.kind.length);
	let k = 0;
	for (let t = 0; t < T; t++) {
		if (seen(t)) {
			tris.set(all.tris.subarray(t * 3, t * 3 + 3), k * 3);
			kind[k] = all.kind[t]!;
			shown[t] = 1;
			k += 1;
		}
	}
	for (const g of worn) {
		const [a, c] = s.ranges[g]!.faces as [number, number];
		shown.fill(1, T + after + a, T + after + a + c);
		for (let t = a; t < a + c; t++) {
			for (let j = 0; j < 3; j++) {
				tris[k * 3 + j] = s.tris[t * 3 + j]! + from;
			}
			kind[k] = s.kind[t]!;
			k += 1;
		}
	}
	return { tris, kind, shown };
};
