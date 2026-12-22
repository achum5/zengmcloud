// HIS BEARD, REAL HAIR ON HIS HEAD (a drawn head's - see headGeo.ts
// CARTOON): not drawn on his face, but grown out of his own skin there, in
// layers (fur shells, as his hair is - see gpu/beard3d.ts), so that it
// stands off his face as thick as a beard of its kind is, goes round under
// his jaw back toward his throat as a real one does, and a long one hangs
// off his chin.
//
// Where it grows, from in front, is faces.js's own drawing of it: his
// beard's outline as drawn, on his face as drawn. What faces.js cannot
// draw - how thick it is, how far round under his jaw and back along his
// cheek it goes, how long it hangs, how dense - is the real style each
// drawing is of (BEARDS), worked out by looking at each of them.

import { HEAD_MID, HEAD_POINT, type HeadMesh } from "./headGeo.ts";

// A REAL STYLE OF BEARD (faces.js units: his head is 400 of them crown to
// chin, as a man's is 232 mm - so 1.7 of them a millimeter):
// - `len`: how far it stands off his face (stubble 2 - 3, a trimmed
//   goatee 6 - 8, a full beard 10 - 14, a big one 18);
// - `under`: how far round under his jaw it goes, back from his jawline
//   toward his throat (a full beard to two fingers over his Adam's apple,
//   55; a goatee round under his chin, 20; a chin strap, 10);
// - `side`: how far back round the side of his face from his outline as
//   drawn (sideburns and the beard along his jaw to in front of his ear);
// - `hang`: how far a long one hangs below his chin, and its shape there
//   (round, to a point, or square across), how wide across;
// - `thin`: wispy, not dense - a young man's first beard (drawn as lines);
// - `curly`: tightly curled whatever his hair (drawn with a curly edge);
// - `braids`: so many braids hanging off his chin, each with a bead.
export type BeardStyle = {
	name: string;
	len: number;
	under: number;
	side?: number;
	hang?: { len: number; shape: "round" | "point" | "square"; wide?: number };
	thin?: boolean;
	curly?: boolean;
	braids?: number;
};
const S = (
	name: string,
	len: number,
	under: number,
	more: Partial<BeardStyle> = {},
): BeardStyle => ({ name, len, under, ...more });
const round = (len: number, wide = 75) =>
	({ len, shape: "round", wide }) as const;
const point = (len: number, wide = 55) =>
	({ len, shape: "point", wide }) as const;
const square = (len: number, wide = 45) =>
	({ len, shape: "square", wide }) as const;

// Each of faces.js's facial hair drawings, the beard it is of.
const FULL = 55;
const CHIN = 22;
export const BEARDS: Record<string, BeardStyle> = {
	// Full beards (cheeks, jaw, chin and mustache, all one).
	"beard-point": S("long full beard trimmed to a point", 13, FULL, {
		hang: point(62, 70),
	}),
	beard1: S("full beard, grown out", 13, FULL, { hang: round(20) }),
	beard2: S("short full beard", 10, FULL, { hang: round(10) }),
	beard3: S("big bushy full beard", 18, FULL + 5, {
		hang: round(40, 80),
		curly: true,
	}),
	beard4: S("short boxed beard", 8, FULL - 5, { hang: round(6, 60) }),
	beard5: S("full beard, a beaded braid off the chin", 12, FULL, {
		hang: round(10, 55),
		braids: 1,
	}),
	beard6: S("full beard, three beaded braids off the chin", 12, FULL, {
		hang: round(10, 60),
		braids: 3,
	}),
	"honest-abe": S("chin curtain, no mustache (Shenandoah)", 13, FULL, {
		hang: round(10, 70),
	}),
	"honest-abe-stache": S("full chin curtain with a mustache", 13, FULL, {
		hang: round(10, 70),
	}),
	// Chin straps: a line along his jaw, ear to ear.
	"chin-strap": S("chin strap", 5, 10),
	"chin-strapStache": S("chin strap and mustache", 5, 10),
	// Circle beards and full goatees (mustache and chin, round his mouth).
	fullgoatee: S("circle beard", 8, CHIN + 4, { hang: round(4, 40) }),
	fullgoatee2: S("full circle beard", 9, CHIN + 6, { hang: round(6, 45) }),
	fullgoatee3: S("wide extended goatee", 9, CHIN + 8, { hang: round(6, 55) }),
	fullgoatee4: S("full goatee to a point", 9, CHIN + 4, {
		hang: point(20, 40),
	}),
	fullgoatee5: S("full goatee, a beaded braid off the chin", 9, CHIN + 4, {
		braids: 1,
	}),
	fullgoatee6: S("full goatee, three beaded braids off the chin", 9, CHIN + 4, {
		braids: 3,
	}),
	wilt: S("boxed full goatee", 10, CHIN + 8, { hang: square(8) }),
	"wilt-sideburns-long": S("boxed full goatee, long sideburns", 10, CHIN + 8, {
		hang: square(8),
	}),
	"wilt-sideburns-short": S(
		"boxed full goatee, short sideburns",
		10,
		CHIN + 8,
		{ hang: square(8) },
	),
	// Goatees on his chin alone, and with a mustache apart from them.
	goatee1: S("chin puff", 7, CHIN),
	"goatee1-stache": S("chin puff and mustache", 7, CHIN),
	goatee2: S("round chin goatee", 8, CHIN, { hang: round(5, 25) }),
	goatee3: S("pointed chin tuft", 6, CHIN - 6, { hang: point(18, 18) }),
	goatee4: S("chin bar", 7, CHIN),
	"goatee4-stache": S("chin bar and mustache", 7, CHIN),
	goatee5: S("full curly chin goatee", 10, CHIN + 4, {
		hang: round(8, 35),
		curly: true,
	}),
	goatee6: S("mustache, soul patch and chin puff", 7, CHIN),
	goatee7: S("chin line under the chin", 5, CHIN - 4),
	goatee8: S("soul patch and chin line", 5, CHIN - 4),
	goatee9: S("chin line with a little pointed tuft", 5, CHIN - 4, {
		hang: point(8, 14),
	}),
	goatee10: S("soul patch and pointed chin goatee", 6, CHIN - 4, {
		hang: point(8, 25),
	}),
	goatee11: S("Van Dyke", 7, CHIN - 4, { hang: point(10, 25) }),
	goatee12: S("chin goatee", 8, CHIN, { hang: round(5, 25) }),
	goatee15: S("mustache and long pointed goatee", 7, CHIN - 6, {
		hang: point(20, 20),
	}),
	goatee16: S("musketeer: mustache, soul patch, pointed goatee", 7, CHIN - 6, {
		hang: point(18, 20),
	}),
	goatee17: S("billy goat tuft", 6, CHIN - 8, { hang: point(20, 16) }),
	goatee18: S("soul patch and chin bar", 7, CHIN),
	goatee19: S("mustache, soul patch and chin bar", 7, CHIN),
	"goatee-thin": S("wispy chin hair", 3, CHIN - 6, { thin: true }),
	"goatee-thin-stache": S("wispy chin hair and mustache", 3, CHIN - 6, {
		thin: true,
	}),
	// Horseshoe mustaches (down either side of his mouth to his jaw).
	harley1: S("horseshoe mustache", 7, 8),
	"harley1-sb-1": S("horseshoe mustache and mutton sideburns", 7, 8),
	"harley1-sb-2": S("horseshoe mustache and long sideburns", 7, 8),
	harley2: S("horseshoe mustache and soul patch", 7, 8),
	"harley2-sb-1": S("horseshoe, soul patch and mutton sideburns", 7, 8),
	"harley2-sb-2": S("horseshoe, soul patch and long sideburns", 7, 8),
	harly3: S("horseshoe mustache and chin goatee", 7, CHIN - 4),
	"harly3-sb-1": S("horseshoe, chin goatee and mutton sideburns", 7, CHIN - 4),
	"harly3-sb-2": S("horseshoe, chin goatee and long sideburns", 7, CHIN - 4),
	// Big chops down his cheeks round to his chin (Wolverine), and with a
	// goatee, a mustache: all but a full beard.
	logan: S("chops round to the chin, chin shaved", 13, FULL - 10),
	loganGoatee2: S("chops and goatee, no mustache", 13, FULL),
	loganGoatee2Stache: S("full beard, chops and goatee", 13, FULL),
	loganGoatee3: S("chops and a pointed goatee", 13, FULL, {
		hang: point(16, 22),
	}),
	loganGoatee3soul: S("chops, soul patch, pointed goatee", 13, FULL, {
		hang: point(16, 22),
	}),
	loganGoatee3soulStache: S("full beard with a pointed goatee", 13, FULL, {
		hang: point(16, 22),
	}),
	loganSoul: S("chops round to the chin and soul patch", 13, FULL - 10),
	// Mutton chops (wide sideburns down his cheeks, chin shaved), and with
	// a mustache joining them ("friendly"), a goatee, a soul patch.
	mutton: S("mutton chops", 12, 40),
	muttonGoatee1: S("mutton chops and chin goatee", 12, 40),
	muttonGoatee1Stache: S("mutton chops, mustache and chin goatee", 12, 40),
	muttonGoatee2: S("mutton chops and pointed goatee", 12, 40, {
		hang: point(10, 22),
	}),
	muttonGoatee2Stache: S("mutton chops, mustache, pointed goatee", 12, 40, {
		hang: point(10, 22),
	}),
	muttonGoatee5: S("mutton chops and full curly chin", 12, FULL, {
		hang: round(6, 40),
		curly: true,
	}),
	muttonGoatee5Stache: S("full curly beard", 12, FULL, {
		hang: round(6, 40),
		curly: true,
	}),
	muttonSoul: S("mutton chops and soul patch", 12, 40),
	muttonStache: S("friendly mutton chops", 12, 40),
	muttonStacheSoul: S("friendly mutton chops and soul patch", 12, 40),
	// Beards worn low, along under his jaw (cheeks shaved).
	neckbeard: S("chin curtain worn low", 10, FULL + 10),
	neckbeard2: S("chin curtain worn low, mustache", 10, FULL + 10),
	neckbeard2SB1: S("low chin curtain, mustache, sideburns", 10, FULL + 10),
	neckbeard2SB2: S("low chin curtain, mustache, long sideburns", 10, FULL + 10),
	neckbeardSB1: S("low chin curtain and sideburns", 10, FULL + 10),
	neckbeardSB2: S("low chin curtain and long sideburns", 10, FULL + 10),
	// Mustaches.
	mustache1: S("chevron mustache", 6, 0),
	mustache1SB1: S("chevron mustache and mutton chops", 7, 20),
	mustache1SB2: S("chevron mustache and sideburns", 6, 0),
	"mustache-thin": S("wispy young mustache", 3, 0, { thin: true }),
	// Sideburns, soul patches.
	sideburns1: S("long flared sideburns", 7, 0),
	sideburns2: S("mutton sideburns", 8, 10),
	sideburns3: S("long narrow sideburns", 6, 0),
	soul: S("soul patch", 5, 0),
	"soul-stache": S("mustache and soul patch", 5, 0),
};
export const beardOf = (id: string | undefined) =>
	id && id !== "none" ? BEARDS[id] : undefined;

// HIS BEARD AS MADE (in the worker - see headWorker.ts, handed to the page
// with his head):
// - `chart`: where it grows and how much of a long one's hang there is, a
//   byte each (density, hang) a pixel, `step` faces.js units each from
//   `x0`, `y0` (his face's middle 0 0, as his meshes' points are). His face
//   as drawn, from in front; round the sides and under his jaw, beyond his
//   outline as drawn, as far out as round his head from it (see chartAt).
// - each of his head's meshes' triangles it is on, its points: where (3),
//   which way they face (3), where on `chart` (2).
// - its color (0 - 255), and the style it is.
export type HeadBeard = {
	chart: {
		w: number;
		h: number;
		x0: number;
		y0: number;
		step: number;
		data: Uint8Array;
	};
	lods: { points: Float32Array; idx: Uint16Array }[];
	color: readonly [number, number, number];
	id: string;
	// Curled tight (his hair is, or his beard is drawn so).
	coil: boolean;
	// Braids off his chin (see BeardStyle `braids`, gpu/beard3d.ts): the
	// top of each (x y z, faces.js units), how long, and their beads'
	// color (0 - 255: as drawn - his team's).
	braids?: {
		at: readonly (readonly [number, number, number])[];
		len: number;
		bead: readonly [number, number, number];
	};
};
export const BEARD_POINT = 8;
// (Braids: so far apart across his chin; so long, from in his beard to
// their tips - see tools/heads/beard/braid.py.)
const BRAID_APART = 30;
const BRAID_LEN = 78;

// What of his head it is built from (see headGeo.ts field): his drawing's
// beard by itself, where it is drawn (0 - 255; a picture at `scale` pixels
// a faces.js unit from `x0`, `y0` - the drawing's own corner) and its color
// there (RGBA); his shape as worked out (where he is - 1 inside, his edge
// and the way in from it, the middle of him front to back).
export type BeardSource = {
	id: string;
	coil: boolean;
	color: readonly [number, number, number];
	mask: {
		w: number;
		h: number;
		x0: number;
		y0: number;
		scale: number;
		a: Uint8Array;
		rgba?: Uint8ClampedArray;
	};
};
export type BeardShape = {
	w: number;
	h: number;
	x0: number;
	y0: number;
	scale: number;
	sdf: Float32Array;
	gx: Float32Array;
	gy: Float32Array;
	zm: Float32Array;
	// (How far forward the back edge of his jaw is, each row, where he is
	// widest forward of it - a real head: a beard goes back to it.)
	jawZ?: Float32Array;
};

// THE CHART'S EXTENT: across his face and beyond it, from a little over
// his cheekbones down to well under his chin (faces.js units from the
// middle of his face).
const CHART = { x0: -235, x1: 235, y0: -30, y1: 345, step: 2.5 };
// (Round the side of his head from his outline, as standard: sideburns, a
// beard along his jaw - to in front of his ears.)
const SIDE = 14;
// (A full one - as far in under his jaw as this, or more - goes back to the
// back edge of it, where a line of one stays a line; in front of his ear
// not up to it, down to under its lobe.)
const JAW_FULL = 40;
const EAR_ROOM = { by: 12, y0: 75, y1: 100 };
// (A beard's outline softened over so much: hair thins out at its edge.)
const EDGE_SOFT = 3.2;
// (See chartAt.)
const EDGE_WIDE = 3;
const EDGE_NEAR = 45;
// (A drawn line of a wispy one - see `thin` - spread over so much: the hair
// between its lines.)
const THIN_SPREAD = 4.5;
// (What is drawn at his outline - or this near it, either side - goes on
// round past it: drawn a little out from a narrow head, a little in from a
// wide one.)
const AT_EDGE = 10;

const sampler = (
	w: number,
	h: number,
	x0: number,
	y0: number,
	scale: number,
) => {
	return (f: ArrayLike<number>, X: number, Y: number) => {
		const fx = Math.min(w - 1, Math.max(0, (X - x0) * scale - 0.5));
		const fy = Math.min(h - 1, Math.max(0, (Y - y0) * scale - 0.5));
		const xa = Math.floor(fx);
		const ya = Math.floor(fy);
		const xb = Math.min(w - 1, xa + 1);
		const yb = Math.min(h - 1, ya + 1);
		const tx = fx - xa;
		const ty = fy - ya;
		return (
			(f[ya * w + xa]! * (1 - tx) + f[ya * w + xb]! * tx) * (1 - ty) +
			(f[yb * w + xa]! * (1 - tx) + f[yb * w + xb]! * tx) * ty
		);
	};
};
const smooth = (t: number) => {
	const c = t < 0 ? 0 : t > 1 ? 1 : t;
	return c * c * (3 - 2 * c);
};
const blur = (src: Float32Array, w: number, h: number, sigma: number) => {
	const r = Math.max(1, Math.ceil(sigma * 2.5));
	const k = new Float32Array(r * 2 + 1);
	let sum = 0;
	for (let i = -r; i <= r; i++) {
		k[i + r] = Math.exp((-i * i) / (2 * sigma * sigma));
		sum += k[i + r]!;
	}
	for (let i = 0; i < k.length; i++) {
		k[i]! /= sum;
	}
	const mid = new Float32Array(w * h);
	const out = new Float32Array(w * h);
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			let a = 0;
			for (let i = -r; i <= r; i++) {
				const xx = Math.min(w - 1, Math.max(0, x + i));
				a += src[y * w + xx]! * k[i + r]!;
			}
			mid[y * w + x] = a;
		}
	}
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			let a = 0;
			for (let i = -r; i <= r; i++) {
				const yy = Math.min(h - 1, Math.max(0, y + i));
				a += mid[yy * w + x]! * k[i + r]!;
			}
			out[y * w + x] = a;
		}
	}
	return out;
};

// How much of a long one's hang there is so far across his chin (faces.js
// units from his middle).
export const hangAcross = (style: BeardStyle, x: number) => {
	const g = style.hang;
	if (!g) {
		return 0;
	}
	const t = Math.abs(x) / (g.wide ?? 60);
	if (t >= 1) {
		return 0;
	}
	return g.shape === "point"
		? (1 - t) ** 1.3
		: g.shape === "square"
			? 1 - smooth((t - 0.75) / 0.25)
			: Math.sqrt(1 - t * t);
};

// HIS BEARD'S CHART (see HeadBeard): from in front, as drawn; past his
// outline - round the sides of his head and under his jaw - as far out from
// it as that point is round his head from it, so much of what is drawn at
// his outline there as reaches so far round (see BeardStyle `side`,
// `under`).
const chartOf = (src: BeardSource, shape: BeardShape, style: BeardStyle) => {
	const { x0, y0, step } = CHART;
	const w = Math.round((CHART.x1 - x0) / step);
	const h = Math.round((CHART.y1 - y0) / step);
	const M = src.mask;
	const atM = sampler(M.w, M.h, M.x0 - HEAD_MID.x, M.y0 - HEAD_MID.y, M.scale);
	const atS = sampler(
		shape.w,
		shape.h,
		shape.x0 - HEAD_MID.x,
		shape.y0 - HEAD_MID.y,
		shape.scale,
	);
	// His beard as drawn, alone (not the beads on it: see braids): 0 - 1.
	let hairA: Uint8Array | Float32Array = M.a;
	if (M.rgba) {
		const c = src.color;
		const f = new Float32Array(M.w * M.h);
		for (let i = 0; i < f.length; i++) {
			const r = M.rgba[i * 4]!;
			const g = M.rgba[i * 4 + 1]!;
			const b = M.rgba[i * 4 + 2]!;
			const far = Math.hypot(r - c[0], g - c[1], b - c[2]);
			f[i] = (M.a[i]! / 255) * (1 - smooth((far - 50) / 40));
		}
		hairA = f;
	}
	const k = M.rgba ? 1 : 1 / 255;
	const drawn = new Float32Array(w * h);
	const inside = new Uint8Array(w * h);
	for (let j = 0; j < h; j++) {
		for (let i = 0; i < w; i++) {
			const X = x0 + (i + 0.5) * step;
			const Y = y0 + (j + 0.5) * step;
			drawn[j * w + i] = Math.min(1, atM(hairA, X, Y) * k);
			inside[j * w + i] = atS(shape.sdf, X, Y) > 0 ? 1 : 0;
		}
	}
	// (Wispy: the hair between its drawn lines.)
	let D = style.thin
		? blur(drawn, w, h, THIN_SPREAD / step).map((v) => Math.min(1, v * 2.4))
		: drawn;
	D = blur(D, w, h, EDGE_SOFT / step);
	// Drawn at his outline (or near it, either side): how much, each pixel
	// of it.
	const near = Math.ceil(AT_EDGE / step);
	const edge: number[] = [];
	for (let j = 1; j < h - 1; j++) {
		for (let i = 1; i < w - 1; i++) {
			const o = j * w + i;
			if (
				inside[o] &&
				(!inside[o - 1] || !inside[o + 1] || !inside[o - w] || !inside[o + w])
			) {
				let most = 0;
				for (let dj = -near; dj <= near; dj++) {
					for (let di = -near; di <= near; di++) {
						if (di * di + dj * dj > near * near) {
							continue;
						}
						const jj = j + dj;
						const ii = i + di;
						if (jj >= 0 && ii >= 0 && jj < h && ii < w) {
							most = Math.max(most, D[jj * w + ii]!);
						}
					}
				}
				if (most > 0.02) {
					edge.push(i, j, most);
				}
			}
		}
	}
	const data = new Uint8Array(w * h * 2);
	const side = style.side ?? SIDE;
	// (As far round again as his outline is forward of the back edge of his
	// jaw - see BeardShape jawZ.)
	const behind = new Float32Array(edge.length / 3);
	const { jawZ } = shape;
	if (jawZ && style.under >= JAW_FULL) {
		for (let e = 0; e < edge.length; e += 3) {
			const X = x0 + (edge[e]! + 0.5) * step;
			const Y = y0 + (edge[e + 1]! + 0.5) * step;
			const row = Math.floor((Y + HEAD_MID.y - shape.y0) * shape.scale);
			const z = jawZ[Math.max(0, Math.min(jawZ.length - 1, row))]!;
			const room =
				EAR_ROOM.by *
				(1 - smooth((Y - EAR_ROOM.y0) / (EAR_ROOM.y1 - EAR_ROOM.y0)));
			behind[e / 3] = Math.max(-room, atS(shape.zm, X, Y) - z - room);
		}
	}
	const reachMost =
		Math.max(side + behind.reduce((a, b) => Math.max(a, b), 0), style.under) +
		8;
	// (The bottom of his chin, at his middle: where a long one hangs from.)
	let chinY = -Infinity;
	for (let j = h - 1; j >= 0 && chinY === -Infinity; j--) {
		const i = Math.floor(w / 2);
		if (inside[j * w + i] || inside[j * w + i - 1]) {
			chinY = y0 + (j + 1) * step;
		}
	}
	for (let j = 0; j < h; j++) {
		for (let i = 0; i < w; i++) {
			const o = j * w + i;
			const X = x0 + (i + 0.5) * step;
			const Y = y0 + (j + 0.5) * step;
			let d = 0;
			let hang = 0;
			if (inside[o]) {
				d = D[o]!;
				// (Hanging from the bottom of his face - most at his chin's
				// foot.)
				hang = smooth((Y - (chinY - 75)) / 65);
			} else {
				// The nearest of his outline drawn on: how far round from it
				// this is, and which way.
				let best = Infinity;
				let bi = -1;
				for (let e = 0; e < edge.length; e += 3) {
					const dx = edge[e]! - i;
					const dy = edge[e + 1]! - j;
					const q = dx * dx + dy * dy;
					if (q < best) {
						best = q;
						bi = e;
					}
				}
				if (bi >= 0) {
					const far = Math.sqrt(best) * step;
					if (far < reachMost) {
						const ux = (i - edge[bi]!) * step;
						const uy = (j - edge[bi + 1]!) * step;
						const l = Math.hypot(ux, uy) || 1;
						const down = uy / l;
						const back = side + behind[bi / 3]!;
						const reach =
							back +
							(Math.max(style.under, back) - back) *
								smooth((down - 0.25) / 0.5);
						d = edge[bi + 2]! * (1 - smooth((far - (reach - 7)) / 7));
						hang = down > 0.3 ? 1 - smooth((far - 18) / 30) : 0;
					}
				}
			}
			data[o * 2] = Math.round(Math.max(0, Math.min(1, d)) * 255);
			data[o * 2 + 1] = Math.round(
				Math.max(0, Math.min(1, hang * hangAcross(style, X))) * 255,
			);
		}
	}
	return { w, h, x0, y0, step, data };
};

// WHERE ON THE CHART each point of his head is: the front of him where
// drawn; the back of him (round the sides of his head, under his jaw) out
// past his outline from the point of it nearest, as far as it is round his
// head from there.
const chartAt = (shape: BeardShape) => {
	const at = sampler(
		shape.w,
		shape.h,
		shape.x0 - HEAD_MID.x,
		shape.y0 - HEAD_MID.y,
		shape.scale,
	);
	return (x: number, y: number, z: number, back: boolean): [number, number] => {
		let gx = at(shape.gx, x, y);
		let gy = at(shape.gy, x, y);
		const gl = Math.hypot(gx, gy) || 1;
		gx /= gl;
		gy /= gl;
		const d = Math.max(0, at(shape.sdf, x, y));
		const ox = x - gx * d;
		const oy = y - gy * d;
		const round = Math.hypot(d, at(shape.zm, ox, oy) - z);
		if (!back) {
			if (d >= EDGE_NEAR) {
				return [x, y];
			}
			// (Near his outline the front of him turns away fast, so what is
			// drawn a little in from it is a lot of him round the side: a band
			// drawn there - a sideburn, a beard up his cheek - goes round him
			// only EDGE_WIDE times as far as it is drawn wide, as a real one
			// does, not over the whole side of his face.)
			const inBy = Math.max(d, round / EDGE_WIDE);
			const c = inBy + (d - inBy) * smooth(d / EDGE_NEAR);
			return [ox + gx * c, oy + gy * c];
		}
		return [ox - gx * round, oy - gy * round];
	};
};

// (How far apart two of a mesh's points are.)
const apart = (P: Float32Array, a: number, b: number) =>
	Math.hypot(
		P[a * HEAD_POINT]! - P[b * HEAD_POINT]!,
		P[a * HEAD_POINT + 1]! - P[b * HEAD_POINT + 1]!,
		P[a * HEAD_POINT + 2]! - P[b * HEAD_POINT + 2]!,
	);

// HIS BEARD: its chart, and on each of his head's meshes the triangles it
// grows on (and a little round them: its soft edge, a long one's hang).
export const beardBuild = (
	src: BeardSource,
	shape: BeardShape,
	meshes: readonly HeadMesh[],
): HeadBeard | undefined => {
	const style = BEARDS[src.id];
	if (!style) {
		return;
	}
	const chart = chartOf(src, shape, style);
	const { w, h, x0, y0, step, data } = chart;
	// (Grown a cell or so out: a triangle with any of it on it.)
	const grow = 3;
	const any = new Uint8Array(w * h);
	let some = false;
	for (let j = 0; j < h; j++) {
		for (let i = 0; i < w; i++) {
			if (data[(j * w + i) * 2]! < 6) {
				continue;
			}
			some = true;
			for (let dj = -grow; dj <= grow; dj++) {
				for (let di = -grow; di <= grow; di++) {
					const jj = j + dj;
					const ii = i + di;
					if (jj >= 0 && ii >= 0 && jj < h && ii < w) {
						any[jj * w + ii] = 1;
					}
				}
			}
		}
	}
	if (!some) {
		return;
	}
	const on = (cx: number, cy: number) => {
		const i = Math.floor((cx - x0) / step);
		const j = Math.floor((cy - y0) / step);
		return i >= 0 && j >= 0 && i < w && j < h && any[j * w + i] === 1;
	};
	const where = chartAt(shape);
	const lods = meshes.map((m) => {
		const P = m.points;
		const count = P.length / HEAD_POINT;
		const cx = new Float32Array(count);
		const cy = new Float32Array(count);
		for (let i = 0; i < count; i++) {
			const o = i * HEAD_POINT;
			const [a, b] = where(P[o]!, P[o + 1]!, P[o + 2]!, P[o + 10]! >= 0.5);
			cx[i] = a;
			cy[i] = b;
		}
		const map = new Int32Array(count).fill(-1);
		const pts: number[] = [];
		const idx: number[] = [];
		const I = m.idx;
		for (let t = 0; t < I.length; t += 3) {
			const a = I[t]!;
			const b = I[t + 1]!;
			const c = I[t + 2]!;
			// (A triangle across his outline both front and back - its
			// chart points far apart, farther than it is long - is not one.)
			const spread = Math.max(
				Math.hypot(cx[a]! - cx[b]!, cy[a]! - cy[b]!),
				Math.hypot(cx[b]! - cx[c]!, cy[b]! - cy[c]!),
				Math.hypot(cx[c]! - cx[a]!, cy[c]! - cy[a]!),
			);
			if (spread > m.cell * 4) {
				const long = Math.max(apart(P, a, b), apart(P, b, c), apart(P, c, a));
				if (spread > long * 1.5) {
					continue;
				}
			}
			if (
				!on(cx[a]!, cy[a]!) &&
				!on(cx[b]!, cy[b]!) &&
				!on(cx[c]!, cy[c]!) &&
				!on((cx[a]! + cx[b]! + cx[c]!) / 3, (cy[a]! + cy[b]! + cy[c]!) / 3)
			) {
				continue;
			}
			for (const v of [a, b, c]) {
				if (map[v]! < 0) {
					map[v] = pts.length / BEARD_POINT;
					const o = v * HEAD_POINT;
					pts.push(
						P[o]!,
						P[o + 1]!,
						P[o + 2]!,
						P[o + 3]!,
						P[o + 4]!,
						P[o + 5]!,
						cx[v]!,
						cy[v]!,
					);
				}
				idx.push(map[v]!);
			}
		}
		return { points: new Float32Array(pts), idx: new Uint16Array(idx) };
	});
	const braids = style.braids ? braidsOf(src, shape, style, chart) : undefined;
	return {
		chart,
		lods,
		color: src.color,
		id: src.id,
		coil: src.coil || !!style.curly,
		...(braids && { braids }),
	};
};

// HIS BRAIDS: each hanging from the foot of his chin (in under his beard
// there), so far across; their beads his drawing's (its color where it is
// not his hair's).
const braidsOf = (
	src: BeardSource,
	shape: BeardShape,
	style: BeardStyle,
	chart: HeadBeard["chart"],
): HeadBeard["braids"] => {
	const at = sampler(
		shape.w,
		shape.h,
		shape.x0 - HEAD_MID.x,
		shape.y0 - HEAD_MID.y,
		shape.scale,
	);
	const n = style.braids ?? 0;
	const xs = n === 1 ? [0] : [-BRAID_APART, 0, BRAID_APART];
	const tops = xs.map((x) => {
		// (The foot of his chin there: the lowest of him.)
		let y = 0;
		for (let Y = chart.y0 + chart.h * chart.step; Y > 0; Y -= 1) {
			if (at(shape.sdf, x, Y) > 0) {
				y = Y;
				break;
			}
		}
		const z = at(shape.zm, x, y - 4);
		return [x, y - 18, z - 8] as const;
	});
	let r = 0;
	let g = 0;
	let b = 0;
	let k = 0;
	const M = src.mask;
	if (M.rgba) {
		const c = src.color;
		for (let i = 0; i < M.a.length; i++) {
			if (M.a[i]! < 250) {
				continue;
			}
			const pr = M.rgba[i * 4]!;
			const pg = M.rgba[i * 4 + 1]!;
			const pb = M.rgba[i * 4 + 2]!;
			if (Math.hypot(pr - c[0], pg - c[1], pb - c[2]) > 90) {
				r += pr;
				g += pg;
				b += pb;
				k++;
			}
		}
	}
	return {
		at: tops,
		len: BRAID_LEN,
		bead: k > 0 ? [r / k, g / k, b / k] : [190, 190, 190],
	};
};

// HIS BROWS, REAL HAIR (a drawn head's, as his beard is): each where
// faces.js draws it and the shape it is drawn - its edge soft over so much
// (faces.js units), thinner at its inner end, where its hairs stand up -
// its hairs lying along it as a man's do: up and out at its inner end, out
// along its body, out and a little down at its tail (degrees up from
// straight out, so far along it). So long, out of his skin, lying so far
// over (see gpu/beard3d.ts), on a mesh of their own laid over his face's
// own shape (cells so big, the finest first - finer than his head's, his
// brows narrow) - his face's shape there his own, not set back behind his
// eyes' lids (see headGeo.ts `zface`).
export const BROW = {
	soft: 1.4,
	head: { k: 0.8, over: 0.18 },
	rise: [
		[0, 62],
		[0.3, 20],
		[1, -10],
	] as const,
	step: 1.25,
	pad: 5,
	len: 3,
	lean: 1.8,
	cells: [2.5, 4.5, 8, 14],
	// (Its hairs so fine across, so long along the way they lie - faces.js
	// units; so much of it hair where it is thickest, their edges so soft,
	// each so solid at his skin and out from it.)
	hair: { across: 0.55, along: 2.6 },
	hairs: { dense: 0.6, soft: 0.1, root: 0.85, out: 0.9 },
	// (Lying flat, each hair all of it down among the rest, in their shade
	// as a beard's roots are - its root so much, its end so much: dark as
	// his hair is, not grey with the lights over him; so much of a beard's
	// sheen along them.)
	shade: [0.38, 0.55],
	sheen: 0.3,
};
export const BROWS_ID = "brows";
export type BrowSource = {
	color: readonly [number, number, number];
	mask: {
		w: number;
		h: number;
		x0: number;
		y0: number;
		scale: number;
		a: Uint8Array;
	};
};
export const browsBuild = (
	src: BrowSource,
	face: (X: number, Y: number) => number,
	// (None of its meshes finer than the so-manyth.)
	first = 0,
): HeadBeard | undefined => {
	const M = src.mask;
	const px = 1 / M.scale;
	// (Each brow's ends: its inner, by his nose, and its tail - faces.js
	// units across from the middle of his face.)
	const ends = new Map<number, { inner: number; tail: number }>();
	let x0 = Infinity;
	let y0 = Infinity;
	let x1 = -Infinity;
	let y1 = -Infinity;
	for (let y = 0; y < M.h; y++) {
		for (let x = 0; x < M.w; x++) {
			if (M.a[y * M.w + x]! < 64) {
				continue;
			}
			const X = M.x0 + (x + 0.5) * px - HEAD_MID.x;
			const Y = M.y0 + (y + 0.5) * px - HEAD_MID.y;
			x0 = Math.min(x0, X);
			x1 = Math.max(x1, X);
			y0 = Math.min(y0, Y);
			y1 = Math.max(y1, Y);
			const s = X < 0 ? -1 : 1;
			const e = ends.get(s) ?? { inner: Infinity, tail: 0 };
			e.inner = Math.min(e.inner, Math.abs(X));
			e.tail = Math.max(e.tail, Math.abs(X));
			ends.set(s, e);
		}
	}
	if (!Number.isFinite(x0)) {
		return;
	}
	const step = BROW.step;
	const cx0 = Math.floor(x0 - BROW.pad);
	const cy0 = Math.floor(y0 - BROW.pad);
	const w = Math.ceil((x1 + BROW.pad - cx0) / step);
	const h = Math.ceil((y1 + BROW.pad - cy0) / step);
	const atM = sampler(M.w, M.h, M.x0 - HEAD_MID.x, M.y0 - HEAD_MID.y, M.scale);
	const drawn = new Float32Array(w * h);
	for (let j = 0; j < h; j++) {
		for (let i = 0; i < w; i++) {
			drawn[j * w + i] =
				atM(M.a, cx0 + (i + 0.5) * step, cy0 + (j + 0.5) * step) / 255;
		}
	}
	const D = blur(drawn, w, h, BROW.soft / step);
	const data = new Uint8Array(w * h * 2);
	const R = BROW.rise;
	for (let j = 0; j < h; j++) {
		for (let i = 0; i < w; i++) {
			const o = j * w + i;
			const X = cx0 + (i + 0.5) * step;
			const s = X < 0 ? -1 : 1;
			const e = ends.get(s);
			const along = e
				? Math.max(
						0,
						Math.min(1, (Math.abs(X) - e.inner) / (e.tail - e.inner || 1)),
					)
				: 0.5;
			let k = 1;
			while (k < R.length - 1 && along > R[k]![0]) {
				k++;
			}
			const [a0, r0] = R[k - 1]!;
			const [a1, r1] = R[k]!;
			const rise =
				((r0 + ((r1 - r0) * (along - a0)) / (a1 - a0)) * Math.PI) / 180;
			// (Which way: out from his middle, up - his drawing's down is +.)
			const ang = Math.atan2(-Math.sin(rise), s * Math.cos(rise));
			const d =
				D[o]! *
				(BROW.head.k + (1 - BROW.head.k) * smooth(along / BROW.head.over));
			data[o * 2] = Math.round(Math.max(0, Math.min(1, d * 1.15)) * 255);
			data[o * 2 + 1] = Math.round(((ang / Math.PI + 1) / 2) * 255);
		}
	}
	const chart = { w, h, x0: cx0, y0: cy0, step, data };
	// (Grown a cell or so out: a cell with any of it on it.)
	const on = (X: number, Y: number) => {
		const i = Math.floor((X - cx0) / step);
		const j = Math.floor((Y - cy0) / step);
		return i >= 0 && j >= 0 && i < w && j < h && data[(j * w + i) * 2]! >= 4;
	};
	const lods = BROW.cells.slice(first).map((cell) => {
		const cols = Math.ceil((w * step) / cell) + 1;
		const rows = Math.ceil((h * step) / cell) + 1;
		const map = new Int32Array((cols + 1) * (rows + 1)).fill(-1);
		const pts: number[] = [];
		const idx: number[] = [];
		const node = (c: number, r: number) => {
			const k = r * (cols + 1) + c;
			if (map[k]! < 0) {
				map[k] = pts.length / BEARD_POINT;
				const X = cx0 + c * cell;
				const Y = cy0 + r * cell;
				const z = face(X + HEAD_MID.x, Y + HEAD_MID.y);
				const fx =
					(face(X + HEAD_MID.x + 1, Y + HEAD_MID.y) -
						face(X + HEAD_MID.x - 1, Y + HEAD_MID.y)) /
					2;
				const fy =
					(face(X + HEAD_MID.x, Y + HEAD_MID.y + 1) -
						face(X + HEAD_MID.x, Y + HEAD_MID.y - 1)) /
					2;
				const l = Math.hypot(fx, fy, 1);
				pts.push(X, Y, z, -fx / l, -fy / l, 1 / l, X, Y);
			}
			return map[k]!;
		};
		for (let r = 0; r < rows; r++) {
			for (let c = 0; c < cols; c++) {
				const X = cx0 + c * cell;
				const Y = cy0 + r * cell;
				let any = false;
				for (let v = 0; v <= 2 && !any; v++) {
					for (let u = 0; u <= 2 && !any; u++) {
						any = on(X + (u * cell) / 2, Y + (v * cell) / 2);
					}
				}
				if (!any) {
					continue;
				}
				const a = node(c, r);
				const b = node(c + 1, r);
				const cc = node(c + 1, r + 1);
				const d = node(c, r + 1);
				idx.push(a, cc, b, a, d, cc);
			}
		}
		return { points: new Float32Array(pts), idx: new Uint16Array(idx) };
	});
	return { chart, lods, color: src.color, id: BROWS_ID, coil: false };
};
